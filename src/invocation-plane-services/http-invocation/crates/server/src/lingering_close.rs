// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Closes HTTP connections in stages so that clients can read the last response.
//!
//! hyper closes the socket as soon as it has answered with `Connection: close`.
//! If the client is still sending the request body, the kernel then resets the
//! connection, and the reset can destroy the response before the client reads it
//! (RFC 9112 section 9.6). After hyper is done, this listener keeps reading and
//! discarding until the client closes its side or `MAX_LINGER` passes.
//!
//! Ported from the LLM request router (dsx-ai-factory/nvcf#2293).

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

/// Bounds how long a closed connection keeps reading data the client still sends.
const MAX_LINGER: Duration = Duration::from_secs(2);

/// Wraps a listener so that its connections linger after hyper closes them.
pub struct LingeringListener<L>(L);

impl<L> LingeringListener<L> {
    pub fn new(listener: L) -> Self {
        Self(listener)
    }
}

impl<L> axum::serve::Listener for LingeringListener<L>
where
    L: axum::serve::Listener,
{
    type Io = LingeringStream<L::Io>;
    type Addr = L::Addr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let (stream, addr) = self.0.accept().await;
        (LingeringStream(Some(stream)), addr)
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.0.local_addr()
    }
}

/// `None` only while the stream is being dropped.
pub struct LingeringStream<S>(Option<S>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static;

impl<S> LingeringStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    fn stream(&mut self) -> Pin<&mut S> {
        // The stream is taken only in `Drop`, after the last poll.
        Pin::new(self.0.as_mut().expect("stream is present until drop"))
    }
}

impl<S> AsyncRead for LingeringStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.stream().poll_read(cx, buf)
    }
}

impl<S> AsyncWrite for LingeringStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.stream().poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.stream().poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.as_ref().is_some_and(S::is_write_vectored)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.stream().poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.stream().poll_shutdown(cx)
    }
}

impl<S> Drop for LingeringStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    fn drop(&mut self) {
        let Some(stream) = self.0.take() else {
            return;
        };
        // Without a runtime (process shutdown), the socket closes at once.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(linger(stream));
        }
    }
}

async fn linger<S>(mut stream: S)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    // Sends FIN if hyper did not; fails only when the client already reset the
    // connection, and then there is nothing left to protect.
    let _ = stream.shutdown().await;
    let mut discard = [0u8; 8 * 1024];
    let read_until_client_closes =
        async { while matches!(stream.read(&mut discard).await, Ok(read) if read > 0) {} };
    // A client that keeps sending past the limit gets the reset it would get without lingering.
    let _ = tokio::time::timeout(MAX_LINGER, read_until_client_closes).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::middleware::unread_body::close_if_body_unread;
    use axum::{http::StatusCode, middleware, routing::post, Router};
    use tokio::net::{TcpListener, TcpStream};

    /// Serves a route that rejects every request before reading its body, the
    /// way `auth_invocation` and the rate limiter do.
    async fn serve_early_rejection() -> std::net::SocketAddr {
        let app = Router::new()
            .route(
                "/v2/nvcf/pexec/functions/{function_id}",
                post(|| async {
                    (
                        StatusCode::BAD_REQUEST,
                        "DEGRADED function cannot be invoked",
                    )
                }),
            )
            .layer(middleware::from_fn(close_if_body_unread));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(LingeringListener::new(listener), app.into_make_service())
                .await
                .unwrap();
        });
        addr
    }

    /// Sends the request head, then the body after a pause, the way Go's HTTP
    /// client does for bodies it cannot hold in one write.
    async fn send_head_then_body(stream: &mut TcpStream, body_len: usize) {
        let head = format!(
            "POST /v2/nvcf/pexec/functions/f HTTP/1.1\r\nhost: localhost\r\ncontent-length: {body_len}\r\n\r\n"
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        // The server may close its read side once the linger ends; only the
        // response matters here.
        let _ = stream.write_all(&vec![b'x'; body_len]).await;
    }

    #[tokio::test]
    async fn early_rejection_announces_close_and_delivers_the_response() {
        let addr = serve_early_rejection().await;
        for body_len in [16, 2 * 1024 * 1024] {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            send_head_then_body(&mut stream, body_len).await;

            let mut response = Vec::new();
            let read =
                tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
                    .await
                    .expect("server closes the connection");
            read.unwrap_or_else(|err| panic!("body {body_len}: connection reset: {err}"));

            let response = String::from_utf8_lossy(&response).to_ascii_lowercase();
            assert!(
                response.starts_with("http/1.1 400"),
                "body {body_len}: {response}"
            );
            assert!(
                response.contains("connection: close\r\n"),
                "body {body_len}: {response}"
            );
            assert!(
                response.contains("degraded function cannot be invoked"),
                "body {body_len}: {response}"
            );
        }
    }
}
