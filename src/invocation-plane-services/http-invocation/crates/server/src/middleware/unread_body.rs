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

//! Announces the close of HTTP/1 connections after a failed response sent before
//! the request body was read: authorization failures, DEGRADED or unknown
//! functions, rate limiting, and other rejections that return before the
//! handler consumes the body.
//!
//! When a handler drops an unread body, hyper has already written the response
//! head; it then tries one read and, if the body has not fully arrived, closes
//! the connection without `Connection: close`. Clients that pool connections
//! reuse the dead connection, and their next request on it fails with
//! `broken pipe`, `connection reset by peer`, `server closed idle connection`
//! or `EOF`. Non-idempotent requests such as `POST` are not retried by those
//! clients, so the failure reaches the caller.
//!
//! The same fix was made in the LLM request router (dsx-ai-factory/nvcf#2290).

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use axum::body::{Body, Bytes, HttpBody};
use axum::extract::Request;
use axum::middleware::Next;
use axum::response::Response;
use http::{header, HeaderValue};
use hyper::body::Frame;

/// Closes the connection after a failed response when the request body was
/// not read to its end.
///
/// Apply it outside every handler and middleware that can answer early, so
/// that it sees the final response.
pub async fn close_if_body_unread(request: Request, next: Next) -> Response {
    let (parts, body) = request.into_parts();
    let (body, unread) = track_unread_body(body);
    let mut response = next.run(Request::from_parts(parts, body)).await;
    unread.close_if_unread(&mut response);
    response
}

/// Records whether the request body was read to its end.
pub(crate) struct UnreadRequestBody {
    is_read_to_end: Arc<AtomicBool>,
}

/// Wraps `body` so that the caller can tell whether it was read to its end.
///
/// The wrapper keeps the body's size hint, so a known `Content-Length` still
/// reaches the worker.
pub(crate) fn track_unread_body(body: Body) -> (Body, UnreadRequestBody) {
    let is_read_to_end = Arc::new(AtomicBool::new(body.is_end_stream()));
    let tracked = EndTrackingBody {
        inner: body,
        is_read_to_end: Arc::clone(&is_read_to_end),
    };
    (Body::new(tracked), UnreadRequestBody { is_read_to_end })
}

impl UnreadRequestBody {
    /// Marks a failed `response` to close the connection when the request body
    /// was not read to its end.
    pub(crate) fn close_if_unread(&self, response: &mut Response) {
        // A successful response has handed the body on: either it was read
        // already, or a streaming upload is still reading it.
        if response.status().is_success() || self.is_read_to_end.load(Ordering::Acquire) {
            return;
        }
        tracing::debug!("closing connection: request body not read to its end");
        response
            .headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
    }
}

struct EndTrackingBody {
    inner: Body,
    is_read_to_end: Arc<AtomicBool>,
}

impl EndTrackingBody {
    fn mark_read_to_end(&self) {
        self.is_read_to_end.store(true, Ordering::Release);
    }
}

impl HttpBody for EndTrackingBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let frame = ready!(Pin::new(&mut self.inner).poll_frame(cx));
        // Readers that stop at a known length never poll for the end, so
        // the inner body's end-of-stream flag counts too.
        if frame.is_none() || self.inner.is_end_stream() {
            self.mark_read_to_end();
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        let is_end = self.inner.is_end_stream();
        if is_end {
            self.mark_read_to_end();
        }
        is_end
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{middleware, routing::post, Router};
    use http::StatusCode;
    use tower::ServiceExt;

    #[tokio::test]
    async fn failed_response_closes_connection_when_body_was_not_read() {
        let cases = [
            (
                "read to the end",
                Body::from("read"),
                true,
                StatusCode::NOT_FOUND,
                None,
            ),
            (
                "dropped unread",
                Body::from("unread"),
                false,
                StatusCode::NOT_FOUND,
                Some("close"),
            ),
            (
                "rate limited, unread",
                Body::from("unread"),
                false,
                StatusCode::TOO_MANY_REQUESTS,
                Some("close"),
            ),
            // A streaming upload may still be reading the body after a successful response.
            (
                "unread on success",
                Body::from("unread"),
                false,
                StatusCode::OK,
                None,
            ),
            (
                "empty body",
                Body::empty(),
                false,
                StatusCode::FORBIDDEN,
                None,
            ),
        ];
        for (label, request_body, is_read, status, expected_connection) in cases {
            let (body, unread) = track_unread_body(request_body);
            if is_read {
                axum::body::to_bytes(body, 1024).await.unwrap();
            } else {
                drop(body);
            }
            let mut response = Response::new(Body::empty());
            *response.status_mut() = status;

            unread.close_if_unread(&mut response);

            assert_eq!(
                response
                    .headers()
                    .get(header::CONNECTION)
                    .map(|value| value.to_str().unwrap()),
                expected_connection,
                "{label}"
            );
        }
    }

    #[test]
    fn tracking_keeps_the_size_hint() {
        let (body, _unread) = track_unread_body(Body::from("twelve bytes"));
        assert_eq!(body.size_hint().exact(), Some(12));
    }

    #[tokio::test]
    async fn middleware_marks_early_rejections() {
        let app = Router::new()
            .route(
                "/reject",
                post(|| async { (StatusCode::BAD_REQUEST, "rejected before reading") }),
            )
            .route(
                "/read",
                post(|body: Bytes| async move {
                    (
                        StatusCode::BAD_REQUEST,
                        format!("read {} bytes", body.len()),
                    )
                }),
            )
            .layer(middleware::from_fn(close_if_body_unread));

        let cases = [("/reject", Some("close")), ("/read", None)];
        for (path, expected_connection) in cases {
            let request = http::Request::post(path)
                .body(Body::from("payload"))
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{path}");
            assert_eq!(
                response
                    .headers()
                    .get(header::CONNECTION)
                    .map(|value| value.to_str().unwrap()),
                expected_connection,
                "{path}"
            );
        }
    }
}
