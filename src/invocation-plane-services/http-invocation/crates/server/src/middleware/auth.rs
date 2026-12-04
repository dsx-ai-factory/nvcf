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

use axum::body::Body;
use axum::extract::Request;
use axum::middleware::Next;
use axum::response::IntoResponse;
use headers::{Authorization, HeaderMapExt};
use http::header::{AUTHORIZATION, CONNECTION};
use http::{HeaderValue, Response, StatusCode, Version};

/// Parse one bearer header for control-plane or request-scoped handler validation.
pub async fn auth_middleware(mut req: Request, next: Next) -> impl IntoResponse {
    if req.headers().get_all(AUTHORIZATION).iter().count() != 1 {
        tracing::warn!("expected one authorization header");
        return auth_err_response(req.version());
    }
    let Some(bearer) = req
        .headers()
        .typed_get::<Authorization<headers::authorization::Bearer>>()
    else {
        tracing::warn!("failed to parse bearer authorization header");
        return auth_err_response(req.version());
    };
    if bearer.token().is_empty() || bearer.token().bytes().any(|b| b.is_ascii_whitespace()) {
        tracing::warn!("invalid bearer authorization header");
        return auth_err_response(req.version());
    }

    // Token validation is delegated to auth_invocation; worker attach routes
    // validate their request-scoped tokens in their handlers.
    req.extensions_mut().insert(bearer);
    req.headers_mut().remove(AUTHORIZATION);
    next.run(req).await
}

/// Use the same response for every authorization-header parsing failure.
///
/// The request body is not read, so the server may close an HTTP/1
/// connection after this response. `Connection: close` tells the client
/// before it can reuse the connection for another request. The response
/// carries the request's version because Hyper replaces the header with
/// `keep-alive` on an HTTP/1.1 response to an HTTP/1.0 keep-alive request.
/// HTTP/2 does not allow the header and keeps its connection.
fn auth_err_response(version: Version) -> Response<Body> {
    let mut err_response: Response<Body> = Response::new("Unauthorized access".into());
    *err_response.status_mut() = StatusCode::UNAUTHORIZED;
    if version < Version::HTTP_2 {
        *err_response.version_mut() = version;
        err_response
            .headers_mut()
            .insert(CONNECTION, HeaderValue::from_static("close"));
    }
    err_response
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{extract::Extension, middleware, routing::get, Router};
    use headers::authorization::Bearer;
    use http::HeaderMap;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    fn app() -> Router {
        Router::new()
            .route("/", get(|Extension(auth): Extension<Authorization<Bearer>>, headers: HeaderMap| async move {
                assert_eq!(auth.token(), "test-token");
                assert!(!headers.contains_key(AUTHORIZATION));
                StatusCode::NO_CONTENT
            }))
            .layer(middleware::from_fn(auth_middleware))
    }

    #[tokio::test]
    async fn rejects_malformed_or_missing_authorization() {
        for header in [
            None,
            Some(""),
            Some("Basic test-token"),
            Some("Bearer"),
            Some("Bearer "),
            Some("Bearer test token"),
            Some("Bearerabc"),
        ] {
            let mut request = Request::new(Body::empty());
            if let Some(header) = header {
                request
                    .headers_mut()
                    .insert(AUTHORIZATION, HeaderValue::from_str(header).unwrap());
            }
            let response = app().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
            assert_eq!(
                response.into_body().collect().await.unwrap().to_bytes(),
                "Unauthorized access"
            );
        }
    }

    #[tokio::test]
    async fn rejects_duplicate_authorization_headers() {
        let mut request = Request::new(Body::empty());
        request
            .headers_mut()
            .append(AUTHORIZATION, HeaderValue::from_static("Bearer test-token"));
        request.headers_mut().append(
            AUTHORIZATION,
            HeaderValue::from_static("Bearer other-token"),
        );
        assert_eq!(
            app().oneshot(request).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
    }

    #[tokio::test]
    async fn extracts_bearer_for_handler_validation() {
        for header in [
            "Bearer test-token",
            "bearer test-token",
            "BEARER test-token",
        ] {
            let request = Request::builder()
                .header(AUTHORIZATION, header)
                .body(Body::empty())
                .unwrap();
            assert_eq!(
                app().oneshot(request).await.unwrap().status(),
                StatusCode::NO_CONTENT
            );
        }
    }

    fn request_with_auth(version: Version, headers: &[&'static str]) -> Request {
        let mut request = Request::new(Body::empty());
        *request.version_mut() = version;
        for header in headers {
            request
                .headers_mut()
                .append(AUTHORIZATION, HeaderValue::from_static(header));
        }
        request
    }

    #[tokio::test]
    async fn early_rejection_tells_http1_clients_the_connection_closes() {
        let cases: [&[&'static str]; 3] = [
            &[],
            &["Bearerabc"],
            &["Bearer test-token", "Bearer other-token"],
        ];
        for version in [Version::HTTP_10, Version::HTTP_11] {
            for headers in cases {
                let response = app()
                    .oneshot(request_with_auth(version, headers))
                    .await
                    .unwrap();
                assert_eq!(
                    response.status(),
                    StatusCode::UNAUTHORIZED,
                    "{version:?} {headers:?}"
                );
                assert_eq!(
                    response.headers().get(CONNECTION),
                    Some(&HeaderValue::from_static("close")),
                    "{version:?} {headers:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn early_rejection_on_http2_has_no_connection_header() {
        let response = app()
            .oneshot(request_with_auth(Version::HTTP_2, &["Bearerabc"]))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(response.headers().get(CONNECTION), None);
    }

    #[tokio::test]
    async fn accepted_bearer_response_has_no_connection_header() {
        let response = app()
            .oneshot(request_with_auth(Version::HTTP_11, &["Bearer test-token"]))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(response.headers().get(CONNECTION), None);
    }

    #[tokio::test]
    async fn malformed_bearer_over_http1_gets_401_and_the_connection_closes() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let cases: [(&str, &[u8]); 2] = [
            (
                "http/1.1 401",
                b"POST / HTTP/1.1\r\nHost: test\r\nAuthorization: Bearerabc\r\n\
                  Content-Length: 2\r\n\r\n{}",
            ),
            (
                "http/1.0 401",
                b"POST / HTTP/1.0\r\nHost: test\r\nConnection: keep-alive\r\n\
                  Authorization: Bearerabc\r\nContent-Length: 2\r\n\r\n{}",
            ),
        ];
        for (status_line, request) in cases {
            let app = Router::new()
                .route(
                    "/",
                    axum::routing::post(|| async { StatusCode::NO_CONTENT }),
                )
                .layer(middleware::from_fn(auth_middleware));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            stream.write_all(request).await.unwrap();
            let mut response = Vec::new();
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                stream.read_to_end(&mut response),
            )
            .await
            .unwrap_or_else(|_| panic!("{status_line}: the server kept the connection open"))
            .unwrap();
            let response = String::from_utf8_lossy(&response).to_ascii_lowercase();
            assert!(response.starts_with(status_line), "{response}");
            assert!(response.contains("\r\nconnection: close\r\n"), "{response}");
        }
    }
}
