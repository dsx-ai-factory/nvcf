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

pub(crate) fn upstream_endpoint(base_url: &str, path: &str) -> String {
    format!(
        "{}/{}",
        base_url.trim_end_matches('/'),
        path.trim_start_matches('/')
    )
}

/// Maximum number of same-origin redirects followed for one upstream request.
const MAX_UPSTREAM_REDIRECTS: usize = 10;

/// Builder for every HTTP client that Pylon points at its model server or
/// another configured endpoint. Redirects are followed only while they stay on
/// the origin of the request's original URL. A redirect to another origin, or
/// past `MAX_UPSTREAM_REDIRECTS`, fails the request, so an upstream response
/// cannot send Pylon, or a health check that Pylon trusts, to another host.
pub(crate) fn upstream_http_client_builder() -> reqwest::ClientBuilder {
    let policy = reqwest::redirect::Policy::custom(|attempt| {
        let same_origin = attempt
            .previous()
            .first()
            .is_some_and(|original| original.origin() == attempt.url().origin());
        if !same_origin {
            attempt.error("cross-origin upstream redirect")
        } else if attempt.previous().len() > MAX_UPSTREAM_REDIRECTS {
            attempt.error("too many upstream redirects")
        } else {
            attempt.follow()
        }
    });
    reqwest::Client::builder().redirect(policy)
}

/// An upstream client with default timeouts and pooling. See
/// [`upstream_http_client_builder`].
pub(crate) fn upstream_http_client() -> reqwest::Client {
    upstream_http_client_builder()
        .build()
        .expect("upstream HTTP client configuration is valid")
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::body::Bytes;
    use axum::extract::Path;
    use axum::response::{IntoResponse, Redirect};
    use axum::routing::{get, post};
    use reqwest::StatusCode;

    use super::*;
    use crate::test_support::TestHttpServer;

    #[tokio::test]
    async fn upstream_client_refuses_redirects_that_leave_the_original_origin() {
        let other =
            TestHttpServer::spawn(Router::new().route("/target", get(|| async { "other origin" })))
                .await;
        let target = format!("{}/target", other.as_str());
        let upstream = TestHttpServer::spawn(
            Router::new()
                .route(
                    "/cross",
                    get(move || {
                        let target = target.clone();
                        async move { Redirect::temporary(&target) }
                    }),
                )
                .route("/same-then-cross", get(|| async { Redirect::to("/cross") })),
        )
        .await;
        let client = upstream_http_client();

        for path in ["/cross", "/same-then-cross"] {
            let error = client
                .get(format!("{}{path}", upstream.as_str()))
                .send()
                .await
                .expect_err("a redirect to another origin must fail");
            assert!(error.is_redirect(), "{path}: {error:?}");
        }

        upstream.shutdown().await;
        other.shutdown().await;
    }

    #[tokio::test]
    async fn upstream_client_follows_same_origin_redirects_and_keeps_the_body() {
        let upstream = TestHttpServer::spawn(
            Router::new()
                .route("/start", post(|| async { Redirect::temporary("/hop") }))
                .route("/hop", post(|| async { Redirect::permanent("/echo") }))
                .route("/echo", post(|body: Bytes| async move { body })),
        )
        .await;

        let response = upstream_http_client()
            .post(format!("{}/start", upstream.as_str()))
            .body("request body")
            .send()
            .await
            .expect("same-origin redirects should be followed");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.url().path(), "/echo");
        assert_eq!(response.text().await.unwrap(), "request body");
        upstream.shutdown().await;
    }

    #[tokio::test]
    async fn upstream_client_stops_at_the_redirect_limit() {
        let upstream = TestHttpServer::spawn(
            Router::new()
                .route(
                    "/loop/{hop}",
                    get(|Path(hop): Path<usize>| async move {
                        Redirect::temporary(&format!("/loop/{}", hop + 1))
                    }),
                )
                .route(
                    "/bounded/{hop}",
                    get(|Path(hop): Path<usize>| async move {
                        if hop < MAX_UPSTREAM_REDIRECTS {
                            Redirect::temporary(&format!("/bounded/{}", hop + 1)).into_response()
                        } else {
                            "done".into_response()
                        }
                    }),
                ),
        )
        .await;
        let client = upstream_http_client();

        let error = client
            .get(format!("{}/loop/0", upstream.as_str()))
            .send()
            .await
            .expect_err("an endless same-origin redirect chain must fail");
        assert!(error.is_redirect(), "{error:?}");

        let response = client
            .get(format!("{}/bounded/0", upstream.as_str()))
            .send()
            .await
            .expect("a chain within the limit should be followed");
        assert_eq!(response.text().await.unwrap(), "done");

        upstream.shutdown().await;
    }
}
