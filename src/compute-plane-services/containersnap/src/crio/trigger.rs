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

//! The pull trigger: a registry endpoint on 127.0.0.1 that CRI-O lists as the
//! first mirror of each registry we cover (registries.conf), under a path
//! naming the registry: mirror `127.0.0.1:<port>/nvcr.io` for `nvcr.io`.
//!
//! containers/image asks the first mirror for the manifest before anything
//! else. We use that request only as a signal: the handler publishes what it
//! can for that image, then we answer 404 and containers/image goes on to
//! the next mirror or the registry itself, exactly as without us. We never
//! serve image content and never see credentials (none are configured for
//! this location).

use anyhow::Result;
use http_body_util::Empty;
use hyper::body::Bytes;
use hyper::{Method, Request, Response, StatusCode};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use tracing::{debug, info, warn};

/// `/v2/<registry>/<repository>/manifests/<tag|digest>` → the full reference
/// (`<registry>/<repository>:<tag>` or `…@<digest>`), if well formed.
pub fn reference_from_path(path: &str) -> Option<String> {
    let rest = path.strip_prefix("/v2/")?;
    let (name, r) = rest.rsplit_once("/manifests/")?;
    let (registry, repo) = name.split_once('/')?;
    let registry_ok = !registry.is_empty()
        && registry
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-:".contains(&b));
    let repo_ok = !repo.is_empty()
        && repo.split('/').all(|c| {
            !c.is_empty()
                && c.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b))
        });
    if !registry_ok || !repo_ok {
        return None;
    }
    if super::ids::is_sha256_digest(r) {
        return Some(format!("{registry}/{repo}@{r}"));
    }
    let tag_ok = !r.is_empty()
        && r.len() <= 128
        && r.bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_')
        && r.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b));
    tag_ok.then(|| format!("{registry}/{repo}:{r}"))
}

/// The reference a manifest request names. CRI-O puts the registry in the
/// path (mirror location `127.0.0.1:<port>/<registry>`); containerd sends
/// the plain registry path with the upstream registry in the `ns` query
/// parameter, as it does for every mirror (`remotes/docker/resolver.go`).
pub fn reference_from_uri(path: &str, query: Option<&str>) -> Option<String> {
    let ns = query.and_then(|q| {
        q.split('&')
            .filter_map(|kv| kv.split_once('='))
            .find(|(k, _)| *k == "ns")
            .map(|(_, v)| {
                urlencoding::decode(v)
                    .map(|c| c.into_owned())
                    .unwrap_or_default()
            })
    });
    match ns {
        Some(ns) if !ns.is_empty() && !ns.contains('/') => {
            let rest = path.strip_prefix("/v2/")?;
            reference_from_path(&format!("/v2/{ns}/{rest}"))
        }
        _ => reference_from_path(path),
    }
}

/// Serve the trigger on `127.0.0.1:port`. `on_manifest` runs to completion
/// (it bounds itself) before the 404 goes out.
pub async fn serve<F, Fut>(port: u16, on_manifest: F) -> Result<()>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let addr: SocketAddr = ([127, 0, 0, 1], port).into();
    let listener = tokio::net::TcpListener::bind(addr).await?;
    info!("pull trigger listening on {}", addr);
    let on_manifest = Arc::new(on_manifest);
    loop {
        let (stream, _) = match listener.accept().await {
            Ok(s) => s,
            Err(e) => {
                warn!("crio: trigger accept: {}", e);
                continue;
            }
        };
        let on_manifest = on_manifest.clone();
        tokio::spawn(async move {
            let svc = hyper::service::service_fn(move |req: Request<hyper::body::Incoming>| {
                let on_manifest = on_manifest.clone();
                async move { Ok::<_, std::convert::Infallible>(handle(req, &*on_manifest).await) }
            });
            let io = hyper_util::rt::TokioIo::new(stream);
            if let Err(e) = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, svc)
                .await
            {
                debug!("crio: trigger connection: {}", e);
            }
        });
    }
}

async fn handle<F, Fut>(
    req: Request<hyper::body::Incoming>,
    on_manifest: &F,
) -> Response<Empty<Bytes>>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = ()>,
{
    let path = req.uri().path();
    let query = req.uri().query();
    let mut resp = Response::new(Empty::new());
    if path == "/v2/" || path == "/v2" {
        // The registry API version check every client starts with.
        resp.headers_mut().insert(
            "Docker-Distribution-API-Version",
            hyper::header::HeaderValue::from_static("registry/2.0"),
        );
        return resp;
    }
    if matches!(*req.method(), Method::GET | Method::HEAD) {
        if let Some(reference) = reference_from_uri(path, query) {
            on_manifest(reference).await;
        }
    }
    *resp.status_mut() = StatusCode::NOT_FOUND;
    resp
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_tag_and_digest_references() {
        assert_eq!(
            reference_from_path("/v2/nvcr.io/nvidia/cuda/manifests/12.4.1-base-ubuntu22.04")
                .as_deref(),
            Some("nvcr.io/nvidia/cuda:12.4.1-base-ubuntu22.04")
        );
        assert_eq!(
            reference_from_path("/v2/docker.io/library/busybox/manifests/latest").as_deref(),
            Some("docker.io/library/busybox:latest")
        );
        assert_eq!(
            reference_from_path("/v2/127.0.0.1:5000/test/cuda/manifests/orig").as_deref(),
            Some("127.0.0.1:5000/test/cuda:orig")
        );
        let d = format!("sha256:{}", "a".repeat(64));
        assert_eq!(
            reference_from_path(&format!("/v2/nvcr.io/nvidia/cuda/manifests/{d}")),
            Some(format!("nvcr.io/nvidia/cuda@{d}"))
        );
    }

    #[test]
    fn rejects_malformed_paths() {
        for p in [
            "/v2/",
            "/v2/registry.example.com/manifests/x", // no repository
            "/v2/nvcr.io/nvidia/cuda/blobs/sha256:x", // not a manifest
            "/v2/nvcr.io/Nvidia/cuda/manifests/x",  // upper case repo
            "/v2/nvcr.io/nvidia//cuda/manifests/x",
            "/v2/nvcr.io/nvidia/cuda/manifests/-x",
            "/v2/nvcr.io/nvidia/cuda/manifests/a b",
            "/v2/nvcr.io/nvidia/cuda/manifests/sha256:zz",
            "/other",
        ] {
            assert!(reference_from_path(p).is_none(), "{p}");
        }
    }

    #[test]
    fn parses_containerd_ns_query() {
        assert_eq!(
            reference_from_uri("/v2/library/nginx/manifests/1.27", Some("ns=docker.io")).as_deref(),
            Some("docker.io/library/nginx:1.27")
        );
        let d = format!("sha256:{}", "b".repeat(64));
        assert_eq!(
            reference_from_uri(
                &format!("/v2/nvidia/cuda/manifests/{d}"),
                Some("x=1&ns=nvcr.io")
            ),
            Some(format!("nvcr.io/nvidia/cuda@{d}"))
        );
        assert_eq!(
            reference_from_uri("/v2/test/cuda/manifests/orig", Some("ns=127.0.0.1%3A5000"))
                .as_deref(),
            Some("127.0.0.1:5000/test/cuda:orig")
        );
        // Without ns, the CRI-O form; a bad ns is ignored.
        assert_eq!(
            reference_from_uri("/v2/nvcr.io/nvidia/cuda/manifests/1", None).as_deref(),
            Some("nvcr.io/nvidia/cuda:1")
        );
        assert!(reference_from_uri("/v2/x/manifests/1", Some("ns=a/b")).is_none());
    }

    #[tokio::test]
    async fn answers_ping_then_404_after_running_handler() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let s = seen.clone();
        tokio::spawn(serve(port, move |r| {
            let s = s.clone();
            async move { s.lock().unwrap().push(r) }
        }));
        let client = reqwest::Client::new();
        let base = format!("http://127.0.0.1:{port}");
        let mut ok = false;
        for _ in 0..50 {
            if let Ok(r) = client.get(format!("{base}/v2/")).send().await {
                assert_eq!(r.status(), 200);
                assert_eq!(
                    r.headers()["docker-distribution-api-version"],
                    "registry/2.0"
                );
                ok = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(ok, "trigger did not come up");
        let r = client
            .get(format!("{base}/v2/nvcr.io/nvidia/cuda/manifests/12.4"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 404);
        let r = client
            .get(format!(
                "{base}/v2/nvcr.io/nvidia/cuda/blobs/sha256:{}",
                "a".repeat(64)
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 404);
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["nvcr.io/nvidia/cuda:12.4".to_string()]
        );
    }
}
