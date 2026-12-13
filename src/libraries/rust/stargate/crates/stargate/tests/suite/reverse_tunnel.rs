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

use std::collections::HashSet;
use std::io::Write;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use crate::common::sse::{
    assert_sse_done, chat_completion_contents, json_events, parse_sse_events,
};
use crate::common::{
    bind_ephemeral_udp, init_crypto, make_stargate_runtime_with_reverse_and_lb,
    reverse_registration_config, start_dummy_backend, wait_for_inference_server_ids,
    wait_for_routing, wait_for_unroutable, with_proxy_headers,
};
use axum::Router;
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::response::Response;
use axum::routing::{get, post};
use pylon_lib::{
    InferenceServerRegistrationClient, InferenceServerRegistrationConfig, PylonRuntimeState,
    ReverseQuicTunnelConfig, ReverseQuicTunnelHandle, TunnelError, start_reverse_quic_tunnel,
};
use stargate::runtime::StargateHandle;
use stargate_proto::pb::InferenceServerRegistration;
use stargate_proto::pb::InferenceServerStatus;
use stargate_proto::pb::stargate_control_plane_client::StargateControlPlaneClient;
use tokio::net::TcpListener;
use tonic::transport::Channel;

const ROUTING_TIMEOUT: Duration = Duration::from_secs(10);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

struct ReverseStargate {
    reverse_addr: SocketAddr,
    grpc_addr: SocketAddr,
    http_addr: SocketAddr,
    handle: StargateHandle,
}

impl ReverseStargate {
    async fn start(id: &str) -> Self {
        Self::start_with_lb(id, None).await
    }

    async fn start_with_lb(id: &str, lb_config_path: Option<String>) -> Self {
        init_crypto();
        let (reverse_addr, reverse_socket) = bind_ephemeral_udp();
        let (grpc_addr, http_addr, runtime) = make_stargate_runtime_with_reverse_and_lb(
            id,
            reverse_addr,
            Some(reverse_socket),
            lb_config_path,
        );
        let handle = runtime.start().await.expect("stargate failed to start");
        Self {
            reverse_addr,
            grpc_addr,
            http_addr,
            handle,
        }
    }

    fn register_backend(
        &self,
        inference_server_id: &str,
        backend_addr: SocketAddr,
        model: &str,
    ) -> InferenceServerRegistrationClient {
        self.register_backend_with_drain_timeout(
            inference_server_id,
            backend_addr,
            model,
            pylon_lib::DEFAULT_SHUTDOWN_DRAIN_TIMEOUT,
        )
    }

    fn register_backend_with_drain_timeout(
        &self,
        inference_server_id: &str,
        backend_addr: SocketAddr,
        model: &str,
        shutdown_drain_timeout: Duration,
    ) -> InferenceServerRegistrationClient {
        let mut client = InferenceServerRegistrationClient::default();
        client
            .start(InferenceServerRegistrationConfig {
                shutdown_drain_timeout,
                ..reverse_backend_registration(
                    self.grpc_addr,
                    inference_server_id,
                    backend_addr,
                    model,
                )
            })
            .unwrap_or_else(|error| {
                panic!("failed to register reverse backend {inference_server_id}: {error}")
            });
        client
    }

    async fn wait_for_routing(&self, model: &str) {
        wait_for_routing(self.http_addr, model, ROUTING_TIMEOUT).await;
    }

    async fn post_json(
        &self,
        path: &str,
        model: &str,
        request_id: &str,
        body: &serde_json::Value,
    ) -> reqwest::Response {
        with_proxy_headers(
            reqwest::Client::new().post(format!("http://{}{path}", self.http_addr)),
            model,
            request_id,
        )
        .header("content-type", "application/json")
        .json(body)
        .send()
        .await
        .unwrap_or_else(|error| panic!("reverse tunnel request {request_id} failed: {error}"))
    }

    async fn post_streaming_chat(&self, model: &str, request_id: &str) -> reqwest::Response {
        self.post_json(
            "/v1/chat/completions",
            model,
            request_id,
            &serde_json::json!({
                "model": model,
                "messages": [{"role": "user", "content": "hi"}],
                "stream": true,
            }),
        )
        .await
    }

    async fn shutdown(self) {
        self.handle.begin_shutdown();
        assert!(
            self.handle.wait_for_shutdown(SHUTDOWN_TIMEOUT).await,
            "stargate should shut down within {SHUTDOWN_TIMEOUT:?}"
        );
    }
}

fn assert_backend_headers(response: &reqwest::Response, inference_server_id: &str, url: &str) {
    let headers = response.headers();
    for (name, expected) in [
        ("x-inference-server-id", inference_server_id),
        ("x-inference-server-url", url),
        ("x-stargate-cluster-id", inference_server_id),
    ] {
        let actual = headers
            .get(name)
            .unwrap_or_else(|| panic!("missing {name}"))
            .to_str()
            .unwrap_or_else(|error| panic!("invalid {name}: {error}"));
        assert_eq!(actual, expected, "unexpected {name}");
    }
}

async fn connect_reverse_tunnel(
    target: &str,
    inference_server_id: &str,
    retry_interval: Duration,
    failure_context: &str,
) -> ReverseQuicTunnelHandle {
    let deadline = tokio::time::Instant::now() + SHUTDOWN_TIMEOUT;
    let mut poll = tokio::time::interval(retry_interval);
    loop {
        let mut config = ReverseQuicTunnelConfig::new(
            target.to_string(),
            inference_server_id.to_string(),
            "http://127.0.0.1:9999".to_string(),
        );
        config.quic_insecure = true;
        match start_reverse_quic_tunnel(config).await {
            Ok(handle) => return handle,
            Err(_) if tokio::time::Instant::now() < deadline => {
                poll.tick().await;
            }
            Err(error) => panic!("{failure_context}: {error}"),
        }
    }
}

fn reverse_backend_registration(
    grpc_addr: SocketAddr,
    inference_server_id: &str,
    backend_addr: SocketAddr,
    model: &str,
) -> InferenceServerRegistrationConfig {
    reverse_registration_config(
        vec![grpc_addr.to_string()],
        inference_server_id,
        format!("http://{backend_addr}"),
        PylonRuntimeState::new(InferenceServerStatus::Active, &[model.to_string()]),
    )
}

async fn start_dummy_backend_with_responses(model: &str) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new()
        .route("/v1/chat/completions", post(endpoint_contract_response))
        .route("/v1/responses", post(endpoint_contract_response))
        .route("/health", get(|| async { "ok" }))
        .with_state(model.to_string());
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    addr
}

async fn endpoint_contract_response(State(model): State<String>, req: Request) -> Response {
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|value| value.as_str().to_string())
        .unwrap_or_else(|| req.uri().path().to_string());
    if path_and_query.contains("fail=1") {
        let error = if path_and_query.starts_with("/v1/chat/completions") {
            "chat completions unavailable"
        } else {
            "responses unavailable"
        };
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(serde_json::json!({
                "error": error,
            })),
        )
            .into_response();
    }
    let body = axum::body::to_bytes(req.into_body(), 1024 * 1024)
        .await
        .expect("request body should be readable");
    let request_json: serde_json::Value =
        serde_json::from_slice(&body).expect("request body should be json");
    let is_chat_completion = path_and_query.starts_with("/v1/chat/completions");
    if is_chat_completion
        && request_json.get("stream").and_then(|value| value.as_bool()) != Some(true)
    {
        return axum::Json(serde_json::json!({
            "id": "chatcmpl-reverse-test", "object": "chat.completion", "model": model,
            "path_and_query": path_and_query,
            "choices": [{"index": 0, "message": {
                "role": "assistant", "content": "reverse contract echo"
            }, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 3, "total_tokens": 4},
        }))
        .into_response();
    }
    let stream_body = if is_chat_completion {
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            serde_json::json!({
                "id": "chatcmpl-reverse-test", "object": "chat.completion.chunk",
                "model": model.clone(), "path_and_query": path_and_query.clone(),
                "choices": [{"index": 0, "delta": {"role": "assistant"},
                    "finish_reason": null}],
            }),
            serde_json::json!({
                "id": "chatcmpl-reverse-test", "object": "chat.completion.chunk",
                "model": model, "path_and_query": path_and_query, "request": request_json,
                "choices": [{"index": 0, "delta": {"content": "reverse contract echo"},
                    "finish_reason": null}],
            })
        )
    } else {
        format!(
            "event: response.completed\ndata: {}\n\n",
            serde_json::json!({
                "type": "response.completed",
                "response": {"object": "response", "model": model,
                    "path_and_query": path_and_query, "request": request_json},
            })
        )
    };
    ([("content-type", "text/event-stream")], stream_body).into_response()
}

fn assert_json_string_fields(actual: &serde_json::Value, expected: &[(&str, &str)]) {
    for (pointer, value) in expected {
        assert_eq!(
            actual.pointer(pointer).and_then(serde_json::Value::as_str),
            Some(*value),
            "unexpected {pointer}"
        );
    }
}

#[tokio::test]
async fn reverse_tunnel_proxies_chat_endpoint_contract() {
    let stargate = ReverseStargate::start("test-sg-rt-chat-contract").await;
    let backend_addr = start_dummy_backend_with_responses("rt-chat-contract-model").await;
    let mut reg_client = stargate.register_backend(
        "rt-chat-contract-inst",
        backend_addr,
        "rt-chat-contract-model",
    );
    stargate.wait_for_routing("rt-chat-contract-model").await;
    let body = serde_json::json!({
        "model": "rt-chat-contract-model",
        "messages": [{"role": "user", "content": "reverse contract"}],
        "stream": true,
    });
    let resp = stargate
        .post_json(
            "/v1/chat/completions?trace=reverse-chat",
            "rt-chat-contract-model",
            "req-rt-chat-contract",
            &body,
        )
        .await;
    assert_eq!(resp.status(), 200);
    assert_backend_headers(
        &resp,
        "rt-chat-contract-inst",
        &format!("http://{backend_addr}"),
    );
    let response_text = resp.text().await.expect("response should be text");
    let events = parse_sse_events(&response_text).expect("response should be valid SSE");
    assert_sse_done(&events);
    let payloads = json_events(&events);
    let payload = payloads
        .iter()
        .find(|payload| {
            payload.pointer("/choices/0/delta/content")
                == Some(&serde_json::json!("reverse contract echo"))
        })
        .unwrap_or_else(|| {
            panic!("reverse chat SSE payload did not preserve the endpoint contract: {payloads:#?}")
        });
    assert_json_string_fields(
        payload,
        &[
            ("/object", "chat.completion.chunk"),
            ("/model", "rt-chat-contract-model"),
            ("/path_and_query", "/v1/chat/completions?trace=reverse-chat"),
            ("/request/messages/0/content", "reverse contract"),
        ],
    );
    reg_client.stop();
    stargate.shutdown().await;
}

#[tokio::test]
async fn reverse_tunnel_proxies_streaming_response() {
    let stargate = ReverseStargate::start("test-sg-rt-stream").await;
    let backend_addr = start_dummy_backend("rt-stream-model").await;
    let mut reg_client =
        stargate.register_backend("rt-stream-inst", backend_addr, "rt-stream-model");
    stargate.wait_for_routing("rt-stream-model").await;
    let resp = stargate
        .post_streaming_chat("rt-stream-model", "req-rt-stream")
        .await;
    assert_eq!(resp.status(), 200);
    let sse_text = resp.text().await.expect("failed to read streaming body");
    let events = parse_sse_events(&sse_text).expect("streaming body should be valid SSE");
    assert_sse_done(&events);
    assert_eq!(
        chat_completion_contents(&events),
        vec!["Hello", " world", "!"]
    );
    reg_client.stop();
    stargate.shutdown().await;
}

#[tokio::test]
async fn reverse_tunnel_proxies_responses_response() {
    let stargate = ReverseStargate::start("test-sg-rt-responses").await;
    let backend_addr = start_dummy_backend_with_responses("rt-responses-model").await;
    let mut reg_client =
        stargate.register_backend("rt-responses-inst", backend_addr, "rt-responses-model");
    stargate.wait_for_routing("rt-responses-model").await;
    let body = serde_json::json!({
        "model": "rt-responses-model",
        "input": "hi",
        "max_output_tokens": 2,
        "stream": true,
    });
    let resp = stargate
        .post_json(
            "/v1/responses?trace=reverse-responses",
            "rt-responses-model",
            "req-rt-responses",
            &body,
        )
        .await;
    assert_eq!(resp.status(), 200);
    assert_backend_headers(
        &resp,
        "rt-responses-inst",
        &format!("http://{backend_addr}"),
    );
    let response_text = resp.text().await.expect("response should be text");
    let events = parse_sse_events(&response_text).expect("response should be valid SSE");
    assert_eq!(
        events
            .iter()
            .filter_map(|event| event.event_name.as_deref())
            .collect::<Vec<_>>(),
        vec!["response.completed"]
    );
    let payloads = json_events(&events);
    let completed = payloads
        .iter()
        .find(|payload| payload["type"] == "response.completed")
        .expect("responses stream should include response.completed");
    assert_json_string_fields(
        completed,
        &[
            ("/response/object", "response"),
            ("/response/model", "rt-responses-model"),
            (
                "/response/path_and_query",
                "/v1/responses?trace=reverse-responses",
            ),
            ("/response/request/input", "hi"),
        ],
    );
    assert_eq!(completed["response"]["request"]["stream"], true);
    reg_client.stop();
    stargate.shutdown().await;
}

#[tokio::test]
async fn reverse_tunnel_forwards_endpoint_upstream_errors() {
    let stargate = ReverseStargate::start("test-sg-rt-endpoint-errors").await;
    let backend_addr = start_dummy_backend_with_responses("rt-error-model").await;
    let mut reg_client = stargate.register_backend("rt-error-inst", backend_addr, "rt-error-model");
    stargate.wait_for_routing("rt-error-model").await;
    let expected_url = format!("http://{backend_addr}");
    let cases = [
        (
            "/v1/chat/completions?fail=1",
            "chat completions unavailable",
            serde_json::json!({"model": "rt-error-model", "messages": [{"role": "user",
                "content": "hi"}], "stream": true}),
        ),
        (
            "/v1/responses?fail=1",
            "responses unavailable",
            serde_json::json!({"model": "rt-error-model", "input": "hi", "stream": true}),
        ),
    ];
    for (path, expected_error, body) in cases {
        let resp = stargate
            .post_json(
                path,
                "rt-error-model",
                &format!("req-rt-error-{path}"),
                &body,
            )
            .await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_backend_headers(&resp, "rt-error-inst", &expected_url);
        let response_json: serde_json::Value = resp.json().await.expect("response should be json");
        assert_eq!(response_json["error"], expected_error);
    }
    reg_client.stop();
    stargate.shutdown().await;
}

/// Reverse-tunnel chat completions must reject non-streaming requests with 400.
#[tokio::test]
async fn reverse_tunnel_rejects_non_streaming_chat_completions() {
    let stargate = ReverseStargate::start("test-sg-rt-nonstream").await;
    let backend_addr = start_dummy_backend("rt-ns-model").await;
    let mut reg_client = stargate.register_backend("rt-ns-inst", backend_addr, "rt-ns-model");
    stargate.wait_for_routing("rt-ns-model").await;
    let body = serde_json::json!({
        "model": "rt-ns-model",
        "messages": [{"role": "user", "content": "hi"}],
    });
    let resp = stargate
        .post_json(
            "/v1/chat/completions",
            "rt-ns-model",
            "req-rt-nonstream",
            &body,
        )
        .await;
    assert_eq!(
        resp.status(),
        400,
        "non-streaming chat completions should be rejected by reverse tunnel"
    );
    reg_client.stop();
    stargate.shutdown().await;
}

#[tokio::test]
async fn reverse_tunnel_disconnection_removes_from_routing() {
    let stargate = ReverseStargate::start("test-sg-rt-disconnect").await;
    let backend_addr = start_dummy_backend("rt-disc-model").await;
    let mut reg_client = stargate.register_backend("rt-disc-inst", backend_addr, "rt-disc-model");
    stargate.wait_for_routing("rt-disc-model").await;
    reg_client.stop();
    wait_for_unroutable(stargate.http_addr, "rt-disc-model", ROUTING_TIMEOUT).await;
    stargate.shutdown().await;
}

#[tokio::test]
async fn reverse_tunnel_reconnection_restores_routing() {
    let stargate = ReverseStargate::start("test-sg-rt-reconnect").await;
    let backend_addr = start_dummy_backend("rt-recon-model").await;
    let mut reg_client = stargate.register_backend("rt-recon-inst", backend_addr, "rt-recon-model");
    stargate.wait_for_routing("rt-recon-model").await;
    reg_client.stop();
    wait_for_unroutable(stargate.http_addr, "rt-recon-model", ROUTING_TIMEOUT).await;

    // The same backend identity must become routable again.
    let mut reg_client2 =
        stargate.register_backend("rt-recon-inst", backend_addr, "rt-recon-model");
    stargate.wait_for_routing("rt-recon-model").await;
    let resp = stargate
        .post_streaming_chat("rt-recon-model", "req-rt-recon-verify")
        .await;
    assert_eq!(resp.status(), 200);
    let text = resp.text().await.unwrap();
    assert_sse_done(&parse_sse_events(&text).expect("reconnected stream should be valid SSE"));
    reg_client2.stop();
    stargate.shutdown().await;
}

#[tokio::test]
async fn reverse_tunnel_unregistered_id_rejected() {
    let stargate = ReverseStargate::start("test-sg-rt-unreg").await;
    let deadline = tokio::time::Instant::now() + SHUTDOWN_TIMEOUT;
    let mut poll = tokio::time::interval(Duration::from_millis(50));

    let result = loop {
        let mut cfg = ReverseQuicTunnelConfig::new(
            format!("localhost:{}", stargate.reverse_addr.port()),
            "totally-unknown-inst".to_string(),
            "http://127.0.0.1:9999".to_string(),
        );
        cfg.quic_insecure = true;
        let r = start_reverse_quic_tunnel(cfg).await;
        match &r {
            Err(TunnelError::HandshakeRejected { .. }) | Ok(_) => break r,
            Err(_) if tokio::time::Instant::now() < deadline => {
                poll.tick().await;
            }
            Err(_) => break r,
        }
    };

    match result {
        Err(TunnelError::HandshakeRejected { reason }) => {
            assert!(
                reason.contains("unauthorized"),
                "NACK reason should reach the client with the server's rejection message, \
                 but got: {reason}"
            );
        }
        Err(other) => panic!("expected handshake rejection, got: {other}"),
        Ok(handle) => {
            handle.shutdown().await;
            panic!("expected reverse handshake rejection for unregistered id");
        }
    }
    stargate.shutdown().await;
}

#[tokio::test]
async fn reverse_tunnel_multiple_instances() {
    let mut tmp_file = tempfile::NamedTempFile::new().expect("failed to create temp file");
    write!(tmp_file, r#"{{"default": "round-robin", "models": {{}}}}"#)
        .expect("failed to write config");
    let config_path = tmp_file.path().to_str().unwrap().to_string();
    let stargate = ReverseStargate::start_with_lb("test-sg-rt-multi", Some(config_path)).await;
    let backend_addr_a = start_dummy_backend("rt-multi-model").await;
    let backend_addr_b = start_dummy_backend("rt-multi-model").await;
    let mut reg_a = stargate.register_backend("rt-multi-a", backend_addr_a, "rt-multi-model");
    let mut reg_b = stargate.register_backend("rt-multi-b", backend_addr_b, "rt-multi-model");

    let seen = wait_for_inference_server_ids(
        stargate.http_addr,
        "rt-multi-model",
        "req-rt-multi-wait",
        2,
        Duration::from_secs(20),
        Duration::from_millis(200),
    )
    .await;
    assert_eq!(
        seen.len(),
        2,
        "expected both reverse tunnel instances to register, saw: {seen:?}"
    );

    let mut ids = HashSet::new();
    for _ in 0..6 {
        let resp = stargate
            .post_streaming_chat("rt-multi-model", "req-rt-multi-run")
            .await;
        assert_eq!(resp.status(), 200);
        let id = resp
            .headers()
            .get("x-inference-server-id")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        ids.insert(id);
    }
    assert_eq!(
        ids.len(),
        2,
        "round-robin over 6 requests should hit both instances, saw: {ids:?}"
    );
    reg_a.stop();
    reg_b.stop();
    stargate.shutdown().await;
}

/// Regression: duplicate registration heartbeat ACKs once caused a QUIC reconnect
/// storm. Count connection events through 30 ACK opportunities and prove the
/// established tunnel remains connected and functional.
#[tokio::test]
async fn reverse_tunnel_does_not_reconnect_on_duplicate_acks() {
    let connect_count = Arc::new(AtomicU64::new(0));
    struct ConnectCounter(Arc<AtomicU64>);
    impl<S: tracing::Subscriber> tracing_subscriber::layer::Layer<S> for ConnectCounter {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if event.metadata().target().contains("pylon_lib") {
                struct MessageVisitor<'a>(&'a AtomicU64);
                impl tracing::field::Visit for MessageVisitor<'_> {
                    fn record_debug(
                        &mut self,
                        field: &tracing::field::Field,
                        value: &dyn std::fmt::Debug,
                    ) {
                        if field.name() == "message"
                            && format!("{value:?}").contains("reverse tunnel connected")
                        {
                            self.0.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
                event.record(&mut MessageVisitor(&self.0));
            }
        }
    }
    let _guard = {
        use tracing_subscriber::layer::SubscriberExt;
        use tracing_subscriber::util::SubscriberInitExt;
        tracing_subscriber::registry()
            .with(ConnectCounter(connect_count.clone()))
            .set_default()
    };
    let stargate = ReverseStargate::start("test-sg-rt-no-storm").await;
    let backend_addr = start_dummy_backend("rt-storm-model").await;
    let mut reg_client = stargate.register_backend("rt-storm-inst", backend_addr, "rt-storm-model");
    stargate.wait_for_routing("rt-storm-model").await;
    connect_count.store(0, Ordering::SeqCst);

    // Any reconnect during 30 heartbeat opportunities must fail immediately.
    let mut heartbeat_window = tokio::time::interval(Duration::from_millis(100));
    heartbeat_window.tick().await;
    for _ in 0..30 {
        heartbeat_window.tick().await;
        assert_eq!(
            connect_count.load(Ordering::SeqCst),
            0,
            "tunnel should not reconnect during steady-state duplicate ACK heartbeats"
        );
    }

    let resp = stargate
        .post_streaming_chat("rt-storm-model", "req-rt-storm-verify")
        .await;
    assert_eq!(resp.status(), 200);
    let reconnects = connect_count.load(Ordering::SeqCst);
    assert_eq!(
        reconnects, 0,
        "tunnel should not reconnect during steady-state heartbeats, \
         but reconnected {reconnects} times in 3 seconds"
    );

    reg_client.stop();
    stargate.shutdown().await;
}

/// Regression: dropping a tunnel handle without `shutdown()` must release the
/// server connection so the same inference-server identity can reconnect.
#[tokio::test]
async fn dropped_handle_does_not_block_reconnection() {
    let stargate = ReverseStargate::start("test-sg-rt-drop-leak").await;

    // Raw gRPC registration authorizes the reverse handshake.
    let endpoint = format!("http://{}", stargate.grpc_addr);
    let channel = Channel::from_shared(endpoint)
        .unwrap()
        .connect()
        .await
        .expect("grpc connect failed");
    let mut client = StargateControlPlaneClient::new(channel);
    let (tx, rx) = flume::bounded(8);
    tx.send_async(InferenceServerRegistration {
        inference_server_id: "drop-leak-inst".to_string(),
        cluster_id: String::new(),
        inference_server_url: "http://127.0.0.1:9999".to_string(),
        models: Default::default(),
        reverse_tunnel: true,
    })
    .await
    .unwrap();
    let _reg_stream = client
        .register_inference_server(rx.into_stream())
        .await
        .expect("registration rpc failed");

    let target = format!("localhost:{}", stargate.reverse_addr.port());
    let handle1 = connect_reverse_tunnel(
        &target,
        "drop-leak-inst",
        Duration::from_millis(50),
        "first reverse tunnel failed",
    )
    .await;
    // Simulate task abortion rather than graceful tunnel shutdown.
    drop(handle1);
    let handle2 = connect_reverse_tunnel(
        &target,
        "drop-leak-inst",
        Duration::from_millis(100),
        "second reverse tunnel should succeed after first handle was dropped",
    )
    .await;
    handle2.shutdown().await;
    // End the gRPC stream before tonic's graceful shutdown.
    drop(tx);
    stargate.shutdown().await;
}

/// Chat backend that, once `hold` is set, reports each request on `entered`
/// and answers only after `release`. Health probes answer at once.
struct HeldBackend {
    addr: SocketAddr,
    hold: Arc<AtomicBool>,
    entered: tokio::sync::mpsc::UnboundedReceiver<()>,
    release: Arc<tokio::sync::Notify>,
}

async fn start_held_backend(model: &str) -> HeldBackend {
    let hold = Arc::new(AtomicBool::new(false));
    let (entered_tx, entered) = tokio::sync::mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let model = model.to_string();
    let handler_hold = hold.clone();
    let handler_release = release.clone();
    let app = Router::new()
        .route(
            "/v1/chat/completions",
            post(
                move |axum::Json(req): axum::Json<crate::common::ChatRequest>| {
                    let held = handler_hold.load(Ordering::SeqCst);
                    let entered_tx = entered_tx.clone();
                    let release = handler_release.clone();
                    let model = model.clone();
                    async move {
                        if held {
                            let _ = entered_tx.send(());
                            release.notified().await;
                        }
                        crate::common::dummy_chat(
                            State(crate::common::DummyState { model }),
                            axum::Json(req),
                        )
                        .await
                    }
                },
            ),
        )
        .route("/health", get(|| async { "ok" }));
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    HeldBackend {
        addr,
        hold,
        entered,
        release,
    }
}

/// Regression: Pylon stopped accepting tunnel streams before it closed its
/// registration, so requests the router sent in that gap failed with 502.
#[tokio::test]
async fn reverse_backend_shutdown_under_load_fails_no_requests() {
    let mut tmp_file = tempfile::NamedTempFile::new().expect("failed to create temp file");
    write!(tmp_file, r#"{{"default": "round-robin", "models": {{}}}}"#)
        .expect("failed to write config");
    let config_path = tmp_file.path().to_str().unwrap().to_string();
    let stargate =
        Arc::new(ReverseStargate::start_with_lb("test-sg-rt-drain-load", Some(config_path)).await);
    let backend_addr_a = start_dummy_backend("rt-drain-load-model").await;
    let backend_addr_b = start_dummy_backend("rt-drain-load-model").await;
    let mut reg_a =
        stargate.register_backend("rt-drain-load-a", backend_addr_a, "rt-drain-load-model");
    let mut reg_b =
        stargate.register_backend("rt-drain-load-b", backend_addr_b, "rt-drain-load-model");
    let seen = wait_for_inference_server_ids(
        stargate.http_addr,
        "rt-drain-load-model",
        "req-rt-drain-load-wait",
        2,
        Duration::from_secs(20),
        Duration::from_millis(200),
    )
    .await;
    assert_eq!(
        seen.len(),
        2,
        "expected both instances to register, saw: {seen:?}"
    );

    let stop = Arc::new(AtomicBool::new(false));
    let workers: Vec<_> = (0..16)
        .map(|worker| {
            let stargate = stargate.clone();
            let stop = stop.clone();
            tokio::spawn(async move {
                let mut failures = Vec::new();
                let mut sent = 0;
                while !stop.load(Ordering::Relaxed) {
                    let request_id = format!("req-rt-drain-load-{worker}-{sent}");
                    sent += 1;
                    let resp = stargate
                        .post_streaming_chat("rt-drain-load-model", &request_id)
                        .await;
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    let completed = parse_sse_events(&body).is_ok_and(|events| {
                        events
                            .last()
                            .is_some_and(|event| event.data.trim() == "[DONE]")
                    });
                    if status != StatusCode::OK || !completed {
                        failures.push((request_id, status, body));
                    }
                }
                (sent, failures)
            })
        })
        .collect();

    tokio::time::sleep(Duration::from_millis(300)).await;
    reg_b.shutdown().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.store(true, Ordering::Relaxed);

    let mut sent = 0;
    let mut failures = Vec::new();
    for worker in workers {
        let (worker_sent, worker_failures) = worker.await.unwrap();
        sent += worker_sent;
        failures.extend(worker_failures);
    }
    assert!(
        failures.is_empty(),
        "{} of {sent} requests failed while one backend shut down: {:?}",
        failures.len(),
        &failures[..failures.len().min(5)]
    );
    reg_a.stop();
    Arc::into_inner(stargate).unwrap().shutdown().await;
}

/// Regression: Pylon aborted in-flight requests 5 s into shutdown. Shutdown now
/// waits for them until the configured drain timeout, counted from its start.
#[tokio::test]
async fn reverse_backend_shutdown_drains_in_flight_request_until_drain_timeout() {
    struct Case {
        name: &'static str,
        drain_timeout: Duration,
        release_after: Duration,
        waits_for_request: bool,
    }
    let cases = [
        // Longer than the 5 s task shutdown timeout that used to cut the request.
        Case {
            name: "default drain timeout",
            drain_timeout: pylon_lib::DEFAULT_SHUTDOWN_DRAIN_TIMEOUT,
            release_after: Duration::from_secs(6),
            waits_for_request: true,
        },
        Case {
            name: "drain timeout shorter than the request",
            drain_timeout: Duration::from_secs(1),
            release_after: Duration::from_secs(3),
            waits_for_request: false,
        },
    ];

    for case in cases {
        let name = case.name;
        let stargate = Arc::new(ReverseStargate::start("test-sg-rt-drain-inflight").await);
        let mut backend = start_held_backend("rt-drain-inflight-model").await;
        let mut reg = stargate.register_backend_with_drain_timeout(
            "rt-drain-inflight-inst",
            backend.addr,
            "rt-drain-inflight-model",
            case.drain_timeout,
        );
        stargate.wait_for_routing("rt-drain-inflight-model").await;
        backend.hold.store(true, Ordering::SeqCst);

        let request = tokio::spawn({
            let stargate = stargate.clone();
            async move {
                let resp = stargate
                    .post_streaming_chat("rt-drain-inflight-model", "req-rt-drain-inflight")
                    .await;
                (resp.status(), resp.text().await)
            }
        });
        tokio::time::timeout(Duration::from_secs(10), backend.entered.recv())
            .await
            .expect("backend should receive the request within 10s")
            .expect("backend should receive the request");
        let shutdown = tokio::spawn(async move {
            let started = tokio::time::Instant::now();
            let summary = reg.shutdown().await;
            (started.elapsed(), summary)
        });
        tokio::time::sleep(case.release_after).await;
        backend.release.notify_one();

        let (status, body) = request.await.unwrap();
        let (shutdown_took, summary) = shutdown.await.unwrap();
        let summary = summary.expect("a reverse tunnel shutdown returns a drain summary");
        assert_eq!(summary.in_flight_at_start, 1, "{name}: {summary:?}");
        assert_eq!(summary.accepted, 0, "{name}: {summary:?}");
        assert_eq!(summary.drain_timeout, case.drain_timeout, "{name}");
        if case.waits_for_request {
            assert!(
                shutdown_took >= case.release_after,
                "{name}: shutdown took {shutdown_took:?}"
            );
            assert_eq!(status, StatusCode::OK, "{name}");
            let body = body.expect("in-flight response body should complete");
            assert_sse_done(
                &parse_sse_events(&body).expect("in-flight response should be valid SSE"),
            );
            assert_eq!(summary.outcome(), "completed", "{name}: {summary:?}");
            assert_eq!(
                (summary.completed, summary.cut_off),
                (1, 0),
                "{name}: {summary:?}"
            );
        } else {
            // The process exit that follows shutdown cuts the request; this
            // harness keeps running, so only the shutdown time is checked.
            assert!(
                shutdown_took < case.drain_timeout + Duration::from_secs(1),
                "{name}: shutdown took {shutdown_took:?}"
            );
            assert_eq!(summary.outcome(), "timed_out", "{name}: {summary:?}");
            assert_eq!(
                (summary.completed, summary.cut_off),
                (0, 1),
                "{name}: {summary:?}"
            );
        }
        Arc::into_inner(stargate).unwrap().shutdown().await;
    }
}

/// Chat backend whose `/health` answers until `stall` is set. Then the next
/// probe fails, so Stargate probes inline on its next update, and every later
/// probe hangs and reports itself on `hung`.
struct StallingHealthBackend {
    addr: SocketAddr,
    answered: Arc<AtomicU64>,
    stall: Arc<AtomicBool>,
    hung: tokio::sync::mpsc::UnboundedReceiver<()>,
}

async fn start_stalling_health_backend(model: &str) -> StallingHealthBackend {
    let answered = Arc::new(AtomicU64::new(0));
    let stall = Arc::new(AtomicBool::new(false));
    let (hung_tx, hung) = tokio::sync::mpsc::unbounded_channel();
    let health = {
        let answered = answered.clone();
        let stall = stall.clone();
        let failed = Arc::new(AtomicBool::new(false));
        move || {
            let answered = answered.clone();
            let stalled = stall.load(Ordering::SeqCst);
            let failed = failed.clone();
            let hung_tx = hung_tx.clone();
            async move {
                if !stalled {
                    answered.fetch_add(1, Ordering::SeqCst);
                    return StatusCode::OK;
                }
                if !failed.swap(true, Ordering::SeqCst) {
                    return StatusCode::SERVICE_UNAVAILABLE;
                }
                let _ = hung_tx.send(());
                std::future::pending().await
            }
        }
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new()
        .route("/v1/chat/completions", post(crate::common::dummy_chat))
        .route("/health", get(health))
        .with_state(crate::common::DummyState {
            model: model.to_string(),
        });
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    StallingHealthBackend {
        addr,
        answered,
        stall,
        hung,
    }
}

/// Issue 3513: a Pylon drains while Stargate's inline `/health` probe of it
/// hangs. Stargate read the registration stream only after the probe, up to
/// 30 s later, so it kept routing to the Pylon and requests it sent after
/// Pylon's 2 s accept window failed.
#[tokio::test]
async fn reverse_backend_drain_during_hung_health_probe_fails_no_requests() {
    const MODEL: &str = "rt-hung-health-model";
    const INSTANCE_B: &str = "rt-hung-health-b";
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
    let mut tmp_file = tempfile::NamedTempFile::new().expect("failed to create temp file");
    write!(tmp_file, r#"{{"default": "round-robin", "models": {{}}}}"#)
        .expect("failed to write config");
    let config_path = tmp_file.path().to_str().unwrap().to_string();
    let stargate =
        Arc::new(ReverseStargate::start_with_lb("test-sg-rt-hung-health", Some(config_path)).await);
    let backend_addr_a = start_dummy_backend(MODEL).await;
    let mut backend_b = start_stalling_health_backend(MODEL).await;
    let mut reg_a = stargate.register_backend("rt-hung-health-a", backend_addr_a, MODEL);
    // Above the 2 s accept window, so only the drain is shortened.
    let mut reg_b = stargate.register_backend_with_drain_timeout(
        INSTANCE_B,
        backend_b.addr,
        MODEL,
        Duration::from_secs(3),
    );
    let seen = wait_for_inference_server_ids(
        stargate.http_addr,
        MODEL,
        "req-rt-hung-health-wait",
        2,
        Duration::from_secs(20),
        Duration::from_millis(200),
    )
    .await;
    assert_eq!(
        seen.len(),
        2,
        "expected both instances to register, saw: {seen:?}"
    );

    // B's tunnel is connected, so the background check, which runs every
    // second, soon has a ready RTT for B. From then on B's updates do not
    // probe inline, so that check is the one that sees the failure. Probe
    // counts cannot tell the two callers apart, so wait it out: at least
    // 3 s and two more answers.
    let answered = backend_b.answered.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(3)).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while backend_b.answered.load(Ordering::SeqCst) < answered + 2 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("Stargate should keep checking B's /health");
    backend_b.stall.store(true, Ordering::SeqCst);
    // B's next update probes inline, and the background check probes again.
    for _ in 0..2 {
        tokio::time::timeout(Duration::from_secs(10), backend_b.hung.recv())
            .await
            .expect("B's /health probes should hang")
            .expect("backend should be running");
    }

    let stop = Arc::new(AtomicBool::new(false));
    let served_by_b = Arc::new(AtomicU64::new(0));
    let workers: Vec<_> = (0..16)
        .map(|worker| {
            let stargate = stargate.clone();
            let stop = stop.clone();
            let served_by_b = served_by_b.clone();
            tokio::spawn(async move {
                let mut results = Vec::new();
                let mut sent = 0;
                while !stop.load(Ordering::Relaxed) {
                    let request_id = format!("req-rt-hung-health-{worker}-{sent}");
                    sent += 1;
                    let started = tokio::time::Instant::now();
                    let response = tokio::time::timeout(REQUEST_TIMEOUT, async {
                        let resp = stargate.post_streaming_chat(MODEL, &request_id).await;
                        let status = resp.status();
                        let instance = resp
                            .headers()
                            .get("x-inference-server-id")
                            .and_then(|value| value.to_str().ok())
                            .map(str::to_owned);
                        (status, instance, resp.text().await.unwrap_or_default())
                    })
                    .await;
                    if let Ok((status, instance, _)) = &response
                        && *status == StatusCode::OK
                        && instance.as_deref() == Some(INSTANCE_B)
                    {
                        served_by_b.fetch_add(1, Ordering::SeqCst);
                    }
                    results.push((request_id, started, response));
                }
                results
            })
        })
        .collect();

    // Drain B only once it has served a request while its probe hangs.
    tokio::time::timeout(Duration::from_secs(10), async {
        while served_by_b.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("B should stay routed while its probe hangs");
    let shutdown_started = tokio::time::Instant::now();
    let shutdown = tokio::spawn(async move { reg_b.shutdown().await });
    // Past Pylon's accept window, and far short of the 30 s probe timeout.
    tokio::time::sleep(Duration::from_secs(5)).await;
    stop.store(true, Ordering::Relaxed);

    let mut sent = 0;
    let mut failures = Vec::new();
    let mut served_by_b_late = Vec::new();
    for worker in workers {
        for (request_id, started, response) in worker.await.unwrap() {
            sent += 1;
            let Ok((status, instance, body)) = response else {
                failures.push(format!(
                    "{request_id}: no response within {REQUEST_TIMEOUT:?}"
                ));
                continue;
            };
            let completed = parse_sse_events(&body).is_ok_and(|events| {
                events
                    .last()
                    .is_some_and(|event| event.data.trim() == "[DONE]")
            });
            if status != StatusCode::OK || !completed {
                failures.push(format!("{request_id}: {status} {body}"));
            }
            if instance.as_deref() == Some(INSTANCE_B)
                && started >= shutdown_started + Duration::from_secs(1)
            {
                served_by_b_late.push(request_id);
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {sent} requests failed while B drained: {:?}",
        failures.len(),
        &failures[..failures.len().min(5)]
    );
    assert!(
        served_by_b_late.is_empty(),
        "B should leave routing within 1 s of closing its registration, but served {:?}",
        &served_by_b_late[..served_by_b_late.len().min(5)]
    );

    tokio::time::timeout(Duration::from_secs(10), shutdown)
        .await
        .expect("B should finish draining")
        .unwrap();
    reg_a.stop();
    Arc::into_inner(stargate).unwrap().shutdown().await;
}

/// Chat backend that streams an initial SSE chunk immediately when `hold` is set,
/// then pauses before emitting the remaining chunk and `[DONE]` until `release`.
struct HeldStreamingBackend {
    addr: SocketAddr,
    hold: Arc<AtomicBool>,
    release: Arc<tokio::sync::Notify>,
}

async fn start_held_streaming_backend(model: &str) -> HeldStreamingBackend {
    let hold = Arc::new(AtomicBool::new(false));
    let release = Arc::new(tokio::sync::Notify::new());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let model = model.to_string();
    let handler_hold = hold.clone();
    let handler_release = release.clone();
    let app = Router::new()
        .route(
            "/v1/chat/completions",
            post(
                move |axum::Json(_req): axum::Json<crate::common::ChatRequest>| {
                    let held = handler_hold.load(Ordering::SeqCst);
                    let release = handler_release.clone();
                    let model = model.clone();
                    async move {
                        let stream = async_stream::stream! {
                            yield Ok::<_, std::convert::Infallible>(
                                axum::response::sse::Event::default().data(
                                    serde_json::json!({
                                        "id": "chunk-1",
                                        "object": "chat.completion.chunk",
                                        "model": model,
                                        "choices": [{
                                            "index": 0,
                                            "delta": {"role": "assistant", "content": "Hello"},
                                            "finish_reason": null,
                                        }],
                                    })
                                    .to_string(),
                                ),
                            );
                            if held {
                                release.notified().await;
                            }
                            yield Ok(
                                axum::response::sse::Event::default().data(
                                    serde_json::json!({
                                        "id": "chunk-1",
                                        "object": "chat.completion.chunk",
                                        "model": model,
                                        "choices": [{
                                            "index": 0,
                                            "delta": {"content": " world!"},
                                            "finish_reason": "stop",
                                        }],
                                    })
                                    .to_string(),
                                ),
                            );
                            yield Ok(axum::response::sse::Event::default().data("[DONE]"));
                        };
                        axum::response::sse::Sse::new(stream).into_response()
                    }
                },
            ),
        )
        .route("/health", get(|| async { "ok" }));
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    HeldStreamingBackend {
        addr,
        hold,
        release,
    }
}

/// Regression (#4184): a draining Stargate router closed its reverse tunnel
/// endpoint immediately when `begin_shutdown` fired, cutting in-flight
/// streaming requests instead of keeping reverse tunnels open until the
/// HTTP proxy finishes draining or the drain timeout expires.
#[tokio::test]
async fn reverse_router_shutdown_drains_in_flight_stream_until_drain_timeout() {
    struct Case {
        name: &'static str,
        drain_timeout: Duration,
        release_after: Duration,
        completes_within_timeout: bool,
    }
    let cases = [
        // Longer than Pylon's 5 s task shutdown timeout when the router closes
        // its gRPC registration stream on shutdown.
        Case {
            name: "in-flight stream finishes within drain timeout",
            drain_timeout: Duration::from_secs(15),
            release_after: Duration::from_secs(6),
            completes_within_timeout: true,
        },
        Case {
            name: "drain timeout shorter than in-flight stream",
            drain_timeout: Duration::from_secs(1),
            release_after: Duration::from_secs(4),
            completes_within_timeout: false,
        },
    ];

    for case in cases {
        let name = case.name;
        let stargate = ReverseStargate::start("test-sg-rt-router-drain").await;
        let backend = start_held_streaming_backend("rt-router-drain-model").await;
        let mut reg = stargate.register_backend(
            "rt-router-drain-inst",
            backend.addr,
            "rt-router-drain-model",
        );
        stargate.wait_for_routing("rt-router-drain-model").await;
        backend.hold.store(true, Ordering::SeqCst);

        let mut resp = stargate
            .post_streaming_chat("rt-router-drain-model", "req-rt-router-drain")
            .await;
        assert_eq!(resp.status(), StatusCode::OK, "{name}");

        // Wait until the first SSE chunk has arrived so the response is
        // actively streaming over the reverse tunnel when shutdown starts.
        let first_chunk = tokio::time::timeout(Duration::from_secs(5), resp.chunk())
            .await
            .expect("first SSE chunk should arrive within 5s")
            .expect("first SSE chunk should succeed")
            .expect("first SSE chunk should be present");
        let mut body = String::from_utf8(first_chunk.to_vec()).expect("valid utf-8 chunk");
        assert!(
            body.contains("Hello"),
            "{name}: expected initial chunk content, got: {body:?}"
        );

        let stream_task = tokio::spawn(async move {
            let mut rest = Vec::new();
            while let Some(chunk) = resp.chunk().await? {
                rest.extend_from_slice(&chunk);
            }
            Ok::<String, reqwest::Error>(String::from_utf8(rest).expect("valid utf-8 body"))
        });

        let reverse_addr = stargate.reverse_addr;
        let handle = stargate.handle;
        let shutdown = tokio::spawn(async move {
            let started = tokio::time::Instant::now();
            handle.begin_shutdown();
            let completed = handle.wait_for_shutdown(case.drain_timeout).await;
            (started.elapsed(), completed, handle)
        });

        // Give shutdown a moment to enter draining mode, then verify new reverse
        // tunnel connections are refused while existing tunnels keep draining.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut new_tunnel_cfg = ReverseQuicTunnelConfig::new(
            format!("localhost:{}", reverse_addr.port()),
            "rt-router-drain-new".to_string(),
            format!("http://{}", backend.addr),
        );
        new_tunnel_cfg.quic_insecure = true;
        let connect_res = tokio::time::timeout(
            Duration::from_secs(2),
            start_reverse_quic_tunnel(new_tunnel_cfg),
        )
        .await
        .expect("draining router should refuse new reverse tunnel connections promptly");
        assert!(
            connect_res.is_err(),
            "{name}: draining router must refuse new reverse tunnel connections"
        );

        let release = backend.release.clone();
        let release_after = case.release_after;
        let releaser = tokio::spawn(async move {
            tokio::time::sleep(release_after).await;
            release.notify_one();
        });

        // Keep `_handle` alive until after checking stream closure so the
        // timeout case exercises `wait_for_shutdown` rather than `StargateHandle::drop`.
        let (shutdown_took, completed, _handle) = shutdown.await.unwrap();
        if case.completes_within_timeout {
            assert!(
                completed,
                "{name}: router shutdown should complete cleanly after stream finishes (took {shutdown_took:?})"
            );
            assert!(
                shutdown_took >= case.release_after,
                "{name}: router should wait for the in-flight stream before completing shutdown (took {shutdown_took:?})"
            );
            let rest = stream_task
                .await
                .unwrap()
                .expect("in-flight streaming response should complete without error");
            body.push_str(&rest);
            let events = parse_sse_events(&body).expect("response should be valid SSE");
            assert_sse_done(&events);
            assert_eq!(
                chat_completion_contents(&events),
                vec!["Hello", " world!"],
                "{name}: full streamed content should arrive"
            );
        } else {
            assert!(
                !completed,
                "{name}: router shutdown should time out when stream outlives drain timeout (took {shutdown_took:?})"
            );
            assert!(
                shutdown_took < case.drain_timeout + Duration::from_secs(1),
                "{name}: router shutdown should stop waiting at drain timeout (took {shutdown_took:?})"
            );
            // Once drain timeout expires, the router closes its reverse tunnels,
            // cutting the in-flight stream before the backend releases it.
            let stream_outcome = tokio::time::timeout(Duration::from_secs(2), stream_task)
                .await
                .expect("stream should terminate promptly after drain timeout expires")
                .unwrap();
            let completed_cleanly = match stream_outcome {
                Ok(rest) => {
                    body.push_str(&rest);
                    parse_sse_events(&body).is_ok_and(|events| {
                        events
                            .last()
                            .is_some_and(|event| event.data.trim() == "[DONE]")
                    })
                }
                Err(_) => false,
            };
            assert!(
                !completed_cleanly,
                "{name}: stream outliving drain timeout should be cut off when timeout expires"
            );
        }

        releaser.abort();
        reg.stop();
    }
}

/// Regression (#4184): keeping reverse tunnels open while draining in-flight
/// HTTP proxy requests must not delay router shutdown when connected reverse
/// tunnels are idle.
#[tokio::test]
async fn reverse_router_shutdown_with_idle_tunnel_completes_promptly() {
    let stargate = ReverseStargate::start("test-sg-rt-idle-shutdown").await;
    let backend_addr = start_dummy_backend("rt-idle-shutdown-model").await;
    let mut reg = stargate.register_backend(
        "rt-idle-shutdown-inst",
        backend_addr,
        "rt-idle-shutdown-model",
    );
    stargate.wait_for_routing("rt-idle-shutdown-model").await;

    let started = tokio::time::Instant::now();
    stargate.handle.begin_shutdown();
    assert!(
        stargate
            .handle
            .wait_for_shutdown(Duration::from_secs(5))
            .await,
        "router with an idle reverse tunnel should finish shutting down cleanly"
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "idle router shutdown should complete promptly, took {:?}",
        started.elapsed()
    );

    reg.stop();
}
