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

//! Proxy-level coverage for replaying a buffered POST on another backend after
//! its tunnel is lost before response headers.

use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::{HeaderName, Method, StatusCode};
use axum::response::Response;
use stargate_protocol::tunnel_contract::{
    HEADER_INPUT_TOKENS, HEADER_MODEL, HEADER_REQUEST_ID, HEADER_STARGATE_RETRY_REASON,
    HEADER_STARGATE_RETRYABLE,
};
use tokio::sync::Notify;

use super::reservation_tests::{
    INPUT_TOKENS, MODEL, MockGates, MockReply, MockTunnel, OK_REPLY, proxy_app, register_backend,
};
use super::{OpenAiProxyEndpoint, ProxyAppState, proxy_openai_request};
use crate::routing_state::RunningRegistration;

const RTT: Duration = Duration::from_millis(10);
const RETRY_BUDGET_HEADER: &str = "x-test-retry-budget-ms";
const RETRY_BUDGET_MS: u64 = 500;
const QUEUE_MISMATCH_REPLY: MockReply = MockReply::Respond {
    status: 429,
    headers: &[
        (HEADER_STARGATE_RETRYABLE, "true"),
        (HEADER_STARGATE_RETRY_REASON, "queue_estimate_mismatch"),
    ],
};

/// Recovery outcome counts in success, failure, cancelled order.
type Outcomes = [u64; 3];
const NOT_RECOVERED: Outcomes = [0, 0, 0];
const SUCCESS: Outcomes = [1, 0, 0];
const FAILURE: Outcomes = [0, 1, 0];
const CANCELLED: Outcomes = [0, 0, 1];

fn tunnel_loss_app(max_tunnel_loss_retries: u32) -> ProxyAppState {
    let mut app = proxy_app(Duration::ZERO, Duration::ZERO);
    app.retry.max_tunnel_loss_retries = max_tunnel_loss_retries;
    app
}

async fn connect(app: &ProxyAppState, running: &RunningRegistration) {
    app.quic_proxy
        .connect_direct_registration(&running.generation())
        .await
        .expect("direct tunnel should connect");
}

async fn send(app: &ProxyAppState, retry_budget_ms: Option<u64>) -> Response<Body> {
    let mut request = Request::builder()
        .method(Method::POST)
        .uri(OpenAiProxyEndpoint::CHAT_COMPLETIONS.path)
        .header(HEADER_REQUEST_ID, "req-tunnel-loss")
        .header(HEADER_MODEL, MODEL)
        .header(HEADER_INPUT_TOKENS, INPUT_TOKENS.to_string());
    if let Some(retry_budget_ms) = retry_budget_ms {
        request = request.header(RETRY_BUDGET_HEADER, retry_budget_ms.to_string());
    }
    let request = request
        .body(Body::from("{}"))
        .expect("request should build");
    proxy_openai_request(app.clone(), request, OpenAiProxyEndpoint::CHAT_COMPLETIONS).await
}

fn spawn_send(
    app: &ProxyAppState,
    retry_budget_ms: Option<u64>,
) -> tokio::task::JoinHandle<Response<Body>> {
    let app = app.clone();
    tokio::spawn(async move { send(&app, retry_budget_ms).await })
}

async fn read_body(response: Response<Body>) -> Result<Bytes, axum::Error> {
    axum::body::to_bytes(response.into_body(), 1024).await
}

fn recovery_outcomes(app: &ProxyAppState) -> Outcomes {
    ["success", "failure", "cancelled"]
        .map(|outcome| app.metrics.proxy_tunnel_loss_recovery_total(outcome).get())
}

fn tunnel_loss_retries(app: &ProxyAppState) -> u64 {
    app.metrics
        .proxy_retries_total(None, MODEL, "tunnel_lost")
        .get()
}

fn retry_exhaustions(app: &ProxyAppState, reason: &str) -> u64 {
    app.metrics
        .proxy_retry_exhausted_total(None, MODEL, reason)
        .get()
}

async fn wait_until(mut condition: impl FnMut() -> bool, what: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !condition() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Registers a connected first backend that loses its tunnel and a second
/// backend whose handshake waits for the returned gate.
async fn register_loss_then_held_backend(
    app: &ProxyAppState,
) -> (MockTunnel, MockTunnel, Arc<Notify>) {
    let accept = Arc::new(Notify::new());
    let first = MockTunnel::start(MockReply::LoseTunnel);
    let second = MockTunnel::start_gated(
        OK_REPLY,
        MockGates {
            accept: Some(Arc::clone(&accept)),
            ..MockGates::default()
        },
    );
    let running = register_backend(app, "inst-a", &first, RTT).await;
    register_backend(app, "inst-b", &second, RTT).await;
    connect(app, &running).await;
    (first, second, accept)
}

#[tokio::test]
async fn replays_on_another_backend_only_after_the_attempt_tunnel_is_lost() {
    // (label, first backend reply, max tunnel-loss retries, status, second backend requests, outcomes)
    #[rustfmt::skip]
    let cases = [
        ("tunnel lost", MockReply::LoseTunnel, 1, StatusCode::OK, 1, SUCCESS),
        ("disabled", MockReply::LoseTunnel, 0, StatusCode::BAD_GATEWAY, 0, NOT_RECOVERED),
        ("isolated stream reset", MockReply::ResetStream, 1, StatusCode::BAD_GATEWAY, 0, NOT_RECOVERED),
    ];
    for (label, reply, max_tunnel_loss_retries, status, second_requests, outcomes) in cases {
        let mut app = tunnel_loss_app(max_tunnel_loss_retries);
        // The second backend's reconnect needs the only connect retry.
        app.retry.max_connect_retries = 1;
        let first = MockTunnel::start(reply);
        let second = MockTunnel::start(OK_REPLY);
        let running = register_backend(&app, "inst-a", &first, RTT).await;
        register_backend(&app, "inst-b", &second, RTT).await;
        connect(&app, &running).await;

        let response = send(&app, None).await;

        assert_eq!(response.status(), status, "{label}");
        if let Err(error) = read_body(response).await {
            panic!("{label}: body should complete: {error}");
        }
        assert_eq!(first.request_count(), 1, "{label}");
        assert_eq!(second.request_count(), second_requests, "{label}");
        assert_eq!(recovery_outcomes(&app), outcomes, "{label}");
    }
}

#[tokio::test]
async fn tunnel_loss_replays_stay_within_both_retry_limits() {
    // (label, max tunnel-loss retries, max request retries, backend requests, tunnel-loss retries)
    #[rustfmt::skip]
    let cases = [
        ("one replay", 1, 2, 2, 1),
        ("two replays", 2, 2, 3, 2),
        ("request limit", 2, 1, 2, 1),
    ];
    for (label, max_tunnel_loss_retries, max_request_retries, requests, retries) in cases {
        let mut app = tunnel_loss_app(max_tunnel_loss_retries);
        app.retry.max_request_retries = max_request_retries;
        app.retry.max_connect_retries = 0;
        let tunnels = [MockReply::LoseTunnel; 3].map(MockTunnel::start);
        for (id, tunnel) in ["inst-a", "inst-b", "inst-c"].into_iter().zip(&tunnels) {
            let running = register_backend(&app, id, tunnel, RTT).await;
            connect(&app, &running).await;
        }

        let response = send(&app, None).await;

        assert_eq!(response.status(), StatusCode::BAD_GATEWAY, "{label}");
        let backend_requests: usize = tunnels.iter().map(MockTunnel::request_count).sum();
        assert_eq!(backend_requests, requests, "{label}");
        assert_eq!(tunnel_loss_retries(&app), retries, "{label}");
        assert_eq!(retry_exhaustions(&app, "tunnel_lost"), 1, "{label}");
        assert_eq!(recovery_outcomes(&app), FAILURE, "{label}");
    }
}

#[tokio::test]
async fn pylon_retry_signals_and_tunnel_loss_share_the_request_retry_limit() {
    // The first backend asks for a retry, then the second loses its tunnel.
    // (label, max request retries, status, tunnel-loss retries, tunnel-loss exhaustions, outcomes)
    #[rustfmt::skip]
    let cases = [
        ("within limit", 2, StatusCode::SERVICE_UNAVAILABLE, 1, 0, FAILURE),
        ("limit used by signal", 1, StatusCode::BAD_GATEWAY, 0, 1, NOT_RECOVERED),
    ];
    for (label, max_request_retries, status, retries, exhaustions, outcomes) in cases {
        let mut app = tunnel_loss_app(1);
        app.retry.max_request_retries = max_request_retries;
        let signal = MockTunnel::start(QUEUE_MISMATCH_REPLY);
        let lost = MockTunnel::start(MockReply::LoseTunnel);
        register_backend(&app, "inst-a", &signal, RTT).await;
        register_backend(&app, "inst-b", &lost, RTT).await;

        let response = send(&app, None).await;

        assert_eq!(response.status(), status, "{label}");
        assert_eq!(signal.request_count(), 1, "{label}");
        assert_eq!(lost.request_count(), 1, "{label}");
        assert_eq!(tunnel_loss_retries(&app), retries, "{label}");
        assert_eq!(
            retry_exhaustions(&app, "tunnel_lost"),
            exhaustions,
            "{label}"
        );
        assert_eq!(recovery_outcomes(&app), outcomes, "{label}");
    }
}

#[tokio::test]
async fn replay_follows_loss_of_the_attempt_connection_despite_a_replacement() {
    let app = tunnel_loss_app(1);
    let loss = Arc::new(Notify::new());
    let first = MockTunnel::start_gated(
        MockReply::LoseTunnel,
        MockGates {
            loss: Some(Arc::clone(&loss)),
            ..MockGates::default()
        },
    );
    let second = MockTunnel::start(OK_REPLY);
    let running = register_backend(&app, "inst-a", &first, RTT).await;
    register_backend(&app, "inst-b", &second, RTT).await;
    connect(&app, &running).await;

    let request = spawn_send(&app, None);
    wait_until(|| first.request_count() == 1, "the first attempt").await;
    connect(&app, &running).await;
    loss.notify_one();
    let response = request.await.expect("request task should finish");

    assert_eq!(response.status(), StatusCode::OK);
    read_body(response).await.expect("body should complete");
    assert!(app.quic_proxy.has_healthy_connection(&running.generation()));
    assert_eq!(first.request_count(), 1);
    assert_eq!(second.request_count(), 1);
    assert_eq!(recovery_outcomes(&app), SUCCESS);
}

#[tokio::test]
async fn replay_is_not_sent_after_the_retry_deadline_passes() {
    let mut app = tunnel_loss_app(1);
    app.retry.request_retry_budget_ms_header = Some(HeaderName::from_static(RETRY_BUDGET_HEADER));
    let (_first, second, accept) = register_loss_then_held_backend(&app).await;

    let request = spawn_send(&app, Some(RETRY_BUDGET_MS));
    wait_until(|| tunnel_loss_retries(&app) == 1, "the replay decision").await;
    tokio::time::sleep(Duration::from_millis(RETRY_BUDGET_MS)).await;
    accept.notify_one();
    let response = request.await.expect("request task should finish");

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(second.request_count(), 0);
    assert_eq!(retry_exhaustions(&app, "retry_budget_exhausted"), 1);
    assert_eq!(recovery_outcomes(&app), FAILURE);
}

#[tokio::test]
async fn cancelled_recovery_is_counted_and_not_replayed() {
    let app = tunnel_loss_app(1);
    let (_first, second, _accept) = register_loss_then_held_backend(&app).await;

    let request = spawn_send(&app, None);
    wait_until(|| tunnel_loss_retries(&app) == 1, "the replay decision").await;
    request.abort();

    assert!(
        request
            .await
            .expect_err("aborted request should not finish")
            .is_cancelled()
    );
    assert_eq!(second.request_count(), 0);
    assert_eq!(recovery_outcomes(&app), CANCELLED);
}

#[tokio::test]
async fn recovery_outcome_is_counted_once_when_the_response_ends() {
    // (label, register a second backend, read the body, status, outcomes)
    #[rustfmt::skip]
    let cases = [
        ("body dropped unread", true, false, StatusCode::OK, CANCELLED),
        ("no alternate backend", false, true, StatusCode::SERVICE_UNAVAILABLE, FAILURE),
    ];
    for (label, has_second, should_read_body, status, outcomes) in cases {
        let app = tunnel_loss_app(1);
        let first = MockTunnel::start(MockReply::LoseTunnel);
        let second = MockTunnel::start(OK_REPLY);
        register_backend(&app, "inst-a", &first, RTT).await;
        if has_second {
            register_backend(&app, "inst-b", &second, RTT).await;
        }

        let response = send(&app, None).await;

        assert_eq!(response.status(), status, "{label}");
        if !should_read_body {
            drop(response);
        } else if let Err(error) = read_body(response).await {
            panic!("{label}: body should complete: {error}");
        }
        assert_eq!(first.request_count(), 1, "{label}");
        assert_eq!(recovery_outcomes(&app), outcomes, "{label}");
    }
}

#[tokio::test]
async fn recovery_counts_failure_when_the_replayed_body_fails() {
    let app = tunnel_loss_app(1);
    let loss = Arc::new(Notify::new());
    let first = MockTunnel::start(MockReply::LoseTunnel);
    let second = MockTunnel::start_gated(
        MockReply::LoseTunnelAfterHeaders,
        MockGates {
            loss: Some(Arc::clone(&loss)),
            ..MockGates::default()
        },
    );
    register_backend(&app, "inst-a", &first, RTT).await;
    register_backend(&app, "inst-b", &second, RTT).await;

    let response = send(&app, None).await;
    assert_eq!(response.status(), StatusCode::OK);
    loss.notify_one();

    read_body(response)
        .await
        .expect_err("the replayed body should fail");
    assert_eq!(second.request_count(), 1);
    assert_eq!(
        tunnel_loss_retries(&app),
        1,
        "a loss after headers is not replayed"
    );
    assert_eq!(recovery_outcomes(&app), FAILURE);
}
