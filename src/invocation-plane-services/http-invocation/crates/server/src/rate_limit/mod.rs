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

use crate::metrics::record_grpc_client_response;
use crate::nvcf_api::auth_client_service::{AuthLayer, AuthSvc};
use crate::nvcf_api::oauth2_client::TokenProducer;
use crate::rate_limit::rate_limit_api::rate_limit_service_client::RateLimitServiceClient;
use crate::rate_limit::rate_limit_api::{RateLimitRequest, RateLimitResult};
use crate::secrets::secret_provider::SecretFileWatcher;
use crate::settings::GrpcClientConfig;
use oauth2::Scope;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;
use tonic::{Code, Status};
use tonic_tracing_opentelemetry::middleware::client::{OtelGrpcLayer, OtelGrpcService};
use tracing::Instrument;
use tracing::Level;
use uuid::Uuid;

pub mod rate_limit_api {
    #![allow(clippy::all)]
    tonic::include_proto!("nvcfratelimiter");
}

pub struct RateLimitService {
    client: RateLimitServiceClient<OtelGrpcService<AuthSvc>>,
    rate_limit_cache: moka::sync::Cache<RateLimitCacheKey, (), ahash::RandomState>,
    rate_limit_address: String, // for metrics
    enabled: bool,
}

#[derive(thiserror::Error, Debug)]
enum Error {
    /// Error from the underlying tonic grpc client
    #[error("GRPC error: {0}")]
    Grpc(#[from] Status),
    /// Call was explicitly disallowed
    #[error("limited")]
    Limited,
}

#[derive(Eq, PartialEq, Debug)]
pub enum LimitResult {
    Allowed,
    Limited,
}

const INITIAL_RETRY_DELAY: Duration = Duration::from_millis(250);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(5);
const CONNECTION_RETRY_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Eq, PartialEq, Hash, Debug)]
struct RateLimitCacheKey {
    client_auth_subject: String,
    nca_id: String,
    owner_nca_id: String,
    function_id: Uuid,
    function_version_id: Uuid,
}

async fn connect_with_retry(
    grpc_config: &GrpcClientConfig,
    address: &str,
    retry_timeout: Duration,
) -> anyhow::Result<tonic::transport::Channel> {
    let deadline = tokio::time::Instant::now() + retry_timeout;
    let mut delay = INITIAL_RETRY_DELAY;

    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());

        if remaining.is_zero() {
            return Err(anyhow::anyhow!(
                "rate limiter connection retry deadline exceeded"
            ));
        }

        let attempt =
            tokio::time::timeout(remaining, grpc_config.build_grpc_channel(address)).await;

        match attempt {
            Err(_) => {
                return Err(anyhow::anyhow!(
                    "rate limiter connection retry deadline exceeded"
                ));
            }
            Ok(Ok(channel)) => return Ok(channel),
            Ok(Err(error)) => {
                let retryable = error.chain().any(|cause| {
                    cause
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|io_error| {
                            matches!(
                                io_error.kind(),
                                std::io::ErrorKind::ConnectionRefused
                                    | std::io::ErrorKind::TimedOut
                            )
                        })
                });

                if !retryable {
                    return Err(error);
                }

                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());

                if remaining.is_zero() {
                    return Err(error.context("rate limiter connection retry deadline exceeded"));
                }

                tracing::warn!(
                    %error,
                    ?delay,
                    "rate limiter unavailable; retrying connection"
                );

                tokio::time::sleep(delay.min(remaining)).await;
                delay = (delay * 2).min(MAX_RETRY_DELAY);
            }
        }
    }
}

impl RateLimitService {
    pub async fn new(
        rate_limit_enabled: bool,
        rate_limit_address: &str,
        oauth2_token_endpoint: &str,
        secrets_provider: Option<Arc<SecretFileWatcher>>,
        grpc_config: &GrpcClientConfig,
    ) -> anyhow::Result<Self> {
        let token_provider = TokenProducer::new(
            oauth2_token_endpoint,
            Scope::new("ratelimit:check_invocation".into()),
            secrets_provider,
            Some(|fixed| fixed.rate_limit_token),
            grpc_config,
        )?;
        tracing::info!("connecting to nvcf rate limiter {}", rate_limit_address);

        let channel = if rate_limit_enabled {
            connect_with_retry(grpc_config, rate_limit_address, CONNECTION_RETRY_TIMEOUT).await?
        } else {
            grpc_config.build_grpc_channel_lazy(rate_limit_address)?
        };

        let channel = tower::ServiceBuilder::new()
            .layer(OtelGrpcLayer)
            .layer(AuthLayer::new(token_provider))
            .service(channel);
        let client = RateLimitServiceClient::new(channel);
        tracing::info!("connected to nvcf rate limiter {}", rate_limit_address);

        Ok(Self {
            enabled: rate_limit_enabled,
            client,
            rate_limit_cache: moka::sync::CacheBuilder::default()
                .name("rate_limit_cache")
                .time_to_live(Duration::from_secs(60))
                .build_with_hasher(ahash::RandomState::default()),
            rate_limit_address: rate_limit_address.to_string(),
        })
    }

    /// Checks rate limit with a mixed synchronous/asynchronous approach:
    /// 1. **Immediate In-Memory Check**: Instantly returns if previously not surpassing the rate limit.
    /// 2. **Background Check for Non-Limited Requests**: Fires off a background task to verify with the rate limiter service if not currently limited in memory.
    ///    - If the background check later determines the rate is limited, in-memory state is updated to block future requests until reset.
    /// 3. **Synchronous Check for Already Limited Requests**: If currently rate-limited in memory, performs synchronous check with the rate limiter service to confirm the status.
    /// 4. **Synchronous Check for function with sync_check set to true**. If function config has sync_check set to true, always performs synchronous check with the rate limiter service to confirm the status.
    pub async fn check_rate_limit(
        &self,
        client_auth_subject: String,
        nca_id: String,
        owner_nca_id: String,
        function_id: Uuid,
        function_version_id: Uuid,
        sync_check: bool,
    ) -> LimitResult {
        if !self.enabled {
            return LimitResult::Allowed;
        }
        // Is the call known to have been rate limited? Or is sync_check set to true?
        if sync_check
            || self.rate_limit_cache.contains_key(&RateLimitCacheKey {
                client_auth_subject: client_auth_subject.clone(),
                nca_id: nca_id.clone(),
                owner_nca_id: owner_nca_id.clone(),
                function_id,
                function_version_id,
            })
        {
            // Perform synchronous recheck with rate limiter.
            let result = Self::check_rate_external(
                self.client.clone(),
                self.rate_limit_address.clone(),
                client_auth_subject.clone(),
                nca_id.clone(),
                owner_nca_id.clone(),
                function_id,
                function_version_id,
            )
            .await;
            // Keep refreshing the in-memory state if limited, but let a ttl clear the future synchronous checks.
            if let Err(Error::Limited) = result {
                self.rate_limit_cache.insert(
                    RateLimitCacheKey {
                        client_auth_subject,
                        nca_id,
                        owner_nca_id,
                        function_id,
                        function_version_id,
                    },
                    (),
                );
                return LimitResult::Limited;
            }
            return LimitResult::Allowed;
        }

        // Not currently rate-limited in memory; initiate background check
        tokio::spawn(timeout(Duration::from_secs(10), {
            let client = self.client.clone();
            let rate_limit_cache = self.rate_limit_cache.clone();
            let rate_limit_address = self.rate_limit_address.clone();
            async move {
                // Background task to check with the rate limiter service
                if let Err(Error::Limited) = Self::check_rate_external(
                    client,
                    rate_limit_address,
                    client_auth_subject.clone(),
                    nca_id.clone(),
                    owner_nca_id.clone(),
                    function_id,
                    function_version_id,
                )
                .await
                {
                    // Upon rate limit, update in-memory flag to prevent future requests
                    rate_limit_cache.insert(
                        RateLimitCacheKey {
                            client_auth_subject,
                            nca_id,
                            owner_nca_id,
                            function_id,
                            function_version_id,
                        },
                        (),
                    );
                }
            }
            .in_current_span()
        }));

        // Immediately return without awaiting the background task's result
        LimitResult::Allowed
    }

    #[tracing::instrument(level = Level::TRACE, skip(client, rate_limit_address), err)]
    async fn check_rate_external(
        mut client: RateLimitServiceClient<OtelGrpcService<AuthSvc>>,
        rate_limit_address: String,
        client_auth_subject: String,
        nca_id: String,
        owner_nca_id: String,
        function_id: Uuid,
        function_version_id: Uuid,
    ) -> Result<(), Error> {
        let response = client
            .rate_limit(RateLimitRequest {
                nca_id,
                function_id: function_id.to_string(),
                function_version_id: function_version_id.to_string(),
                client_auth_subject,
                owner_nca_id,
            })
            .await;
        match &response {
            Ok(_) => {
                record_grpc_client_response(rate_limit_address, Code::Ok);
            }
            Err(status) => {
                record_grpc_client_response(rate_limit_address, status.code());
            }
        };
        let response = response?.into_inner();
        match response.result() {
            RateLimitResult::Allow => Ok(()),
            RateLimitResult::Disallow => Err(Error::Limited),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct MockRateLimitServer;
    #[tonic::async_trait]

    impl rate_limit_api::rate_limit_service_server::RateLimitService for MockRateLimitServer {
        async fn rate_limit(
            &self,
            _request: tonic::Request<RateLimitRequest>,
        ) -> Result<tonic::Response<rate_limit_api::RateLimitResponse>, tonic::Status> {
            Ok(tonic::Response::new(rate_limit_api::RateLimitResponse {
                result: RateLimitResult::Allow as i32,
            }))
        }
    }

    #[tokio::test]
    async fn test_rate_limit_service_new_disabled() {
        let grpc_config = GrpcClientConfig::default();

        // Test creating RateLimitService with rate limiting disabled
        let result = RateLimitService::new(
            false, // rate_limit_enabled = false
            "http://localhost:9090",
            "https://example.com/token",
            None,
            &grpc_config,
        )
        .await;

        assert!(
            result.is_ok(),
            "Should successfully create disabled rate limit service"
        );

        let service = result.unwrap();
        assert!(!service.enabled, "Service should be disabled");
    }
    #[tokio::test]
    async fn test_connect_with_retry_does_not_retry_invalid_address() {
        let grpc_config = GrpcClientConfig::default();
        let started = tokio::time::Instant::now();

        let result =
            connect_with_retry(&grpc_config, "not-a-valid-uri", Duration::from_secs(5)).await;

        let elapsed = started.elapsed();

        assert!(result.is_err(), "Expected invalid address to fail");
        assert!(
            elapsed < Duration::from_secs(1),
            "Invalid address should fail immediately, took {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn test_connect_with_retry_fails_after_deadline() {
        let grpc_config = GrpcClientConfig::default();

        // Reserve a local port, then release it so nothing is listening.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);

        let started = tokio::time::Instant::now();

        let result = connect_with_retry(
            &grpc_config,
            &format!("http://{address}"),
            Duration::from_secs(1),
        )
        .await;

        let elapsed = started.elapsed();

        let error = result.expect_err("Expected connection to fail");

        assert!(
            format!("{error:#}").contains("deadline exceeded"),
            "Unexpected error: {error:#}"
        );

        assert!(
            elapsed < Duration::from_secs(3),
            "Retry took too long: {elapsed:?}"
        );
    }
    #[tokio::test]
    async fn test_connect_with_retry_succeeds_when_server_starts() {
        // Reserve an address, then release it so no server is listening.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);

        // Start the actual gRPC server after 400 ms.
        let server_address = address;
        let server = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(400)).await;

            let listener = tokio::net::TcpListener::bind(server_address).await.unwrap();

            let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);

            tonic::transport::Server::builder()
                .add_service(
                    rate_limit_api::rate_limit_service_server::RateLimitServiceServer::new(
                        MockRateLimitServer,
                    ),
                )
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });

        let grpc_config = GrpcClientConfig::default();

        let result = connect_with_retry(
            &grpc_config,
            &format!("http://{address}"),
            Duration::from_secs(5),
        )
        .await;

        server.abort();

        assert!(
            result.is_ok(),
            "Expected connection to succeed after server starts: {:?}",
            result.err()
        );
    }

    #[tokio::test]
    async fn test_check_rate_limit_disabled_service() {
        let grpc_config = GrpcClientConfig::default();

        let service = RateLimitService::new(
            false, // disabled
            "http://localhost:9090",
            "https://example.com/token",
            None,
            &grpc_config,
        )
        .await
        .unwrap();

        // Test that disabled service always returns Allowed
        let result = service
            .check_rate_limit(
                "test-client".to_string(),
                "test-nca".to_string(),
                "test-owner-nca".to_string(),
                uuid::Uuid::new_v4(),
                uuid::Uuid::new_v4(),
                false,
            )
            .await;

        assert_eq!(result, LimitResult::Allowed);
    }
}
