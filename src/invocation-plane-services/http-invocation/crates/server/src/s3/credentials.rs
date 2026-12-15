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

//! Credentials provider selection for S3 signing.
//!
//! The aws-config default chain tries environment, profile, web identity,
//! container, and instance metadata credentials in that order. When
//! `AWS_WEB_IDENTITY_TOKEN_FILE` is set but `AWS_ROLE_ARN` is unusable, the web
//! identity step reports "not loaded" and the chain falls through to metadata,
//! so a misconfigured pod would sign with the node role. In that state this
//! module keeps the environment and profile steps and replaces the web
//! identity step with a hard error, so metadata is never consulted.

use anyhow::Context;
use aws_config::environment::credentials::EnvironmentVariableCredentialsProvider;
use aws_config::meta::credentials::CredentialsProviderChain;
use aws_config::profile::ProfileFileCredentialsProvider;
use aws_config::provider_config::ProviderConfig;
use aws_config::SdkConfig;
use aws_credential_types::provider::error::CredentialsError;
use aws_credential_types::provider::{future, ProvideCredentials, SharedCredentialsProvider};
use std::env::VarError;
use std::fmt;
use std::time::Duration;

const ENV_WEB_IDENTITY_TOKEN_FILE: &str = "AWS_WEB_IDENTITY_TOKEN_FILE";
const ENV_ROLE_ARN: &str = "AWS_ROLE_ARN";
const OPERATION: &str = "s3.credentials";
/// Upper bound on the startup credential check. A profile `credential_process`
/// helper that never exits would otherwise block startup. The SDK does not stop
/// the helper when the wait is abandoned, so it may keep running; the provider
/// is still returned and resolves again on first use.
const STARTUP_RESOLVE_TIMEOUT: Duration = Duration::from_secs(30);

/// Web identity settings that the default chain would skip before falling
/// back to container or instance metadata credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WebIdentityEnvProblem {
    TokenFileNotUnicode,
    RoleArnMissing,
    RoleArnEmpty,
    RoleArnNotUnicode,
}

impl WebIdentityEnvProblem {
    /// Reads the web identity variables with `std::env::var` semantics, which
    /// is how aws-config reads the process environment.
    fn detect(lookup: impl Fn(&str) -> Result<String, VarError>) -> Option<Self> {
        match lookup(ENV_WEB_IDENTITY_TOKEN_FILE) {
            Ok(_) => {}
            Err(VarError::NotPresent) => return None,
            Err(VarError::NotUnicode(_)) => return Some(Self::TokenFileNotUnicode),
        }
        match lookup(ENV_ROLE_ARN) {
            Ok(role_arn) if role_arn.trim().is_empty() => Some(Self::RoleArnEmpty),
            Ok(_) => None,
            Err(VarError::NotPresent) => Some(Self::RoleArnMissing),
            Err(VarError::NotUnicode(_)) => Some(Self::RoleArnNotUnicode),
        }
    }
}

impl fmt::Display for WebIdentityEnvProblem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let problem = match self {
            Self::TokenFileNotUnicode => {
                format!("{ENV_WEB_IDENTITY_TOKEN_FILE} is set but is not valid UTF-8")
            }
            Self::RoleArnMissing => {
                format!("{ENV_WEB_IDENTITY_TOKEN_FILE} is set but {ENV_ROLE_ARN} is not")
            }
            Self::RoleArnEmpty => {
                format!("{ENV_WEB_IDENTITY_TOKEN_FILE} is set but {ENV_ROLE_ARN} is empty")
            }
            Self::RoleArnNotUnicode => format!(
                "{ENV_WEB_IDENTITY_TOKEN_FILE} is set but {ENV_ROLE_ARN} is not valid UTF-8"
            ),
        };
        write!(
            f,
            "invalid AWS web identity configuration: {problem}; set \
             {ENV_WEB_IDENTITY_TOKEN_FILE} and {ENV_ROLE_ARN} to valid values or unset \
             {ENV_WEB_IDENTITY_TOKEN_FILE}"
        )
    }
}

/// Stands in for the web identity step and stops the chain before the
/// container and instance metadata providers.
#[derive(Debug)]
struct RejectWebIdentity(WebIdentityEnvProblem);

impl ProvideCredentials for RejectWebIdentity {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        tracing::error!(
            operation = OPERATION,
            problem = %self.0,
            "rejecting AWS credentials resolution instead of falling back to container or \
             instance metadata credentials"
        );
        future::ProvideCredentials::ready(Err(CredentialsError::invalid_configuration(
            self.0.to_string(),
        )))
    }
}

/// Returns the credentials provider for S3 signing.
///
/// With a usable or absent web identity configuration this is the default
/// chain from `base`, unchanged.
pub(super) async fn credentials_provider(
    base: &SdkConfig,
) -> anyhow::Result<SharedCredentialsProvider> {
    let default_chain = base
        .credentials_provider()
        .context("Failed to load credentials")?;
    let problem = WebIdentityEnvProblem::detect(|name| std::env::var(name));
    let profile = ProfileFileCredentialsProvider::builder()
        .configure(&provider_config(base))
        .build();
    select(
        problem,
        default_chain,
        EnvironmentVariableCredentialsProvider::new(),
        profile,
    )
    .await
}

/// Mirrors the provider configuration that `aws_config::load_from_env` gives
/// the default chain, for the profile step of the guarded chain.
fn provider_config(base: &SdkConfig) -> ProviderConfig {
    let mut conf = ProviderConfig::without_region()
        .with_region(base.region().cloned())
        .with_behavior_version(base.behavior_version())
        .with_use_fips(base.use_fips())
        .with_use_dual_stack(base.use_dual_stack());
    if let Some(retry_config) = base.retry_config() {
        conf = conf.with_retry_config(retry_config.clone());
    }
    if let Some(timeout_config) = base.timeout_config() {
        conf = conf.with_timeout_config(timeout_config.clone());
    }
    conf
}

async fn select(
    problem: Option<WebIdentityEnvProblem>,
    default_chain: SharedCredentialsProvider,
    environment: impl ProvideCredentials + 'static,
    profile: impl ProvideCredentials + 'static,
) -> anyhow::Result<SharedCredentialsProvider> {
    select_within(
        STARTUP_RESOLVE_TIMEOUT,
        problem,
        default_chain,
        environment,
        profile,
    )
    .await
}

async fn select_within(
    startup_timeout: Duration,
    problem: Option<WebIdentityEnvProblem>,
    default_chain: SharedCredentialsProvider,
    environment: impl ProvideCredentials + 'static,
    profile: impl ProvideCredentials + 'static,
) -> anyhow::Result<SharedCredentialsProvider> {
    let Some(problem) = problem else {
        return Ok(default_chain);
    };
    let provider = SharedCredentialsProvider::new(
        CredentialsProviderChain::first_try("Environment", environment)
            .or_else("Profile", profile)
            .or_else("WebIdentityToken", RejectWebIdentity(problem)),
    );
    // Resolve once so a pod with no earlier credentials fails at startup
    // rather than on its first S3 request.
    let Ok(resolved) = tokio::time::timeout(startup_timeout, provider.provide_credentials()).await
    else {
        tracing::warn!(
            operation = OPERATION,
            problem = %problem,
            timeout_ms = startup_timeout.as_millis() as u64,
            "timed out resolving environment or profile credentials at startup; will retry on use"
        );
        return Ok(provider);
    };
    match resolved {
        Ok(_) => tracing::warn!(
            operation = OPERATION,
            problem = %problem,
            "using environment or profile credentials; the incomplete web identity \
             configuration is ignored and metadata credentials are disabled"
        ),
        Err(err @ CredentialsError::InvalidConfiguration(_)) => {
            return Err(anyhow::Error::new(err).context("failed to resolve S3 credentials"));
        }
        Err(err) => tracing::warn!(
            operation = OPERATION,
            problem = %problem,
            error = %aws_smithy_types::error::display::DisplayErrorContext(&err),
            "could not resolve environment or profile credentials at startup; will retry on use"
        ),
    }
    Ok(provider)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[allow(deprecated)]
    use aws_config::profile::profile_file::{ProfileFileKind, ProfileFiles};
    use aws_credential_types::Credentials;
    use std::collections::HashMap;
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    const TOKEN_FILE: &str = "/var/run/secrets/eks.amazonaws.com/serviceaccount/token";
    const ROLE_ARN: &str = "arn:aws:iam::123456789012:role/test-role";

    fn not_unicode() -> VarError {
        VarError::NotUnicode(OsString::from_vec(vec![b'a', 0xff, b'z']))
    }

    fn lookup(
        vars: Vec<(&'static str, Result<&'static str, VarError>)>,
    ) -> impl Fn(&str) -> Result<String, VarError> {
        let vars: HashMap<_, _> = vars.into_iter().collect();
        move |name| match vars.get(name) {
            Some(Ok(value)) => Ok((*value).to_owned()),
            Some(Err(err)) => Err(err.clone()),
            None => Err(VarError::NotPresent),
        }
    }

    /// Stands in for the default chain, whose later steps are the container
    /// and instance metadata providers. Fails a test that expects no
    /// metadata lookup by counting every call.
    #[derive(Debug, Clone, Default)]
    struct MetadataProbe(Arc<AtomicUsize>);

    impl MetadataProbe {
        fn calls(&self) -> usize {
            self.0.load(Ordering::SeqCst)
        }

        fn shared(&self) -> SharedCredentialsProvider {
            SharedCredentialsProvider::new(self.clone())
        }
    }

    impl ProvideCredentials for MetadataProbe {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            self.0.fetch_add(1, Ordering::SeqCst);
            future::ProvideCredentials::ready(Ok(Credentials::new(
                "AKIDDEFAULTCHAIN",
                "default-chain-secret",
                None,
                None,
                "DefaultChain",
            )))
        }
    }

    #[derive(Debug)]
    struct NotLoaded;

    impl ProvideCredentials for NotLoaded {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            future::ProvideCredentials::ready(Err(CredentialsError::not_loaded("not configured")))
        }
    }

    /// A profile step whose `credential_process` helper never exits.
    #[derive(Debug)]
    struct Stalled;

    impl ProvideCredentials for Stalled {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            future::ProvideCredentials::new(std::future::pending())
        }
    }

    fn environment_credentials() -> Credentials {
        Credentials::new("AKIDENV", "env-secret", None, None, "Environment")
    }

    #[allow(deprecated)]
    fn profile_provider(config_contents: &str) -> ProfileFileCredentialsProvider {
        let files = ProfileFiles::builder()
            .with_contents(ProfileFileKind::Config, config_contents)
            .build();
        ProfileFileCredentialsProvider::builder()
            .configure(&ProviderConfig::empty())
            .profile_files(files)
            .profile_name("default")
            .build()
    }

    fn empty_profile() -> ProfileFileCredentialsProvider {
        profile_provider("")
    }

    #[test]
    fn detect_matches_sdk_environment_semantics() {
        let cases = [
            (vec![], None),
            (vec![(ENV_ROLE_ARN, Ok(ROLE_ARN))], None),
            (vec![(ENV_ROLE_ARN, Err(not_unicode()))], None),
            (
                vec![
                    (ENV_WEB_IDENTITY_TOKEN_FILE, Ok(TOKEN_FILE)),
                    (ENV_ROLE_ARN, Ok(ROLE_ARN)),
                ],
                None,
            ),
            (
                vec![(ENV_WEB_IDENTITY_TOKEN_FILE, Ok(TOKEN_FILE))],
                Some(WebIdentityEnvProblem::RoleArnMissing),
            ),
            (
                vec![(ENV_WEB_IDENTITY_TOKEN_FILE, Ok(""))],
                Some(WebIdentityEnvProblem::RoleArnMissing),
            ),
            (
                vec![
                    (ENV_WEB_IDENTITY_TOKEN_FILE, Ok(TOKEN_FILE)),
                    (ENV_ROLE_ARN, Ok(" ")),
                ],
                Some(WebIdentityEnvProblem::RoleArnEmpty),
            ),
            (
                vec![
                    (ENV_WEB_IDENTITY_TOKEN_FILE, Ok(TOKEN_FILE)),
                    (ENV_ROLE_ARN, Err(not_unicode())),
                ],
                Some(WebIdentityEnvProblem::RoleArnNotUnicode),
            ),
            (
                vec![
                    (ENV_WEB_IDENTITY_TOKEN_FILE, Err(not_unicode())),
                    (ENV_ROLE_ARN, Ok(ROLE_ARN)),
                ],
                Some(WebIdentityEnvProblem::TokenFileNotUnicode),
            ),
        ];
        for (vars, expected) in cases {
            let description = format!("{vars:?}");
            assert_eq!(
                WebIdentityEnvProblem::detect(lookup(vars)),
                expected,
                "{description}"
            );
        }
    }

    #[tokio::test]
    async fn complete_web_identity_uses_default_chain_unchanged() {
        let metadata = MetadataProbe::default();
        let problem = WebIdentityEnvProblem::detect(lookup(vec![
            (ENV_WEB_IDENTITY_TOKEN_FILE, Ok(TOKEN_FILE)),
            (ENV_ROLE_ARN, Ok(ROLE_ARN)),
        ]));
        let provider = select(problem, metadata.shared(), NotLoaded, empty_profile())
            .await
            .unwrap();
        let credentials = provider.provide_credentials().await.unwrap();
        assert_eq!(credentials.access_key_id(), "AKIDDEFAULTCHAIN");
        assert_eq!(metadata.calls(), 1);
    }

    #[tokio::test]
    async fn absent_web_identity_uses_default_chain_unchanged() {
        let metadata = MetadataProbe::default();
        let problem = WebIdentityEnvProblem::detect(lookup(vec![(ENV_ROLE_ARN, Ok(ROLE_ARN))]));
        let provider = select(problem, metadata.shared(), NotLoaded, empty_profile())
            .await
            .unwrap();
        provider.provide_credentials().await.unwrap();
        assert_eq!(metadata.calls(), 1);
    }

    #[tokio::test]
    async fn environment_credentials_win_over_leftover_token_file() {
        let metadata = MetadataProbe::default();
        let problem = WebIdentityEnvProblem::detect(lookup(vec![(
            ENV_WEB_IDENTITY_TOKEN_FILE,
            Ok(TOKEN_FILE),
        )]));
        let provider = select(
            problem,
            metadata.shared(),
            environment_credentials(),
            empty_profile(),
        )
        .await
        .expect("startup succeeds with environment credentials");
        let credentials = provider.provide_credentials().await.unwrap();
        assert_eq!(credentials.access_key_id(), "AKIDENV");
        assert_eq!(metadata.calls(), 0, "metadata credentials must not be used");
    }

    #[tokio::test]
    async fn profile_credentials_win_over_leftover_token_file() {
        let metadata = MetadataProbe::default();
        let problem = WebIdentityEnvProblem::detect(lookup(vec![(
            ENV_WEB_IDENTITY_TOKEN_FILE,
            Ok(TOKEN_FILE),
        )]));
        let profile = profile_provider(
            "[default]\naws_access_key_id = AKIDPROFILE\naws_secret_access_key = profile-secret\n",
        );
        let provider = select(problem, metadata.shared(), NotLoaded, profile)
            .await
            .expect("startup succeeds with profile credentials");
        let credentials = provider.provide_credentials().await.unwrap();
        assert_eq!(credentials.access_key_id(), "AKIDPROFILE");
        assert_eq!(metadata.calls(), 0, "metadata credentials must not be used");
    }

    #[tokio::test]
    async fn stalled_profile_does_not_block_startup() {
        let metadata = MetadataProbe::default();
        let problem = WebIdentityEnvProblem::detect(lookup(vec![(
            ENV_WEB_IDENTITY_TOKEN_FILE,
            Ok(TOKEN_FILE),
        )]));
        let started = tokio::time::Instant::now();
        let provider = select_within(
            Duration::from_millis(50),
            problem,
            metadata.shared(),
            NotLoaded,
            Stalled,
        )
        .await
        .expect("startup continues after the credential check times out");
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), provider.provide_credentials())
                .await
                .is_err(),
            "the guarded chain is returned and resolves again on use"
        );
        assert_eq!(metadata.calls(), 0, "metadata credentials must not be used");
    }

    async fn assert_rejected_without_metadata(
        vars: Vec<(&'static str, Result<&'static str, VarError>)>,
        expected: WebIdentityEnvProblem,
    ) {
        let metadata = MetadataProbe::default();
        let problem = WebIdentityEnvProblem::detect(lookup(vars));
        assert_eq!(problem, Some(expected));

        let err = select(problem, metadata.shared(), NotLoaded, empty_profile())
            .await
            .expect_err("startup must fail");
        let err = format!("{err:#}");
        assert!(err.contains(ENV_WEB_IDENTITY_TOKEN_FILE), "{err}");
        assert!(err.contains(ENV_ROLE_ARN), "{err}");

        // Resolution after startup fails the same way.
        let chain = CredentialsProviderChain::first_try("Environment", NotLoaded)
            .or_else("Profile", empty_profile())
            .or_else("WebIdentityToken", RejectWebIdentity(expected))
            .or_else("Metadata", metadata.clone());
        let err = chain.provide_credentials().await.unwrap_err();
        assert!(
            matches!(err, CredentialsError::InvalidConfiguration(_)),
            "{err:?}"
        );
        assert_eq!(metadata.calls(), 0, "metadata credentials must not be used");
    }

    #[tokio::test]
    async fn token_file_without_role_arn_fails_without_metadata_lookup() {
        assert_rejected_without_metadata(
            vec![(ENV_WEB_IDENTITY_TOKEN_FILE, Ok(TOKEN_FILE))],
            WebIdentityEnvProblem::RoleArnMissing,
        )
        .await;
    }

    #[tokio::test]
    async fn empty_role_arn_fails_without_metadata_lookup() {
        assert_rejected_without_metadata(
            vec![
                (ENV_WEB_IDENTITY_TOKEN_FILE, Ok(TOKEN_FILE)),
                (ENV_ROLE_ARN, Ok("")),
            ],
            WebIdentityEnvProblem::RoleArnEmpty,
        )
        .await;
    }

    #[tokio::test]
    async fn non_utf8_role_arn_fails_without_metadata_lookup() {
        assert_rejected_without_metadata(
            vec![
                (ENV_WEB_IDENTITY_TOKEN_FILE, Ok(TOKEN_FILE)),
                (ENV_ROLE_ARN, Err(not_unicode())),
            ],
            WebIdentityEnvProblem::RoleArnNotUnicode,
        )
        .await;
    }

    #[tokio::test]
    async fn non_utf8_token_file_fails_without_metadata_lookup() {
        assert_rejected_without_metadata(
            vec![
                (ENV_WEB_IDENTITY_TOKEN_FILE, Err(not_unicode())),
                (ENV_ROLE_ARN, Ok(ROLE_ARN)),
            ],
            WebIdentityEnvProblem::TokenFileNotUnicode,
        )
        .await;
    }
}
