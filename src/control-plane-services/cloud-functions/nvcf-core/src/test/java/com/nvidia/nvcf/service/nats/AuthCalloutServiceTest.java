/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.nvidia.nvcf.service.nats;

import static com.nvidia.nvcf.service.nats.AuthCalloutService.API_USER_ACCOUNT;
import static com.nvidia.nvcf.util.TestConstants.TEST_FUNCTION_ID;
import static com.nvidia.nvcf.util.TestConstants.TEST_VERSION_ID_1;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;

import com.nvidia.boot.exceptions.ForbiddenException;
import com.nvidia.nvcf.configuration.nats.NatsConfiguration.NatsProperties;
import com.nvidia.nvcf.service.nats.AuthCalloutService.AuthCalloutPluginRequest;
import com.nvidia.nvcf.service.token.GrpcTokenService;
import com.nvidia.nvcf.service.token.GrpcTokenService.NvcfIssuedToken;
import com.nvidia.nvcf.service.token.GrpcTokenService.NvcfIssuedToken.TokenType;
import io.nats.jwt.UserClaim;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import tools.jackson.databind.json.JsonMapper;

@ExtendWith(MockitoExtension.class)
class AuthCalloutServiceTest {

    private static final JsonMapper OBJECT_MAPPER = new JsonMapper();
    private static final String VALID_PAYLOAD = "valid-worker-token";
    private static final UUID OTHER_VERSION_ID = UUID.randomUUID();

    @Mock
    private GrpcTokenService grpcTokenService;

    private NatsProperties natsProperties;
    private AuthCalloutService authCalloutService;

    @BeforeEach
    void setUp() {
        natsProperties = new NatsProperties();
        authCalloutService = new AuthCalloutService(grpcTokenService, natsProperties);
    }

    // --- validateWebhookPlugin ---

    @Test
    void validateWebhookPluginValidRequestReturnsResultWithCorrectUserIdAndAccount() {
        var issuedToken = workerToken();
        when(grpcTokenService.validateToken(VALID_PAYLOAD, TokenType.WORKER)).thenReturn(issuedToken);

        var result = authCalloutService.validateWebhookPlugin(API_USER_ACCOUNT, "webhook",
                                                              VALID_PAYLOAD);

        assertThat(result.account()).isEqualTo(API_USER_ACCOUNT);
        assertThat(result.userId()).isEqualTo("worker-" + TEST_VERSION_ID_1);
        assertThat(result.userClaim()).isNotNull();
    }

    @Test
    void validateWebhookPluginValidRequestUserClaimIsNotNull() {
        when(grpcTokenService.validateToken(VALID_PAYLOAD, TokenType.WORKER)).thenReturn(
                workerToken());

        var result = authCalloutService.validateWebhookPlugin(API_USER_ACCOUNT, "webhook",
                                                              VALID_PAYLOAD);

        // Detailed permission contents are exercised implicitly; assert the claim was built.
        assertThat(result.userClaim()).isNotNull();
        assertThat(result.userClaim().pub).isNotNull();
        assertThat(result.userClaim().sub).isNotNull();
        assertThat(result.userClaim().resp).isNotNull();
    }

    @Test
    void validateWebhookPluginAcceptsAndReturnsConfiguredWorkerAccount() {
        natsProperties.setAuthCalloutWorkerAccount("APP");
        when(grpcTokenService.validateToken(VALID_PAYLOAD, TokenType.WORKER)).thenReturn(
                workerToken());

        var result = authCalloutService.validateWebhookPlugin("APP", "webhook", VALID_PAYLOAD);

        assertThat(result.account()).isEqualTo("APP");
        assertThat(result.userId()).isEqualTo("worker-" + TEST_VERSION_ID_1);
    }

    @Test
    void validateWebhookPluginConfiguredWorkerAccountRejectsTheDefaultAccount() {
        natsProperties.setAuthCalloutWorkerAccount("APP");

        assertThatThrownBy(() -> authCalloutService.validateWebhookPlugin(
                API_USER_ACCOUNT, "webhook", VALID_PAYLOAD))
                .isInstanceOf(ForbiddenException.class)
                .hasMessageContaining("APP");
    }

    @Test
    void validateWebhookPluginDefaultWorkerAccountRejectsApp() {
        assertThatThrownBy(() -> authCalloutService.validateWebhookPlugin(
                "APP", "webhook", VALID_PAYLOAD))
                .isInstanceOf(ForbiddenException.class);
    }

    @Test
    void validateWebhookPluginNonWebhookPluginThrowsForbidden() {
        assertThatThrownBy(() -> authCalloutService.validateWebhookPlugin(
                API_USER_ACCOUNT, "some-other-plugin", VALID_PAYLOAD))
                .isInstanceOf(ForbiddenException.class);
    }

    @Test
    void validateWebhookPluginNonWorkerAccountThrowsForbidden() {
        assertThatThrownBy(() -> authCalloutService.validateWebhookPlugin(
                "SomeOtherAccount", "webhook", VALID_PAYLOAD))
                .isInstanceOf(ForbiddenException.class);
    }

    @Test
    void validateWebhookPluginInvalidTokenPropagatesForbiddenFromGrpcTokenService() {
        when(grpcTokenService.validateToken(VALID_PAYLOAD, TokenType.WORKER))
                .thenThrow(new ForbiddenException("invalid token"));

        assertThatThrownBy(() -> authCalloutService.validateWebhookPlugin(
                API_USER_ACCOUNT, "webhook", VALID_PAYLOAD))
                .isInstanceOf(ForbiddenException.class);
    }

    @Test
    void scopedWorkerPermissionsAllowOnlyOwnRequestQueues() {
        natsProperties.setAuthCalloutScopedWorkerPermissions(true);
        natsProperties.setRegion("us-east");
        natsProperties.setSecondaryRegions(List.of("eu-west"));
        when(grpcTokenService.validateToken(VALID_PAYLOAD, TokenType.WORKER)).thenReturn(
                workerToken());

        var claim = authCalloutService.validateWebhookPlugin(API_USER_ACCOUNT, "webhook",
                                                             VALID_PAYLOAD).userClaim();

        for (var region : List.of("us-east", "eu-west")) {
            var own = "rq_" + region + "_" + TEST_VERSION_ID_1;
            var other = "rq_" + region + "_" + OTHER_VERSION_ID;
            assertThat(allowed(claim, "$JS.API.CONSUMER.MSG.NEXT." + own + "." + own + "_workers"))
                    .isTrue();
            assertThat(allowed(claim, "$JS.API.CONSUMER.INFO." + own + "." + own + "_workers"))
                    .isTrue();
            assertThat(allowed(claim, "$JS.ACK." + own + "." + own + "_workers.1.2.3.4.5"))
                    .isTrue();
            assertThat(allowed(claim,
                               "$JS.ACK._.hash." + own + "." + own + "_workers.1.2.3.4.5"))
                    .isTrue();
            assertThat(allowed(claim,
                               "$JS.API.STREAM.PURGE.stateful_session_lookup_" + region))
                    .isTrue();

            assertThat(allowed(claim,
                               "$JS.API.CONSUMER.MSG.NEXT." + other + "." + other + "_workers"))
                    .isFalse();
            assertThat(allowed(claim, "$JS.API.CONSUMER.INFO." + other + "." + other + "_workers"))
                    .isFalse();
            assertThat(allowed(claim, "$JS.ACK." + other + "." + other + "_workers.1.2.3.4.5"))
                    .isFalse();
            assertThat(allowed(claim,
                               "$JS.ACK._.hash." + other + "." + other + "_workers.1.2.3.4.5"))
                    .isFalse();
            assertThat(allowed(claim, "$JS.API.STREAM.PURGE." + other)).isFalse();
            assertThat(allowed(claim, "$JS.API.STREAM.PURGE." + own)).isFalse();
            assertThat(allowed(claim, "$JS.API.STREAM.INFO." + other)).isFalse();
        }
        assertThat(allowed(claim, "rq.us-east." + TEST_VERSION_ID_1 + ".request")).isTrue();
        assertThat(allowed(claim, "rq.us-east." + OTHER_VERSION_ID + ".request")).isFalse();
        assertThat(allowed(claim, "_INBOX.reply")).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {"us.east", "us-*", "us>", "us east", ""})
    void scopedWorkerPermissionsRejectRegionsThatAreNotSingleSubjectTokens(String region) {
        natsProperties.setAuthCalloutScopedWorkerPermissions(true);
        natsProperties.setRegion("us-east");
        natsProperties.setSecondaryRegions(List.of(region));
        when(grpcTokenService.validateToken(VALID_PAYLOAD, TokenType.WORKER)).thenReturn(
                workerToken());

        assertThatThrownBy(() -> authCalloutService.validateWebhookPlugin(
                API_USER_ACCOUNT, "webhook", VALID_PAYLOAD))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void subjectMatcherFollowsNatsWildcardRules() {
        // jnats has no public subject matcher, so the test helper mirrors nats-server rules.
        assertThat(matches("a.*.c", "a.b.c")).isTrue();
        assertThat(matches("a.*", "a.b.c")).isFalse();
        assertThat(matches("a.>", "a.b.c")).isTrue();
        assertThat(matches("a.>", "a")).isFalse();
        assertThat(matches("a.b", "a.b.c")).isFalse();
        assertThat(matches("rq_*_x", "rq_us_x")).isFalse();
    }

    @Test
    void workerPermissionsKeepTheLegacySubjectsByDefault() {
        when(grpcTokenService.validateToken(VALID_PAYLOAD, TokenType.WORKER)).thenReturn(
                workerToken());

        var claim = authCalloutService.validateWebhookPlugin(API_USER_ACCOUNT, "webhook",
                                                             VALID_PAYLOAD).userClaim();

        assertThat(claim.pub.allow).contains(
                "$JS.API.STREAM.INFO.*",
                "rq_polling.*",
                "$JS.API.STREAM.PURGE.*",
                "$JS.API.CONSUMER.INFO.>",
                "$JS.API.CONSUMER.MSG.NEXT.*.*",
                "$JS.ACK.>",
                "_INBOX.>");
        assertThat(claim.sub.allow).isEqualTo(claim.pub.allow);
    }

    // NATS subject matching: "*" matches one token, ">" matches one or more trailing tokens.
    private static boolean allowed(UserClaim claim, String subject) {
        var pubAllowed = claim.pub.allow.stream().anyMatch(pattern -> matches(pattern, subject));
        var subAllowed = claim.sub.allow.stream().anyMatch(pattern -> matches(pattern, subject));
        assertThat(subAllowed).isEqualTo(pubAllowed);
        return pubAllowed;
    }

    private static boolean matches(String pattern, String subject) {
        var patternTokens = pattern.split("\\.");
        var subjectTokens = subject.split("\\.");
        for (int i = 0; i < patternTokens.length; i++) {
            if (patternTokens[i].equals(">")) {
                return subjectTokens.length > i;
            }
            if (i >= subjectTokens.length) {
                return false;
            }
            if (!patternTokens[i].equals("*") && !patternTokens[i].equals(subjectTokens[i])) {
                return false;
            }
        }
        return patternTokens.length == subjectTokens.length;
    }

    // --- AuthCalloutPluginRequest ---

    @Test
    void authCalloutPluginRequestToTokenFromTokenRoundTrip() throws Exception {
        var original = new AuthCalloutPluginRequest(API_USER_ACCOUNT, "oidc", "my-access-token");

        var encoded = original.toToken(OBJECT_MAPPER);
        var decoded = AuthCalloutPluginRequest.fromToken(new String(encoded), OBJECT_MAPPER);

        assertThat(decoded.account()).isEqualTo(original.account());
        assertThat(decoded.pluginName()).isEqualTo(original.pluginName());
        assertThat(decoded.payload()).isEqualTo(original.payload());
    }

    @Test
    void authCalloutPluginRequestFromTokenBlankAccountThrowsIllegalArgument() throws Exception {
        var token = new String(
                new AuthCalloutPluginRequest("", "oidc", "my-access-token").toToken(OBJECT_MAPPER));

        assertThatThrownBy(() -> AuthCalloutPluginRequest.fromToken(token, OBJECT_MAPPER))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid auth callout plugin token");
    }

    @Test
    void authCalloutPluginRequestFromTokenBlankPluginNameThrowsIllegalArgument()
            throws Exception {
        var token = new String(
                new AuthCalloutPluginRequest(API_USER_ACCOUNT, "", "my-access-token").toToken(
                        OBJECT_MAPPER));

        assertThatThrownBy(() -> AuthCalloutPluginRequest.fromToken(token, OBJECT_MAPPER))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid auth callout plugin token");
    }

    @Test
    void authCalloutPluginRequestFromTokenBlankPayloadThrowsIllegalArgument() throws Exception {
        var token = new String(
                new AuthCalloutPluginRequest(API_USER_ACCOUNT, "oidc", "").toToken(OBJECT_MAPPER));

        assertThatThrownBy(() -> AuthCalloutPluginRequest.fromToken(token, OBJECT_MAPPER))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid auth callout plugin token");
    }

    // --- helpers ---

    private static NvcfIssuedToken workerToken() {
        return new NvcfIssuedToken(TEST_FUNCTION_ID, TEST_VERSION_ID_1, Instant.now(),
                                   TokenType.WORKER);
    }
}
