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
package com.nvidia.nvcf.service.token;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.PlainJWT;
import com.nimbusds.jwt.SignedJWT;
import com.nvidia.nvcf.icms.client.IcmsClient;
import com.nvidia.nvcf.icms.client.IcmsStubService;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class WorkerTokenIntrospectionServiceTest {

    private static final String FUNCTION_ID = "b28e2fd6-6d35-4f38-a0a7-a2ddae81f310";
    private static final String VERSION_ID = "f2619229-35a7-4361-acca-2c4f1f4d609f";
    private static final byte[] HMAC_KEY = new byte[32];

    @Mock
    private IcmsClient icmsClient;

    private MutableClock clock;
    private final AtomicLong cacheTickerNanos = new AtomicLong();
    private WorkerTokenIntrospectionService service;
    private WorkerTokenIntrospectionService disabledService;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(Instant.ofEpochSecond(Instant.now().getEpochSecond()));
        // The cache ticker moves only when a test moves it, so cache eviction never races the
        // expiry checks under test.
        service = new WorkerTokenIntrospectionService(icmsClient, true, clock,
                                                      cacheTickerNanos::get);
        disabledService = new WorkerTokenIntrospectionService(icmsClient, false, clock,
                                                              cacheTickerNanos::get);
    }

    /** A clock the test moves by hand, so expiry boundaries are exact. */
    private static final class MutableClock extends Clock {
        private Instant now;

        MutableClock(Instant now) {
            this.now = now;
        }

        void advanceSeconds(long seconds) {
            now = now.plusSeconds(seconds);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }

    static String signedJwt(List<String> audience) throws Exception {
        var claims = new JWTClaimsSet.Builder()
                .subject("system:serviceaccount:inst-789:nvcf-worker")
                .audience(audience)
                .expirationTime(Date.from(Instant.now().plusSeconds(900)))
                .build();
        var jwt = new SignedJWT(new JWSHeader(JWSAlgorithm.HS256), claims);
        jwt.sign(new MACSigner(HMAC_KEY));
        return jwt.serialize();
    }

    /** Far enough ahead that no test clock reaches it. */
    private static final long FAR_EXP = Instant.now().plusSeconds(86_400).getEpochSecond();

    /**
     * A token that passes the local checks: RS256 header, a worker subject, a future exp and one
     * nvcf-icms audience. The signature is a placeholder, since only ICMS verifies it. The same
     * id always gives the same token.
     */
    static String token(String id) {
        return token("RS256", "system:serviceaccount:inst-789:nvcf-worker", id);
    }

    static String token(String alg, String subject, String id) {
        return token(alg, subject, id, FAR_EXP, "[\"nvcf-icms:cl-1\"]");
    }

    /** exp null leaves the claim out; audJson is the raw JSON value of aud. */
    static String token(String alg, String subject, String id, Long exp, String audJson) {
        var encoder = Base64.getUrlEncoder().withoutPadding();
        String header = "{\"alg\":\"" + alg + "\",\"typ\":\"JWT\"}";
        String payload = "{\"sub\":\"" + subject + "\",\"aud\":" + audJson
                + (exp == null ? "" : ",\"exp\":" + exp) + ",\"jti\":\"" + id + "\"}";
        return encoder.encodeToString(header.getBytes()) + "."
                + encoder.encodeToString(payload.getBytes()) + ".c2lnbmF0dXJl";
    }

    private IcmsStubService.WorkerTokenIntrospectResult.WorkerTokenIntrospectResultBuilder
    boundActive() {
        return IcmsStubService.WorkerTokenIntrospectResult.builder()
                .active(true)
                .instanceId("inst-1")
                .workerId("utils")
                .tokenType("psat")
                .clientId("cl-1")
                .requestId("sr-1")
                .functionId(FUNCTION_ID)
                .functionVersionId(VERSION_ID)
                .exp(clock.instant().plusSeconds(900).getEpochSecond());
    }

    @Test
    void isEnabled_returnsTrue_whenFlagSet() {
        assertThat(service.isEnabled()).isTrue();
    }

    @Test
    void isEnabled_returnsFalse_whenFlagNotSet() {
        assertThat(disabledService.isEnabled()).isFalse();
    }

    @Test
    void isDelegatedToken_true_forSignedJwtWithIcmsAudience() throws Exception {
        assertThat(WorkerTokenIntrospectionService.isDelegatedToken(
                signedJwt(List.of("nvcf-icms:cl-abc123")))).isTrue();
    }

    @Test
    void isDelegatedToken_false_forSignedJwtWithoutIcmsAudience() throws Exception {
        assertThat(WorkerTokenIntrospectionService.isDelegatedToken(
                signedJwt(List.of("https://kubernetes.default.svc")))).isFalse();
    }

    @Test
    void isDelegatedToken_false_forUnsignedJwt() throws Exception {
        var plain = new PlainJWT(new JWTClaimsSet.Builder()
                                         .audience("nvcf-icms:cl-abc123").build());
        assertThat(WorkerTokenIntrospectionService.isDelegatedToken(plain.serialize())).isFalse();
    }

    @Test
    void isDelegatedToken_false_forOpaqueOrBlankTokens() {
        assertThat(WorkerTokenIntrospectionService.isDelegatedToken("not-a-jwt")).isFalse();
        assertThat(WorkerTokenIntrospectionService.isDelegatedToken("a.b.c.d.e")).isFalse();
        assertThat(WorkerTokenIntrospectionService.isDelegatedToken("")).isFalse();
        assertThat(WorkerTokenIntrospectionService.isDelegatedToken(null)).isFalse();
    }

    @Test
    void introspect_returnsActiveResult_andCaches() {
        when(icmsClient.introspectWorkerToken(any())).thenReturn(boundActive().build());

        var result1 = service.introspect(token("token.val.ue"));
        var result2 = service.introspect(token("token.val.ue"));

        assertThat(result1.isActive()).isTrue();
        assertThat(result2.isActive()).isTrue();
        assertThat(result2.getFunctionId()).isEqualTo(FUNCTION_ID);
        verify(icmsClient, times(1)).introspectWorkerToken(any());
    }

    @Test
    void introspect_inactive_isCachedForTheShortTtlOnly() {
        var inactiveResult = IcmsStubService.WorkerTokenIntrospectResult.builder()
                .active(false)
                .error("JWT verification failed")
                .build();
        when(icmsClient.introspectWorkerToken(any()))
                .thenReturn(inactiveResult)
                .thenReturn(boundActive().build());
        long ttlNanos = WorkerTokenIntrospectionService.INACTIVE_CACHE_TTL.toNanos();

        assertThat(service.introspect(token("bad.token.here")).isActive()).isFalse();
        cacheTickerNanos.set(ttlNanos - 1);
        assertThat(service.introspect(token("bad.token.here")).isActive()).isFalse();
        verify(icmsClient, times(1)).introspectWorkerToken(any());

        // Once the short TTL has passed, ICMS is asked again and can report the token active.
        cacheTickerNanos.set(ttlNanos);
        assertThat(service.introspect(token("bad.token.here")).isActive()).isTrue();
        verify(icmsClient, times(2)).introspectWorkerToken(any());
    }

    @Test
    void introspect_inactiveForOneToken_doesNotAffectAnother() {
        when(icmsClient.introspectWorkerToken(any()))
                .thenReturn(IcmsStubService.WorkerTokenIntrospectResult.builder()
                                    .active(false).build())
                .thenReturn(boundActive().build());

        assertThat(service.introspect(token("token.rejected")).isActive()).isFalse();
        assertThat(service.introspect(token("token.accepted")).isActive()).isTrue();
        verify(icmsClient, times(2)).introspectWorkerToken(any());
    }

    @Test
    void introspect_icmsError_isNotCached() {
        when(icmsClient.introspectWorkerToken(any()))
                .thenThrow(new IllegalStateException("ICMS unavailable"))
                .thenReturn(boundActive().build());

        assertThatThrownBy(() -> service.introspect(token("token.icms.down")))
                .isInstanceOf(IllegalStateException.class);
        assertThat(service.introspect(token("token.icms.down")).isActive()).isTrue();
        verify(icmsClient, times(2)).introspectWorkerToken(any());
    }

    @Test
    void introspect_activeWithoutExp_becomesInactive_andIsNotCached() {
        when(icmsClient.introspectWorkerToken(any())).thenReturn(boundActive().exp(null).build());

        var first = service.introspect(token("token.no.exp"));
        var second = service.introspect(token("token.no.exp"));

        assertThat(first.isActive()).isFalse();
        assertThat(first.getError())
                .isEqualTo(WorkerTokenIntrospectionService.ERROR_MISSING_BINDING);
        assertThat(second.isActive()).isFalse();
        verify(icmsClient, times(2)).introspectWorkerToken(any());
    }

    @Test
    void introspect_activeWithoutFunctionBinding_becomesInactive_andIsNotCached() {
        when(icmsClient.introspectWorkerToken(any()))
                .thenReturn(boundActive().functionId(null).build())
                .thenReturn(boundActive().functionVersionId("").build());

        assertThat(service.introspect(token("token.no.fn")).isActive()).isFalse();
        assertThat(service.introspect(token("token.no.fn")).isActive()).isFalse();
        verify(icmsClient, times(2)).introspectWorkerToken(any());
    }

    @Test
    void introspect_activeWithoutRequestBinding_becomesInactive_andIsNotCached() {
        when(icmsClient.introspectWorkerToken(any()))
                .thenReturn(boundActive().requestId(null).build())
                .thenReturn(boundActive().requestId(" ").build());

        var first = service.introspect(token("token.no.req"));
        var second = service.introspect(token("token.no.req"));

        assertThat(first.isActive()).isFalse();
        assertThat(first.getError())
                .isEqualTo(WorkerTokenIntrospectionService.ERROR_MISSING_BINDING);
        assertThat(second.isActive()).isFalse();
        assertThat(second.getError())
                .isEqualTo(WorkerTokenIntrospectionService.ERROR_MISSING_BINDING);
        verify(icmsClient, times(2)).introspectWorkerToken(any());
    }

    @Test
    void introspect_emptyResponse_becomesInactive_andIsNotCached() {
        when(icmsClient.introspectWorkerToken(any())).thenReturn(null);

        var first = service.introspect(token("token.empty"));
        var second = service.introspect(token("token.empty"));

        assertThat(first.isActive()).isFalse();
        assertThat(first.getError())
                .isEqualTo(WorkerTokenIntrospectionService.ERROR_EMPTY_RESPONSE);
        assertThat(second.isActive()).isFalse();
        verify(icmsClient, times(2)).introspectWorkerToken(any());
    }

    @Test
    void introspect_activeAlreadyExpired_becomesInactive_andIsNotCached() {
        when(icmsClient.introspectWorkerToken(any()))
                .thenReturn(boundActive().exp(clock.instant().minusSeconds(5).getEpochSecond())
                                    .build());

        var first = service.introspect(token("token.expired"));
        var second = service.introspect(token("token.expired"));

        assertThat(first.isActive()).isFalse();
        assertThat(first.getError()).isEqualTo(WorkerTokenIntrospectionService.ERROR_EXPIRED);
        assertThat(second.isActive()).isFalse();
        verify(icmsClient, times(2)).introspectWorkerToken(any());
    }

    @Test
    void introspect_unrepresentableExpiry_becomesInactive_andIsNotCached() {
        when(icmsClient.introspectWorkerToken(any()))
                .thenReturn(boundActive().exp(Long.MAX_VALUE).build());

        var first = service.introspect(token("token.huge-exp"));
        var second = service.introspect(token("token.huge-exp"));

        assertThat(first.isActive()).isFalse();
        assertThat(first.getError()).isEqualTo(WorkerTokenIntrospectionService.ERROR_EXPIRED);
        assertThat(second.isActive()).isFalse();
        verify(icmsClient, times(2)).introspectWorkerToken(any());
    }

    @Test
    void introspect_expiryBoundary_expAtNowIsInactive_expOneSecondLaterIsActive() {
        when(icmsClient.introspectWorkerToken(any()))
                .thenReturn(boundActive().exp(clock.instant().getEpochSecond()).build())
                .thenReturn(boundActive().exp(clock.instant().plusSeconds(1).getEpochSecond())
                                    .build());

        var atNow = service.introspect(token("token.at.now"));
        var justAfter = service.introspect(token("token.just.after"));

        assertThat(atNow.isActive()).isFalse();
        assertThat(atNow.getError()).isEqualTo(WorkerTokenIntrospectionService.ERROR_EXPIRED);
        assertThat(justAfter.isActive()).isTrue();
    }

    @Test
    void introspect_cachedResult_isNotServedAfterTokenExpiry() {
        when(icmsClient.introspectWorkerToken(any()))
                .thenReturn(boundActive().exp(clock.instant().plusSeconds(10).getEpochSecond())
                                    .build());

        assertThat(service.introspect(token("token.short")).isActive()).isTrue();
        clock.advanceSeconds(9);
        assertThat(service.introspect(token("token.short")).isActive()).isTrue();
        verify(icmsClient, times(1)).introspectWorkerToken(any());

        clock.advanceSeconds(1);
        var expired = service.introspect(token("token.short"));

        assertThat(expired.isActive()).isFalse();
        assertThat(expired.getError()).isEqualTo(WorkerTokenIntrospectionService.ERROR_EXPIRED);
        // The expired entry was served from the cache check, not from a new ICMS call.
        verify(icmsClient, times(1)).introspectWorkerToken(any());
    }

    @Test
    void cacheTtl_isCappedAtFifteenMinutes() {
        assertThat(WorkerTokenIntrospectionService.CACHE_TTL.toMinutes()).isEqualTo(15);
    }

    @Test
    void introspect_differentTokens_callIcmsSeparately() {
        when(icmsClient.introspectWorkerToken(any())).thenReturn(boundActive().build());

        service.introspect(token("token.a.1"));
        service.introspect(token("token.b.2"));

        verify(icmsClient, times(2)).introspectWorkerToken(any());
    }

    @Test
    void introspect_passesTokenToIcms() {
        when(icmsClient.introspectWorkerToken(any()))
                .thenReturn(IcmsStubService.WorkerTokenIntrospectResult.builder()
                                    .active(false).build());

        service.introspect(token("my.raw.token"));

        verify(icmsClient).introspectWorkerToken(
                IcmsStubService.WorkerTokenIntrospectRequest.builder().token(token("my.raw.token")).build());
    }

    @Test
    void introspect_acceptsRsAndEsWorkerTokens_andSpiffeSubjects() {
        when(icmsClient.introspectWorkerToken(any())).thenReturn(boundActive().build());

        assertThat(service.introspect(token("ES256", "system:serviceaccount:ns:nvcf-worker", "es")).isActive())
                .isTrue();
        assertThat(service.introspect(
                token("RS512", "spiffe://td/ns/x/instance/i-1/worker/utils", "spiffe")).isActive()).isTrue();
        verify(icmsClient, times(2)).introspectWorkerToken(any());
    }

    @Test
    void introspect_rejectsWithoutIcmsCall_whenTokenFailsLocalChecks() throws Exception {
        var hmacSigned = signedJwt(List.of("nvcf-icms:cl-1"));
        var nonWorkerSubject = token("RS256", "user@example.com", "user");
        var noSubject = Base64.getUrlEncoder().withoutPadding()
                .encodeToString("{\"alg\":\"RS256\"}".getBytes()) + "."
                + Base64.getUrlEncoder().withoutPadding()
                .encodeToString(("{\"aud\":[\"nvcf-icms:cl-1\"],\"exp\":" + FAR_EXP + "}").getBytes())
                + ".c2ln";
        var worker = "system:serviceaccount:ns:nvcf-worker";
        long now = clock.instant().getEpochSecond();
        var noExp = token("RS256", worker, "no-exp", null, "[\"nvcf-icms:cl-1\"]");
        var expiredPastSkew = token("RS256", worker, "old", now - 61, "[\"nvcf-icms:cl-1\"]");
        var noClusterAudience = token("RS256", worker, "no-aud", FAR_EXP, "[\"other\"]");
        var repeatedAudience = token("RS256", worker, "dup", FAR_EXP,
                                     "[\"nvcf-icms:cl-1\",\"nvcf-icms:cl-1\"]");
        var twoClusters = token("RS256", worker, "two", FAR_EXP,
                                "[\"nvcf-icms:cl-1\",\"nvcf-icms:cl-2\"]");
        var oversized = token("x".repeat(WorkerTokenIntrospectionService.MAX_TOKEN_BYTES));
        var unsigned = new PlainJWT(new JWTClaimsSet.Builder()
                .subject("system:serviceaccount:ns:nvcf-worker").build()).serialize();

        for (var rejected : List.of(hmacSigned, nonWorkerSubject, noSubject, oversized, unsigned,
                                    noExp, expiredPastSkew, noClusterAudience, repeatedAudience,
                                    twoClusters, "not-a-jwt", "")) {
            var result = service.introspect(rejected);
            assertThat(result.isActive()).isFalse();
            assertThat(result.getError())
                    .isEqualTo(WorkerTokenIntrospectionService.ERROR_REJECTED_LOCALLY);
        }
        verify(icmsClient, times(0)).introspectWorkerToken(any());
    }

    @Test
    void introspect_tokenJustUnderTheSizeLimit_isSentToIcms() {
        when(icmsClient.introspectWorkerToken(any())).thenReturn(boundActive().build());
        int max = WorkerTokenIntrospectionService.MAX_TOKEN_BYTES;
        int padding = max;
        String nearLimit = token("p".repeat(padding));
        while (nearLimit.length() > max) {
            nearLimit = token("p".repeat(--padding));
        }

        assertThat(nearLimit.length()).isGreaterThan(max - 4);
        assertThat(service.introspect(nearLimit).isActive()).isTrue();
    }

    @Test
    void introspect_expWithinTheIcmsClockSkew_andExtraAudience_areSentToIcms() {
        when(icmsClient.introspectWorkerToken(any())).thenReturn(boundActive().build());
        var worker = "system:serviceaccount:ns:nvcf-worker";
        long now = clock.instant().getEpochSecond();

        assertThat(service.introspect(
                token("RS256", worker, "skew", now - 59, "[\"nvcf-icms:cl-1\"]")).getError())
                .isNotEqualTo(WorkerTokenIntrospectionService.ERROR_REJECTED_LOCALLY);
        assertThat(service.introspect(
                token("RS256", worker, "extra", FAR_EXP, "[\"nvcf-icms:cl-1\",\"other\"]")).isActive())
                .isTrue();
        verify(icmsClient, times(2)).introspectWorkerToken(any());
    }
}
