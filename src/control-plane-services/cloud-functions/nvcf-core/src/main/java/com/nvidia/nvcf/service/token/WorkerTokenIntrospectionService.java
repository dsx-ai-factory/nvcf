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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.Ticker;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jwt.JWTParser;
import com.nimbusds.jwt.SignedJWT;
import com.nvidia.nvcf.icms.client.IcmsClient;
import com.nvidia.nvcf.icms.client.IcmsStubService;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.text.ParseException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * Calls the ICMS worker token introspection endpoint (RFC 7662) and caches
 * active results keyed on a SHA-256 digest of the raw token. Active results are
 * evicted after min(token exp, 15 minutes). Active results that are expired, or lack
 * the token expiry, request or function binding, are never cached and are returned as
 * inactive. An empty response is also returned as inactive and not cached.
 *
 * <p>An inactive result from ICMS is cached for a short time ({@link #INACTIVE_CACHE_TTL}),
 * so a worker that keeps retrying a rejected token does not cost one ICMS call per
 * attempt; ICMS limits introspection per caller, and all NVCF API replicas share that
 * budget. The TTL stays short because a token can turn active once ICMS records the
 * worker's identity. Errors calling ICMS are never cached. Both caches are bounded, and a
 * caller that varies the token on every request is not slowed down by this cache.</p>
 *
 * <p>Before calling ICMS, a token is rejected locally when it is larger than ICMS accepts,
 * is not signed with an RS or ES algorithm, has no worker subject, has no {@code exp} or
 * one already past (allowing the clock skew ICMS allows), or does not carry exactly one
 * {@code nvcf-icms:} audience entry. These checks only save ICMS calls; ICMS still
 * verifies the signature and the worker identity.</p>
 */
@Slf4j
@Service
public class WorkerTokenIntrospectionService {

    static final Duration CACHE_TTL = Duration.ofMinutes(15);
    static final Duration INACTIVE_CACHE_TTL = Duration.ofSeconds(10);
    static final String ERROR_MISSING_BINDING = "introspection response missing binding";
    static final String ERROR_EXPIRED = "worker token expired";
    static final String ERROR_EMPTY_RESPONSE = "introspection response empty";
    static final String ERROR_REJECTED_LOCALLY = "worker token rejected before introspection";
    /** Same limit ICMS applies to introspected tokens. */
    static final int MAX_TOKEN_BYTES = 2048;
    /** Same skew ICMS allows on {@code exp} (the Spring {@code JwtTimestampValidator} default). */
    static final Duration ALLOWED_CLOCK_SKEW = Duration.ofSeconds(60);
    private static final Set<JWSAlgorithm> SUPPORTED_ALGORITHMS = Set.of(
            JWSAlgorithm.RS256, JWSAlgorithm.RS384, JWSAlgorithm.RS512,
            JWSAlgorithm.ES256, JWSAlgorithm.ES384, JWSAlgorithm.ES512);
    private static final String PSAT_SUBJECT_PREFIX = "system:serviceaccount:";
    private static final String SPIFFE_SUBJECT_PREFIX = "spiffe://";
    private static final String DELEGATED_AUDIENCE_PREFIX = "nvcf-icms:";

    private final IcmsClient icmsClient;
    private final boolean enabled;
    private final Clock clock;
    private final Cache<String, IcmsStubService.WorkerTokenIntrospectResult> cache;
    private final Cache<String, IcmsStubService.WorkerTokenIntrospectResult> inactiveCache;

    @Autowired
    public WorkerTokenIntrospectionService(
            IcmsClient icmsClient,
            @Value("${nvcf.worker.delegated-token.enabled:false}") boolean enabled,
            Clock clock) {
        this(icmsClient, enabled, clock, Ticker.systemTicker());
    }

    /** The ticker drives cache eviction only; expiry decisions use {@code clock}. */
    WorkerTokenIntrospectionService(IcmsClient icmsClient, boolean enabled, Clock clock,
                                    Ticker cacheTicker) {
        this.icmsClient = icmsClient;
        this.enabled = enabled;
        this.clock = clock;
        this.inactiveCache = Caffeine.newBuilder()
                .ticker(cacheTicker)
                .maximumSize(10_000)
                .expireAfterWrite(INACTIVE_CACHE_TTL)
                .build();
        this.cache = Caffeine.newBuilder()
                .ticker(cacheTicker)
                .maximumSize(10_000)
                .expireAfter(new IntrospectionExpiry(clock))
                .build();
    }

    /**
     * Keeps an active result until its token expiry, capped at {@link #CACHE_TTL}. A result
     * without an expiry is evicted at once.
     */
    private static final class IntrospectionExpiry
            implements Expiry<String, IcmsStubService.WorkerTokenIntrospectResult> {
        private final Clock clock;

        IntrospectionExpiry(Clock clock) {
            this.clock = clock;
        }

        @Override
        public long expireAfterCreate(String key, IcmsStubService.WorkerTokenIntrospectResult value,
                                      long currentTime) {
            if (value.getExp() == null) {
                return 0;
            }
            long remainingMs = value.getExp() * 1000L - clock.instant().toEpochMilli();
            long cappedMs = Math.max(0, Math.min(CACHE_TTL.toMillis(), remainingMs));
            return TimeUnit.MILLISECONDS.toNanos(cappedMs);
        }

        @Override
        public long expireAfterUpdate(String key, IcmsStubService.WorkerTokenIntrospectResult value,
                                      long currentTime, long currentDuration) {
            return currentDuration;
        }

        @Override
        public long expireAfterRead(String key, IcmsStubService.WorkerTokenIntrospectResult value,
                                    long currentTime, long currentDuration) {
            return currentDuration;
        }
    }

    public boolean isEnabled() {
        return enabled;
    }

    /**
     * Returns true when the bearer token has the shape of a delegated worker token: a
     * compact JWS whose audience carries the cluster-scoped ICMS prefix. Legacy NVCF
     * worker tokens are JWE blobs and never match. The signature is not verified here;
     * ICMS verifies it during introspection.
     */
    public static boolean isDelegatedToken(String token) {
        if (StringUtils.isBlank(token)) {
            return false;
        }
        try {
            var jwt = JWTParser.parse(token);
            if (!(jwt instanceof SignedJWT)) {
                return false;
            }
            List<String> audience = jwt.getJWTClaimsSet().getAudience();
            return audience != null
                    && audience.stream().anyMatch(a -> a.startsWith(DELEGATED_AUDIENCE_PREFIX));
        } catch (ParseException e) {
            return false;
        }
    }

    /**
     * Introspects a worker token against ICMS. Returns the result with
     * {@code active=true} only when ICMS accepted the token and returned an expiry
     * in the future and the request and function binding; otherwise
     * {@code active=false}. An active result is cached and served only while its expiry
     * is in the future. An explicit inactive answer from ICMS is cached for
     * {@link #INACTIVE_CACHE_TTL}, whatever else it holds. An empty response and an active answer
     * that is incomplete or expired are not cached. A token that fails the local checks
     * ({@link #passesLocalChecks(String)}) is inactive without an ICMS call.
     */
    public IcmsStubService.WorkerTokenIntrospectResult introspect(String rawToken) {
        if (!passesLocalChecks(rawToken)) {
            log.debug("worker token rejected before introspection");
            return inactive(ERROR_REJECTED_LOCALLY);
        }
        var cacheKey = sha256Hex(rawToken);
        var cached = cache.getIfPresent(cacheKey);
        if (cached != null) {
            if (isExpired(cached)) {
                cache.invalidate(cacheKey);
                log.debug("worker token introspection cache entry expired, instance_id={}",
                          cached.getInstanceId());
                return inactive(ERROR_EXPIRED);
            }
            log.debug("worker token introspection cache hit");
            return cached;
        }

        var cachedInactive = inactiveCache.getIfPresent(cacheKey);
        if (cachedInactive != null) {
            log.debug("worker token introspection inactive cache hit");
            return cachedInactive;
        }

        log.debug("calling ICMS to introspect worker token");
        var result = icmsClient.introspectWorkerToken(
                IcmsStubService.WorkerTokenIntrospectRequest.builder().token(rawToken).build());

        if (result == null) {
            log.warn("worker token introspection returned an empty response");
            return inactive(ERROR_EMPTY_RESPONSE);
        }
        if (!result.isActive()) {
            inactiveCache.put(cacheKey, result);
            return result;
        }
        if (result.getExp() == null
                || StringUtils.isBlank(result.getRequestId())
                || StringUtils.isBlank(result.getFunctionId())
                || StringUtils.isBlank(result.getFunctionVersionId())) {
            log.warn("worker token introspection active but missing exp, request or function "
                             + "binding, instance_id={} function_id={} function_version_id={}",
                     result.getInstanceId(), result.getFunctionId(),
                     result.getFunctionVersionId());
            return inactive(ERROR_MISSING_BINDING);
        }
        if (isExpired(result)) {
            log.warn("worker token introspection active but token expired, instance_id={} "
                             + "function_id={} function_version_id={}",
                     result.getInstanceId(), result.getFunctionId(),
                     result.getFunctionVersionId());
            return inactive(ERROR_EXPIRED);
        }
        cache.put(cacheKey, result);
        return result;
    }

    /**
     * Cheap checks that need no key: the size is checked before parsing, then the header must
     * name an RS or ES algorithm, the subject must be a ServiceAccount or SPIFFE ID, {@code exp}
     * must be present and not past by more than {@link #ALLOWED_CLOCK_SKEW}, and the audience
     * must hold exactly one {@code nvcf-icms:} entry.
     */
    boolean passesLocalChecks(String token) {
        if (StringUtils.isBlank(token)
                || token.getBytes(StandardCharsets.UTF_8).length > MAX_TOKEN_BYTES) {
            return false;
        }
        try {
            if (!(JWTParser.parse(token) instanceof SignedJWT jwt)
                    || !SUPPORTED_ALGORITHMS.contains(jwt.getHeader().getAlgorithm())) {
                return false;
            }
            var claims = jwt.getJWTClaimsSet();
            String subject = claims.getSubject();
            if (subject == null
                    || !(subject.startsWith(PSAT_SUBJECT_PREFIX)
                            || subject.startsWith(SPIFFE_SUBJECT_PREFIX))) {
                return false;
            }
            var expiry = claims.getExpirationTime();
            if (expiry == null
                    || !expiry.toInstant().plus(ALLOWED_CLOCK_SKEW).isAfter(clock.instant())) {
                return false;
            }
            List<String> audience = claims.getAudience();
            return audience != null
                    && audience.stream().filter(a -> a != null && a.startsWith(DELEGATED_AUDIENCE_PREFIX))
                            .count() == 1;
        } catch (ParseException e) {
            return false;
        }
    }

    private boolean isExpired(IcmsStubService.WorkerTokenIntrospectResult result) {
        long exp = result.getExp();
        // An expiry that Instant cannot represent is treated as expired, not as an error.
        if (exp < Instant.MIN.getEpochSecond() || exp > Instant.MAX.getEpochSecond()) {
            return true;
        }
        return !Instant.ofEpochSecond(exp).isAfter(clock.instant());
    }

    private static IcmsStubService.WorkerTokenIntrospectResult inactive(String error) {
        return IcmsStubService.WorkerTokenIntrospectResult.builder()
                .active(false)
                .error(error)
                .build();
    }

    private static String sha256Hex(String input) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            var hash = digest.digest(input.getBytes(StandardCharsets.UTF_8));
            var sb = new StringBuilder(hash.length * 2);
            for (byte b : hash) {
                sb.append(String.format("%02x", b));
            }
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }
}
