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
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * Calls the ICMS worker token introspection endpoint (RFC 7662) and caches
 * active results keyed on a SHA-256 digest of the raw token. Active results are
 * evicted after min(token exp, 15 minutes). Active results that are expired, carry an
 * out-of-range expiry, lack the token expiry, request or function binding, or carry
 * function IDs that are not UUIDs, are never cached and are returned as inactive. An
 * empty response is also returned as inactive and not cached.
 *
 * <p>An inactive result from ICMS is cached for a short time ({@link #INACTIVE_CACHE_TTL}),
 * so a worker that keeps retrying a rejected token does not cost one ICMS call per
 * attempt; ICMS limits introspection per caller, and all NVCF API replicas share that
 * budget. The TTL stays short because a token can turn active once ICMS records the
 * worker's identity. Errors calling ICMS are never cached. Both caches are bounded, and a
 * caller that varies the token on every request is not slowed down by this cache.</p>
 */
@Slf4j
@Service
public class WorkerTokenIntrospectionService {

    static final Duration CACHE_TTL = Duration.ofMinutes(15);
    static final Duration INACTIVE_CACHE_TTL = Duration.ofSeconds(10);
    static final String ERROR_MISSING_BINDING = "introspection response missing binding";
    static final String ERROR_EXPIRED = "worker token expired";
    static final String ERROR_INVALID_EXPIRY = "introspection response expiry out of range";
    static final String ERROR_MALFORMED_BINDING = "introspection response binding malformed";
    static final String ERROR_EMPTY_RESPONSE = "introspection response empty";
    /** Largest epoch second a protobuf Timestamp can carry (9999-12-31T23:59:59Z). */
    static final long MAX_EXP_EPOCH_SECONDS = 253_402_300_799L;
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
                .expireAfter(new Expiry<String, IcmsStubService.WorkerTokenIntrospectResult>() {
                    @Override
                    public long expireAfterCreate(
                            String key, IcmsStubService.WorkerTokenIntrospectResult value,
                            long currentTime) {
                        if (value.getExp() == null) {
                            return 0;
                        }
                        long remainingMs = value.getExp() * 1000L - clock.instant().toEpochMilli();
                        long cappedMs = Math.max(0, Math.min(CACHE_TTL.toMillis(), remainingMs));
                        return TimeUnit.MILLISECONDS.toNanos(cappedMs);
                    }

                    @Override
                    public long expireAfterUpdate(
                            String key, IcmsStubService.WorkerTokenIntrospectResult value,
                            long currentTime, long currentDuration) {
                        return currentDuration;
                    }

                    @Override
                    public long expireAfterRead(
                            String key, IcmsStubService.WorkerTokenIntrospectResult value,
                            long currentTime, long currentDuration) {
                        return currentDuration;
                    }
                })
                .build();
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
     * {@code active=false}. Only active results are cached, and a cached result is
     * served only while its expiry is in the future.
     */
    public IcmsStubService.WorkerTokenIntrospectResult introspect(String rawToken) {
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
        if (!isUuid(result.getFunctionId()) || !isUuid(result.getFunctionVersionId())) {
            log.warn("worker token introspection active but function binding is not a UUID, "
                             + "instance_id={} function_id={} function_version_id={}",
                     result.getInstanceId(), result.getFunctionId(),
                     result.getFunctionVersionId());
            return inactive(ERROR_MALFORMED_BINDING);
        }
        if (result.getExp() <= 0 || result.getExp() > MAX_EXP_EPOCH_SECONDS) {
            log.warn("worker token introspection active but expiry out of range, exp={} "
                             + "instance_id={} function_id={} function_version_id={}",
                     result.getExp(), result.getInstanceId(), result.getFunctionId(),
                     result.getFunctionVersionId());
            return inactive(ERROR_INVALID_EXPIRY);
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

    private static boolean isUuid(String value) {
        try {
            UUID.fromString(value);
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private boolean isExpired(IcmsStubService.WorkerTokenIntrospectResult result) {
        return !Instant.ofEpochSecond(result.getExp()).isAfter(clock.instant());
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
