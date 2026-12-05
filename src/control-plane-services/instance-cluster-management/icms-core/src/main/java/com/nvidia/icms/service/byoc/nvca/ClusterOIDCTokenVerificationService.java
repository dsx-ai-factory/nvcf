/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */
package com.nvidia.icms.service.byoc.nvca;

import com.nvidia.icms.configuration.security.AuthManagerResolverConfiguration;
import com.nvidia.icms.configuration.security.JwtSizeLimitFilter;
import com.nvidia.icms.outbound.cassandra.byoc.entity.ClusterEntity;
import com.nvidia.icms.util.AuthUtils;
import java.nio.charset.StandardCharsets;
import java.text.ParseException;
import java.util.List;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtClaimNames;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.stereotype.Service;

/**
 * Shared verification pipeline for PSAT / SPIFFE NVCA tokens.
 *
 * <p>Both {@code POST /v1/nvca/tokens/introspect} / {@code POST /v1/si/oidc/tokens/introspect}
 * (RFC 7662, consumed by ReVal)
 * and {@code POST /v1/nvca/nats-authorize} / {@code POST /v1/si/oidc/nats-authorize}
 * (NATS auth-callout webhook contract,
 * consumed by the {@code webhook} plugin in {@code nvcf-nats-auth-callout-service})
 * run a token through this service so that subject/audience rules, JWKS
 * lookup, and signature verification stay consistent across both surfaces.</p>
 *
 * <p>Returns a discriminated {@link Outcome} rather than throwing on verification
 * failure, because the two callers render failure differently — introspect
 * returns {@code active=false} at HTTP 200, while nats-authorize returns 4xx
 * to signal the auth-callout webhook plugin that the request is unauthorized.</p>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ClusterOIDCTokenVerificationService {

    private final AuthManagerResolverConfiguration authManagerResolver;
    private final ClusterOidcIdentityService clusterOidcIdentityService;

    /**
     * Verify a raw JWT string (no {@code Bearer } prefix).
     *
     * @param token the compact-serialized JWT
     * @return verification outcome (see {@link Outcome})
     */
    public Outcome verify(String token) {
        return verifyWithDecoder(token,
                cluster -> authManagerResolver.buildJwtDecoderFromJwks(cluster.getJwks()));
    }

    /**
     * Verify a delegated worker JWT with a caller-chosen subject validator (worker tokens use
     * {@link com.nvidia.icms.configuration.security.AuthManagerResolverConfiguration#workerSubjectValidator()}).
     * Signature, timestamp and audience checks are those of {@link #verify(String)}. In addition,
     * {@code iss} must equal the cluster's registered OIDC issuer (a cluster without one is
     * rejected), and the audience must hold exactly one {@code nvcf-icms:} entry.
     */
    public Outcome verify(String token, OAuth2TokenValidator<Jwt> subjectValidator) {
        return verifyWithDecoder(token,
                cluster -> authManagerResolver.buildJwtDecoderFromJwks(cluster.getJwks(),
                        new DelegatingOAuth2TokenValidator<>(
                                subjectValidator,
                                registeredIssuerValidator(cluster.getOidcIssuer()),
                                singleClusterAudienceValidator())));
    }

    /** Exact match of {@code iss} against the cluster's registered issuer, as NVCA calls require. */
    static OAuth2TokenValidator<Jwt> registeredIssuerValidator(String registeredIssuer) {
        return jwt -> {
            if (StringUtils.isBlank(registeredIssuer)) {
                return OAuth2TokenValidatorResult.failure(
                        new OAuth2Error("invalid_token", "Cluster has no registered OIDC issuer", null));
            }
            if (!registeredIssuer.equals(jwt.getClaimAsString(JwtClaimNames.ISS))) {
                return OAuth2TokenValidatorResult.failure(
                        new OAuth2Error("invalid_token", "Issuer does not match the cluster's registered issuer",
                                null));
            }
            return OAuth2TokenValidatorResult.success();
        };
    }

    /** Exactly one {@code nvcf-icms:} audience entry; a repeated entry for the same cluster is rejected. */
    static OAuth2TokenValidator<Jwt> singleClusterAudienceValidator() {
        return jwt -> {
            List<String> audiences = jwt.getAudience();
            long clusterEntries = audiences == null ? 0 : audiences.stream()
                    .filter(aud -> aud != null && aud.startsWith(AuthUtils.PSAT_AUDIENCE_PREFIX))
                    .count();
            if (clusterEntries != 1) {
                return OAuth2TokenValidatorResult.failure(
                        new OAuth2Error("invalid_token",
                                "Token audience must contain exactly one nvcf-icms:{clusterId} entry", null));
            }
            return OAuth2TokenValidatorResult.success();
        };
    }

    @FunctionalInterface
    private interface DecoderFactory {
        JwtDecoder build(ClusterEntity cluster) throws ParseException;
    }

    private Outcome verifyWithDecoder(String token, DecoderFactory decoderFactory) {
        if (token == null || token.isBlank()) {
            return Outcome.reject(RejectReason.MISSING_TOKEN, "token is required");
        }
        if (token.getBytes(StandardCharsets.UTF_8).length > JwtSizeLimitFilter.MAX_JWT_SIZE) {
            return Outcome.reject(RejectReason.TOKEN_TOO_LARGE,
                    "JWT exceeds " + JwtSizeLimitFilter.MAX_JWT_SIZE + " byte limit");
        }

        // Unsigned parse of the audience to pick the right JWKS. Any signature
        // error surfaces below when the decoder runs against that JWKS.
        String clusterIdFromAud = AuthManagerResolverConfiguration.extractClusterIdFromAudience(
                "Bearer " + token);
        if (clusterIdFromAud == null) {
            return Outcome.reject(RejectReason.INVALID_AUDIENCE,
                    "Audience must contain cluster ID in format nvcf-icms:{clusterId}");
        }

        Optional<ClusterEntity> cluster = clusterOidcIdentityService.findByClusterId(clusterIdFromAud);
        if (cluster.isEmpty() || cluster.get().getJwks() == null || cluster.get().getJwks().isBlank()) {
            // Do not echo the audience value back to unauthenticated callers —
            // that would let anyone enumerate registered clusters by varying
            // the aud claim and watching the response text. The clusterId is
            // only on the server-side log.
            log.debug("verify: no cluster with valid JWKS for clusterIdFromAud={}", clusterIdFromAud);
            return Outcome.reject(RejectReason.UNKNOWN_CLUSTER,
                    "No cluster found with valid JWKS for the provided audience");
        }

        try {
            JwtDecoder decoder = decoderFactory.build(cluster.get());
            Jwt jwt = decoder.decode(token);
            return Outcome.active(jwt, clusterIdFromAud);
        } catch (Exception e) {
            // Full exception (key selector / parse internals) goes to the log for
            // operators; the caller-facing error is generic to avoid leaking
            // algorithm / JWK-parse detail.
            log.debug("Token verification failed for cluster {}", clusterIdFromAud, e);
            return Outcome.reject(RejectReason.SIGNATURE_INVALID, "JWT verification failed");
        }
    }

    /** Result of {@link #verify(String)}. Exactly one of {@code jwt} or {@code reason} is set. */
    public static final class Outcome {
        private final Jwt jwt;
        private final String clusterId;
        private final RejectReason reason;
        private final String errorMessage;

        private Outcome(Jwt jwt, String clusterId, RejectReason reason, String errorMessage) {
            this.jwt = jwt;
            this.clusterId = clusterId;
            this.reason = reason;
            this.errorMessage = errorMessage;
        }

        public static Outcome active(Jwt jwt, String clusterId) {
            return new Outcome(jwt, clusterId, null, null);
        }

        public static Outcome reject(RejectReason reason, String message) {
            return new Outcome(null, null, reason, message);
        }

        public boolean isActive() { return jwt != null; }
        public Jwt getJwt() { return jwt; }
        public String getClusterId() { return clusterId; }
        public RejectReason getReason() { return reason; }
        public String getErrorMessage() { return errorMessage; }
    }

    /** Why a token was rejected. Callers map to HTTP status codes. */
    public enum RejectReason {
        MISSING_TOKEN,
        TOKEN_TOO_LARGE,
        INVALID_AUDIENCE,
        UNKNOWN_CLUSTER,
        SIGNATURE_INVALID
    }
}
