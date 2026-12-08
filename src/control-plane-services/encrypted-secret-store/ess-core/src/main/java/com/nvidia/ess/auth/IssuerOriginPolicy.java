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
package com.nvidia.ess.auth;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.List;
import java.util.Locale;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * Restricts the origins (scheme://host:port) of authorization issuers and of the JWKS URLs
 * derived from them to {@code ess.auth.allowed-issuer-origins}. An empty list allows any
 * origin. ESS applies it when an authorization is registered and again whenever a stored
 * authorization is used, so rows stored before the list changed are covered too.
 */
@Component
@Slf4j
public class IssuerOriginPolicy {

    public static final String BAD_ORIGIN_METRIC = "ess_authorization_iss_bad_origin";

    private final AuthProperties authProperties;
    private final MeterRegistry meterRegistry;

    public IssuerOriginPolicy(AuthProperties authProperties, MeterRegistry meterRegistry) {
        this.authProperties = authProperties;
        this.meterRegistry = meterRegistry;
    }

    /** Whether the origin of an absolute URL with a host is allowed. */
    public boolean allows(URI uri) {
        List<String> allowedOrigins = authProperties.getAllowedIssuerOrigins();
        if (allowedOrigins == null || allowedOrigins.isEmpty()) {
            return true;
        }
        String origin = origin(uri);
        return origin != null && allowedOrigins.stream()
                .map(IssuerOriginPolicy::normalizeOrigin)
                .anyMatch(origin::equals);
    }

    /**
     * Whether a stored authorization may be used: both its issuer and its JWKS URL must have an
     * allowed origin. A refusal is logged and counted in {@value #BAD_ORIGIN_METRIC}.
     */
    public boolean allowsStored(String iss, String jwksUrl) {
        List<String> allowedOrigins = authProperties.getAllowedIssuerOrigins();
        if (allowedOrigins == null || allowedOrigins.isEmpty()) {
            return true;
        }
        for (String url : new String[] {iss, jwksUrl}) {
            URI uri = parse(url);
            if (uri == null || !allows(uri)) {
                recordBadOrigin(url, uri);
                return false;
            }
        }
        return true;
    }

    private void recordBadOrigin(String url, URI uri) {
        String scheme = uri == null || uri.getScheme() == null
                ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        String host = uri == null || uri.getHost() == null ? "" : hostAndPort(scheme, uri);
        log.error("stored authorization URL {} rejected: origin is not an allowed issuer origin", url);
        Counter.builder(BAD_ORIGIN_METRIC)
                .tag("iss_scheme", scheme)
                .tag("iss_host", host)
                .description("count of stored authorizations refused because their issuer or JWKS "
                        + "origin is not in ess.auth.allowed-issuer-origins")
                .register(meterRegistry)
                .increment();
    }

    private static URI parse(String url) {
        try {
            return url == null ? null : new URI(url);
        } catch (URISyntaxException e) {
            return null;
        }
    }

    private static String normalizeOrigin(String configured) {
        URI uri = parse(configured.trim());
        String origin = uri == null ? null : origin(uri);
        return origin == null ? "" : origin;
    }

    private static String origin(URI uri) {
        if (uri.getScheme() == null || uri.getHost() == null) {
            return null;
        }
        String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
        return scheme + "://" + hostAndPort(scheme, uri);
    }

    private static String hostAndPort(String scheme, URI uri) {
        int port = uri.getPort() != -1 ? uri.getPort() : (scheme.equals("https") ? 443 : 80);
        return uri.getHost().toLowerCase(Locale.ROOT) + ":" + port;
    }
}
