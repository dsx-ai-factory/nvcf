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
package com.nvidia.nvcf.configuration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.ECDSASigner;
import com.nimbusds.jose.jwk.Curve;
import com.nimbusds.jose.jwk.ECKey;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.gen.ECKeyGenerator;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.nvidia.nvcf.configuration.TrustedJwtIssuerProperties.TrustedIssuer;
import com.nvidia.nvcf.service.apikeys.ApiKeyValidationResult;
import com.nvidia.nvcf.service.apikeys.ApiKeysService;
import com.sun.net.httpserver.HttpServer;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.security.authentication.AuthenticationManagerResolver;
import org.springframework.security.authentication.AuthenticationServiceException;
import org.springframework.security.core.Authentication;
import org.springframework.security.oauth2.server.resource.InvalidBearerTokenException;
import org.springframework.security.oauth2.server.resource.authentication.BearerTokenAuthenticationToken;

// Closed JWKS ports: AuthenticationServiceException = routed, InvalidBearerTokenException = not.
class JwtAuthManagerConfigurationTest {

    private static final String PRIMARY_ISS = "http://api.nvcf.svc.cluster.local";
    private static final String PRIMARY_JWKS = "http://127.0.0.1:1/nvcf-api/jwks";
    private static final String EXTERNAL_ISS = "https://idp.example.com";
    private static final String EXTERNAL_JWKS = "http://127.0.0.1:1/idp/jwks";
    private static final String UNKNOWN_ISS = "https://attacker.example.com";

    private static ECKey signingKey;

    private final ApiKeysService apiKeysService = mock(ApiKeysService.class);
    private final JwtAuthManagerConfiguration jwtAuthManagerConfiguration =
            new JwtAuthManagerConfiguration(PRIMARY_ISS, PRIMARY_JWKS, "ES256",
                                            new TrustedJwtIssuerProperties());

    @BeforeAll
    static void generateSigningKey() throws Exception {
        signingKey = new ECKeyGenerator(Curve.P_256).keyID("test").generate();
    }

    @Test
    void registersThePrimaryIssuer() {
        var entry = jwtAuthManagerConfiguration.jwtAuthManager();

        assertThat(entry.issuer()).isEqualTo(PRIMARY_ISS);
        assertThat(entry.authenticationManager()).isNotNull();
    }

    @Test
    void routesTokensFromThePrimaryIssuerToAManager() {
        var resolver = resolver(properties());

        assertThatThrownBy(() -> authenticate(resolver, PRIMARY_ISS))
                .isInstanceOf(AuthenticationServiceException.class);
    }

    @Test
    void routesTokensFromEveryConfiguredTrustedIssuerToAManager() {
        var resolver = resolver(properties(trustedIssuer(EXTERNAL_ISS, EXTERNAL_JWKS)));

        assertThatThrownBy(() -> authenticate(resolver, EXTERNAL_ISS))
                .isInstanceOf(AuthenticationServiceException.class);
        assertThatThrownBy(() -> authenticate(resolver, PRIMARY_ISS))
                .isInstanceOf(AuthenticationServiceException.class);
    }

    @Test
    void rejectsTokensFromAnIssuerThatIsNotConfigured() {
        var resolver = resolver(properties(trustedIssuer(EXTERNAL_ISS, EXTERNAL_JWKS)));

        assertThatThrownBy(() -> authenticate(resolver, UNKNOWN_ISS))
                .isInstanceOf(InvalidBearerTokenException.class)
                .hasMessage("Invalid issuer");
    }

    @Test
    void skipsEntriesMissingIssuerOrJwkSetUri() {
        var resolver = resolver(properties(
                trustedIssuer(EXTERNAL_ISS, null),
                trustedIssuer("  ", EXTERNAL_JWKS)));

        assertThatThrownBy(() -> authenticate(resolver, EXTERNAL_ISS))
                .isInstanceOf(InvalidBearerTokenException.class)
                .hasMessage("Invalid issuer");
    }

    @Test
    void apiKeysBypassTheJwtResolver() {
        var apiKey = "nvapi-secret";
        when(apiKeysService.resolveNCAIdFromApiKey(apiKey)).thenReturn(new ApiKeyValidationResult(
                true, "nca-id", "nca-id", "owner-id",
                new ApiKeyValidationResult.Policy(List.of(), List.of("read"), "nvcf")));
        var resolver = resolver(properties());
        var request = new MockHttpServletRequest();
        request.addHeader(HttpHeaders.AUTHORIZATION, "Bearer " + apiKey);

        Authentication authentication = resolver.resolve(request)
                .authenticate(new BearerTokenAuthenticationToken(apiKey));

        assertThat(authentication.getName()).isEqualTo("owner-id");
    }

    @Test
    void rejectsAnInvalidSignatureAlgorithm() {
        assertThatThrownBy(() ->
                new JwtAuthManagerConfiguration(PRIMARY_ISS, PRIMARY_JWKS, "NOT_AN_ALGORITHM",
                                                new TrustedJwtIssuerProperties()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void acceptsAnyAudienceWhenNoneIsConfigured() throws Exception {
        try (var jwks = JwksServer.start(signingKey)) {
            var entry = trustedIssuer(EXTERNAL_ISS, jwks.uri());
            var resolver = resolver(properties(entry));

            assertThat(authenticate(resolver, EXTERNAL_ISS, "some-other-service").getName())
                    .isEqualTo("someone");
        }
    }

    @Test
    void trustedIssuerRejectsTokensForAnotherAudience() throws Exception {
        try (var jwks = JwksServer.start(signingKey)) {
            var entry = trustedIssuer(EXTERNAL_ISS, jwks.uri());
            entry.setAudiences(List.of("nvcf-api"));
            var resolver = resolver(properties(entry));

            assertThatThrownBy(() -> authenticate(resolver, EXTERNAL_ISS, "some-other-service"))
                    .isInstanceOf(InvalidBearerTokenException.class);
            assertThatThrownBy(() -> authenticate(resolver, EXTERNAL_ISS))
                    .isInstanceOf(InvalidBearerTokenException.class);
            assertThat(authenticate(resolver, EXTERNAL_ISS, "some-other-service", "nvcf-api")
                               .getName())
                    .isEqualTo("someone");
        }
    }

    @Test
    void primaryIssuerAudiencesSetAfterStartupApplyWhenTheResolverIsRebuilt() throws Exception {
        try (var jwks = JwksServer.start(signingKey)) {
            var properties = properties();
            var configuration = new JwtAuthManagerConfiguration(
                    PRIMARY_ISS, jwks.uri(), "ES256", properties);
            var startupEntry = configuration.jwtAuthManager();
            properties.setAudiences(List.of("nvcf-api"));
            var resolver = new AuthManagerResolverConfiguration(
                    List.of(startupEntry), apiKeysService, configuration, properties)
                    .authenticationManagerResolver();

            assertThatThrownBy(() -> authenticate(resolver, PRIMARY_ISS, "some-other-service"))
                    .isInstanceOf(InvalidBearerTokenException.class);
            assertThat(authenticate(resolver, PRIMARY_ISS, "nvcf-api").getName())
                    .isEqualTo("someone");
        }
    }

    @Test
    void reportsIssuersWithoutAudienceValidation() {
        io.micrometer.core.instrument.Metrics.addRegistry(
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        JwtAuthManagerConfiguration.jwtValidator("https://open.example.com", List.of());
        JwtAuthManagerConfiguration.jwtValidator("https://closed.example.com", List.of("aud"));

        assertThat(gauge("https://open.example.com")).isEqualTo(1.0);
        assertThat(gauge("https://closed.example.com")).isEqualTo(0.0);
    }

    private static double gauge(String issuer) {
        return io.micrometer.core.instrument.Metrics.globalRegistry
                .get(JwtAuthManagerConfiguration.METRIC_AUDIENCE_VALIDATION_DISABLED)
                .tag("issuer", issuer)
                .gauge()
                .value();
    }

    @Test
    void primaryIssuerRejectsTokensForAnotherAudience() throws Exception {
        try (var jwks = JwksServer.start(signingKey)) {
            var properties = properties();
            properties.setAudiences(List.of("nvcf-api"));
            var configuration = new JwtAuthManagerConfiguration(
                    PRIMARY_ISS, jwks.uri(), "ES256", properties);
            var resolver = new AuthManagerResolverConfiguration(
                    List.of(configuration.jwtAuthManager()),
                    apiKeysService, configuration, properties)
                    .authenticationManagerResolver();

            assertThatThrownBy(() -> authenticate(resolver, PRIMARY_ISS, "some-other-service"))
                    .isInstanceOf(InvalidBearerTokenException.class);
            assertThat(authenticate(resolver, PRIMARY_ISS, "nvcf-api").getName())
                    .isEqualTo("someone");
        }
    }

    private AuthenticationManagerResolver<HttpServletRequest> resolver(
            TrustedJwtIssuerProperties properties) {
        return new AuthManagerResolverConfiguration(
                List.of(jwtAuthManagerConfiguration.jwtAuthManager()),
                apiKeysService, jwtAuthManagerConfiguration, properties)
                .authenticationManagerResolver();
    }

    private static Authentication authenticate(
            AuthenticationManagerResolver<HttpServletRequest> resolver,
            String issuer,
            String... audiences) {
        var token = signedToken(issuer, audiences);
        var request = new MockHttpServletRequest();
        request.addHeader(HttpHeaders.AUTHORIZATION, "Bearer " + token);
        return resolver.resolve(request).authenticate(new BearerTokenAuthenticationToken(token));
    }

    private static String signedToken(String issuer, String... audiences) {
        try {
            var jwt = new SignedJWT(
                    new JWSHeader.Builder(JWSAlgorithm.ES256).keyID(signingKey.getKeyID()).build(),
                    new JWTClaimsSet.Builder()
                            .issuer(issuer)
                            .subject("someone")
                            .audience(List.of(audiences))
                            .expirationTime(new Date(System.currentTimeMillis() + 60_000))
                            .build());
            jwt.sign(new ECDSASigner(signingKey));
            return jwt.serialize();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static TrustedJwtIssuerProperties properties(TrustedIssuer... entries) {
        var properties = new TrustedJwtIssuerProperties();
        properties.setTrustedIssuers(List.of(entries));
        return properties;
    }

    private static TrustedIssuer trustedIssuer(String issuerUri, String jwkSetUri) {
        var entry = new TrustedIssuer();
        entry.setIssuerUri(issuerUri);
        entry.setJwkSetUri(jwkSetUri);
        return entry;
    }

    private record JwksServer(HttpServer server) implements AutoCloseable {

        static JwksServer start(ECKey key) throws IOException {
            var body = new JWKSet(key.toPublicJWK()).toString().getBytes(StandardCharsets.UTF_8);
            var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/jwks", exchange -> {
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                try (var out = exchange.getResponseBody()) {
                    out.write(body);
                }
            });
            server.start();
            return new JwksServer(server);
        }

        String uri() {
            return "http://127.0.0.1:" + server.getAddress().getPort() + "/jwks";
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
