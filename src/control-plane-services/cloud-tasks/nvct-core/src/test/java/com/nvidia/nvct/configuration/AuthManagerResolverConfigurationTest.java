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
package com.nvidia.nvct.configuration;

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
import com.nvidia.nvct.configuration.TrustedJwtIssuerProperties.TrustedIssuer;
import com.nvidia.nvct.service.apikeys.ApiKeyValidationResult;
import com.nvidia.nvct.service.apikeys.ApiKeysService;
import com.sun.net.httpserver.HttpServer;
import jakarta.servlet.http.HttpServletRequest;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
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
class AuthManagerResolverConfigurationTest {

    private static final String PRIMARY_ISS = "http://nvct-api.nvcf.svc.cluster.local";
    private static final String PRIMARY_JWKS = "http://127.0.0.1:1/nvct-api/jwks";
    private static final String EXTERNAL_ISS = "https://idp.example.com";
    private static final String EXTERNAL_JWKS = "http://127.0.0.1:1/idp/jwks";
    private static final String UNKNOWN_ISS = "https://attacker.example.com";

    private static ECKey signingKey;
    private static HttpServer jwksServer;
    private static String servedJwks;

    private final ApiKeysService apiKeysService = mock(ApiKeysService.class);

    @BeforeAll
    static void generateSigningKey() throws Exception {
        signingKey = new ECKeyGenerator(Curve.P_256).keyID("test").generate();
        var body = new JWKSet(signingKey.toPublicJWK()).toString().getBytes(StandardCharsets.UTF_8);
        jwksServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        jwksServer.createContext("/jwks", exchange -> {
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (var out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        jwksServer.start();
        servedJwks = "http://127.0.0.1:" + jwksServer.getAddress().getPort() + "/jwks";
    }

    @AfterAll
    static void stopJwksServer() {
        jwksServer.stop(0);
    }

    @Test
    void acceptsAnyAudienceWhenNoneIsConfigured() {
        var resolver = resolver(servedJwks, properties());

        var authentication = authenticate(resolver, PRIMARY_ISS, List.of("other-service"));

        assertThat(authentication.isAuthenticated()).isTrue();
    }

    @Test
    void rejectsPrimaryIssuerTokensForAnotherAudienceWhenAudiencesAreConfigured() {
        var properties = properties();
        properties.setAudiences(List.of("nvct-api"));
        var resolver = resolver(servedJwks, properties);

        assertThatThrownBy(() -> authenticate(resolver, PRIMARY_ISS, List.of("other-service")))
                .isInstanceOf(InvalidBearerTokenException.class);
        assertThatThrownBy(() -> authenticate(resolver, PRIMARY_ISS, List.of()))
                .isInstanceOf(InvalidBearerTokenException.class);
        assertThat(authenticate(resolver, PRIMARY_ISS, List.of("client", "nvct-api"))
                           .isAuthenticated()).isTrue();
    }

    @Test
    void appliesEachTrustedIssuersOwnAudiences() {
        var entry = trustedIssuer(EXTERNAL_ISS, servedJwks);
        entry.setAudiences(List.of("nvct-external"));
        var properties = properties(entry);
        properties.setAudiences(List.of("nvct-api"));
        var resolver = resolver(servedJwks, properties);

        assertThatThrownBy(() -> authenticate(resolver, EXTERNAL_ISS, List.of("nvct-api")))
                .isInstanceOf(InvalidBearerTokenException.class);
        assertThat(authenticate(resolver, EXTERNAL_ISS, List.of("nvct-external"))
                           .isAuthenticated()).isTrue();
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
                new ApiKeyValidationResult.Policy(List.of(), List.of("read"), "nvct")));
        var resolver = resolver(properties());
        var request = new MockHttpServletRequest();
        request.addHeader(HttpHeaders.AUTHORIZATION, "Bearer " + apiKey);

        Authentication authentication = resolver.resolve(request)
                .authenticate(new BearerTokenAuthenticationToken(apiKey));

        assertThat(authentication.getName()).isEqualTo("owner-id");
    }

    @Test
    void rejectsAnInvalidSignatureAlgorithm() {
        assertThatThrownBy(() -> new AuthManagerResolverConfiguration(
                apiKeysService, "NOT_AN_ALGORITHM", PRIMARY_ISS, PRIMARY_JWKS, properties()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private AuthenticationManagerResolver<HttpServletRequest> resolver(
            TrustedJwtIssuerProperties properties) {
        return resolver(PRIMARY_JWKS, properties);
    }

    private AuthenticationManagerResolver<HttpServletRequest> resolver(
            String primaryJwks, TrustedJwtIssuerProperties properties) {
        return new AuthManagerResolverConfiguration(
                apiKeysService, "ES256", PRIMARY_ISS, primaryJwks, properties)
                .authenticationManagerResolver();
    }

    private static Authentication authenticate(
            AuthenticationManagerResolver<HttpServletRequest> resolver, String issuer) {
        return authenticate(resolver, issuer, null);
    }

    private static Authentication authenticate(
            AuthenticationManagerResolver<HttpServletRequest> resolver,
            String issuer,
            List<String> audience) {
        var token = signedToken(issuer, audience);
        var request = new MockHttpServletRequest();
        request.addHeader(HttpHeaders.AUTHORIZATION, "Bearer " + token);
        return resolver.resolve(request).authenticate(new BearerTokenAuthenticationToken(token));
    }

    private static String signedToken(String issuer, List<String> audience) {
        try {
            var jwt = new SignedJWT(
                    new JWSHeader.Builder(JWSAlgorithm.ES256).keyID(signingKey.getKeyID()).build(),
                    new JWTClaimsSet.Builder()
                            .issuer(issuer)
                            .subject("someone")
                            .audience(audience)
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
}
