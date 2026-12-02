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

import static org.springframework.security.oauth2.core.OAuth2ErrorCodes.INVALID_TOKEN;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.authentication.AuthenticationManager;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jose.jws.SignatureAlgorithm;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationProvider;
import org.springframework.util.CollectionUtils;

@Slf4j
@Configuration(proxyBeanMethods = false)
public class JwtAuthManagerConfiguration {

    private final String issuerUri;
    private final String jwkSetUri;
    private final SignatureAlgorithm jwsAlgorithm;
    private final List<String> audiences;

    public JwtAuthManagerConfiguration(
            @Value("${spring.security.oauth2.resourceserver.jwt.issuer-uri}") String issuerUri,
            @Value("${spring.security.oauth2.resourceserver.jwt.jwk-set-uri}") String jwkSetUri,
            @Value("${spring.security.oauth2.resourceserver.jwt.jws-algorithms}") String jwsAlgorithm,
            TrustedJwtIssuerProperties jwtProperties) {
        this.issuerUri = issuerUri;
        this.jwkSetUri = jwkSetUri;
        this.jwsAlgorithm = SignatureAlgorithm.valueOf(jwsAlgorithm); // Fail-fast if invalid.
        this.audiences = List.copyOf(jwtProperties.getAudiences());
    }

    @Bean
    IssuerAuthenticationManagerEntry jwtAuthManager() {
        return new IssuerAuthenticationManagerEntry(
                issuerUri, jwtAuthenticationManager(issuerUri, jwkSetUri, audiences));
    }

    // Package-private: reused by AuthManagerResolverConfiguration for each trusted issuer.
    AuthenticationManager jwtAuthenticationManager(
            String issuer, String jwkSet, List<String> acceptedAudiences) {
        var provider = new JwtAuthenticationProvider(
                jwtDecoder(issuer, jwkSet, acceptedAudiences));
        provider.setJwtAuthenticationConverter(jwtAuthenticationConverter());
        return provider::authenticate;
    }

    private JwtDecoder jwtDecoder(String issuer, String jwkSet, List<String> acceptedAudiences) {
        var decoder = NimbusJwtDecoder
                .withJwkSetUri(jwkSet)
                .jwsAlgorithm(jwsAlgorithm)
                .build();
        decoder.setJwtValidator(jwtValidator(issuer, acceptedAudiences));
        return decoder;
    }

    static OAuth2TokenValidator<Jwt> jwtValidator(String issuer, List<String> acceptedAudiences) {
        var issuerValidator = JwtValidators.createDefaultWithIssuer(issuer);
        if (acceptedAudiences == null || acceptedAudiences.isEmpty()) {
            log.warn("JWT audience validation is off for issuer '{}'; configure accepted "
                             + "audiences to enable it", issuer);
            return issuerValidator;
        }
        var accepted = Set.copyOf(acceptedAudiences);
        OAuth2TokenValidator<Jwt> audienceValidator = jwt -> {
            var tokenAudiences = jwt.getAudience();
            if (tokenAudiences != null && tokenAudiences.stream().anyMatch(accepted::contains)) {
                return OAuth2TokenValidatorResult.success();
            }
            return OAuth2TokenValidatorResult.failure(new OAuth2Error(
                    INVALID_TOKEN, "The token audience is not accepted", null));
        };
        return new DelegatingOAuth2TokenValidator<>(issuerValidator, audienceValidator);
    }

    private JwtAuthenticationConverter jwtAuthenticationConverter() {
        var converter = new JwtAuthenticationConverter();
        converter.setJwtGrantedAuthoritiesConverter(jwt -> {
            var scopes = jwt.getClaimAsStringList("scopes");
            if (CollectionUtils.isEmpty(scopes)) {
                return Collections.emptyList();
            }
            return scopes.stream()
                    .map(SimpleGrantedAuthority::new)
                    .map(GrantedAuthority.class::cast)
                    .toList();
        });
        return converter;
    }
}
