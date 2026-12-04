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
package com.nvidia.ess.auth.jwk;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.KeyUse;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nvidia.boot.exceptions.UnauthorizedException;
import com.nvidia.ess.auth.AuthProperties;
import com.nvidia.ess.telemetry.TelemetryComponents;
import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.test.StepVerifier;

class JwksUrlPolicyTest {

    @ParameterizedTest
    @ValueSource(strings = {"127.0.0.1", "127.1.2.3", "::1", "169.254.169.254",
            "fd00:ec2::254", "fd00:ec2:0:0:0:0:0:254", "fd00:ec2::254%0", "fe80::1", "fe80::1%1",
            "0.0.0.0", "::", "::ffff:169.254.169.254", "::ffff:127.0.0.1", "64:ff9b::a9fe:a9fe",
            "100.100.100.200", "::ffff:100.100.100.200", "64:ff9b::6464:64c8",
            // The rest of the AWS-reserved fd00:ec2::/32: DNS, NTP, Pod Identity, KMS.
            "fd00:ec2::253", "fd00:ec2::123", "fd00:ec2::23", "fd00:ec2::250",
            "fd00:ec2:ffff:ffff:ffff:ffff:ffff:ffff"})
    void rejectsHostsThatResolveToInternalAddresses(String address) {
        var policy = new JwksUrlPolicy(false, host -> new InetAddress[] {
                InetAddress.getByName(address)});

        assertThatThrownBy(() -> policy.check("https://idp.example/.well-known/jwks.json"))
                .isInstanceOf(UnauthorizedException.class);
    }

    // URI.getHost() keeps the brackets of an IPv6 literal and InetAddress.getAllByName accepts
    // them. If it did not, the lookup would fail with UnknownHostException and check() would
    // let these URLs through.
    @ParameterizedTest
    @ValueSource(strings = {"http://[fd00:ec2::254%250]/jwks", "http://[fd00:ec2::253]/jwks",
            "http://[::ffff:a9fe:a9fe]/jwks", "http://[64:ff9b::a9fe:a9fe]:8080/jwks",
            "http://[0:0:0:0:0:0:0:1]/jwks"})
    void rejectsBlockedIpv6LiteralsInTheUrl(String url) {
        var policy = new JwksUrlPolicy(false, InetAddress::getAllByName);

        assertThatThrownBy(() -> policy.check(url)).isInstanceOf(UnauthorizedException.class);
    }

    // The JDK cannot resolve an unknown named zone, while the HTTP client drops the zone and
    // connects to the literal, so these must be rejected rather than skipped.
    @ParameterizedTest
    @ValueSource(strings = {"http://[::1%doesnotexist]/jwks", "http://[fd00:ec2::254%x]/jwks",
            "http://[::ffff:169.254.169.254%x]/jwks", "http://[fe80::1%doesnotexist]:8080/jwks",
            "http://[2001:db8::1%doesnotexist]/jwks"})
    void rejectsZoneScopedLiterals(String url) {
        var policy = new JwksUrlPolicy(true, InetAddress::getAllByName);

        assertThatThrownBy(() -> policy.check(url)).isInstanceOf(UnauthorizedException.class);
    }

    @Test
    void failsClosedWhenTheHostDoesNotResolve() {
        var policy = new JwksUrlPolicy(false, host -> {
            throw new java.net.UnknownHostException(host);
        });

        assertThatThrownBy(() -> policy.check("https://idp.example/jwks"))
                .isInstanceOf(UnauthorizedException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"::ffff:0:0/96", "::ffff:0:0/16", "::ffff:10.0.0.0/104",
            "::10.0.0.0/104", "::a00:0/104"})
    void rejectsIpv4MappedAndCompatibleRanges(String range) {
        assertThatThrownBy(() -> new JwksUrlPolicy(false, List.of(range),
                InetAddress::getAllByName))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("IPv4 notation");
    }

    @Test
    void warnsWhenNoProviderRangesAreConfigured() {
        var logger = (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory
                .getLogger(JwksUrlPolicy.class);
        var appender = new ch.qos.logback.core.read.ListAppender<
                ch.qos.logback.classic.spi.ILoggingEvent>();
        appender.start();
        // Other tests in the same JVM may have changed logging levels; make WARN visible.
        var level = logger.getLevel();
        logger.setLevel(ch.qos.logback.classic.Level.WARN);
        logger.addAppender(appender);
        try {
            new JwksUrlPolicy(false, List.of(), InetAddress::getAllByName);
            new JwksUrlPolicy(false, List.of("203.0.113.0/24"), InetAddress::getAllByName);
        } finally {
            logger.detachAppender(appender);
            logger.setLevel(level);
        }

        org.assertj.core.api.Assertions.assertThat(appender.list)
                .filteredOn(e -> e.getLevel() == ch.qos.logback.classic.Level.WARN)
                .singleElement()
                .satisfies(e -> org.assertj.core.api.Assertions.assertThat(e.getFormattedMessage())
                        .contains("blocked-jwks-ranges is empty"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"203.0.113.7", "::ffff:203.0.113.7", "64:ff9b::cb00:7107",
            "2001:db8:1::5", "2001:db8:1:ffff::1"})
    void rejectsConfiguredRanges(String address) {
        var policy = new JwksUrlPolicy(false, List.of("203.0.113.0/24", " 2001:db8:1::/48 "),
                host -> new InetAddress[] {InetAddress.getByName(address)});

        assertThatThrownBy(() -> policy.check("https://idp.example/jwks"))
                .isInstanceOf(UnauthorizedException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"100.100.100.200", "fd00:ec2::254", "203.0.114.1", "2001:db8:2::5"})
    void configuredRangesReplaceTheDefault(String address) {
        var policy = new JwksUrlPolicy(false, List.of("203.0.113.0/24", "2001:db8:1::/48"),
                host -> new InetAddress[] {InetAddress.getByName(address)});

        assertThatCode(() -> policy.check("https://idp.example/jwks")).doesNotThrowAnyException();
    }

    @ParameterizedTest
    @ValueSource(strings = {"0.0.0.1", "169.254.169.254", "127.0.0.1", "::", "::1", "fe80::1",
            "::ffff:169.254.169.254", "64:ff9b::7f00:1"})
    void alwaysBlocksUnspecifiedLinkLocalAndLoopback(String address) {
        var policy = new JwksUrlPolicy(false, List.of(),
                host -> new InetAddress[] {InetAddress.getByName(address)});

        assertThatThrownBy(() -> policy.check("https://idp.example/jwks"))
                .isInstanceOf(UnauthorizedException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"metadata.internal", "10.0.0.0/33", "fd00::/129", "10.0.0.0/x",
            "10.0.0/8", "fe80::1%1/64", "", "/8"})
    void rejectsInvalidConfiguredRanges(String range) {
        assertThatThrownBy(() -> new JwksUrlPolicy(false, List.of(range),
                InetAddress::getAllByName)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void defaultsComeFromAuthProperties() {
        var properties = new AuthProperties();
        org.assertj.core.api.Assertions.assertThat(properties.getBlockedJwksRanges())
                .containsExactly("100.100.100.200/32", "fd00:ec2::/32");

        properties.setBlockedJwksRanges(List.of("10.0.0.0/8"));
        var policy = new JwksUrlPolicy(properties);
        assertThatThrownBy(() -> policy.check("http://10.1.2.3/jwks"))
                .isInstanceOf(UnauthorizedException.class);
    }

    @Test
    void jwkSetServiceConnectsOnlyToTheCheckedAddress() throws Exception {
        var hits = new AtomicInteger();
        var server = server(hits, false);
        try {
            // The pre-check sees a public address, but the client's own lookup of the name,
            // as a rebinding name would, gives loopback. The connection must not use it.
            var service = service(new JwksUrlPolicy(false, host -> new InetAddress[] {
                    InetAddress.getByName("10.255.255.1")}));

            StepVerifier.create(service.loadJWKSet(
                            "http://localhost:" + server.getAddress().getPort() + "/jwks"))
                    .expectError(UnauthorizedException.class)
                    .verify(Duration.ofSeconds(20));
            org.assertj.core.api.Assertions.assertThat(hits.get()).isZero();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void jwkSetServiceDoesNotLookUpHostsOnTheEventLoop() throws Exception {
        var hits = new AtomicInteger();
        var server = server(hits, false);
        var lookupThreads = new java.util.concurrent.CopyOnWriteArrayList<String>();
        try {
            var service = service(new JwksUrlPolicy(true, host -> {
                lookupThreads.add(Thread.currentThread().getName());
                return InetAddress.getAllByName(host);
            }));

            StepVerifier.create(service.loadJWKSet(
                            "http://localhost:" + server.getAddress().getPort() + "/jwks"))
                    .expectNextCount(1)
                    .verifyComplete();
            org.assertj.core.api.Assertions.assertThat(hits.get()).isOne();
            org.assertj.core.api.Assertions.assertThat(lookupThreads)
                    .isNotEmpty()
                    .allSatisfy(name -> org.assertj.core.api.Assertions.assertThat(name)
                            .startsWith("boundedElastic"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void jwkSetServiceChecksLiteralDestinationsAtConnect() throws Exception {
        var hits = new AtomicInteger();
        var server = server(hits, false);
        try {
            // The pre-check is told the host is public, but the client parses the literal
            // itself and never asks the resolver. The connection must still be refused.
            var service = service(new JwksUrlPolicy(false, host -> new InetAddress[] {
                    InetAddress.getByName("10.255.255.1")}));

            StepVerifier.create(service.loadJWKSet(url(server, "/jwks")))
                    .expectError(UnauthorizedException.class)
                    .verify(Duration.ofSeconds(20));
            org.assertj.core.api.Assertions.assertThat(hits.get()).isZero();
        } finally {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"10.0.0.5", "100.100.100.201", "100.64.0.1", "fd00:ec3::254",
            "fd12:3456:789a::10", "fc00::1"})
    void acceptsOtherAddresses(String address) {
        var policy = new JwksUrlPolicy(false, host -> new InetAddress[] {
                InetAddress.getByName(address)});

        assertThatCode(() -> policy.check("http://issuer.ns.svc.cluster.local/.well-known/jwks.json"))
                .doesNotThrowAnyException();
    }

    @Test
    void allowsLoopbackOnlyWhenConfigured() {
        var policy = new JwksUrlPolicy(true, host -> new InetAddress[] {
                InetAddress.getByName("127.0.0.1")});

        assertThatCode(() -> policy.check("http://localhost:9102/.well-known/jwks.json"))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> new JwksUrlPolicy(true, host -> new InetAddress[] {
                InetAddress.getByName("169.254.169.254")})
                .check("http://metadata/.well-known/jwks.json"))
                .isInstanceOf(UnauthorizedException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"ftp://idp.example/jwks", "https://user@idp.example/jwks", "jwks"})
    void rejectsUrlsThatAreNotPlainHttp(String url) {
        var policy = new JwksUrlPolicy(true, host -> new InetAddress[] {
                InetAddress.getByName("10.0.0.5")});

        assertThatThrownBy(() -> policy.check(url)).isInstanceOf(UnauthorizedException.class);
    }

    @Test
    void jwkSetServiceRejectsABlockedStoredUrlBeforeFetching() throws Exception {
        var hits = new AtomicInteger();
        var server = server(hits, false);
        try {
            var service = service(new JwksUrlPolicy(false, InetAddress::getAllByName));

            StepVerifier.create(service.loadJWKSet(url(server, "/jwks")))
                    .expectError(UnauthorizedException.class)
                    .verify(Duration.ofSeconds(10));
            org.assertj.core.api.Assertions.assertThat(hits.get()).isZero();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void jwkSetServiceDoesNotFollowRedirects() throws Exception {
        var hits = new AtomicInteger();
        var server = server(hits, true);
        try {
            var service = service(new JwksUrlPolicy(true, InetAddress::getAllByName));

            StepVerifier.create(service.loadJWKSet(url(server, "/jwks")))
                    .expectError(UnauthorizedException.class)
                    .verify(Duration.ofSeconds(10));
            org.assertj.core.api.Assertions.assertThat(hits.get()).isZero();
        } finally {
            server.stop(0);
        }
    }

    private static JwkSetService service(JwksUrlPolicy policy) {
        var cacheProperties = Mockito.mock(JwkCacheProperties.class);
        Mockito.when(cacheProperties.getExpireAfterWrite()).thenReturn(Duration.ofMinutes(1));
        Mockito.when(cacheProperties.getRefreshAfterWrite()).thenReturn(Duration.ofMinutes(1));
        Mockito.when(cacheProperties.getMaxSize()).thenReturn(10);
        Mockito.when(cacheProperties.getInitSize()).thenReturn(1);
        return new JwkSetService(WebClient.builder(), cacheProperties, new SimpleMeterRegistry(),
                                 Mockito.mock(TelemetryComponents.class), policy);
    }

    // /jwks either serves a key set or redirects to /target; hits counts requests to the key
    // set that a redirect would reach.
    private static HttpServer server(AtomicInteger hits, boolean redirect) throws Exception {
        var body = new JWKSet(new RSAKeyGenerator(2048).keyUse(KeyUse.SIGNATURE).generate())
                .toPublicJWKSet().toString().getBytes(StandardCharsets.UTF_8);
        var server = HttpServer.create(new InetSocketAddress(0), 0);
        server.createContext("/jwks", exchange -> {
            if (redirect) {
                exchange.getResponseHeaders().add("Location", "/target");
                exchange.sendResponseHeaders(302, -1);
                exchange.close();
                return;
            }
            hits.incrementAndGet();
            exchange.sendResponseHeaders(200, body.length);
            try (var out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        server.createContext("/target", exchange -> {
            hits.incrementAndGet();
            exchange.sendResponseHeaders(200, body.length);
            try (var out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        server.start();
        return server;
    }

    private static String url(HttpServer server, String path) {
        return "http://127.0.0.1:" + server.getAddress().getPort() + path;
    }
}
