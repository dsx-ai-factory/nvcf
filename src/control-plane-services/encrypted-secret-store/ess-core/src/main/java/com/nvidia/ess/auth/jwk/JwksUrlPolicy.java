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

import com.google.common.net.InetAddresses;
import com.nvidia.boot.exceptions.UnauthorizedException;
import com.nvidia.ess.auth.AuthProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Decides which destinations the JWKS client may reach. {@link #check} rejects non-http(s)
 * URLs, user info, IPv6 zone IDs and blocked IP literals before each fetch, without any DNS
 * lookup. {@link ConnectAddressGuard} applies {@link #allowsConnection} to the address of
 * every connection the client opens, so a host name, including one that resolves differently
 * over time (DNS rebinding), cannot reach a blocked address either.
 *
 * <p>Unspecified and link-local addresses are always blocked, for IPv4 and IPv6 alike.
 * Loopback is blocked unless {@code ess.auth.allow-loopback-jwks} is set, for local
 * development. Provider-reserved ranges, such as cloud metadata endpoints, come from
 * {@code ess.auth.blocked-jwks-ranges}. IPv4 rules also apply to IPv4 addresses embedded in
 * IPv6 (IPv4-mapped, IPv4-compatible and NAT64). Addresses are compared by their bytes, so
 * alternate textual forms do not matter.
 *
 * <p>Each refusal at fetch time is counted in {@value #BLOCKED_IP_METRIC}, labeled with the
 * blocked range that matched.
 */
@Slf4j
@Component
public class JwksUrlPolicy {

    public static final String BLOCKED_IP_METRIC = "ess_authorization_iss_blocked_ip";
    static final String BLOCKED_RANGE_TAG = "blocked_range";
    static final String UNRESOLVED = "unresolved";

    // Blocked whatever the configuration says: unspecified and link-local, per address family.
    private static final List<AddressRange> ALWAYS_BLOCKED = List.of(
            AddressRange.parse("0.0.0.0/8"), AddressRange.parse("169.254.0.0/16"),
            AddressRange.parse("::/128"), AddressRange.parse("fe80::/10"));
    private static final List<AddressRange> LOOPBACK = List.of(
            AddressRange.parse("127.0.0.0/8"), AddressRange.parse("::1/128"));
    // 64:ff9b::/96 (NAT64) embeds an IPv4 address in the last four bytes.
    private static final byte[] NAT64_PREFIX = {0x00, 0x64, (byte) 0xff, (byte) 0x9b,
            0, 0, 0, 0, 0, 0, 0, 0};

    private final List<AddressRange> blocked;
    private final MeterRegistry meterRegistry;

    @Autowired
    public JwksUrlPolicy(AuthProperties authProperties, MeterRegistry meterRegistry) {
        this(authProperties.isAllowLoopbackJwks(), authProperties.getBlockedJwksRanges(),
             meterRegistry);
    }

    JwksUrlPolicy(boolean allowLoopback) {
        this(allowLoopback, AuthProperties.DEFAULT_BLOCKED_JWKS_RANGES);
    }

    JwksUrlPolicy(boolean allowLoopback, List<String> blockedRanges) {
        this(allowLoopback, blockedRanges, new SimpleMeterRegistry());
    }

    JwksUrlPolicy(boolean allowLoopback, List<String> blockedRanges, MeterRegistry meterRegistry) {
        var ranges = new ArrayList<>(ALWAYS_BLOCKED);
        if (!allowLoopback) {
            ranges.addAll(LOOPBACK);
        }
        if (blockedRanges == null || blockedRanges.isEmpty()) {
            log.warn("ess.auth.blocked-jwks-ranges is empty: no provider-reserved ranges, such as "
                    + "cloud metadata endpoints, are blocked for JWKS URLs");
        } else {
            blockedRanges.stream().map(AddressRange::parse).forEach(ranges::add);
        }
        this.blocked = List.copyOf(ranges);
        this.meterRegistry = meterRegistry;
        blocked.forEach(range -> blockedCounter(range.cidr()));
        blockedCounter(UNRESOLVED);
    }

    public void check(String jwksUrl) {
        URI uri;
        try {
            uri = new URI(jwksUrl);
        } catch (URISyntaxException | NullPointerException e) {
            throw reject(jwksUrl, "malformed URL");
        }
        var scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!(scheme.equals("http") || scheme.equals("https"))
                || uri.getHost() == null || uri.getRawUserInfo() != null) {
            throw reject(jwksUrl, "not a plain http or https URL");
        }
        var host = uri.getHost();
        if (host.indexOf('%') >= 0) {
            // A zone ID never belongs in a JWKS URL, and the client drops an unknown one.
            throw reject(jwksUrl, "host has an IPv6 zone ID");
        }
        if (InetAddresses.isUriInetAddress(host)) {
            var range = blockedRange(InetAddresses.forUriString(host));
            if (range != null) {
                blockedCounter(range.cidr()).increment();
                throw reject(jwksUrl, "host is a blocked address");
            }
        }
    }

    /** Whether the JWKS client may connect to this address; a refusal is logged and counted. */
    boolean allowsConnection(SocketAddress remoteAddress) {
        if (!(remoteAddress instanceof InetSocketAddress address) || address.isUnresolved()) {
            log.error("JWKS connection to unresolved address {} refused", remoteAddress);
            blockedCounter(UNRESOLVED).increment();
            return false;
        }
        var range = blockedRange(address.getAddress());
        if (range == null) {
            return true;
        }
        log.error("JWKS connection to {} ({}) refused: address is in blocked range {}",
                address.getHostString(), address.getAddress().getHostAddress(), range.cidr());
        blockedCounter(range.cidr()).increment();
        return false;
    }

    /** Whether this address is outside every blocked range. */
    boolean allows(InetAddress address) {
        return blockedRange(address) == null;
    }

    private Counter blockedCounter(String range) {
        return Counter.builder(BLOCKED_IP_METRIC)
                .tag(BLOCKED_RANGE_TAG, range)
                .description("count of JWKS fetches refused because the destination address is in "
                        + "a blocked range")
                .register(meterRegistry);
    }

    private AddressRange blockedRange(InetAddress inetAddress) {
        var address = inetAddress.getAddress();
        var range = matchingRange(address);
        if (range != null) {
            return range;
        }
        var ipv4 = address.length == 16 ? embeddedIpv4(address) : null;
        return ipv4 == null ? null : matchingRange(ipv4);
    }

    private AddressRange matchingRange(byte[] address) {
        for (var range : blocked) {
            if (range.contains(address)) {
                return range;
            }
        }
        return null;
    }

    // The IPv4 address in an IPv4-mapped (::ffff:0:0/96), IPv4-compatible (::/96, other than
    // :: and ::1) or NAT64 (64:ff9b::/96) IPv6 address, or null.
    private static byte[] embeddedIpv4(byte[] address) {
        var nat64 = Arrays.equals(Arrays.copyOf(address, 12), NAT64_PREFIX);
        return embedsIpv4(address) || nat64 ? Arrays.copyOfRange(address, 12, 16) : null;
    }

    // IPv4-mapped (::ffff:0:0/96) or IPv4-compatible (::/96, other than :: and ::1).
    private static boolean embedsIpv4(byte[] address) {
        if (address.length != 16) {
            return false;
        }
        var mapped = isZero(address, 0, 10)
                && (address[10] & 0xff) == 0xff && (address[11] & 0xff) == 0xff;
        var compatible = isZero(address, 0, 12)
                && !(isZero(address, 12, 15) && (address[15] & 0xff) <= 1);
        return mapped || compatible;
    }

    private static boolean isZero(byte[] bytes, int from, int to) {
        for (int i = from; i < to; i++) {
            if (bytes[i] != 0) {
                return false;
            }
        }
        return true;
    }

    private static UnauthorizedException reject(String jwksUrl, String reason) {
        var mesg = String.format("JWKS URL %s rejected: %s", jwksUrl, reason);
        log.error(mesg);
        return new UnauthorizedException(mesg);
    }

    /** An IPv4 or IPv6 CIDR range, matched against addresses of the same family by bytes. */
    record AddressRange(String cidr, byte[] network, int prefixLength) {

        static AddressRange parse(String cidr) {
            var value = cidr == null ? "" : cidr.trim();
            var slash = value.indexOf('/');
            var literal = slash < 0 ? value : value.substring(0, slash);
            // Guava accepts only complete IP literals (no short IPv4 forms) and never looks up a
            // host name. Zone IDs have no place in a range.
            if (literal.indexOf('%') >= 0 || !InetAddresses.isInetAddress(literal)) {
                throw invalid(cidr);
            }
            byte[] network = InetAddresses.forString(literal).getAddress();
            // ::ffff:a.b.c.d parses to an IPv4 address, which would change what the prefix
            // means. IPv4 ranges already cover the mapped and compatible forms.
            if (literal.indexOf(':') >= 0 && (network.length == 4 || embedsIpv4(network))) {
                throw new IllegalArgumentException("ess.auth.blocked-jwks-ranges entry " + cidr
                        + " is an IPv4-mapped or IPv4-compatible IPv6 range; write it in IPv4"
                        + " notation, which also covers those IPv6 forms");
            }
            int bits = network.length * 8;
            var prefix = slash < 0 ? null : value.substring(slash + 1);
            if (prefix != null && !prefix.matches("\\d{1,3}")) {
                throw invalid(cidr);
            }
            int prefixLength = prefix == null ? bits : Integer.parseInt(prefix);
            if (prefixLength > bits) {
                throw invalid(cidr);
            }
            return new AddressRange(value, network, prefixLength);
        }

        boolean contains(byte[] address) {
            if (address.length != network.length) {
                return false;
            }
            int whole = prefixLength / 8;
            for (int i = 0; i < whole; i++) {
                if (address[i] != network[i]) {
                    return false;
                }
            }
            int rest = prefixLength % 8;
            if (rest == 0) {
                return true;
            }
            int mask = (0xff << (8 - rest)) & 0xff;
            return (address[whole] & mask) == (network[whole] & mask);
        }

        private static IllegalArgumentException invalid(String cidr) {
            return new IllegalArgumentException(
                    "ess.auth.blocked-jwks-ranges entry is not an IP address or CIDR range: " + cidr);
        }
    }
}
