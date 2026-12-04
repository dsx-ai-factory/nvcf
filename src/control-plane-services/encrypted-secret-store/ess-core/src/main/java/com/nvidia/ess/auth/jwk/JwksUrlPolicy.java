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

import com.nvidia.boot.exceptions.UnauthorizedException;
import com.nvidia.ess.auth.AuthProperties;
import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Checks a JWKS URL before ESS fetches it, so authorizations stored before issuer validation
 * existed are covered too. Rejects non-http(s) URLs, user info, and hosts that resolve to a
 * blocked address.
 *
 * <p>Unspecified, link-local and loopback addresses are always blocked, for IPv4 and IPv6 alike
 * (loopback only unless {@code ess.auth.allow-loopback-jwks} is set, for local development).
 * Provider-reserved ranges, such as cloud metadata endpoints, come from
 * {@code ess.auth.blocked-jwks-ranges}. IPv4 rules also apply to IPv4 addresses embedded in
 * IPv6 (IPv4-mapped, IPv4-compatible and NAT64).
 *
 * <p>Addresses are compared by their bytes, so alternate textual forms do not matter. A host
 * with an IPv6 zone ID is rejected, and so is a host that does not resolve: the client parses
 * IP literals itself, so a literal the JDK cannot parse must not pass unchecked.
 * This pre-check runs off the event loop before each fetch. {@link ConnectAddressGuard} then
 * applies {@link #allows} to the address of every connection the JWKS client opens, so a name
 * that resolves differently later (DNS rebinding) cannot reach a blocked address either.
 */
@Slf4j
@Component
public class JwksUrlPolicy {

    @FunctionalInterface
    interface HostResolver {
        InetAddress[] resolve(String host) throws UnknownHostException;
    }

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
    private final HostResolver resolver;

    @Autowired
    public JwksUrlPolicy(AuthProperties authProperties) {
        this(authProperties.isAllowLoopbackJwks(), authProperties.getBlockedJwksRanges(),
             InetAddress::getAllByName);
    }

    JwksUrlPolicy(boolean allowLoopback, HostResolver resolver) {
        this(allowLoopback, AuthProperties.DEFAULT_BLOCKED_JWKS_RANGES, resolver);
    }

    JwksUrlPolicy(boolean allowLoopback, List<String> blockedRanges, HostResolver resolver) {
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
        this.resolver = resolver;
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
        try {
            resolveAllowed(uri.getHost());
        } catch (UnknownHostException e) {
            // Fail closed. The client parses IP literals itself, so a literal the JDK rejects
            // (a named zone, an ambiguous IPv4 form) could still be connected to.
            throw reject(jwksUrl, "host does not resolve");
        } catch (UnauthorizedException e) {
            throw reject(jwksUrl, e.getMessage());
        }
    }

    /**
     * Resolves a host and returns its addresses, or throws if any of them is blocked. The host
     * may be a bracketed IPv6 literal, as {@link URI#getHost} returns it;
     * {@link InetAddress#getAllByName} accepts that form.
     */
    public InetAddress[] resolveAllowed(String host) throws UnknownHostException {
        if (host.indexOf('%') >= 0) {
            // A zone ID never belongs in a JWKS URL, and the client drops an unknown one.
            throw new UnauthorizedException("host has an IPv6 zone ID");
        }
        var addresses = resolver.resolve(host);
        for (var address : addresses) {
            if (isBlocked(address.getAddress())) {
                throw new UnauthorizedException("host resolves to a blocked address");
            }
        }
        return addresses;
    }

    /** Whether a connection to this address is allowed. */
    boolean allows(InetAddress address) {
        return !isBlocked(address.getAddress());
    }

    private boolean isBlocked(byte[] address) {
        if (matchesBlocked(address)) {
            return true;
        }
        var ipv4 = address.length == 16 ? embeddedIpv4(address) : null;
        return ipv4 != null && matchesBlocked(ipv4);
    }

    private boolean matchesBlocked(byte[] address) {
        for (var range : blocked) {
            if (range.contains(address)) {
                return true;
            }
        }
        return false;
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
    record AddressRange(byte[] network, int prefixLength) {

        private static final Pattern IPV4 = Pattern.compile("\\d{1,3}(\\.\\d{1,3}){3}");
        private static final Pattern IPV6 = Pattern.compile("[0-9A-Fa-f:.]*:[0-9A-Fa-f:.]*");

        static AddressRange parse(String cidr) {
            var value = cidr == null ? "" : cidr.trim();
            var slash = value.indexOf('/');
            var literal = slash < 0 ? value : value.substring(0, slash);
            // Only address literals, so parsing never triggers a DNS lookup.
            if (!IPV4.matcher(literal).matches() && !IPV6.matcher(literal).matches()) {
                throw invalid(cidr);
            }
            byte[] network;
            try {
                network = InetAddress.getByName(literal).getAddress();
            } catch (UnknownHostException e) {
                throw invalid(cidr);
            }
            // The JDK turns ::ffff:a.b.c.d into an IPv4 address, which would change what the
            // prefix means. IPv4 ranges already cover the mapped and compatible forms.
            if (literal.indexOf(':') >= 0 && (network.length == 4 || embedsIpv4(network))) {
                throw new IllegalArgumentException("ess.auth.blocked-jwks-ranges entry " + cidr
                        + " is an IPv4-mapped or IPv4-compatible IPv6 range; write it in IPv4"
                        + " notation, which also covers those IPv6 forms");
            }
            int bits = network.length * 8;
            int prefixLength;
            try {
                prefixLength = slash < 0 ? bits : Integer.parseInt(value.substring(slash + 1));
            } catch (NumberFormatException e) {
                throw invalid(cidr);
            }
            if (prefixLength < 0 || prefixLength > bits) {
                throw invalid(cidr);
            }
            return new AddressRange(network, prefixLength);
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
