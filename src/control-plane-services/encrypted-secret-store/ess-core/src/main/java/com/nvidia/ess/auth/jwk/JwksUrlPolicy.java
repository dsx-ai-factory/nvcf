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
import java.util.Arrays;
import java.util.Locale;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Checks a JWKS URL before ESS fetches it, so authorizations stored before issuer validation
 * existed are covered too. Rejects non-http(s) URLs, user info, and hosts that resolve to
 * unspecified, link-local or cloud metadata addresses (including 100.100.100.200). Loopback is also rejected unless
 * {@code ess.auth.allow-loopback-jwks} is set, for local development.
 *
 * <p>Addresses are compared by their bytes, so zone IDs and alternate textual forms do not
 * matter. {@link #resolveAllowed} is also used as the JWKS client's DNS resolver, so the
 * connection goes to an address that passed this check.
 */
@Slf4j
@Component
public class JwksUrlPolicy {

    @FunctionalInterface
    interface HostResolver {
        InetAddress[] resolve(String host) throws UnknownHostException;
    }

    // AWS IPv6 instance metadata endpoint fd00:ec2::254.
    private static final byte[] AWS_IPV6_METADATA = {
            (byte) 0xfd, 0x00, 0x0e, (byte) 0xc2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x02, 0x54};
    // 64:ff9b::/96 (NAT64) embeds an IPv4 address in the last four bytes.
    private static final byte[] NAT64_PREFIX = {0x00, 0x64, (byte) 0xff, (byte) 0x9b,
            0, 0, 0, 0, 0, 0, 0, 0};

    private final boolean allowLoopback;
    private final HostResolver resolver;

    @Autowired
    public JwksUrlPolicy(AuthProperties authProperties) {
        this(authProperties.isAllowLoopbackJwks(), InetAddress::getAllByName);
    }

    JwksUrlPolicy(boolean allowLoopback, HostResolver resolver) {
        this.allowLoopback = allowLoopback;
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
            // The fetch fails the same way; nothing internal can be reached.
        } catch (UnauthorizedException e) {
            throw reject(jwksUrl, e.getMessage());
        }
    }

    /**
     * Resolves a host and returns its addresses, or throws if any of them is blocked.
     */
    public InetAddress[] resolveAllowed(String host) throws UnknownHostException {
        var addresses = resolver.resolve(stripBrackets(host));
        for (var address : addresses) {
            if (isBlocked(address.getAddress())) {
                throw new UnauthorizedException("host resolves to a blocked address");
            }
        }
        return addresses;
    }

    private boolean isBlocked(byte[] address) {
        if (address.length == 4) {
            return isBlockedIpv4(address);
        }
        if (Arrays.equals(address, AWS_IPV6_METADATA)) {
            return true;
        }
        if (isZero(address, 0, 15)) {
            // :: (unspecified) or ::1 (loopback)
            return address[15] == 0 || (address[15] == 1 && !allowLoopback);
        }
        if ((address[0] & 0xff) == 0xfe && (address[1] & 0xc0) == 0x80) {
            return true; // fe80::/10 link-local
        }
        var embedsIpv4 = isZero(address, 0, 10) && ((address[10] & address[11] & 0xff) == 0xff
                || isZero(address, 10, 12));
        if (embedsIpv4 || Arrays.equals(Arrays.copyOf(address, 12), NAT64_PREFIX)) {
            return isBlockedIpv4(Arrays.copyOfRange(address, 12, 16));
        }
        return false;
    }

    private boolean isBlockedIpv4(byte[] address) {
        var first = address[0] & 0xff;
        var second = address[1] & 0xff;
        return first == 0
                || (first == 169 && second == 254)
                // 100.100.100.200, the Alibaba Cloud instance metadata endpoint.
                || (first == 100 && second == 100 && (address[2] & 0xff) == 100
                        && (address[3] & 0xff) == 200)
                || (first == 127 && !allowLoopback);
    }

    private static boolean isZero(byte[] bytes, int from, int to) {
        for (int i = from; i < to; i++) {
            if (bytes[i] != 0) {
                return false;
            }
        }
        return true;
    }

    private static String stripBrackets(String host) {
        return host.startsWith("[") && host.endsWith("]")
                ? host.substring(1, host.length() - 1) : host;
    }

    private static UnauthorizedException reject(String jwksUrl, String reason) {
        var mesg = String.format("JWKS URL %s rejected: %s", jwksUrl, reason);
        log.error(mesg);
        return new UnauthorizedException(mesg);
    }
}
