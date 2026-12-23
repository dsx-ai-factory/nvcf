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

import jakarta.validation.constraints.NotBlank;
import java.util.ArrayList;
import java.util.List;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.validation.annotation.Validated;

@Configuration
@ConfigurationProperties(prefix = "ess.auth")
@Data
@Validated
public class AuthProperties {
    @NotBlank
    private String serviceId;

    /**
     * Origins (scheme://host[:port]) that registered authorization issuers may use. An empty
     * list accepts any http or https issuer origin.
     */
    private List<String> allowedIssuerOrigins = new ArrayList<>();

    /** Allow JWKS URLs that resolve to loopback addresses. For local development only. */
    private boolean allowLoopbackJwks;

    /**
     * The default for {@code blockedJwksRanges}: the Alibaba Cloud metadata endpoint and the
     * AWS-reserved IPv6 range that holds IMDS, the VPC DNS resolver, NTP and EKS Pod Identity.
     * The IPv4 metadata endpoints of AWS, GCP and Azure are link-local and always blocked.
     */
    public static final List<String> DEFAULT_BLOCKED_JWKS_RANGES =
            List.of("100.100.100.200/32", "fd00:ec2::/32");

    /**
     * Provider-reserved address ranges (CIDR, IPv4 or IPv6) that JWKS URLs must not resolve to,
     * such as cloud instance metadata endpoints. IPv4 ranges also match IPv4-mapped,
     * IPv4-compatible and NAT64 IPv6 addresses. Unspecified and link-local addresses are always
     * blocked, whatever this list holds. Loopback is blocked by default; {@code allowLoopbackJwks}
     * permits it unless a range in this list covers it. Setting this list replaces the default; an
     * empty list blocks no provider ranges, and ESS logs a warning at startup. Write IPv4 ranges
     * in IPv4 notation: IPv4-mapped and IPv4-compatible IPv6 entries are rejected.
     */
    private List<String> blockedJwksRanges = new ArrayList<>(DEFAULT_BLOCKED_JWKS_RANGES);
}
