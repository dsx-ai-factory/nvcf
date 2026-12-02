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

package com.nvidia.boot.registries.service.registry.client.acr;

import static com.nvidia.boot.registries.service.registry.RegistryMapperService.isAzureRegistryHostname;
import static com.nvidia.boot.registries.service.registry.RegistryMapperService.normalizeUrl;
import static com.nvidia.boot.registries.service.registry.RegistryMapperService.toBaseAuthUrl;
import static com.nvidia.boot.registries.service.registry.RegistryMapperService.toRegistryBaseUrl;

import com.nvidia.boot.exceptions.BadRequestException;
import com.nvidia.boot.registries.service.registry.client.oci.OciRegistryClient;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.util.Locale;
import java.util.Set;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.web.reactive.function.client.WebClient;

@Slf4j
public class AzureRegistryClient extends OciRegistryClient {

    public static final String AZURE_REGISTRY_GLOBAL_HOSTNAME = "azurecr.io";

    private static final String MESG_NOT_AN_AZURE_REGISTRY_HOST =
            "Registry host '%s' is not an Azure Container Registry hostname";

    @Getter
    private final String hostname;
    private final String baseUrl;

    public AzureRegistryClient(
            WebClient.Builder webClientBuilder,   // Prototype-scoped - Safe to mutate.
            String hostname,
            Duration callTimeout,
            String authBaseUrl) {
        super(webClientBuilder.clone(),
              callTimeout,
              new AzureRegistryAuthClient(webClientBuilder.clone(),
                                          toBaseAuthUrl(authBaseUrl, hostname),
                                          callTimeout));
        var registryUrl = normalizeUrl(hostname);
        this.hostname = URI.create(registryUrl).getHost();
        this.baseUrl = registryUrl;
    }

    @Override
    protected String getRegistryBaseUrl(String registryHost) {
        requireAzureRegistryHost(registryHost, baseUrl);
        return toRegistryBaseUrl(registryHost, baseUrl);
    }

    private static final Set<String> LOCAL_HOSTS = Set.of("localhost", "127.0.0.1", "[::1]");

    /**
     * Returns true when the override URL points at a loopback host. Integration tests use
     * {@code localhost} or a single-label {@code localhost-<registry>} alias that
     * {@code RegistryMapperService.toRegistryBaseUrl} rewrites to {@code localhost}.
     */
    static boolean isLocalOverride(String overrideBaseUrl) {
        if (StringUtils.isBlank(overrideBaseUrl)) {
            return false;
        }
        try {
            var uri = new URI(normalizeUrl(overrideBaseUrl.trim()));
            var host = uri.getHost();
            if (host == null || uri.getRawUserInfo() != null) {
                return false;
            }
            host = host.toLowerCase(Locale.ROOT);
            return LOCAL_HOSTS.contains(host)
                    || (host.startsWith("localhost-") && !host.contains("."));
        } catch (URISyntaxException e) {
            return false;
        }
    }

    /**
     * Ensures that a request built from {@code registryHost} can only reach an Azure Container
     * Registry, so registry credentials are never sent to another host. A localhost override
     * (used by integration tests) replaces the request host and skips this check, matching
     * {@code RegistryMapperService.toRegistryBaseUrl}.
     */
    static void requireAzureRegistryHost(String registryHost, String overrideBaseUrl) {
        if (isLocalOverride(overrideBaseUrl)) {
            return;
        }

        String host = null;
        try {
            var uri = new URI("https://" + registryHost);
            if (uri.getRawUserInfo() == null) {
                host = uri.getHost();
            }
        } catch (URISyntaxException e) {
            // Leave host unset so the registry host is rejected below.
        }

        if (!isAzureRegistryHostname(host)) {
            var mesg = MESG_NOT_AN_AZURE_REGISTRY_HOST.formatted(registryHost);
            log.error(mesg);
            throw new BadRequestException(mesg);
        }
    }
}
