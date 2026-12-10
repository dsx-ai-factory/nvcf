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

import com.nvidia.boot.registries.service.registry.RegistryMapperService;
import com.nvidia.boot.registries.service.registry.client.WebClientUtils;
import static com.nvidia.boot.mock.BootTestConstants.TEST_ACR_CONTAINER_IMAGE_NOT_EXISTS;
import static com.nvidia.boot.mock.BootTestConstants.TEST_ACR_CONTAINER_IMAGE_PERMISSION_DENIED;
import static com.nvidia.boot.mock.BootTestConstants.TEST_ACR_CONTAINER_IMAGE_WITH_DIGEST;
import static com.nvidia.boot.mock.BootTestConstants.TEST_ACR_CONTAINER_IMAGE_WITH_TAG;
import static com.nvidia.boot.mock.BootTestConstants.TEST_ACR_HELM_CHART_WITH_DIGEST;
import static com.nvidia.boot.mock.BootTestConstants.TEST_ACR_HELM_CHART_WITH_TAG;
import static com.nvidia.boot.registries.service.registry.RegistryMapperService.normalizeUrl;
import static com.nvidia.boot.registries.util.TestConstants.MOCK_ACR_CREDENTIALS;
import static com.nvidia.boot.registries.util.TestConstants.MOCK_AZURE_REGISTRY_AUTH_URL;
import static com.nvidia.boot.registries.util.TestConstants.MOCK_AZURE_REGISTRY_CLIENT_CALL_TIMEOUT;
import static com.nvidia.boot.registries.util.TestConstants.MOCK_AZURE_REGISTRY_URL;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.nvidia.boot.exceptions.BadRequestException;
import com.nvidia.boot.exceptions.ForbiddenException;
import com.nvidia.boot.exceptions.NotFoundException;
import com.nvidia.boot.mock.azure.MockAcrAuthServer;
import com.nvidia.boot.mock.oci.MockOciRegistryServer;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.web.reactive.function.client.WebClient;

class AzureRegistryClientTest {

    private static final String TEST_ACR_HOSTNAME = "testregistry.azurecr.io";
    private static final String TEST_ACR_REGISTRY_BASE_URL = "https://testregistry.azurecr.io";

    private static AzureRegistryClient azureRegistryClient;
    private static MockOciRegistryServer mockAcrRegistryServer;

    @BeforeAll
    static void beforeAll() {
        azureRegistryClient = new AzureRegistryClient(
                WebClientUtils.builder(),
                MOCK_AZURE_REGISTRY_URL,
                MOCK_AZURE_REGISTRY_CLIENT_CALL_TIMEOUT,
                MOCK_AZURE_REGISTRY_AUTH_URL);

        MockAcrAuthServer.start(MOCK_AZURE_REGISTRY_AUTH_URL);
        mockAcrRegistryServer = new MockOciRegistryServer();
        mockAcrRegistryServer.start(MOCK_AZURE_REGISTRY_URL);
    }

    @AfterAll
    static void afterAll() {
        MockAcrAuthServer.stop();
        mockAcrRegistryServer.stop();
    }

    @Test
    void constructor_WithValidHostname_Success() {
        assertDoesNotThrow(() -> new AzureRegistryClient(WebClientUtils.builder(),
                                                         TEST_ACR_HOSTNAME,
                                                         MOCK_AZURE_REGISTRY_CLIENT_CALL_TIMEOUT,
                                                         TEST_ACR_REGISTRY_BASE_URL));
    }

    @Test
    void constructor_WithHttpsHostname_Success() {
        assertDoesNotThrow(() -> new AzureRegistryClient(WebClientUtils.builder(),
                                                         TEST_ACR_REGISTRY_BASE_URL,
                                                         MOCK_AZURE_REGISTRY_CLIENT_CALL_TIMEOUT,
                                                         TEST_ACR_REGISTRY_BASE_URL));
    }

    static Stream<Arguments> validAcrHostnames() {
        return Stream.of(
                Arguments.of("myregistry.azurecr.io", "myregistry.azurecr.io"),
                Arguments.of("https://myregistry.azurecr.io", "myregistry.azurecr.io"),
                Arguments.of("http://localhost:8080", "localhost"),
                Arguments.of("https://custom-registry.example.com", "custom-registry.example.com"),
                Arguments.of("https://registry.io:443", "registry.io"),
                Arguments.of("http://localhost-acr:9200", "localhost-acr")
                        );
    }

    @ParameterizedTest
    @MethodSource("validAcrHostnames")
    void constructor_ExtractsHostnameCorrectly(String inputHostname, String expectedHostname) {
        var client =
                new AzureRegistryClient(WebClientUtils.builder(), inputHostname, MOCK_AZURE_REGISTRY_CLIENT_CALL_TIMEOUT,
                                        normalizeUrl(inputHostname));
        assertEquals(expectedHostname, client.getHostname());
    }

    @Test
    void getHostname_ReturnsCorrectHostname() {
        var client =
                new AzureRegistryClient(WebClientUtils.builder(), TEST_ACR_HOSTNAME, MOCK_AZURE_REGISTRY_CLIENT_CALL_TIMEOUT,
                                        TEST_ACR_REGISTRY_BASE_URL);
        assertEquals("testregistry.azurecr.io", client.getHostname());
    }

    @Test
    void getHostname_WithHttpsUrl_ExtractsHostnameOnly() {
        var client = new AzureRegistryClient(WebClientUtils.builder(), TEST_ACR_REGISTRY_BASE_URL,
                                             MOCK_AZURE_REGISTRY_CLIENT_CALL_TIMEOUT,
                                             TEST_ACR_REGISTRY_BASE_URL);
        assertEquals("testregistry.azurecr.io", client.getHostname());
    }

    @Test
    void getRegistryBaseUrl_ReturnsCorrectUrl() {
        var client =
                new AzureRegistryClient(WebClientUtils.builder(),
                                        TEST_ACR_HOSTNAME,
                                        MOCK_AZURE_REGISTRY_CLIENT_CALL_TIMEOUT,
                                        TEST_ACR_REGISTRY_BASE_URL);
        String baseUrl = client.getRegistryBaseUrl("testregistry-2.azurecr.io");
        assertEquals("https://testregistry-2.azurecr.io", baseUrl);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "myregistry.azurecr.io.example.com",
            "example.com",
            "myregistry.azurecr.io@example.com",
            "myregistry.azurecr.io/path",
            "example.com#.azurecr.io"
    })
    void getRegistryBaseUrl_WithNonAzureHost_ThrowsBadRequest(String registryHost) {
        var client =
                new AzureRegistryClient(WebClientUtils.builder(),
                                        TEST_ACR_HOSTNAME,
                                        MOCK_AZURE_REGISTRY_CLIENT_CALL_TIMEOUT,
                                        TEST_ACR_REGISTRY_BASE_URL);
        assertThrows(BadRequestException.class, () -> client.getRegistryBaseUrl(registryHost));
    }

    @Test
    void validateArtifact_WithNonAzureHostInArtifact_DoesNotSendCredentials() {
        var exchanges = new AtomicInteger();
        var builder = WebClientUtils.builder().filter((request, next) -> {
            exchanges.incrementAndGet();
            return next.exchange(request);
        });
        var client =
                new AzureRegistryClient(builder,
                                        "azurecr.io",
                                        MOCK_AZURE_REGISTRY_CLIENT_CALL_TIMEOUT,
                                        null);
        assertThrows(BadRequestException.class,
                     () -> client.validateArtifact(
                             "myregistry.azurecr.io.example.com/repo/image:1.0",
                             MOCK_ACR_CREDENTIALS));
        assertThrows(BadRequestException.class,
                     () -> client.getOciRegistryAuthClient().validateCredential(
                             "myregistry.azurecr.io.example.com", MOCK_ACR_CREDENTIALS));
        assertEquals(0, exchanges.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "http://localhost:9107",
            "http://localhost-acr:9107",
            "https://127.0.0.1:8443",
            "http://[::1]:9107",
            "localhost-acr:9106"
    })
    void isLocalOverride_WithLoopbackHosts_ReturnsTrue(String overrideBaseUrl) {
        assertTrue(RegistryMapperService.isLocalOverride(overrideBaseUrl));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "https://localhost.example.com",
            "https://example.com/localhost",
            "https://localhost-acr.example.com",
            "https://user@localhost.example.com",
            "https://azurecr.io",
            " "
    })
    void isLocalOverride_WithOtherHosts_ReturnsFalse(String overrideBaseUrl) {
        assertFalse(RegistryMapperService.isLocalOverride(overrideBaseUrl));
    }

    @ParameterizedTest
    @ValueSource(strings = {"http://127.0.0.1:1", "http://[::1]:1", "http://localhost:1"})
    void validateCredential_WithLoopbackOverride_NeverContactsArtifactHost(String override) {
        var requestedHosts = new CopyOnWriteArrayList<String>();
        var builder = WebClientUtils.builder().filter((request, next) -> {
            requestedHosts.add(request.url().getHost());
            return next.exchange(request);
        });
        var client = new AzureRegistryClient(builder, "azurecr.io",
                                             MOCK_AZURE_REGISTRY_CLIENT_CALL_TIMEOUT, override);

        assertThrows(Exception.class,
                     () -> client.getOciRegistryAuthClient().validateCredential(
                             "other.example", MOCK_ACR_CREDENTIALS));
        assertThrows(Exception.class,
                     () -> client.validateArtifact("other.example/repo/image:1.0",
                                                   MOCK_ACR_CREDENTIALS));
        assertFalse(requestedHosts.isEmpty());
        assertTrue(requestedHosts.stream().noneMatch("other.example"::equals),
                   "requests went to " + requestedHosts);
    }

    @Test
    void validateCredential_WithNonLoopbackOverride_DoesNotSendCredentials() {
        var exchanges = new AtomicInteger();
        var builder = WebClientUtils.builder().filter((request, next) -> {
            exchanges.incrementAndGet();
            return next.exchange(request);
        });
        var client = new AzureRegistryClient(builder, "azurecr.io",
                                             MOCK_AZURE_REGISTRY_CLIENT_CALL_TIMEOUT,
                                             "https://localhost.example.com");
        assertThrows(BadRequestException.class,
                     () -> client.getOciRegistryAuthClient().validateCredential(
                             "other.example", MOCK_ACR_CREDENTIALS));
        assertEquals(0, exchanges.get());
    }

    @Test
    void getRegistryBaseUrl_WithLookalikeLocalhostOverride_StillChecksHost() {
        var client =
                new AzureRegistryClient(WebClientUtils.builder(),
                                        "https://localhost.example.com",
                                        MOCK_AZURE_REGISTRY_CLIENT_CALL_TIMEOUT,
                                        null);
        assertThrows(BadRequestException.class,
                     () -> client.getRegistryBaseUrl("myregistry.azurecr.io.example.com"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"myregistry.azurecr.io.", "myregistry.azurecr.io:443"})
    void getRegistryBaseUrl_WithTrailingDotOrPort_Succeeds(String registryHost) {
        var client =
                new AzureRegistryClient(WebClientUtils.builder(),
                                        TEST_ACR_HOSTNAME,
                                        MOCK_AZURE_REGISTRY_CLIENT_CALL_TIMEOUT,
                                        TEST_ACR_REGISTRY_BASE_URL);
        assertEquals("https://" + registryHost, client.getRegistryBaseUrl(registryHost));
    }

    @Test
    void azureRegistryGlobalHostname_HasCorrectValue() {
        assertEquals("azurecr.io", AzureRegistryClient.AZURE_REGISTRY_GLOBAL_HOSTNAME);
    }

    // ===== INTEGRATION TESTS WITH MOCK SERVER =====

    @ParameterizedTest
    @ValueSource(strings = {
            "",  // empty string
            "invalid",  // no slashes
            "localhost:9110",  // only registry
            "localhost:9110/",  // trailing slash
            "https://localhost:9110/namespace/repo:tag", // wrong protocol prefix
    })
    void validateArtifact_WithInvalidImageUrls_ThrowsBadRequestException(String invalidUrl) {
        assertThrows(BadRequestException.class, () ->
                azureRegistryClient.validateArtifact(invalidUrl, MOCK_ACR_CREDENTIALS));
    }

    @Test
    void validateArtifact_WithNullImageUrl_ThrowsBadRequestException() {
        assertThrows(BadRequestException.class, () ->
                azureRegistryClient.validateArtifact(null, MOCK_ACR_CREDENTIALS));
    }

    static Stream<Arguments> validAcrImageUrls() {
        return Stream.of(
                Arguments.of(TEST_ACR_CONTAINER_IMAGE_WITH_TAG.toString()),
                Arguments.of(TEST_ACR_CONTAINER_IMAGE_WITH_DIGEST.toString()),
                Arguments.of(TEST_ACR_HELM_CHART_WITH_TAG.toString()),
                Arguments.of(TEST_ACR_HELM_CHART_WITH_DIGEST.toString())
                        );
    }

    @ParameterizedTest
    @MethodSource("validAcrImageUrls")
    void validateArtifact_WithValidUrls_Success(String imageUrl) {
        assertDoesNotThrow(
                () -> azureRegistryClient.validateArtifact(imageUrl, MOCK_ACR_CREDENTIALS));
    }

    @Test
    void validateArtifact_WithPermissionDeniedImage_ThrowsForbiddenException() {
        var imageUrl = TEST_ACR_CONTAINER_IMAGE_PERMISSION_DENIED.toString();
        assertThrows(ForbiddenException.class, () ->
                azureRegistryClient.validateArtifact(
                        imageUrl,
                        MOCK_ACR_CREDENTIALS));
    }

    @Test
    void validateArtifact_WithNonExistentImage_ThrowsNotFoundException() {
        var imageUrl = TEST_ACR_CONTAINER_IMAGE_NOT_EXISTS.toString();
        assertThrows(NotFoundException.class, () ->
                azureRegistryClient.validateArtifact(
                        imageUrl,
                        MOCK_ACR_CREDENTIALS));
    }
}
