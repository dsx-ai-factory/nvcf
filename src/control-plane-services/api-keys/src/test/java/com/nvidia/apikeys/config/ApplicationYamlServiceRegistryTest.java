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

package com.nvidia.apikeys.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import com.nvidia.apikeys.vo.ServiceVo;
import java.io.IOException;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.io.ClassPathResource;

// Binds only the apikeys.service-registry tree of the shipped application.yaml, so no secrets are needed.
class ApplicationYamlServiceRegistryTest {

    private static NakProperties.ServiceRegistry shippedServiceRegistry() throws IOException {
        var sources = new YamlPropertySourceLoader()
                .load("application", new ClassPathResource("application.yaml"));
        return new Binder(ConfigurationPropertySources.from(sources))
                .bind("apikeys.service-registry", NakProperties.ServiceRegistry.class)
                .get();
    }

    @Test
    void shippedServiceRegistryDefinesTheFourServicesWithTheirNamespaces() throws IOException {
        assertThat(shippedServiceRegistry().getServices())
                .extracting(ServiceVo::getServiceId, ServiceVo::getNamespace)
                .containsExactly(
                        tuple("cloud-functions", "nvcf"),
                        tuple("cloud-tasks", "nvct"),
                        tuple("event-ledger", "event-ledger"),
                        tuple("icms-api", "icms"));
    }

    @Test
    void shippedServiceRegistryCarriesLegacyIdsAndLimits() throws IOException {
        var byId = shippedServiceRegistry().getServices().stream()
                .collect(Collectors.toMap(ServiceVo::getServiceId, s -> s));

        assertThat(byId.get("cloud-functions").getLegacyServiceIds())
                .containsExactly("nvidia-cloud-functions-ncp-service-id-aketm");
        assertThat(byId.get("cloud-functions").getAudienceServiceIds())
                .containsExactlyInAnyOrder("cloud-functions", "icms-api");
        assertThat(byId.get("icms-api").getLegacyServiceIds()).isNullOrEmpty();
        assertThat(byId.values()).allSatisfy(service -> {
            assertThat(service.getMaxApiKeysPerUser()).isEqualTo(8);
            assertThat(service.getMaxApiKeyTtlDays()).isEqualTo(365);
            assertThat(service.getMaxAuthzSizeChars()).isEqualTo(2048);
            assertThat(service.getMinAuthzUpdateIntervalSeconds()).isEqualTo(3);
        });
    }
}
