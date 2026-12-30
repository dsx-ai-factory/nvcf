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

import com.nvidia.apikeys.vo.ServiceVo;
import com.nvidia.boot.jwt.configuration.EncryptedModelConverterProperties;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.validation.annotation.Validated;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Configuration
@Validated
@ConfigurationProperties(prefix = "apikeys", ignoreUnknownFields = true)
public class NakProperties {

    // service metadata
    @NotBlank
    private String ncaId;
    // Registered services. Each service's namespace is the URL namespace of an apikey.allow request
    // and resolves to the service id that policies must carry in their `aud` claim.
    @NotNull
    @Valid
    @NestedConfigurationProperty
    private ServiceRegistry serviceRegistry;

    // Must equal the rule in nvcf-core's default nvcf.api-keys.account-rate-limit-evaluation-uri.
    @Builder.Default
    private String tieredRateLimitRuleName = "apikey.account_rate_limit";

    // api key properties
    @NotBlank
    private String keyPrefix;
    @NotBlank
    private String dataDomainKey;
    @NotNull
    private Duration keepAfterExpiredDuration;

    @NotNull
    @Valid
    @NestedConfigurationProperty
    private JwksProperties jwks;

    @NotNull
    @NestedConfigurationProperty
    private EncryptedModelConverterProperties encryptedModelConverter;

    @Valid
    @NestedConfigurationProperty
    @Builder.Default
    private SchedulerProperties scheduler = new SchedulerProperties();

    @Data
    public static class SchedulerProperties {
        private boolean enabled = true;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ServiceRegistry {
        @NotEmpty
        private List<ServiceVo> services;
    }
}
