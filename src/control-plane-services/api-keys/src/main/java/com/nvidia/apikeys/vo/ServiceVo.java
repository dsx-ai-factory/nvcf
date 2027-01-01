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

package com.nvidia.apikeys.vo;

import java.util.LinkedHashSet;
import java.util.Set;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.apache.commons.lang3.StringUtils;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder(toBuilder = true)
public class ServiceVo {

    private String serviceId;
    // URL namespace that callers use to evaluate keys for this service, e.g. "nvcf".
    private String namespace;
    private String serviceName;
    private Set<String> audienceServiceIds;
    private String legacyServiceId;
    private int maxApiKeysPerUser;
    private int maxApiKeyTtlDays;
    private int maxAuthzSizeChars;
    private int minAuthzUpdateIntervalSeconds;

    // The registered ID first, then its legacy ID when it has one.
    public Set<String> serviceIdAliasGroup() {
        Set<String> group = new LinkedHashSet<>();
        group.add(serviceId);
        if (StringUtils.isNotBlank(legacyServiceId)) {
            group.add(legacyServiceId);
        }
        return group;
    }
}
