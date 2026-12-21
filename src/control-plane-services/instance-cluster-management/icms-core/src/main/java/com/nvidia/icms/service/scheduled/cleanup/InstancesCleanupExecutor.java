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
package com.nvidia.icms.service.scheduled.cleanup;

import com.nvidia.icms.configuration.bean.IcmsConfigurationProperties;
import com.nvidia.icms.outbound.cassandra.SliceResult;
import com.nvidia.icms.outbound.cassandra.instance.InstanceV2Repository;
import com.nvidia.icms.outbound.cassandra.instance.entity.InstanceV2Entity;
import com.nvidia.icms.outbound.cassandra.request.InstanceRequestV2Repository;
import com.nvidia.icms.outbound.cassandra.request.entity.InstanceRequestV2Entity;
import com.nvidia.icms.service.ExpiredInstanceTerminateService;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@AllArgsConstructor
public class InstancesCleanupExecutor implements DatabaseCleanupExecutor {

    private final InstanceV2Repository instanceV2Repository;

    private final InstanceRequestV2Repository instanceRequestV2Repository;

    private final ExpiredInstanceTerminateService expiredInstanceTerminateService;

    private final IcmsConfigurationProperties icmsConfigurationProperties;

    @Override
    public void cleanupRecordsFromMainTable(Instant day) {
        var page = new SliceResult<InstanceV2Entity>(null,
                icmsConfigurationProperties.getDatabaseCleanupDbPageSize());
        do {
            page = new SliceResult<>(instanceV2Repository.getInstanceV2Repo()
                    .findInstancesByCreationBucketPaged(day, page.generateCassandraPageRequest()),
                    page.getLimit());
            page.getResult().forEach(this::cleanupInstance);
        } while (page.hasNextData());
    }

    private void cleanupInstance(InstanceV2Entity instance) {
        Optional<InstanceRequestV2Entity> request =
                instanceRequestV2Repository.findRequestById(instance.getRequestId());
        if (request.isEmpty()) {
            log.info("RequestId {} InstanceId {}: terminating instance because request does not exist.",
                    instance.getRequestId(), instance.getInstanceId());
            instanceV2Repository.delete(instance, true);
        } else {
            log.info("RequestId {} InstanceId {}: terminating instance due to age.",
                    instance.getRequestId(), instance.getInstanceId());
            expiredInstanceTerminateService.terminateExpiredInstances(List.of(instance));
        }
    }
}
