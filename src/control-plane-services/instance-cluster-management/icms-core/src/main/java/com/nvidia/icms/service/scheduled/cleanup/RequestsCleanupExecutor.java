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
import com.nvidia.icms.inbound.rest.model.TerminateInstancesResponse;
import com.nvidia.icms.outbound.cassandra.SliceResult;
import com.nvidia.icms.outbound.cassandra.request.InstanceRequestV2Repository;
import com.nvidia.icms.outbound.cassandra.request.entity.InstanceRequestV2Entity;
import com.nvidia.icms.service.TerminateInstanceService;
import com.nvidia.icms.util.audit.AuditUtils;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@AllArgsConstructor
public class RequestsCleanupExecutor implements DatabaseCleanupExecutor {

    private final InstanceRequestV2Repository instanceRequestV2Repository;
    private final TerminateInstanceService terminateInstanceService;
    private final IcmsConfigurationProperties icmsConfigurationProperties;

    @Override
    public void cleanupRecordsFromMainTable(Instant day) {
        var page = new SliceResult<InstanceRequestV2Entity>(null,
                icmsConfigurationProperties.getDatabaseCleanupDbPageSize());
        do {
            page = new SliceResult<>(instanceRequestV2Repository.getInstanceRequestV2Repo()
                    .findRequestsByCreationBucketPaged(day, page.generateCassandraPageRequest()),
                    page.getLimit());
            page.getResult().forEach(row -> cleanupRequest(row.getRequestId()));
        } while (page.hasNextData());
    }

    private void cleanupRequest(String requestId) {
        Optional<InstanceRequestV2Entity> request =
                instanceRequestV2Repository.findRequestById(requestId);
        if (request.isEmpty()) {
            return;
        }
        Map<String, Object> auditProps = new HashMap<>();
        AuditUtils.populateAuditValuesForCleanupInstanceRequest(auditProps, requestId);
        log.info("RequestId {}: terminating instance request due to age.",
                requestId);
        TerminateInstancesResponse result = terminateInstanceService.terminateInstanceRequests(
                request.get().getCustomer(), Set.of(requestId), auditProps);
        if (result.getTerminatingInstances().isEmpty()) {
            log.info("RequestId {}: deleting request without instances due to age.",
                    requestId);
            instanceRequestV2Repository.delete(request.get());
        }
    }
}
