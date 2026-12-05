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
package com.nvidia.icms.service.scheduled.request;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.when;

import com.nvidia.icms.configuration.bean.IcmsConfigurationProperties;
import com.nvidia.icms.inbound.rest.model.SpotInstanceInternalState;
import com.nvidia.icms.inbound.rest.model.SpotInstanceRequestState;
import com.nvidia.icms.outbound.cassandra.instance.InstanceV2Repository;
import com.nvidia.icms.outbound.cassandra.instance.entity.InstanceV2Entity;
import com.nvidia.icms.outbound.cassandra.request.InstanceRequestV2Repository;
import com.nvidia.icms.outbound.cassandra.request.entity.InstanceRequestV2Entity;
import com.nvidia.icms.outbound.cassandra.workers.WorkerIdentifierRepository;
import com.nvidia.icms.service.AppAuditService;
import com.nvidia.icms.service.InstanceServiceHelper;
import com.nvidia.icms.service.telemetry.TelemetryEventClient;
import com.nvidia.icms.service.workers.WorkerIdentifierService;
import com.nvidia.icms.util.DbQueryExecutorService;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class StaleRequestDeletionTaskUnitTest {

    private static final String REQUEST_ID = "closed-request";

    @Mock
    IcmsConfigurationProperties icmsConfigurationProperties;
    @Mock
    InstanceRequestV2Repository instanceRequestV2Repository;
    @Mock
    InstanceV2Repository instanceV2Repository;
    @Mock
    AppAuditService auditService;
    @Mock
    TelemetryEventClient telemetryEventClient;
    @Mock
    InstanceServiceHelper instanceServiceHelper;
    @Mock
    DbQueryExecutorService dbQueryExecutorService;
    @Mock
    WorkerIdentifierRepository workerIdentifierRepository;

    @Test
    @SuppressWarnings("unchecked")
    void execute_deletingAClosedRequest_dropsTheWorkerIdentifiersOfEveryInstance() {
        // The real service, so a lookup by request ID after the instance deletes finds nothing.
        var workerIdentifierService =
                new WorkerIdentifierService(workerIdentifierRepository, instanceV2Repository);
        var task = new StaleRequestDeletionTask(icmsConfigurationProperties, instanceRequestV2Repository,
                instanceV2Repository, auditService, telemetryEventClient, instanceServiceHelper,
                dbQueryExecutorService, workerIdentifierService);

        var request = InstanceRequestV2Entity.builder()
                .requestId(REQUEST_ID)
                .state(SpotInstanceRequestState.CLOSED)
                .statusUpdateTime(Instant.now().minus(Duration.ofDays(10)))
                .build();
        List<InstanceV2Entity> stored = new ArrayList<>(List.of(
                terminatedInstance("inst-a", "cluster-a"),
                terminatedInstance("inst-b", "cluster-b")));

        when(icmsConfigurationProperties.isStateRequestDeletionTaskEnabled()).thenReturn(true);
        when(icmsConfigurationProperties.getClosedRequestInstanceDeletionDays()).thenReturn(2);
        doAnswer(inv -> {
            ((Consumer<InstanceRequestV2Entity>) inv.getArgument(0)).accept(request);
            return null;
        }).when(instanceRequestV2Repository).findAllRequestsAndApplyAction(any(), anyInt(), anyInt(), anyInt());
        when(instanceV2Repository.findInstancesByRequestId(REQUEST_ID))
                .thenAnswer(inv -> List.copyOf(stored));
        doAnswer(inv -> {
            stored.remove((InstanceV2Entity) inv.getArgument(0));
            return null;
        }).when(instanceV2Repository).delete(any(InstanceV2Entity.class), eq(false));

        task.execute();

        var order = inOrder(workerIdentifierRepository, instanceV2Repository, instanceRequestV2Repository);
        order.verify(workerIdentifierRepository).deleteByClusterIdAndInstanceId("cluster-a", "inst-a");
        order.verify(instanceV2Repository).delete(any(InstanceV2Entity.class), eq(false));
        order.verify(workerIdentifierRepository).deleteByClusterIdAndInstanceId("cluster-b", "inst-b");
        order.verify(instanceV2Repository).delete(any(InstanceV2Entity.class), eq(false));
        order.verify(instanceRequestV2Repository).delete(request);
    }

    private static InstanceV2Entity terminatedInstance(String instanceId, String zone) {
        return InstanceV2Entity.builder()
                .instanceId(instanceId)
                .requestId(REQUEST_ID)
                .zone(zone)
                .instanceStateName(SpotInstanceInternalState.TERMINATED)
                .build();
    }
}
