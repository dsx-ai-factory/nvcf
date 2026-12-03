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
package com.nvidia.nvcf.service.scheduler;

import static com.nvidia.nvcf.persistence.function.entity.FunctionStatus.ACTIVE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.nvidia.nvcf.configuration.scheduler.FunctionDeploymentsTaskProperties;
import com.nvidia.nvcf.persistence.function.entity.FunctionDeploymentEntity;
import com.nvidia.nvcf.persistence.function.entity.FunctionDeploymentKey;
import com.nvidia.nvcf.persistence.function.entity.FunctionEntity;
import com.nvidia.nvcf.service.function.FunctionDeploymentContext;
import com.nvidia.nvcf.service.function.FunctionDeploymentLookupService;
import com.nvidia.nvcf.service.function.FunctionDeploymentReconciliationService;
import com.nvidia.nvcf.service.function.FunctionDeploymentService;
import com.nvidia.nvcf.service.function.FunctionLookupService;
import com.nvidia.nvcf.service.function.GracefulDeploymentCleanupService;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

@ExtendWith(MockitoExtension.class)
class FunctionDeploymentsTaskOwnershipTest {

    private static final List<String> REGIONS =
            List.of("us-east-1", "us-west-2", "eu-west-1");
    private static final UUID DEPLOYMENT_ID =
            UUID.fromString("10000000-0000-0000-0000-000000000000");
    private static final UUID FUNCTION_ID =
            UUID.fromString("20000000-0000-0000-0000-000000000000");

    @Mock
    private FunctionLookupService functionLookupService;

    @Mock
    private GracefulDeploymentCleanupService gracefulDeploymentCleanupService;

    @Mock
    private FunctionDeploymentReconciliationService functionDeploymentReconciliationService;

    @Mock
    private FunctionDeploymentLookupService functionDeploymentLookupService;

    @Mock
    private Tracer tracer;

    @Mock
    private FunctionDeploymentService functionDeploymentService;

    @Mock
    private CqlSession session;

    private final List<FunctionDeploymentsTask> tasks = new ArrayList<>();

    @AfterEach
    void closeTasks() {
        tasks.forEach(FunctionDeploymentsTask::close);
    }

    @Test
    void shouldAssignDeploymentsUsingUuidHash() {
        var expectedOwners = Map.of(
                UUID.fromString("00000000-0000-0000-0000-000000000000"), "us-east-1",
                UUID.fromString("00000000-0000-0000-0000-000000000001"), "us-west-2",
                UUID.fromString("00000000-0000-0000-0000-000000000002"), "eu-west-1",
                UUID.fromString("00000000-0000-0000-0000-0000e0000000"), "us-west-2");
        var regionalTasks = REGIONS.stream()
                .map(region -> Map.entry(region, task(region)))
                .toList();

        expectedOwners.forEach((functionVersionId, expectedOwner) -> {
            var deployment = deployment(functionVersionId);

            assertThat(regionalTasks.stream()
                               .filter(entry -> entry.getValue().owns(deployment))
                               .map(Map.Entry::getKey))
                    .containsExactly(expectedOwner);
        });
    }

    @Test
    void shouldPassCurrentRegionToReconciliation() {
        var currentRegion = "us-west-2";
        var function = mock(FunctionEntity.class);
        var deploymentContext = mock(FunctionDeploymentContext.class);
        var span = mock(Span.class);
        when(function.getFunctionStatus()).thenReturn(ACTIVE);

        task(currentRegion).handleFunctionDeployment(function, deploymentContext, span);

        verify(functionDeploymentReconciliationService)
                .reconcile(function, deploymentContext, currentRegion);
    }

    @Test
    void shouldPopulateOnlyMissingShards() {
        var missing = deployment(UUID.randomUUID());
        var populated = deployment(UUID.randomUUID());
        populated.setShardId(42);
        var update = mock(PreparedStatement.class);
        var bound = mock(BoundStatement.class);
        var versionId = missing.getKey().getFunctionVersionId();
        when(session.prepare("UPDATE functions_deployment_v2 SET shard_id = ? "
                + "WHERE function_version_id = ?"))
                .thenReturn(update);
        when(update.bind(FunctionDeploymentEntity.shardId(versionId), versionId))
                .thenReturn(bound);

        var task = task("us-east-1");
        task.populateMissingShards(List.of(missing, populated));
        task.populateMissingShards(List.of(missing, populated));

        assertThat(missing.getShardId()).isEqualTo(FunctionDeploymentEntity.shardId(versionId));
        assertThat(populated.getShardId()).isEqualTo(42);
        verify(session).execute(bound);
    }

    @Test
    void shouldSkipShardPopulationWhenDisabled() {
        var task = task("us-east-1");
        ReflectionTestUtils.setField(task, "deploymentShardBackfillEnabled", false);

        task.populateMissingShards(List.of(deployment(UUID.randomUUID())));

        verify(session, never()).prepare(any(String.class));
    }

    @Test
    void shouldContinuePopulatingAfterFailedWrite() {
        var first = deployment(UUID.randomUUID());
        var second = deployment(UUID.randomUUID());
        var update = mock(PreparedStatement.class);
        var firstBound = mock(BoundStatement.class);
        var secondBound = mock(BoundStatement.class);
        when(session.prepare(any(String.class))).thenReturn(update);
        when(update.bind(FunctionDeploymentEntity.shardId(first.getKey().getFunctionVersionId()),
                first.getKey().getFunctionVersionId())).thenReturn(firstBound);
        when(update.bind(FunctionDeploymentEntity.shardId(second.getKey().getFunctionVersionId()),
                second.getKey().getFunctionVersionId())).thenReturn(secondBound);
        when(session.execute(firstBound))
                .thenThrow(new IllegalStateException("temporary failure"))
                .thenReturn(null);

        var task = task("us-east-1");
        task.populateMissingShards(List.of(first, second));

        assertThat(first.getShardId()).isNull();
        assertThat(second.getShardId()).isEqualTo(
                FunctionDeploymentEntity.shardId(second.getKey().getFunctionVersionId()));

        task.populateMissingShards(List.of(first, second));
        assertThat(first.getShardId()).isEqualTo(
                FunctionDeploymentEntity.shardId(first.getKey().getFunctionVersionId()));
        verify(session, times(2)).execute(firstBound);
        verify(session).execute(secondBound);
    }

    private FunctionDeploymentsTask task(String currentRegion) {
        var taskProperties = new FunctionDeploymentsTaskProperties();
        taskProperties.setCurrentRegion(currentRegion);
        taskProperties.setRegions(REGIONS);
        taskProperties.setMaxConcurrency(1);
        var task = new FunctionDeploymentsTask(
                functionLookupService,
                gracefulDeploymentCleanupService,
                taskProperties,
                functionDeploymentReconciliationService,
                functionDeploymentLookupService,
                tracer,
                functionDeploymentService,
                session);
        tasks.add(task);
        return task;
    }

    private static FunctionDeploymentEntity deployment(UUID functionVersionId) {
        return FunctionDeploymentEntity.builder()
                .key(FunctionDeploymentKey.builder()
                             .functionVersionId(functionVersionId)
                             .build())
                .deploymentId(DEPLOYMENT_ID)
                .functionId(FUNCTION_ID)
                .ncaId("test-nca")
                .build();
    }
}
