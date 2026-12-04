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
package com.nvidia.nvcf.service.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.nvidia.boot.exceptions.ForbiddenException;
import com.nvidia.nvcf.icms.client.IcmsStubService.DescribeInstancesResponse.Instance;
import com.nvidia.nvcf.persistence.function.entity.FunctionDeploymentEntity;
import com.nvidia.nvcf.service.function.FunctionDeploymentLookupService;
import com.nvidia.nvcf.service.function.FunctionLookupService;
import com.nvidia.nvcf.service.token.client.NotaryClient;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class WorkerNotaryServiceTest {

    private static final UUID FUNCTION_ID = UUID.randomUUID();
    private static final UUID VERSION_ID = UUID.randomUUID();
    private static final UUID DEPLOYMENT_ID = UUID.randomUUID();
    private static final List<String> IPS = List.of("10.0.0.1");

    private final NotaryClient notaryClient = mock(NotaryClient.class);
    private final FunctionDeploymentLookupService deploymentLookupService =
            mock(FunctionDeploymentLookupService.class);
    private final WorkerNotaryService service = new WorkerNotaryService(
            notaryClient, mock(FunctionLookupService.class), deploymentLookupService);

    @BeforeEach
    void setUp() {
        var deployment = mock(FunctionDeploymentEntity.class);
        when(deployment.getDeploymentId()).thenReturn(DEPLOYMENT_ID);
        when(deploymentLookupService.lookupDeploymentByVersionId(VERSION_ID))
                .thenReturn(Optional.of(deployment));
    }

    @Test
    void issuesAssertionForInstanceOfTheWorkersDeployment() {
        when(notaryClient.issueInstanceCredentialAssertionToken(
                FUNCTION_ID, VERSION_ID, "instance", IPS)).thenReturn("token");

        assertThat(service.validateAndIssueInstanceAssertion(
                FUNCTION_ID, VERSION_ID, instance(DEPLOYMENT_ID), IPS)).isEqualTo("token");
    }

    @Test
    void rejectsInstanceOfAnotherDeployment() {
        assertThatThrownBy(() -> service.validateAndIssueInstanceAssertion(
                FUNCTION_ID, VERSION_ID, instance(UUID.randomUUID()), IPS))
                .isInstanceOf(ForbiddenException.class);
        verifyNoInteractions(notaryClient);
    }

    @Test
    void rejectsInstanceWithoutDeployment() {
        assertThatThrownBy(() -> service.validateAndIssueInstanceAssertion(
                FUNCTION_ID, VERSION_ID, instance(null), IPS))
                .isInstanceOf(ForbiddenException.class);
        verifyNoInteractions(notaryClient);
    }

    @Test
    void rejectsRequestWithoutIps() {
        assertThatThrownBy(() -> service.validateAndIssueInstanceAssertion(
                FUNCTION_ID, VERSION_ID, instance(DEPLOYMENT_ID), List.of()))
                .isInstanceOf(ForbiddenException.class);
        verifyNoInteractions(notaryClient);
    }

    @Test
    void rejectsIpsTheInstanceDoesNotHave() {
        assertThatThrownBy(() -> service.validateAndIssueInstanceAssertion(
                FUNCTION_ID, VERSION_ID, instance(DEPLOYMENT_ID), List.of("10.0.0.2")))
                .isInstanceOf(ForbiddenException.class);
        verifyNoInteractions(notaryClient);
    }

    private static Instance instance(UUID deploymentId) {
        return Instance.builder()
                .instanceId("instance")
                .instanceIps(IPS)
                .deploymentId(deploymentId)
                .build();
    }
}
