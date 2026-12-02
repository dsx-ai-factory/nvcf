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
package com.nvidia.nvcf.rest.function.deployment;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.nvidia.boot.exceptions.NotFoundException;
import com.nvidia.nvcf.persistence.function.entity.FunctionDeploymentEntity;
import com.nvidia.nvcf.rest.function.deployment.dto.UpdateGpuSpecificationRequest;
import com.nvidia.nvcf.service.function.FunctionAuditService;
import com.nvidia.nvcf.service.function.FunctionDeploymentService;
import com.nvidia.nvcf.service.function.GpuSpecificationService;
import jakarta.servlet.http.HttpServletRequest;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.security.core.Authentication;

class FunctionDeploymentFacadeGpuSpecificationTest {

    private final FunctionAuditService auditService = mock(FunctionAuditService.class);
    private final GpuSpecificationService gpuSpecificationService =
            mock(GpuSpecificationService.class);
    private final FunctionDeploymentFacade facade = new FunctionDeploymentFacade(
            auditService, mock(FunctionDeploymentService.class), gpuSpecificationService);

    @Test
    void rejectsGpuSpecificationUpdateForAnotherAccountsDeployment() {
        var deployment = mock(FunctionDeploymentEntity.class);
        when(deployment.getNcaId()).thenReturn("other-account");
        when(deployment.getDeploymentId()).thenReturn(UUID.randomUUID());

        assertThatThrownBy(() -> facade.updateGpuSpecification(
                "caller-account", deployment, UUID.randomUUID(),
                mock(UpdateGpuSpecificationRequest.class), mock(HttpServletRequest.class),
                mock(Authentication.class)))
                .isInstanceOf(NotFoundException.class);
        verifyNoInteractions(gpuSpecificationService, auditService);
    }
}
