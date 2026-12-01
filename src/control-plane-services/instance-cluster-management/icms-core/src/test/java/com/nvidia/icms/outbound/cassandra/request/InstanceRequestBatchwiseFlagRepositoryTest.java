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
package com.nvidia.icms.outbound.cassandra.request;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.nvidia.icms.factory.InstanceRequestEntityFactory;
import com.nvidia.icms.inbound.rest.model.SpotInstanceRequestState;
import com.nvidia.icms.inbound.rest.model.SpotRequestStatusCode;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.beans.factory.annotation.Autowired;

class InstanceRequestBatchwiseFlagRepositoryTest extends InstanceRequestTestBase {

    @Autowired
    private InstanceRequestV2Repository repository;

    @Autowired
    private InstanceRequestV2Repo requests;

    @ParameterizedTest
    @CsvSource(value = {
            "OPEN,NULL", "OPEN,false", "OPEN,true",
            "ACTIVE,NULL", "ACTIVE,false", "ACTIVE,true"
    }, nullValues = "NULL")
    void enableBatchwiseInfo_preservesLifecycleFields(
            SpotInstanceRequestState state, Boolean initialFlag) {
        var request = InstanceRequestEntityFactory.createDefaultInstanceRequestV2(
                null, null, null, row -> {
                    row.setState(state);
                    row.setStatusCode(state == SpotInstanceRequestState.OPEN
                            ? SpotRequestStatusCode.PENDING_FULFILLMENT.toString()
                            : SpotRequestStatusCode.FULFILLED.toString());
                    row.setStatusMessage("Existing request status");
                    row.setStatusUpdateTime(Instant.parse("2026-11-01T00:00:00Z"));
                    row.setCheckBatchwiseInfo(initialFlag);
                    row.setInstanceCount(7);
                });
        repository.insert(request);
        var expected = requests.findById(request.getRequestId()).orElseThrow();
        expected.setCheckBatchwiseInfo(true);

        assertTrue(repository.enableBatchwiseInfoIfOpenOrActive(request.getRequestId()));

        assertInstanceRequestV2EntityEquals(expected,
                requests.findById(request.getRequestId()).orElseThrow());
    }

    @ParameterizedTest
    @EnumSource(value = SpotInstanceRequestState.class,
            names = {"CLOSED", "CANCELED", "FAILED"})
    void enableBatchwiseInfo_doesNotModifyTerminatedRequests(SpotInstanceRequestState state) {
        var request = InstanceRequestEntityFactory.createDefaultInstanceRequestV2(
                null, null, null, row -> {
                    row.setStatusCode(SpotRequestStatusCode.PENDING_FULFILLMENT.toString());
                    row.setCheckBatchwiseInfo(false);
                });
        repository.insert(request);
        // Termination wins after the acknowledgment read and before its flag update.
        request.setState(state);
        request.setStatusCode(SpotRequestStatusCode.REQUEST_TERMINATED_BY_USER.toString());
        repository.update(request);
        var before = requests.findById(request.getRequestId()).orElseThrow();

        assertFalse(repository.enableBatchwiseInfoIfOpenOrActive(request.getRequestId()));

        assertInstanceRequestV2EntityEquals(before,
                requests.findById(request.getRequestId()).orElseThrow());
    }

    @Test
    void enableBatchwiseInfo_doesNotRecreateDeletedRequests() {
        String requestId = UUID.randomUUID().toString();

        assertFalse(repository.enableBatchwiseInfoIfOpenOrActive(requestId));

        assertTrue(requests.findById(requestId).isEmpty());
    }
}
