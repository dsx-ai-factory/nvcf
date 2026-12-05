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
package com.nvidia.icms.inbound.rest.model.workers;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.validation.Validation;
import jakarta.validation.Validator;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class WorkerAuthTest {

    private static Validator validator;

    @BeforeAll
    static void setUpValidator() {
        validator = Validation.buildDefaultValidatorFactory().getValidator();
    }

    private static final String UID = "1c2d3e4f-5a6b-4c7d-8e9f-0a1b2c3d4e5f";

    private static WorkerAuth auth(List<WorkerIdentifier> identifiers) {
        return WorkerAuth.builder()
                .sub("system:serviceaccount:ns:nvcf-worker")
                .namespace("ns")
                .saUid("0b9f2c1e-8d3a-4f5b-9c6d-7e8f9a0b1c2d")
                .workerIdentifiers(identifiers)
                .build();
    }

    @Test
    void validIdentifiers_noViolations() {
        assertTrue(validator.validate(auth(List.of(new WorkerIdentifier("pod-a", UID)))).isEmpty());
    }

    @Test
    void nullIdentifierElement_isRejected() {
        assertFalse(validator.validate(auth(Arrays.asList((WorkerIdentifier) null))).isEmpty());
    }

    @Test
    void blankIdentifierName_isRejectedThroughTheCascade() {
        assertFalse(validator.validate(auth(List.of(new WorkerIdentifier(" ", UID)))).isEmpty());
    }
}
