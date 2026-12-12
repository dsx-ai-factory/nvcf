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

package com.nvidia.apikeys.persistance.models;

import static com.nvidia.apikeys.vo.KeyOwnerStatus.ACTIVE;
import static com.nvidia.apikeys.vo.KeyOwnerType.USER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;

import java.time.Instant;
import org.junit.jupiter.api.Test;

class OwnerStatusModelTest {

    @Test
    void accountRecordRequiresStatus() {
        assertThatNullPointerException().isThrownBy(() -> OwnerStatusByAccountModel.builder()
                .ncaId("account").ownerType(USER).ownerId("owner").build());
        assertThatNullPointerException().isThrownBy(() -> new OwnerStatusByAccountModel(
                "account", USER, "owner", null, Instant.EPOCH, Instant.EPOCH));
    }

    @Test
    void serviceRecordRequiresStatus() {
        assertThatNullPointerException().isThrownBy(() -> OwnerStatusByAccountAndServiceModel.builder()
                .ncaId("account").ownerType(USER).ownerId("owner").issuerServiceId("issuer").build());
        assertThatNullPointerException().isThrownBy(() -> new OwnerStatusByAccountAndServiceModel(
                "account", USER, "owner", "issuer", null, Instant.EPOCH, Instant.EPOCH));
    }

    @Test
    void accountStatusCannotBeCleared() {
        var record = OwnerStatusByAccountModel.builder()
                .ncaId("account").ownerType(USER).ownerId("owner").ownerStatus(ACTIVE).build();

        assertThatNullPointerException().isThrownBy(() -> record.setOwnerStatus(null));
        assertThat(record.getOwnerStatus()).isEqualTo(ACTIVE);
    }

    @Test
    void serviceStatusCannotBeCleared() {
        var record = OwnerStatusByAccountAndServiceModel.builder()
                .ncaId("account").ownerType(USER).ownerId("owner").issuerServiceId("issuer")
                .ownerStatus(ACTIVE).build();

        assertThatNullPointerException().isThrownBy(() -> record.setOwnerStatus(null));
        assertThat(record.getOwnerStatus()).isEqualTo(ACTIVE);
    }
}
