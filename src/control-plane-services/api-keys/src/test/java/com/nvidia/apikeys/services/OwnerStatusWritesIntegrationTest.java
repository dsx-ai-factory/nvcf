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

package com.nvidia.apikeys.services;

import static com.nvidia.apikeys.TestData.API_KEY_HASH_1;
import static com.nvidia.apikeys.TestData.CREATE_KEY_REQUEST_VO;
import static com.nvidia.apikeys.TestData.KEY_OWNER_VO_1;
import static com.nvidia.apikeys.TestData.KEY_VO_1;
import static com.nvidia.apikeys.TestData.TEST_TIME;
import static com.nvidia.apikeys.scheduler.MultiTenantApiKeysMigrationTask.COMPLETION_MARKER_TABLE_NAME;
import static com.nvidia.apikeys.scheduler.MultiTenantApiKeysMigrationTask.COMPLETION_MARKER_RECORD_KEY;
import static org.assertj.core.api.Assertions.assertThat;

import com.datastax.oss.driver.api.core.CqlSession;
import com.nvidia.apikeys.App;
import com.nvidia.apikeys.config.IntegrationTestConfiguration;
import com.nvidia.apikeys.config.NakProperties;
import com.nvidia.apikeys.persistance.dao.KeysDao;
import com.nvidia.apikeys.persistance.dao.OwnerStatusByAccountDao;
import com.nvidia.apikeys.persistance.dao.RowUpdateLockDao;
import com.nvidia.apikeys.persistance.models.KeyByOwnerAndAccountAndServiceModel;
import com.nvidia.apikeys.persistance.repositories.KeyByOwnerAndAccountAndServiceRepository;
import com.nvidia.apikeys.persistance.repositories.OwnerStatusByAccountRepository;
import com.nvidia.apikeys.utils.TestClock;
import com.nvidia.apikeys.vo.KeyOwnerStatus;
import java.time.ZoneId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.resttestclient.autoconfigure.AutoConfigureTestRestTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ContextConfiguration;

@ExtendWith(IntegrationTestConfiguration.TestCleanerExtension.class)
@AutoConfigureTestRestTemplate
@SpringBootTest(
        classes = App.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "spring.profiles.active=integrationtest")
@ContextConfiguration(initializers = IntegrationTestConfiguration.Initializer.class)
class OwnerStatusWritesIntegrationTest {

    @Autowired
    private KeysDao keysDao;
    @Autowired
    private KeysService keysService;
    @Autowired
    private OwnerStatusByAccountRepository ownerStatusRepository;
    @Autowired
    private OwnerStatusByAccountDao ownerStatuses;
    @Autowired
    private KeyByOwnerAndAccountAndServiceRepository accountRepository;
    @Autowired
    private CqlSession session;
    @Autowired
    private NakProperties properties;
    @Autowired
    private RowUpdateLockDao markers;

    @BeforeEach
    void freezeClock() {
        TestClock.setBaseClock(TestClock.fixed(TEST_TIME, ZoneId.systemDefault()));
    }

    @AfterEach
    void resetClock() {
        TestClock.resetToDefaults();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void v1KeyCreateKeepsStatusInConfiguredAccountWhenKeyBelongsToAnotherAccount(boolean completed) {
        if (completed) {
            markers.markCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY, TEST_TIME);
        }
        var key = KEY_VO_1.toBuilder().ncaId("other-account").ncaIdInDetails("other-account").build();
        var owner = KEY_OWNER_VO_1.toBuilder().ownerStatus(KeyOwnerStatus.SUSPENDED).build();

        keysDao.create(key, owner);

        assertThat(accountRepository.findByNcaIdAndOwnerTypeAndOwnerId(
                "other-account", owner.getOwnerType(), owner.getOwnerId())).hasSize(1);
        assertThat(keysDao.getKeyOwner(owner.getOwnerType(), owner.getOwnerId())).get()
                .satisfies(stored -> assertThat(stored.getOwnerStatus()).isEqualTo(KeyOwnerStatus.SUSPENDED));
        assertThat(ownerStatusRepository.findByNcaIdAndOwnerTypeAndOwnerId(
                properties.getNcaId(), owner.getOwnerType(), owner.getOwnerId())).get()
                .satisfies(stored -> assertThat(stored.getOwnerStatus()).isEqualTo(KeyOwnerStatus.SUSPENDED));
    }

    @Test
    void ownerStatusWithoutKeysWritesBothCopiesAtTheSameTimestamp() {
        var owner = KEY_OWNER_VO_1.toBuilder().ownerStatus(KeyOwnerStatus.SUSPENDED)
                .ownerStatusUpdatedAt(TEST_TIME.plusSeconds(60)).build();

        assertThat(keysDao.save(owner)).isEqualTo(owner);

        var accountStatus = ownerStatusRepository.findByNcaIdAndOwnerTypeAndOwnerId(
                properties.getNcaId(), owner.getOwnerType(), owner.getOwnerId()).orElseThrow();
        assertThat(accountStatus.getOwnerStatus()).isEqualTo(owner.getOwnerStatus());
        assertThat(accountStatus.getUpdatedAt()).isEqualTo(owner.getOwnerStatusUpdatedAt());
        var legacyTimestamp = session.execute("select writetime(owner_status) as ts "
                + "from keys_by_owner_and_service where owner_type=? and owner_id=?",
                owner.getOwnerType().name(), owner.getOwnerId()).one().getLong("ts");
        var accountTimestamp = session.execute("select writetime(owner_status) as ts "
                + "from owner_status_by_account where nca_id=? and owner_type=? and owner_id=?",
                properties.getNcaId(), owner.getOwnerType().name(), owner.getOwnerId())
                .one().getLong("ts");
        assertThat(legacyTimestamp).isPositive().isEqualTo(accountTimestamp);
    }

    @Test
    void nullStatusKeepsTheLegacyWriteBehaviorInBothTables() {
        keysDao.save(KEY_OWNER_VO_1.toBuilder().ownerStatus(KeyOwnerStatus.SUSPENDED).build());
        var owner = KEY_OWNER_VO_1.toBuilder().ownerStatus(null)
                .ownerStatusUpdatedAt(TEST_TIME.plusSeconds(60)).build();

        assertThat(keysDao.save(owner)).isEqualTo(owner);

        assertThat(ownerStatusRepository.findByNcaIdAndOwnerTypeAndOwnerId(
                properties.getNcaId(), owner.getOwnerType(), owner.getOwnerId())).get()
                .satisfies(status -> {
                    assertThat(status.getOwnerStatus()).isNull();
                    assertThat(status.getUpdatedAt()).isEqualTo(owner.getOwnerStatusUpdatedAt());
                });
    }

    @Test
    void v1AccountReactivationPreservesIssuerSuspension() {
        var ncaId = properties.getNcaId();
        var owner = KEY_OWNER_VO_1;
        var issuer = KEY_VO_1.getIssuerServiceId();
        ownerStatuses.saveServiceStatus(ncaId, owner.getOwnerType(), owner.getOwnerId(),
                issuer, KeyOwnerStatus.SUSPENDED);
        keysDao.save(owner.toBuilder().ownerStatus(KeyOwnerStatus.SUSPENDED).build());

        assertThat(keysDao.save(owner)).isEqualTo(owner);

        assertThat(ownerStatuses.getAccountStatus(ncaId, owner.getOwnerType(), owner.getOwnerId()))
                .get().satisfies(status -> assertThat(status.getOwnerStatus()).isEqualTo(KeyOwnerStatus.ACTIVE));
        assertThat(ownerStatuses.getServiceStatus(ncaId, owner.getOwnerType(), owner.getOwnerId(), issuer))
                .get().satisfies(status -> assertThat(status.getOwnerStatus()).isEqualTo(KeyOwnerStatus.SUSPENDED));
        assertThat(ownerStatuses.getEffectiveStatus(ncaId, owner.getOwnerType(), owner.getOwnerId(), issuer))
                .isEqualTo(KeyOwnerStatus.SUSPENDED);
    }

    @Test
    void ownerStatusUpdatePreservesKeysAndStatusCreationTime() {
        keysService.createKey(CREATE_KEY_REQUEST_VO);
        var keyBefore = keysDao.getKeyByHash(API_KEY_HASH_1).orElseThrow();
        var accountKeyBefore = accountRow();
        var statusBefore = ownerStatusRepository.findByNcaIdAndOwnerTypeAndOwnerId(
                properties.getNcaId(), KEY_OWNER_VO_1.getOwnerType(), KEY_OWNER_VO_1.getOwnerId())
                .orElseThrow();
        var owner = KEY_OWNER_VO_1.toBuilder().ownerStatus(KeyOwnerStatus.SUSPENDED)
                .ownerStatusUpdatedAt(TEST_TIME.plusSeconds(60)).build();

        keysDao.save(owner);

        assertThat(keysDao.getKeyByHash(API_KEY_HASH_1)).contains(keyBefore);
        assertThat(accountRow()).isEqualTo(accountKeyBefore);
        assertThat(ownerStatusRepository.findByNcaIdAndOwnerTypeAndOwnerId(
                properties.getNcaId(), owner.getOwnerType(), owner.getOwnerId())).get()
                .satisfies(status -> {
                    assertThat(status.getOwnerStatus()).isEqualTo(KeyOwnerStatus.SUSPENDED);
                    assertThat(status.getCreatedAt()).isEqualTo(statusBefore.getCreatedAt());
                    assertThat(status.getUpdatedAt()).isEqualTo(owner.getOwnerStatusUpdatedAt());
                });
    }

    private KeyByOwnerAndAccountAndServiceModel accountRow() {
        var rows = accountRepository.findByNcaIdAndOwnerTypeAndOwnerId(
                properties.getNcaId(), KEY_VO_1.getOwnerType(), KEY_VO_1.getOwnerId());
        assertThat(rows).hasSize(1);
        return rows.getFirst();
    }

}
