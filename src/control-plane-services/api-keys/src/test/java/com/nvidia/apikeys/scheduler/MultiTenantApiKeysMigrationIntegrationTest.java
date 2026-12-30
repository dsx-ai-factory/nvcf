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

package com.nvidia.apikeys.scheduler;

import static com.nvidia.apikeys.TestData.KEY_BY_OWNER_AND_SERVICE_VO_1;
import static com.nvidia.apikeys.TestData.KEY_OWNER_VO_1;
import static com.nvidia.apikeys.TestData.KEY_VO_1;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

import com.datastax.oss.driver.api.core.CqlSession;
import com.nvidia.apikeys.App;
import com.nvidia.apikeys.config.IntegrationTestConfiguration;
import com.nvidia.apikeys.config.MultiTenantApiKeysMigrationProperties;
import com.nvidia.apikeys.config.NakProperties;
import com.nvidia.apikeys.facade.AdminFacade;
import com.nvidia.apikeys.persistance.dao.MultiTenantApiKeysMigrationDao.RowWithWriteTimes;
import com.nvidia.apikeys.persistance.dao.MultiTenantApiKeysMigrationDao;
import com.nvidia.apikeys.persistance.dao.KeysDao;
import com.nvidia.apikeys.persistance.dao.OwnerStatusByAccountDao;
import com.nvidia.apikeys.persistance.dao.RowUpdateLockDao;
import com.nvidia.apikeys.persistance.models.KeyByOwnerAndAccountAndServiceModel;
import com.nvidia.apikeys.persistance.models.KeyByOwnerAndServiceModel;
import com.nvidia.apikeys.persistance.models.KeyModel;
import com.nvidia.apikeys.persistance.models.OwnerStatusByAccountModel;
import com.nvidia.apikeys.services.ServicesService;
import com.nvidia.apikeys.vo.KeyByOwnerAndAccountAndServiceVo;
import com.nvidia.apikeys.vo.KeyByOwnerAndServiceVo;
import com.nvidia.apikeys.vo.KeyStatus;
import com.nvidia.apikeys.vo.KeyOwnerStatus;
import com.nvidia.apikeys.vo.KeyOwnerType;
import com.nvidia.apikeys.vo.KeyVo;
import com.nvidia.boot.jwt.services.mapping.EncryptedModelConverter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.api.OpenTelemetry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import net.javacrumbs.shedlock.core.ClockProvider;
import net.javacrumbs.shedlock.core.DefaultLockingTaskExecutor;
import net.javacrumbs.shedlock.core.LockConfiguration;
import net.javacrumbs.shedlock.core.LockExtender;
import net.javacrumbs.shedlock.core.LockProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.BeanUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.resttestclient.autoconfigure.AutoConfigureTestRestTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.cassandra.core.CassandraTemplate;
import org.springframework.data.cassandra.core.DeleteOptions;
import org.springframework.data.cassandra.core.InsertOptions;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

@ExtendWith(IntegrationTestConfiguration.TestCleanerExtension.class)
@AutoConfigureTestRestTemplate
@SpringBootTest(classes = App.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "spring.profiles.active=integrationtest")
@ContextConfiguration(initializers = IntegrationTestConfiguration.Initializer.class)
class MultiTenantApiKeysMigrationIntegrationTest {
    @Autowired
    private CassandraTemplate template;
    @Autowired
    private CqlSession session;
    @Autowired
    private MultiTenantApiKeysMigrationDao dao;
    @Autowired
    private KeysDao keysDao;
    @Autowired
    private OwnerStatusByAccountDao ownerStatuses;
    @Autowired
    private RowUpdateLockDao rowUpdateLockDao;
    @Autowired
    private NakProperties nakProperties;
    @Autowired
    private MultiTenantApiKeysMigrationProperties migrationProperties;
    @Autowired
    private ServicesService servicesService;
    @Autowired
    private OpenTelemetry telemetry;
    @Autowired
    private LockProvider lockProvider;
    @Autowired
    private AdminFacade adminFacade;
    @Autowired
    private ScheduledTaskService scheduler;
    @MockitoSpyBean
    private MultiTenantApiKeysMigrationTask migrationTask;
    @Autowired
    private EncryptedModelConverter<KeyByOwnerAndServiceModel, KeyByOwnerAndServiceVo> legacyKeyConverter;
    @Autowired
    private EncryptedModelConverter<KeyByOwnerAndAccountAndServiceModel,
            KeyByOwnerAndAccountAndServiceVo> accountKeyConverter;
    @Autowired
    private EncryptedModelConverter<KeyModel, KeyVo> credentialConverter;

    private MultiTenantApiKeysMigrationProperties savedConfig;
    private String savedNcaId;
    private long timestamp;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void configure() {
        savedConfig = new MultiTenantApiKeysMigrationProperties();
        BeanUtils.copyProperties(migrationProperties, savedConfig);
        savedNcaId = nakProperties.getNcaId();
        BeanUtils.copyProperties(MultiTenantApiKeysMigrationProperties.builder()
                .pageSize(1).batchDelay(Duration.ZERO).settleDelay(Duration.ofMillis(1)).build(), migrationProperties);
        timestamp = Instant.now().minusSeconds(600).toEpochMilli() * 1000;
        meterRegistry = new SimpleMeterRegistry();
    }

    @AfterEach
    void restore() {
        BeanUtils.copyProperties(savedConfig, migrationProperties);
        nakProperties.setNcaId(savedNcaId);
        meterRegistry.close();
    }

    @Test
    void copiesRawEncryptedLegacyRowsAndKeepsCredentialDetailsAndStaticStatus() {
        var source = source().toBuilder().createdAt(Instant.parse("2023-10-03T08:25:24.123456789Z")).build();
        seed(source, true);
        var credentialBefore = dao.findCredential(source.getKeyHash()).orElseThrow().model();
        session.execute("UPDATE keys_by_owner_and_service USING TIMESTAMP ? SET owner_status=? "
                + "WHERE owner_type=? AND owner_id=?", timestamp + 10000, "SUSPENDED",
                source.getOwnerType().name(), source.getOwnerId());
        var task = task(dao);

        task.runMigration(() -> { });

        var copied = account(source);
        assertThat(copied.getKeyStatus()).isEqualTo(KeyStatus.ACTIVE);
        assertThat(copied.getCreatedAt()).isEqualTo(source.getCreatedAt().truncatedTo(ChronoUnit.MILLIS));
        assertThat(copied.getExpiresAt()).isEqualTo(source.getExpiresAt());
        assertThat(copied.getDeletesAt()).isEqualTo(source.getDeletesAt());
        assertThat(copied.getIssuerServiceId()).isEqualTo(servicesService.toCanonicalId(source.getIssuerServiceId()));
        assertThat(copied.getAudienceServiceIds()).isEqualTo(Set.of(
                servicesService.toCanonicalId(source.getIssuerServiceId())));
        assertThat(copied.getNcaIdInDetails()).isEqualTo(savedNcaId);
        assertThat(dao.findAccountKey(accountModel(source)).orElseThrow().rowWriteTimeMicros()).isEqualTo(timestamp);
        assertThat(dao.legacyKeyPage(null, 10).rows().getFirst().rowWriteTimeMicros()).isEqualTo(timestamp);
        var credentialAfter = dao.findCredential(source.getKeyHash()).orElseThrow();
        assertThat(credentialAfter.model().getNcaId()).isEqualTo(savedNcaId);
        assertThat(credentialAfter.model().getKeyDetails()).isEqualTo(credentialBefore.getKeyDetails());
        assertThat(credentialAfter.rowWriteTimeMicros()).isEqualTo(timestamp);
        var status = ownerStatuses.getAccountStatus(savedNcaId, source.getOwnerType(), source.getOwnerId()).orElseThrow();
        assertThat(status.getOwnerStatus()).isEqualTo(KeyOwnerStatus.SUSPENDED);
        assertThat(dao.findAccountStatus(status).orElseThrow().rowWriteTimeMicros()).isEqualTo(timestamp + 10000);
        assertThat(markerPresent()).isFalse();

        task.runMigration(() -> { });
        assertThat(markerPresent()).isTrue();
        assertThat(result("already_copied")).isEqualTo(2);
    }

    @Test
    void copyPreservesIndividualColumnTimesAndDerivesCreatedAtFromDetails() {
        var source = source().toBuilder().ncaId(savedNcaId).ncaIdInDetails(savedNcaId)
                .expiresAt(Instant.parse("2030-01-01T00:00:00Z"))
                .deletesAt(Instant.parse("2031-01-01T00:00:00Z")).build();
        seed(source, false);
        var updatedDetails = legacyKeyConverter.voToModel(source.toBuilder().description("updated details").build());
        session.execute("UPDATE keys_by_owner_and_service USING TIMESTAMP ? SET key_details=? "
                        + "WHERE owner_type=? AND owner_id=? AND issuer_service_id=? AND key_id=?",
                timestamp + 20, updatedDetails.getKeyDetails(), source.getOwnerType().name(), source.getOwnerId(),
                source.getIssuerServiceId(), source.getKeyId());
        session.execute("UPDATE keys_by_owner_and_service USING TIMESTAMP ? SET expires_at=?, deletes_at=? "
                        + "WHERE owner_type=? AND owner_id=? AND issuer_service_id=? AND key_id=?",
                timestamp + 10, source.getExpiresAt(), source.getDeletesAt(), source.getOwnerType().name(),
                source.getOwnerId(), source.getIssuerServiceId(), source.getKeyId());
        setOwnerNcaId(source, savedNcaId, timestamp + 100);

        task(dao).runMigration(() -> { });

        var copied = dao.findAccountKey(accountModel(source)).orElseThrow();
        assertThat(copied.columnWriteTimes()).containsEntry("key_status", timestamp)
                .containsEntry("expires_at", timestamp + 10).containsEntry("deletes_at", timestamp + 10)
                .containsEntry("key_details", timestamp + 20).containsEntry("created_at", timestamp + 20);
        assertThat(copied.rowWriteTimeMicros()).isEqualTo(timestamp + 20);
        assertThat(account(source).getDescription()).isEqualTo("updated details");
        task(dao).runMigration(() -> { });
        assertThat(markerPresent()).isTrue();
    }

    @Test
    void matchingStatusValuesAdvanceWriteTimeAndRejectAnOlderDelayedUpdate() {
        var source = source().toBuilder().ncaId(savedNcaId).ncaIdInDetails(savedNcaId)
                .createdAt(Instant.parse("2023-10-03T08:25:24.123Z")).keyStatus(KeyStatus.ACTIVE).build();
        seed(source, true);
        var accountKey = accountModel(source);
        dao.insertAccountKeyAt(accountKey, timestamp);
        session.execute("UPDATE keys_by_owner_and_service USING TIMESTAMP ? SET key_status=? "
                        + "WHERE owner_type=? AND owner_id=? AND issuer_service_id=? AND key_id=?",
                timestamp + 100, KeyStatus.ACTIVE.name(), source.getOwnerType().name(), source.getOwnerId(),
                source.getIssuerServiceId(), source.getKeyId());
        assertThat(account(source)).isEqualTo(target(source));
        assertThat(dao.findAccountKey(accountKey).orElseThrow().columnWriteTimes())
                .containsEntry(KeyByOwnerAndAccountAndServiceModel.COLUMN_KEY_STATUS, timestamp);
        var task = task(dao);

        task.runMigration(() -> { });

        assertThat(dao.findAccountKey(accountKey).orElseThrow().columnWriteTimes())
                .containsEntry(KeyByOwnerAndAccountAndServiceModel.COLUMN_KEY_STATUS, timestamp + 100);
        assertThat(markerPresent()).isFalse();
        session.execute("UPDATE keys_by_owner_and_account_and_service USING TIMESTAMP ? SET key_status=? "
                        + "WHERE nca_id=? AND owner_type=? AND owner_id=? AND issuer_service_id=? AND key_id=?",
                timestamp + 50, KeyStatus.SUSPENDED.name(), accountKey.getNcaId(),
                accountKey.getOwnerType().name(), accountKey.getOwnerId(),
                accountKey.getIssuerServiceId(), accountKey.getKeyId());
        assertThat(account(source).getKeyStatus()).isEqualTo(KeyStatus.ACTIVE);

        task.runMigration(() -> { });

        assertThat(markerPresent()).isTrue();
    }

    @Test
    void interruptedCopyBetweenColumnTimesConvergesOnRetry() {
        var source = source();
        seed(source, false);
        session.execute("UPDATE keys_by_owner_and_service USING TIMESTAMP ? SET key_status=? "
                        + "WHERE owner_type=? AND owner_id=? AND issuer_service_id=? AND key_id=?",
                timestamp + 10, "SUSPENDED", source.getOwnerType().name(), source.getOwnerId(),
                source.getIssuerServiceId(), source.getKeyId());
        var interrupted = spy(dao);
        doAnswer(call -> {
            call.callRealMethod();
            throw new IllegalStateException("interrupted between column writes");
        }).when(interrupted).insertAccountKeyAt(any(), anyLong());

        task(interrupted).runMigration(() -> { });

        assertThat(dao.findAccountKey(accountModel(source)).orElseThrow().model().getKeyDetails()).isNotBlank();
        assertThat(markerPresent()).isFalse();
        task(dao).runMigration(() -> { });
        task(dao).runMigration(() -> { });

        var copied = dao.findAccountKey(accountModel(source)).orElseThrow();
        assertThat(copied.model().getKeyStatus()).isEqualTo(KeyStatus.SUSPENDED);
        assertThat(copied.columnWriteTimes()).containsEntry("key_status", timestamp + 10)
                .containsEntry("key_details", timestamp);
        assertThat(markerPresent()).isTrue();
    }

    @Test
    void newerAssignmentMetadataDoesNotPromoteStaleAccountValues() {
        var source = source().toBuilder().ncaId(savedNcaId).ncaIdInDetails(savedNcaId).build();
        seed(source, true);
        var newer = target(source).toBuilder().keyStatus(KeyStatus.SUSPENDED)
                .description("newer account details").expiresAt(Instant.parse("2030-01-01T00:00:00Z"))
                .deletesAt(Instant.parse("2031-01-01T00:00:00Z")).build();
        dao.insertAccountKeyAt(accountKeyConverter.voToModel(newer), timestamp + 50);
        setOwnerNcaId(source, savedNcaId, timestamp + 100);

        task(dao).runMigration(() -> { });

        var stored = account(source);
        assertThat(stored.getKeyStatus()).isEqualTo(newer.getKeyStatus());
        assertThat(stored.getDescription()).isEqualTo(newer.getDescription());
        assertThat(stored.getExpiresAt()).isEqualTo(newer.getExpiresAt());
        assertThat(stored.getDeletesAt()).isEqualTo(newer.getDeletesAt());
        assertThat(dao.findAccountKey(accountModel(source)).orElseThrow().rowWriteTimeMicros()).isEqualTo(timestamp + 50);
        assertThat(markerPresent()).isFalse();
    }

    @Test
    void newerAssignmentMetadataDoesNotResurrectDeletedAccountColumn() {
        var source = source().toBuilder().ncaId(savedNcaId).ncaIdInDetails(savedNcaId)
                .expiresAt(Instant.parse("2030-01-01T00:00:00Z")).build();
        seed(source, true);
        var target = accountModel(source);
        dao.insertAccountKeyAt(target, timestamp);
        session.execute("UPDATE keys_by_owner_and_account_and_service USING TIMESTAMP ? SET expires_at=null "
                        + "WHERE nca_id=? AND owner_type=? AND owner_id=? AND issuer_service_id=? AND key_id=?",
                timestamp + 50, target.getNcaId(), target.getOwnerType().name(), target.getOwnerId(),
                target.getIssuerServiceId(), target.getKeyId());
        setOwnerNcaId(source, savedNcaId, timestamp + 100);

        task(dao).runMigration(() -> { });

        assertThat(dao.findAccountKey(target).orElseThrow().model().getExpiresAt()).isNull();
        assertThat(markerPresent()).isFalse();
    }

    @Test
    void pagesAcrossKeysAndSkipsPartitionsThatOnlyHoldUserStatus() {
        for (var i = 0; i < 4; i++) {
            seed(source().toBuilder().keyId("key-" + i).keyHash("hash-" + i).build(), true);
        }
        session.execute("UPDATE keys_by_owner_and_service SET owner_status=? "
                + "WHERE owner_type=? AND owner_id=?", "ACTIVE", "USER", "status-only");
        var task = task(dao);

        task.runMigration(() -> { });

        for (var i = 0; i < 4; i++) {
            assertThat(account(source().toBuilder().keyId("key-" + i).keyHash("hash-" + i).build())
                    .getKeyId()).isEqualTo("key-" + i);
        }
        assertThat(result("copied")).isEqualTo(4);
        assertThat(result("skipped")).isEqualTo(1);
        assertThat(markerPresent()).isFalse();
        task.runMigration(() -> { });
        assertThat(markerPresent()).isTrue();
    }

    @Test
    void backfillsSuspensionWithoutKeysIntoConfiguredAccount() {
        session.execute("UPDATE keys_by_owner_and_service USING TIMESTAMP ? SET owner_status=? "
                + "WHERE owner_type=? AND owner_id=?", timestamp, "SUSPENDED", "USER", "status-only");

        task(dao).runMigration(() -> { });

        assertThat(ownerStatuses.getEffectiveStatus(savedNcaId, KeyOwnerType.USER, "status-only", "new-issuer"))
                .isEqualTo(KeyOwnerStatus.SUSPENDED);
        var status = ownerStatuses.getAccountStatus(savedNcaId, KeyOwnerType.USER, "status-only").orElseThrow();
        assertThat(status.getUpdatedAt()).isEqualTo(Instant.ofEpochMilli(timestamp / 1000));
        assertThat(markerPresent()).isFalse();
        task(dao).runMigration(() -> { });
        assertThat(markerPresent()).isTrue();
    }

    @Test
    void backfillsV1StatusInConfiguredAccountWhilePreservingEachKeysAccount() {
        var first = source().toBuilder().ncaId("account-a").ncaIdInDetails("account-a")
                .ownerStatus(KeyOwnerStatus.SUSPENDED).build();
        var second = first.toBuilder().ncaId("account-b").ncaIdInDetails("account-b")
                .issuerServiceId("other-issuer").keyId("other-key").keyHash("other-hash").build();
        seed(first, true);
        seed(second, true);

        task(dao).runMigration(() -> { });

        assertThat(ownerStatuses.getEffectiveStatus(savedNcaId, first.getOwnerType(), first.getOwnerId(), "new-issuer"))
                .isEqualTo(KeyOwnerStatus.SUSPENDED);
        for (var source : List.of(first, second)) {
            assertThat(dao.findAccountKey(accountModel(source).toBuilder().ncaId(source.getNcaId()).build())).isPresent();
        }
        task(dao).runMigration(() -> { });
        assertThat(markerPresent()).isTrue();
        assertThat(keysDao.getKeyOwner(first.getOwnerType(), first.getOwnerId())).get()
                .satisfies(owner -> assertThat(owner.getOwnerStatus()).isEqualTo(KeyOwnerStatus.SUSPENDED));
    }

    @Test
    void staleStatusBackfillCannotOverwriteConcurrentAccountReactivation() {
        var source = source().toBuilder().ownerStatus(KeyOwnerStatus.SUSPENDED).build();
        seed(source, true);
        var racing = spy(dao);
        doAnswer(call -> {
            OwnerStatusByAccountModel target = call.getArgument(0);
            dao.insertAccountStatusAt(target.toBuilder().ownerStatus(KeyOwnerStatus.ACTIVE).build(), timestamp + 10);
            return call.callRealMethod();
        }).when(racing).insertAccountStatusAt(any(), anyLong());

        task(racing).runMigration(() -> { });
        task(dao).runMigration(() -> { });

        assertThat(ownerStatuses.getEffectiveStatus(savedNcaId, source.getOwnerType(), source.getOwnerId(),
                source.getIssuerServiceId())).isEqualTo(KeyOwnerStatus.ACTIVE);
        assertThat(markerPresent()).isTrue();
    }

    @Test
    void laterLegacySuspensionIsPickedUpOnRetry() {
        var source = source();
        seed(source, true);
        task(dao).runMigration(() -> { });
        session.execute("UPDATE keys_by_owner_and_service USING TIMESTAMP ? SET owner_status=? "
                + "WHERE owner_type=? AND owner_id=?", timestamp + 10, "SUSPENDED",
                source.getOwnerType().name(), source.getOwnerId());

        task(dao).runMigration(() -> { });

        assertThat(ownerStatuses.getEffectiveStatus(savedNcaId, source.getOwnerType(), source.getOwnerId(),
                "new-issuer")).isEqualTo(KeyOwnerStatus.SUSPENDED);
        assertThat(markerPresent()).isFalse();
        task(dao).runMigration(() -> { });
        assertThat(markerPresent()).isTrue();
    }

    @Test
    void unknownIssuerAndLegacyOnlyPartialCreateAreCopiedWithoutFabricatingCredential() {
        var source = source().toBuilder().issuerServiceId("unregistered-issuer").build();
        seed(source, false);

        task(dao).runMigration(() -> { });

        assertThat(account(source).getIssuerServiceId()).isEqualTo("unregistered-issuer");
        assertThat(dao.findCredential(source.getKeyHash())).isEmpty();
        assertThat(result("unmapped")).isEqualTo(1);
        assertThat(adminFacade.listKeysInAllServices(source.getOwnerType(), source.getOwnerId()).getKeys())
                .extracting("id").containsExactly(source.getKeyId());
        task(dao).runMigration(() -> { });
        assertThat(markerPresent()).isTrue();
    }

    @Test
    void assignmentsSurviveConfigurationChangesAndConflictsBlockCompletion() {
        var source = source().toBuilder().ncaId("assigned").ncaIdInDetails("assigned").build();
        seed(source, true);
        nakProperties.setNcaId("new-default");

        task(dao).runMigration(() -> { });

        var target = accountModel(source).toBuilder().ncaId("assigned").build();
        assertThat(dao.findAccountKey(target)).isPresent();
        assertThat(dao.findCredential(source.getKeyHash()).orElseThrow().model().getNcaId()).isEqualTo("assigned");
        assertThat(dao.findAccountKey(accountModel(source))).isEmpty();
        session.execute("UPDATE keys USING TIMESTAMP ? SET nca_id=? WHERE api_key_hash=?",
                timestamp + 1, "conflicting", source.getKeyHash());

        task(dao).runMigration(() -> { });

        assertThat(result("conflict")).isEqualTo(1);
        assertThat(markerPresent()).isFalse();
        assertThat(dao.findCredential(source.getKeyHash()).orElseThrow().model().getNcaId()).isEqualTo("conflicting");
        assertThat(dao.findAccountKey(target).orElseThrow().rowWriteTimeMicros()).isEqualTo(timestamp);
    }

    @Test
    void credentialAssignmentIsKeptAfterTheDefaultChangesAndStaleAccountIsRepaired() {
        var source = source();
        seed(source, true);
        session.execute("UPDATE keys USING TIMESTAMP ? SET nca_id=? WHERE api_key_hash=?",
                timestamp, "assigned", source.getKeyHash());
        nakProperties.setNcaId("new-default");
        var stale = target(source).toBuilder().ncaId("assigned").ncaIdInDetails(null)
                .description("stale").build();
        dao.insertAccountKeyAt(accountKeyConverter.voToModel(stale), timestamp - 1);

        task(dao).runMigration(() -> { });

        var copied = accountKeyConverter.modelToVo(dao.findAccountKey(accountKeyConverter.voToModel(stale))
                .orElseThrow().model());
        assertThat(copied.getNcaId()).isEqualTo("assigned");
        assertThat(copied.getNcaIdInDetails()).isEqualTo("assigned");
        assertThat(copied.getDescription()).isEqualTo(source.getDescription());
        assertThat(dao.findCredential(source.getKeyHash()).orElseThrow().model().getNcaId()).isEqualTo("assigned");
        task(dao).runMigration(() -> { });
        assertThat(markerPresent()).isTrue();
    }

    @Test
    void restartAfterPartialPageAndLaterLegacyWritesConvergeEvenAfterM0() {
        var first = source();
        seed(first, true);
        var interrupted = spy(dao);
        doAnswer(call -> { throw new IllegalStateException("restart before account scan"); })
                .when(interrupted).accountKeyPage(any(), anyInt());
        task(interrupted).runMigration(() -> { });
        assertThat(markerPresent()).isFalse();

        task(dao).runMigration(() -> { });
        assertThat(markerPresent()).isTrue();
        var second = first.toBuilder().keyId("second-key").keyHash("second-hash").build();
        seed(second, true);
        task(dao).runMigration(() -> { });
        assertThat(account(second).getKeyId()).isEqualTo("second-key");
        assertThat(markerPresent()).isTrue();
    }

    @Test
    void keyCreatedByTheWritePathMatchesWhatTheMigrationExpects() {
        var key = KEY_VO_1.toBuilder().ncaId(nakProperties.getNcaId()).build();
        keysDao.create(key, KEY_OWNER_VO_1);
        var owner = new KeyByOwnerAndServiceVo(key, KEY_OWNER_VO_1);

        assertThat(account(owner)).usingRecursiveComparison().isEqualTo(target(owner));
    }

    @Test
    void rerunAfterDeletingTheMarkerRecreatesItForAKeyCreatedByTheWritePath() {
        var key = KEY_VO_1.toBuilder().ncaId(nakProperties.getNcaId()).build();
        keysDao.create(key, KEY_OWNER_VO_1);
        var task = task(dao);
        task.runMigration(() -> { });
        assertThat(ownerStatuses.getAccountStatus(nakProperties.getNcaId(), key.getOwnerType(), key.getOwnerId()))
                .isPresent();
        assertThat(markerPresent()).isTrue();

        session.execute("DELETE FROM row_update_lock WHERE table_name=? AND record_key=?",
                MultiTenantApiKeysMigrationTask.COMPLETION_MARKER_TABLE_NAME, MultiTenantApiKeysMigrationTask.COMPLETION_MARKER_RECORD_KEY);
        assertThat(markerPresent()).isFalse();
        task.runMigration(() -> { });

        assertThat(markerPresent()).isTrue();
    }

    @Test
    void concurrentSuspendWinsOverStaleCopyAndIsRepairedOnNextScan() {
        var source = source();
        seed(source, true);
        var racing = spy(dao);
        doAnswer(call -> {
            var updated = source.toBuilder().keyStatus(KeyStatus.SUSPENDED).description("concurrent update").build();
            template.insert(legacyKeyConverter.voToModel(updated), insertAt(timestamp + 10));
            dao.insertAccountKeyAt(accountKeyConverter.voToModel(target(updated)), timestamp + 10);
            return call.callRealMethod();
        }).when(racing).copyAccountKeyPerColumn(any(), any(RowWithWriteTimes.class));

        task(racing).runMigration(() -> { });

        assertThat(account(source).getKeyStatus()).isEqualTo(KeyStatus.SUSPENDED);
        assertThat(account(source).getDescription()).isEqualTo("concurrent update");
        assertThat(result("retry")).isEqualTo(1);
        assertThat(markerPresent()).isFalse();
        task(dao).runMigration(() -> { });
        assertThat(markerPresent()).isFalse();
        task(dao).runMigration(() -> { });
        assertThat(markerPresent()).isTrue();
    }

    @Test
    void concurrentDeleteWinsOverStaleCopyAndNeverResurrectsCredential() {
        var source = source();
        seed(source, true);
        var racing = spy(dao);
        doAnswer(call -> {
            template.delete(legacyKeyConverter.voToModel(source), deleteAt(timestamp + 10));
            template.delete(accountModel(source), deleteAt(timestamp + 10));
            template.delete(KeyModel.builder().keyHash(source.getKeyHash()).build(), deleteAt(timestamp + 10));
            return call.callRealMethod();
        }).when(racing).copyAccountKeyPerColumn(any(), any(RowWithWriteTimes.class));

        task(racing).runMigration(() -> { });

        assertThat(dao.findAccountKey(accountModel(source))).isEmpty();
        assertThat(dao.findCredential(source.getKeyHash())).isEmpty();
        assertThat(result("retry")).isEqualTo(1);
        assertThat(markerPresent()).isFalse();
    }

    @Test
    void credentialDeleteAfterReadDefeatsNcaOnlyUpdate() {
        var source = source();
        seed(source, true);
        var racing = spy(dao);
        doAnswer(call -> {
            template.delete(KeyModel.builder().keyHash(source.getKeyHash()).build(), deleteAt(timestamp + 10));
            return call.callRealMethod();
        }).when(racing).setCredentialNcaId(anyString(), anyString(), anyLong());

        task(racing).runMigration(() -> { });

        assertThat(dao.findCredential(source.getKeyHash())).isEmpty();
        assertThat(result("retry")).isEqualTo(1);
        assertThat(markerPresent()).isFalse();
    }

    @Test
    void legacyNcaIdIsBackfilledAtTheRowWriteTime() {
        var source = source();
        seed(source, true);

        task(dao).runMigration(() -> { });

        var legacy = dao.legacyKeyPage(null, 10).rows().getFirst();
        assertThat(legacy.model().getNcaId()).isEqualTo(savedNcaId);
        assertThat(legacy.columnWriteTimes().get("nca_id")).isEqualTo(timestamp);
        assertThat(legacy.rowWriteTimeMicros()).isEqualTo(timestamp);
        task(dao).runMigration(() -> { });
        assertThat(result("already_copied")).isEqualTo(2);
        assertThat(markerPresent()).isTrue();
    }

    @Test
    void newerLiveLegacyNcaIdWinsOverBackfill() {
        var source = source();
        seed(source, true);
        var racing = spy(dao);
        doAnswer(call -> {
            setOwnerNcaId(source, "live", timestamp + 10);
            return call.callRealMethod();
        }).when(racing).setLegacyKeyNcaId(any(), anyString(), anyLong());

        task(racing).runMigration(() -> { });

        var legacy = dao.legacyKeyPage(null, 10).rows().getFirst();
        assertThat(legacy.model().getNcaId()).isEqualTo("live");
        assertThat(legacy.columnWriteTimes().get("nca_id")).isEqualTo(timestamp + 10);
        assertThat(result("retry")).isEqualTo(1);
        assertThat(markerPresent()).isFalse();
    }

    @Test
    void legacyDeleteAfterReadIsNotResurrectedByNcaIdBackfill() {
        var source = source();
        seed(source, true);
        var racing = spy(dao);
        doAnswer(call -> {
            template.delete(legacyKeyConverter.voToModel(source), deleteAt(timestamp + 10));
            return call.callRealMethod();
        }).when(racing).setLegacyKeyNcaId(any(), anyString(), anyLong());

        task(racing).runMigration(() -> { });

        assertThat(dao.findLegacyKey(legacyKeyConverter.voToModel(source))).isEmpty();
        assertThat(result("retry")).isEqualTo(1);
        assertThat(markerPresent()).isFalse();
    }

    @Test
    void agedOrphanDeleteBeatsCopyButLosesToLaterRealWrite() {
        var source = source();
        var model = accountModel(source);
        dao.insertAccountKeyAt(model, timestamp);

        task(dao).runMigration(() -> { });
        assertThat(dao.findAccountKey(model)).isEmpty();
        assertThat(result("orphan")).isEqualTo(1);
        dao.insertAccountKeyAt(model, timestamp);
        assertThat(dao.findAccountKey(model)).isEmpty();
        dao.insertAccountKeyAt(model, timestamp + 2);
        assertThat(dao.findAccountKey(model)).isPresent();
    }

    @Test
    void youngOrphanAndOwnerAppearingOnRecheckAreRetained() {
        var source = source();
        var model = accountModel(source);
        dao.insertAccountKeyAt(model, Instant.now().toEpochMilli() * 1000);
        task(dao).runMigration(() -> { });
        assertThat(dao.findAccountKey(model)).isPresent();
        assertThat(markerPresent()).isFalse();

        template.getCqlOperations().execute("TRUNCATE keys_by_owner_and_account_and_service");
        dao.insertAccountKeyAt(model, timestamp);
        var racing = spy(dao);
        var checks = new AtomicInteger();
        doAnswer(call -> {
            if (checks.incrementAndGet() == 2) {
                seed(source, false);
            }
            return call.callRealMethod();
        }).when(racing).legacyKeyExists(any(), any());
        task(racing).runMigration(() -> { });
        assertThat(dao.findAccountKey(model)).isPresent();
        assertThat(markerPresent()).isFalse();
    }

    @Test
    void legacyKeyIndexMarkerDoesNotCompleteAccountScopedMigration() {
        var source = source().toBuilder().ownerStatus(KeyOwnerStatus.SUSPENDED).build();
        seed(source, true);
        rowUpdateLockDao.markCompleted("keys_by_account_index_copy", "completed", Instant.now());
        var task = task(dao);

        assertThat(keysDao.getKeyOwner(source.getOwnerType(), source.getOwnerId()))
                .get().extracting(owner -> owner.getOwnerStatus()).isEqualTo(KeyOwnerStatus.SUSPENDED);
        task.runMigration(() -> { });

        assertThat(ownerStatuses.getAccountStatus(savedNcaId, source.getOwnerType(), source.getOwnerId()))
                .get().extracting(owner -> owner.getOwnerStatus()).isEqualTo(KeyOwnerStatus.SUSPENDED);
        assertThat(markerPresent()).isFalse();
        task.runMigration(() -> { });
        assertThat(markerPresent()).isTrue();
    }

    @Test
    void markerHasNoTtlAndDeletionIsObservedWithoutCaching() {
        var task = task(dao);
        task.runMigration(() -> { });
        assertThat(markerPresent()).isTrue();
        var row = session.execute("SELECT TTL(updated_at) AS ttl FROM row_update_lock "
                + "WHERE table_name=? AND record_key=?", MultiTenantApiKeysMigrationTask.COMPLETION_MARKER_TABLE_NAME,
                MultiTenantApiKeysMigrationTask.COMPLETION_MARKER_RECORD_KEY).one();
        assertThat(row.isNull("ttl")).isTrue();
        assertThat(rowUpdateLockDao.markCompleted(MultiTenantApiKeysMigrationTask.COMPLETION_MARKER_TABLE_NAME,
                MultiTenantApiKeysMigrationTask.COMPLETION_MARKER_RECORD_KEY, Instant.now())).isFalse();
        session.execute("DELETE FROM row_update_lock WHERE table_name=? AND record_key=?",
                MultiTenantApiKeysMigrationTask.COMPLETION_MARKER_TABLE_NAME, MultiTenantApiKeysMigrationTask.COMPLETION_MARKER_RECORD_KEY);
        assertThat(markerPresent()).isFalse();
        task.runMigration(() -> { });
        assertThat(markerPresent()).isTrue();
    }

    @Test
    void renewsCassandraLockWithinSlowPageAndKeepsContenderOut() {
        migrationProperties.setPageSize(10);
        for (var i = 0; i < 3; i++) {
            seed(source().toBuilder().keyId("slow-key-" + i).keyHash("slow-hash-" + i).build(), false);
        }
        var nanos = new AtomicLong();
        var renewals = new AtomicInteger();
        var racing = spy(dao);
        doAnswer(call -> {
            // Advance elapsed time instead of sleeping through a full lease.
            nanos.addAndGet(Duration.ofSeconds(20).toNanos());
            return call.callRealMethod();
        }).when(racing).findCredential(anyString());
        var executor = new DefaultLockingTaskExecutor(lockProvider);
        executor.executeWithLock((Runnable) () -> {
            var renewal = new MultiTenantApiKeysMigrationTask.LockRenewal(() -> {
                var before = session.execute("SELECT lockuntil FROM lock WHERE name=?", "slow-page-test")
                        .one().getInstant("lockuntil");
                LockExtender.extendActiveLock(Duration.ofMinutes(1), Duration.ZERO);
                var after = session.execute("SELECT lockuntil FROM lock WHERE name=?", "slow-page-test")
                        .one().getInstant("lockuntil");
                assertThat(after).isAfter(before);
                // Probe after the original 30s deadline and before the renewed 1m deadline.
                ClockProvider.setClock(Clock.fixed(Instant.now().plusSeconds(45), ZoneOffset.UTC));
                try {
                    assertThat(lockProvider.lock(new LockConfiguration(Instant.now(), "slow-page-test",
                            Duration.ofMinutes(1), Duration.ZERO))).isEmpty();
                } finally {
                    ClockProvider.setClock(Clock.systemUTC());
                }
                renewals.incrementAndGet();
            }, Duration.ofSeconds(20), nanos::get);

            task(racing).runMigration(renewal);
        }, new LockConfiguration(Instant.now(), "slow-page-test", Duration.ofSeconds(30), Duration.ZERO));

        assertThat(renewals.get()).isEqualTo(4);
        assertThat(result("copied")).isEqualTo(3);
        assertThat(markerPresent()).isFalse();
    }

    @Test
    void schedulerExtendsItsCassandraLockDuringMigration() throws InterruptedException {
        var lockTime = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        doAnswer(call -> {
            var before = session.execute("SELECT lockuntil FROM lock WHERE name=?", "multi-tenant-api-keys-migration")
                    .one().getInstant("lockuntil");
            // Advance ShedLock's clock so renewal must move the persisted deadline forward.
            ClockProvider.setClock(Clock.fixed(lockTime.plusSeconds(1), ZoneOffset.UTC));
            call.callRealMethod();
            var after = session.execute("SELECT lockuntil FROM lock WHERE name=?", "multi-tenant-api-keys-migration")
                    .one().getInstant("lockuntil");
            assertThat(after).isAfter(before);
            return null;
        }).when(migrationTask).run();
        ClockProvider.setClock(Clock.fixed(lockTime, ZoneOffset.UTC));
        try {
            scheduler.migrateMultiTenantApiKeys();
        } finally {
            ClockProvider.setClock(Clock.systemUTC());
        }
        assertThat(markerPresent()).isTrue();
    }

    private MultiTenantApiKeysMigrationTask task(MultiTenantApiKeysMigrationDao migrationDao) {
        var task = new MultiTenantApiKeysMigrationTask(migrationDao, rowUpdateLockDao, nakProperties, migrationProperties, servicesService,
                legacyKeyConverter, accountKeyConverter, meterRegistry, telemetry, Clock.systemUTC());
        task.initializeMetrics();
        return task;
    }

    private KeyByOwnerAndServiceVo source() {
        return KEY_BY_OWNER_AND_SERVICE_VO_1.toBuilder().ncaId(null).ncaIdInDetails(null)
                .audienceServiceIds(Set.of(KEY_BY_OWNER_AND_SERVICE_VO_1.getIssuerServiceId())).build();
    }

    private void setOwnerNcaId(KeyByOwnerAndServiceVo source, String ncaId, long writeTime) {
        session.execute("UPDATE keys_by_owner_and_service USING TIMESTAMP ? SET nca_id=? "
                        + "WHERE owner_type=? AND owner_id=? AND issuer_service_id=? AND key_id=?",
                writeTime, ncaId, source.getOwnerType().name(), source.getOwnerId(),
                source.getIssuerServiceId(), source.getKeyId());
    }

    private void seed(KeyByOwnerAndServiceVo source, boolean credential) {
        template.insert(legacyKeyConverter.voToModel(source), insertAt(timestamp));
        if (credential) {
            var key = KEY_VO_1.toBuilder().keyHash(source.getKeyHash()).ncaId(source.getNcaId())
                    .ncaIdInDetails(source.getNcaIdInDetails()).build();
            template.insert(credentialConverter.voToModel(key), insertAt(timestamp));
        }
    }

    private KeyByOwnerAndAccountAndServiceVo target(KeyByOwnerAndServiceVo source) {
        return new KeyByOwnerAndAccountAndServiceVo(source, nakProperties.getNcaId()).toBuilder()
                .issuerServiceId(servicesService.toCanonicalId(source.getIssuerServiceId()))
                .audienceServiceIds(source.getAudienceServiceIds().stream().map(servicesService::toCanonicalId)
                        .collect(java.util.stream.Collectors.toSet()))
                .ncaIdInDetails(nakProperties.getNcaId()).build();
    }

    private KeyByOwnerAndAccountAndServiceModel accountModel(KeyByOwnerAndServiceVo source) {
        return accountKeyConverter.voToModel(target(source));
    }

    private KeyByOwnerAndAccountAndServiceVo account(KeyByOwnerAndServiceVo source) {
        return accountKeyConverter.modelToVo(dao.findAccountKey(accountModel(source)).orElseThrow().model());
    }

    private InsertOptions insertAt(long value) {
        return InsertOptions.builder().timestamp(value).build();
    }

    private DeleteOptions deleteAt(long value) {
        return DeleteOptions.builder().timestamp(value).build();
    }

    private boolean markerPresent() {
        return rowUpdateLockDao.isCompleted(MultiTenantApiKeysMigrationTask.COMPLETION_MARKER_TABLE_NAME,
                MultiTenantApiKeysMigrationTask.COMPLETION_MARKER_RECORD_KEY);
    }

    private double result(String value) {
        return meterRegistry.get("nvcf_api_keys_multi_tenant_migration_keys_total")
                .tag("result", value).counter().count();
    }
}
