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
import static com.nvidia.apikeys.TestData.TEST_TIME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.nvidia.apikeys.config.MultiTenantApiKeysMigrationProperties;
import com.nvidia.apikeys.config.NakProperties;
import com.nvidia.apikeys.persistance.dao.MultiTenantApiKeysMigrationDao.Page;
import com.nvidia.apikeys.persistance.dao.MultiTenantApiKeysMigrationDao.RowWithWriteTimes;
import com.nvidia.apikeys.persistance.dao.MultiTenantApiKeysMigrationDao;
import com.nvidia.apikeys.persistance.dao.RowUpdateLockDao;
import com.nvidia.apikeys.persistance.models.KeyByOwnerAndAccountAndServiceModel;
import com.nvidia.apikeys.persistance.models.KeyByOwnerAndServiceModel;
import com.nvidia.apikeys.persistance.models.OwnerStatusByAccountModel;
import com.nvidia.apikeys.services.ServicesService;
import com.nvidia.apikeys.vo.KeyByOwnerAndAccountAndServiceVo;
import com.nvidia.apikeys.vo.KeyByOwnerAndServiceVo;
import com.nvidia.apikeys.vo.KeyOwnerType;
import com.nvidia.apikeys.vo.KeyOwnerStatus;
import com.nvidia.boot.jwt.services.mapping.EncryptedModelConverter;
import com.nvidia.boot.migration.notification.service.DataMigration;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.opentelemetry.api.OpenTelemetry;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.core.io.ClassPathResource;
import org.springframework.mock.env.MockEnvironment;

@ExtendWith(MockitoExtension.class)
class MultiTenantApiKeysMigrationTaskTest {
    @Mock
    private MultiTenantApiKeysMigrationDao dao;
    @Mock
    private RowUpdateLockDao rowUpdateLockDao;
    @Mock
    private ServicesService servicesService;
    @Mock
    private EncryptedModelConverter<KeyByOwnerAndServiceModel, KeyByOwnerAndServiceVo> legacyKeyConverter;
    @Mock
    private EncryptedModelConverter<KeyByOwnerAndAccountAndServiceModel,
            KeyByOwnerAndAccountAndServiceVo> accountKeyConverter;

    private NakProperties nakProperties;
    private MultiTenantApiKeysMigrationProperties migrationProperties;
    private PrometheusMeterRegistry meterRegistry;
    private MultiTenantApiKeysMigrationTask task;
    private final AtomicBoolean markerPresent = new AtomicBoolean();

    @BeforeEach
    void setUp() {
        nakProperties = NakProperties.builder().ncaId("configured-nca").build();
        migrationProperties = new MultiTenantApiKeysMigrationProperties();
        var config = migrationProperties;
        config.setSettleDelay(Duration.ZERO);
        config.setBatchDelay(Duration.ZERO);
        meterRegistry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        task = new MultiTenantApiKeysMigrationTask(dao, rowUpdateLockDao, nakProperties, migrationProperties, servicesService,
                legacyKeyConverter, accountKeyConverter, meterRegistry, OpenTelemetry.noop(),
                Clock.fixed(TEST_TIME, ZoneOffset.UTC));
        when(rowUpdateLockDao.isCompleted(anyString(), anyString())).thenAnswer(invocation -> markerPresent.get());
        task.initializeMetrics();
    }

    @Test
    void migrationMetadataIsAvailableToReleaseTooling() {
        var migration = MultiTenantApiKeysMigrationTask.class.getAnnotation(DataMigration.class);

        assertThat(migration).isNotNull();
        assertThat(migration.newTables()).containsExactlyInAnyOrder(
                "keys_by_owner_and_account_and_service", "owner_status_by_account");
        assertThat(migration.newColumns()).containsExactlyInAnyOrder(
                "keys.nca_id", "keys_by_owner_and_service.nca_id");
        assertThat(migration.requiresTables()).containsExactlyInAnyOrder(
                "keys", "keys_by_owner_and_service", "row_update_lock", "lock");
        assertThat(migration.description()).isNotBlank();
    }

    @ParameterizedTest
    @ValueSource(strings = {"application.yaml", "application-ncp.yaml"})
    void migrationKeyspaceMetadataResolvesConfiguredProfile(String resource) throws Exception {
        var environment = new MockEnvironment();
        new YamlPropertySourceLoader().load(resource, new ClassPathResource(resource))
                .forEach(source -> environment.getPropertySources().addLast(source));
        var migration = MultiTenantApiKeysMigrationTask.class.getAnnotation(DataMigration.class);

        assertThat(environment.resolveRequiredPlaceholders(migration.keyspace()))
                .isEqualTo(environment.getRequiredProperty("spring.cassandra.keyspace-name"));
    }

    @Test
    void disabledTaskDoesNotScan() {
        migrationProperties.setEnabled(false);

        task.run();

        verifyNoInteractions(dao);
        verify(rowUpdateLockDao).isCompleted(anyString(), anyString());
    }

    @Test
    void twoCleanScansMarkCompletedAndLaterRunsStillScan() {
        emptyPages();
        when(rowUpdateLockDao.markCompleted(anyString(), anyString(), any())).thenAnswer(invocation -> {
            markerPresent.set(true);
            return true;
        });

        task.runMigration(() -> { });

        var order = inOrder(dao, rowUpdateLockDao);
        order.verify(dao).legacyKeyPage(null, 500);
        order.verify(dao).accountKeyPage(null, 500);
        order.verify(dao).legacyKeyPage(null, 500);
        order.verify(dao).accountKeyPage(null, 500);
        order.verify(rowUpdateLockDao).markCompleted("multi_tenant_api_keys_migration", "completed", TEST_TIME);

        task.runMigration(() -> { });

        verify(dao, times(3)).legacyKeyPage(null, 500);
        verify(dao, times(3)).accountKeyPage(null, 500);
        verify(rowUpdateLockDao).markCompleted("multi_tenant_api_keys_migration", "completed", TEST_TIME);
        assertThat(meterRegistry.get("nvcf_api_keys_multi_tenant_migration_completed").gauge().value()).isEqualTo(1);
    }

    @Test
    void pageFetchRetriesAreBoundedAndFailureDoesNotMarkCompletion() {
        when(dao.legacyKeyPage(null, 500)).thenThrow(new IllegalStateException("fetch failed"));

        task.runMigration(() -> { });

        verify(dao, times(3)).legacyKeyPage(null, 500);
        verify(rowUpdateLockDao, never()).markCompleted(anyString(), anyString(), any());
        assertThat(meterRegistry.get("nvcf_api_keys_multi_tenant_migration_runs_total")
                .tag("outcome", "failed").counter().count()).isEqualTo(1);
    }

    @Test
    void retryContinuesFromTheSamePageWithoutSkippingRows() {
        var nextPagingState = ByteBuffer.wrap(new byte[] {1});
        var staticRow = KeyByOwnerAndServiceModel.builder()
                .ownerType(KeyOwnerType.USER).ownerId("owner").ownerStatus(KeyOwnerStatus.ACTIVE).build();
        when(dao.legacyKeyPage(null, 500))
                .thenReturn(new Page<>(List.of(new RowWithWriteTimes<>(staticRow, 0, Map.of("owner_status", 123L))), nextPagingState));
        when(dao.findAccountStatus(any())).thenReturn(Optional.of(new RowWithWriteTimes<>(
                ownerStatus(KeyOwnerStatus.ACTIVE), 123)));
        when(dao.legacyKeyPage(nextPagingState, 500))
                .thenThrow(new IllegalStateException("temporary fetch failure"))
                .thenReturn(new Page<>(List.of(), null));
        when(dao.accountKeyPage(null, 500)).thenReturn(new Page<>(List.of(), null));
        when(rowUpdateLockDao.markCompleted(anyString(), anyString(), any())).thenAnswer(invocation -> {
            markerPresent.set(true);
            return true;
        });

        task.runMigration(() -> { });

        verify(dao, times(2)).legacyKeyPage(null, 500);
        verify(dao, times(3)).legacyKeyPage(nextPagingState, 500);
        assertThat(markerPresent).isTrue();
        assertThat(result("skipped")).isEqualTo(2);
    }

    @Test
    void ncaConflictWritesNothingAndBlocksCompletion() {
        var model = KeyByOwnerAndServiceModel.builder().ownerType(KeyOwnerType.USER)
                .ownerId("owner").keyId("key").build();
        when(dao.legacyKeyPage(null, 500)).thenReturn(new Page<>(List.of(new RowWithWriteTimes<>(model, 123)), null));
        when(dao.accountKeyPage(null, 500)).thenReturn(new Page<>(List.of(), null));
        when(legacyKeyConverter.modelToVo(model)).thenReturn(KEY_BY_OWNER_AND_SERVICE_VO_1.toBuilder()
                .ncaId("column-nca").ncaIdInDetails("details-nca").build());
        when(dao.findCredential(anyString())).thenReturn(Optional.empty());

        task.runMigration(() -> { });

        verify(dao, never()).copyAccountKeyPerColumn(any(), any(RowWithWriteTimes.class));
        verify(dao, never()).setCredentialNcaId(anyString(), anyString(), anyLong());
        verify(dao, never()).setLegacyKeyNcaId(any(), anyString(), anyLong());
        verify(rowUpdateLockDao, never()).markCompleted(anyString(), anyString(), any());
        assertThat(result("conflict")).isEqualTo(1);
        assertThat(meterRegistry.get("nvcf_api_keys_multi_tenant_migration_runs_total")
                .tag("outcome", "failed").counter().count()).isEqualTo(1);
    }

    @Test
    void blankLegacyNcaIdIsBackfilledAtTheRowWriteTimeAndVerified() {
        var source = legacyKeyPage(null);
        when(dao.findLegacyKey(source)).thenReturn(Optional.of(source.toBuilder().ncaId("configured-nca").build()));

        task.runMigration(() -> { });

        verify(dao).setLegacyKeyNcaId(source, "configured-nca", 123);
        assertThat(result("copied")).isEqualTo(1);
        assertThat(result("retry")).isZero();
    }

    @Test
    void unverifiedLegacyNcaIdBackfillIsRetried() {
        var source = legacyKeyPage(null);
        when(dao.findLegacyKey(source)).thenReturn(Optional.of(source));

        task.runMigration(() -> { });

        verify(dao).setLegacyKeyNcaId(source, "configured-nca", 123);
        assertThat(result("retry")).isEqualTo(1);
        assertThat(result("copied")).isZero();
    }

    @Test
    void legacyNcaIdAlreadySetIsNotWritten() {
        markerPresent.set(true);
        legacyKeyPage("configured-nca");

        task.runMigration(() -> { });

        verify(dao, never()).setLegacyKeyNcaId(any(), anyString(), anyLong());
        verify(dao, never()).findLegacyKey(any());
        assertThat(result("already_copied")).isEqualTo(1);
    }

    @Test
    @ExtendWith(OutputCaptureExtension.class)
    void youngOrphanIsKeptAndBlocksCompletion(CapturedOutput output) {
        var model = accountModel();
        when(dao.legacyKeyPage(null, 500)).thenReturn(new Page<>(List.of(), null));
        when(dao.accountKeyPage(null, 500)).thenReturn(new Page<>(List.of(
                new RowWithWriteTimes<>(model, TEST_TIME.toEpochMilli() * 1000)), null));
        when(servicesService.storedServiceIds("service")).thenReturn(Set.of("service"));

        task.runMigration(() -> { });

        verify(dao, never()).deleteAccountKeyAt(any(), anyLong());
        verify(rowUpdateLockDao, never()).markCompleted(anyString(), anyString(), any());
        assertThat(result("retry")).isEqualTo(1);
        assertThat(output.getOut()).contains("WARN", "keyId=\"key\"", "ncaId=\"configured-nca\"",
                "ownerType=\"USER\"", "ownerId=\"owner\"", "orphan is younger than the minimum age");
    }

    @Test
    void orphanIsNotDeletedWhenOwnerAppearsOnRecheck() {
        var model = accountModel();
        when(dao.legacyKeyPage(null, 500)).thenReturn(new Page<>(List.of(), null));
        when(dao.accountKeyPage(null, 500)).thenReturn(new Page<>(List.of(
                new RowWithWriteTimes<>(model, TEST_TIME.minusSeconds(600).toEpochMilli() * 1000)), null));
        when(servicesService.storedServiceIds("service")).thenReturn(Set.of("service"));
        when(dao.legacyKeyExists(model, Set.of("service"))).thenReturn(false, true);

        task.runMigration(() -> { });

        verify(dao, never()).deleteAccountKeyAt(any(), anyLong());
        verify(rowUpdateLockDao, never()).markCompleted(anyString(), anyString(), any());
    }

    @Test
    void oldOrphanIsDeletedAtItsTimestampPlusOne() {
        var model = accountModel();
        var timestamp = TEST_TIME.minusSeconds(600).toEpochMilli() * 1000;
        when(dao.legacyKeyPage(null, 500)).thenReturn(new Page<>(List.of(), null));
        when(dao.accountKeyPage(null, 500)).thenReturn(new Page<>(List.of(new RowWithWriteTimes<>(model, timestamp)), null));
        when(servicesService.storedServiceIds("service")).thenReturn(Set.of("service"));
        when(dao.findAccountKey(model)).thenReturn(Optional.empty());

        task.runMigration(() -> { });

        verify(dao).deleteAccountKeyAt(model, timestamp + 1);
        assertThat(result("orphan")).isEqualTo(1);
        verify(rowUpdateLockDao, never()).markCompleted(anyString(), anyString(), any());
    }

    @Test
    void rowFailureIsReportedAsFailedAndBlocksCompletion() {
        var model = KeyByOwnerAndServiceModel.builder().ownerType(KeyOwnerType.USER)
                .ownerId("owner").keyId("key").build();
        when(dao.legacyKeyPage(null, 500)).thenReturn(new Page<>(List.of(new RowWithWriteTimes<>(model, 123)), null));
        when(dao.accountKeyPage(null, 500)).thenReturn(new Page<>(List.of(), null));
        when(legacyKeyConverter.modelToVo(model)).thenThrow(new IllegalStateException("cannot decrypt"));

        task.runMigration(() -> { });

        assertThat(result("failed")).isEqualTo(1);
        assertThat(meterRegistry.get("nvcf_api_keys_multi_tenant_migration_runs_total")
                .tag("outcome", "failed").counter().count()).isEqualTo(1);
        verify(rowUpdateLockDao, never()).markCompleted(anyString(), anyString(), any());
    }

    @Test
    void lostLockStopsTheScanAndBlocksCompletion() {
        task.runMigration(() -> { throw new IllegalStateException("lock lost"); });

        verifyNoInteractions(dao);
        verify(rowUpdateLockDao, never()).markCompleted(anyString(), anyString(), any());
        assertThat(meterRegistry.get("nvcf_api_keys_multi_tenant_migration_runs_total")
                .tag("outcome", "failed").counter().count()).isEqualTo(1);
    }

    @Test
    void renewalFailureInsidePageStopsBeforeNextRow() {
        var model = KeyByOwnerAndServiceModel.builder().ownerType(KeyOwnerType.USER).ownerId("owner").build();
        var row = new RowWithWriteTimes<>(model, 0);
        when(dao.legacyKeyPage(null, 500)).thenReturn(new Page<>(List.of(row, row, row), null));

        task.runMigration(() -> {
            if (result("skipped") > 0) {
                throw new IllegalStateException("lock lost during page");
            }
        });

        assertThat(result("skipped")).isEqualTo(1);
        verify(rowUpdateLockDao, never()).markCompleted(anyString(), anyString(), any());
        assertThat(meterRegistry.get("nvcf_api_keys_multi_tenant_migration_runs_total")
                .tag("outcome", "failed").counter().count()).isEqualTo(1);
    }

    @Test
    void renewalFailureBetweenFetchAttemptsStopsRetries() {
        var attempts = new AtomicInteger();
        when(dao.legacyKeyPage(null, 500)).thenAnswer(call -> {
            attempts.incrementAndGet();
            throw new IllegalStateException("fetch failed");
        });

        task.runMigration(() -> {
            if (attempts.get() > 0) {
                throw new IllegalStateException("lock lost between retries");
            }
        });

        verify(dao).legacyKeyPage(null, 500);
        verify(rowUpdateLockDao, never()).markCompleted(anyString(), anyString(), any());
    }

    @Test
    void renewalUsesElapsedTimeAndThrottlesRepeatedChecks() {
        var nanos = new AtomicLong(-Duration.ofSeconds(5).toNanos());
        var extensions = new AtomicInteger();
        var renewal = new MultiTenantApiKeysMigrationTask.LockRenewal(
                extensions::incrementAndGet, Duration.ofSeconds(1), nanos::get);
        renewal.run();
        for (var i = 0; i < 500; i++) {
            nanos.addAndGet(Duration.ofMillis(1).toNanos());
            renewal.run();
        }
        assertThat(extensions.get()).isEqualTo(1);

        nanos.addAndGet(Duration.ofMillis(500).toNanos());
        renewal.run();
        assertThat(extensions.get()).isEqualTo(2);

        nanos.addAndGet(Duration.ofSeconds(1).toNanos());
        renewal.run();
        assertThat(extensions.get()).isEqualTo(3);
    }

    @Test
    void firstScrapeContainsZeroCountersAndCompletionGauge() {
        var scrape = meterRegistry.scrape();
        assertThat(scrape).contains("nvcf_api_keys_multi_tenant_migration_keys_total{result=\"copied\"} 0.0");
        assertThat(scrape).contains("nvcf_api_keys_multi_tenant_migration_keys_total{result=\"orphan\"} 0.0");
        assertThat(scrape).contains("nvcf_api_keys_multi_tenant_migration_runs_total{outcome=\"failed\"} 0.0");
        assertThat(scrape).contains("nvcf_api_keys_multi_tenant_migration_completed 0.0");
        assertThat(scrape).contains("nvcf_api_keys_multi_tenant_migration_owner_status_total{result=\"copied\"} 0.0");
    }

    @Test
    void statusOnlyOwnerIsCopiedAndBlocksMarkerUntilVerifiedClean() {
        statusPage(KeyOwnerStatus.SUSPENDED);
        when(dao.findAccountStatus(any())).thenReturn(Optional.empty(),
                Optional.of(new RowWithWriteTimes<>(ownerStatus(KeyOwnerStatus.SUSPENDED), 123)));

        task.runMigration(() -> { });

        verify(dao).insertAccountStatusAt(argThat(model ->
                model.getNcaId().equals("configured-nca") && model.getOwnerId().equals("owner")
                        && model.getOwnerStatus() == KeyOwnerStatus.SUSPENDED
                        && model.getUpdatedAt().equals(Instant.EPOCH)), eq(123L));
        verify(rowUpdateLockDao, never()).markCompleted(anyString(), anyString(), any());
        assertThat(statusResult("copied")).isEqualTo(1);
    }

    @Test
    void newerAccountStatusSurvivesRetryAndAllowsCompletion() {
        statusPage(KeyOwnerStatus.SUSPENDED);
        when(dao.findAccountStatus(any())).thenReturn(Optional.of(new RowWithWriteTimes<>(ownerStatus(KeyOwnerStatus.ACTIVE), 124)));
        when(rowUpdateLockDao.markCompleted(anyString(), anyString(), any())).thenReturn(true);

        task.runMigration(() -> { });

        verify(dao, never()).insertAccountStatusAt(any(), anyLong());
        verify(rowUpdateLockDao).markCompleted("multi_tenant_api_keys_migration", "completed", TEST_TIME);
        assertThat(statusResult("already_copied")).isEqualTo(2);
    }

    @Test
    @ExtendWith(OutputCaptureExtension.class)
    void unverifiedStatusCopyBlocksSharedMarker(CapturedOutput output) {
        statusPage(KeyOwnerStatus.SUSPENDED);

        task.runMigration(() -> { });

        assertThat(statusResult("retry")).isEqualTo(1);
        assertThat(output.getOut()).contains("WARN", "ncaId=\"configured-nca\"", "ownerType=\"USER\"",
                "ownerId=\"owner\"", "Owner-status copy verification failed");
        verify(rowUpdateLockDao, never()).markCompleted(anyString(), anyString(), any());
    }

    @Test
    void nullLegacyStatusIsSkippedAndAllowsCompletionWithoutChangingDestinationStatus() {
        statusPage(null);
        when(rowUpdateLockDao.markCompleted(anyString(), anyString(), any())).thenAnswer(invocation -> {
            markerPresent.set(true);
            return true;
        });

        task.runMigration(() -> { });

        assertThat(statusResult("skipped")).isEqualTo(2);
        assertThat(statusResult("failed")).isZero();
        verify(dao, never()).insertAccountStatusAt(any(), anyLong());
        verify(rowUpdateLockDao).markCompleted("multi_tenant_api_keys_migration", "completed", TEST_TIME);
        assertThat(meterRegistry.get("nvcf_api_keys_multi_tenant_migration_completed").gauge().value()).isEqualTo(1);
    }

    @Test
    void nonNullLegacyStatusWithoutWriteTimestampBlocksCompletion() {
        var model = KeyByOwnerAndServiceModel.builder().ownerType(KeyOwnerType.USER)
                .ownerId("owner").ownerStatus(KeyOwnerStatus.SUSPENDED).build();
        when(dao.legacyKeyPage(null, 500)).thenReturn(new Page<>(List.of(new RowWithWriteTimes<>(model, 0)), null));
        when(dao.accountKeyPage(null, 500)).thenReturn(new Page<>(List.of(), null));

        task.runMigration(() -> { });

        assertThat(statusResult("failed")).isEqualTo(1);
        verify(dao, never()).insertAccountStatusAt(any(), anyLong());
        verify(rowUpdateLockDao, never()).markCompleted(anyString(), anyString(), any());
    }

    @Test
    void statusWriteFailureBlocksSharedMarker() {
        statusPage(KeyOwnerStatus.SUSPENDED);
        doThrow(new IllegalStateException("unavailable"))
                .when(dao).insertAccountStatusAt(any(), anyLong());

        task.runMigration(() -> { });

        assertThat(statusResult("failed")).isEqualTo(1);
        verify(rowUpdateLockDao, never()).markCompleted(anyString(), anyString(), any());
    }

    @Test
    void consecutiveOwnerStatusChecksAreSharedAcrossPagesAndResetForEachScan() {
        var row = statusRow("owner", KeyOwnerStatus.ACTIVE, 123);
        var nextPagingState = ByteBuffer.wrap(new byte[] {1});
        when(dao.legacyKeyPage(null, 500)).thenReturn(new Page<>(List.of(row, row), nextPagingState));
        when(dao.legacyKeyPage(nextPagingState, 500)).thenReturn(new Page<>(List.of(row), null));
        when(dao.accountKeyPage(null, 500)).thenReturn(new Page<>(List.of(), null));
        when(dao.findAccountStatus(any())).thenReturn(Optional.of(new RowWithWriteTimes<>(ownerStatus(KeyOwnerStatus.ACTIVE), 123)));
        when(rowUpdateLockDao.markCompleted(anyString(), anyString(), any())).thenAnswer(invocation -> {
            markerPresent.set(true);
            return true;
        });

        task.runMigration(() -> { });

        verify(dao, times(2)).findAccountStatus(any());
        verify(rowUpdateLockDao).markCompleted("multi_tenant_api_keys_migration", "completed", TEST_TIME);
        assertThat(result("skipped")).isEqualTo(6);

        task.runMigration(() -> { });

        verify(dao, times(3)).findAccountStatus(any());
        assertThat(result("skipped")).isEqualTo(9);
    }

    @Test
    void sharedOwnerStatusCheckStillProcessesEveryKeyAcrossPages() {
        markerPresent.set(true);
        var nextPagingState = ByteBuffer.wrap(new byte[] {1});
        when(servicesService.toCanonicalId("service")).thenReturn("service");
        for (var keyId : List.of("first-key", "second-key")) {
            var key = KEY_BY_OWNER_AND_SERVICE_VO_1.toBuilder().ownerId("owner").keyId(keyId)
                    .ncaId("configured-nca").ncaIdInDetails("configured-nca")
                    .issuerServiceId("service").audienceServiceIds(Set.of()).createdAt(null).build();
            var source = statusRow("owner", KeyOwnerStatus.ACTIVE, 123).model().toBuilder().keyId(keyId)
                    .ncaId("configured-nca").build();
            var target = new KeyByOwnerAndAccountAndServiceVo(key, "configured-nca");
            var destination = accountModel().toBuilder().keyId(keyId).build();
            when(legacyKeyConverter.modelToVo(source)).thenReturn(key);
            when(accountKeyConverter.voToModel(target)).thenReturn(destination);
            when(accountKeyConverter.modelToVo(destination)).thenReturn(target);
            when(dao.findAccountKey(destination)).thenReturn(Optional.of(new RowWithWriteTimes<>(destination, 123)));
            var row = new RowWithWriteTimes<>(source, 123, Map.of("owner_status", 123L));
            if (keyId.equals("first-key")) {
                when(dao.legacyKeyPage(null, 500)).thenReturn(new Page<>(List.of(row), nextPagingState));
            } else {
                when(dao.legacyKeyPage(nextPagingState, 500)).thenReturn(new Page<>(List.of(row), null));
            }
        }
        when(dao.findAccountStatus(any())).thenReturn(Optional.of(new RowWithWriteTimes<>(ownerStatus(KeyOwnerStatus.ACTIVE), 123)));
        when(dao.accountKeyPage(null, 500)).thenReturn(new Page<>(List.of(), null));

        task.runMigration(() -> { });

        verify(dao).findAccountStatus(any());
        verify(dao, times(2)).findCredential(anyString());
        verify(dao).findAccountKey(accountModel().toBuilder().keyId("first-key").build());
        verify(dao).findAccountKey(accountModel().toBuilder().keyId("second-key").build());
        assertThat(result("already_copied")).isEqualTo(2);
    }

    @Test
    void returningToAnEarlierOwnerChecksItsStatusAgain() {
        markerPresent.set(true);
        var first = statusRow("alice", KeyOwnerStatus.ACTIVE, 123);
        var second = statusRow("bob", KeyOwnerStatus.ACTIVE, 123);
        when(dao.legacyKeyPage(null, 500)).thenReturn(new Page<>(List.of(first, second, first), null));
        when(dao.accountKeyPage(null, 500)).thenReturn(new Page<>(List.of(), null));
        when(dao.findAccountStatus(any())).thenAnswer(invocation ->
                Optional.of(new RowWithWriteTimes<OwnerStatusByAccountModel>(invocation.getArgument(0), 123)));

        task.runMigration(() -> { });

        verify(dao, times(2)).findAccountStatus(argThat(owner -> owner.getOwnerId().equals("alice")));
        verify(dao).findAccountStatus(argThat(owner -> owner.getOwnerId().equals("bob")));
    }

    @Test
    void changedOwnerStatusOrTimestampIsCheckedAgainWithinTheScan() {
        markerPresent.set(true);
        when(dao.legacyKeyPage(null, 500)).thenReturn(new Page<>(List.of(
                statusRow("owner", KeyOwnerStatus.ACTIVE, 123),
                statusRow("owner", KeyOwnerStatus.SUSPENDED, 123),
                statusRow("owner", KeyOwnerStatus.SUSPENDED, 124)), null));
        when(dao.accountKeyPage(null, 500)).thenReturn(new Page<>(List.of(), null));
        when(dao.findAccountStatus(any())).thenReturn(Optional.of(new RowWithWriteTimes<>(ownerStatus(KeyOwnerStatus.ACTIVE), 125)));

        task.runMigration(() -> { });

        verify(dao, times(3)).findAccountStatus(any());
    }

    @Test
    void repeatedStatusFailureStaysDirtyAndIsRetriedOnTheNextRun() {
        var row = statusRow("owner", KeyOwnerStatus.ACTIVE, 123);
        when(dao.legacyKeyPage(null, 500)).thenReturn(new Page<>(List.of(row, row), null));
        when(dao.accountKeyPage(null, 500)).thenReturn(new Page<>(List.of(), null));
        when(dao.findAccountStatus(any())).thenThrow(new IllegalStateException("unavailable"));

        task.runMigration(() -> { });

        verify(dao).findAccountStatus(any());
        assertThat(statusResult("failed")).isEqualTo(1);
        verify(rowUpdateLockDao, never()).markCompleted(anyString(), anyString(), any());

        task.runMigration(() -> { });

        verify(dao, times(2)).findAccountStatus(any());
        assertThat(statusResult("failed")).isEqualTo(2);
        verify(rowUpdateLockDao, never()).markCompleted(anyString(), anyString(), any());
    }

    private RowWithWriteTimes<KeyByOwnerAndServiceModel> statusRow(String ownerId, KeyOwnerStatus status, long timestamp) {
        var model = KeyByOwnerAndServiceModel.builder().ownerType(KeyOwnerType.USER)
                .ownerId(ownerId).ownerStatus(status).build();
        return new RowWithWriteTimes<>(model, timestamp, status == null ? Map.of() : Map.of("owner_status", timestamp));
    }

    private void statusPage(KeyOwnerStatus status) {
        when(dao.legacyKeyPage(null, 500)).thenReturn(new Page<>(List.of(
                statusRow("owner", status, 123)), null));
        when(dao.accountKeyPage(null, 500)).thenReturn(new Page<>(List.of(), null));
    }

    private OwnerStatusByAccountModel ownerStatus(KeyOwnerStatus status) {
        return OwnerStatusByAccountModel.builder().ncaId("configured-nca")
                .ownerType(KeyOwnerType.USER).ownerId("owner").ownerStatus(status).build();
    }

    private double statusResult(String result) {
        return meterRegistry.get("nvcf_api_keys_multi_tenant_migration_owner_status_total")
                .tag("result", result).counter().count();
    }

    private KeyByOwnerAndServiceModel legacyKeyPage(String legacyNcaId) {
        when(servicesService.toCanonicalId("service")).thenReturn("service");
        var source = KeyByOwnerAndServiceModel.builder().ownerType(KeyOwnerType.USER).ownerId("owner")
                .issuerServiceId("service").keyId("key").ncaId(legacyNcaId).build();
        var key = KEY_BY_OWNER_AND_SERVICE_VO_1.toBuilder().ownerId("owner").keyId("key")
                .ncaId(legacyNcaId).ncaIdInDetails("configured-nca")
                .issuerServiceId("service").audienceServiceIds(Set.of()).createdAt(null).build();
        var target = new KeyByOwnerAndAccountAndServiceVo(key, "configured-nca");
        var destination = accountModel();
        when(legacyKeyConverter.modelToVo(source)).thenReturn(key);
        when(accountKeyConverter.voToModel(target)).thenReturn(destination);
        when(accountKeyConverter.modelToVo(destination)).thenReturn(target);
        when(dao.findAccountKey(destination)).thenReturn(Optional.of(new RowWithWriteTimes<>(destination, 123)));
        when(dao.findCredential(anyString())).thenReturn(Optional.empty());
        when(dao.legacyKeyPage(null, 500)).thenReturn(new Page<>(List.of(new RowWithWriteTimes<>(source, 123)), null));
        when(dao.accountKeyPage(null, 500)).thenReturn(new Page<>(List.of(), null));
        return source;
    }

    private void emptyPages() {
        when(dao.legacyKeyPage(null, 500)).thenReturn(new Page<>(List.of(), null));
        when(dao.accountKeyPage(null, 500)).thenReturn(new Page<>(List.of(), null));
    }

    private KeyByOwnerAndAccountAndServiceModel accountModel() {
        return KeyByOwnerAndAccountAndServiceModel.builder().ncaId("configured-nca")
                .ownerType(KeyOwnerType.USER).ownerId("owner").issuerServiceId("service").keyId("key").build();
    }

    private double result(String result) {
        return meterRegistry.get("nvcf_api_keys_multi_tenant_migration_keys_total")
                .tag("result", result).counter().count();
    }
}
