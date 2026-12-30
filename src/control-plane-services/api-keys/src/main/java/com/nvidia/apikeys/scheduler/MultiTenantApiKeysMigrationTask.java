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

import com.google.common.annotations.VisibleForTesting;
import com.nvidia.apikeys.config.MultiTenantApiKeysMigrationProperties;
import com.nvidia.apikeys.config.NakProperties;
import com.nvidia.apikeys.persistance.dao.MultiTenantApiKeysMigrationDao;
import com.nvidia.apikeys.persistance.dao.MultiTenantApiKeysMigrationDao.Page;
import com.nvidia.apikeys.persistance.dao.MultiTenantApiKeysMigrationDao.RowWithWriteTimes;
import com.nvidia.apikeys.persistance.dao.RowUpdateLockDao;
import com.nvidia.apikeys.persistance.models.KeyByOwnerAndAccountAndServiceModel;
import com.nvidia.apikeys.persistance.models.KeyByOwnerAndServiceModel;
import com.nvidia.apikeys.persistance.models.KeyModel;
import com.nvidia.apikeys.persistance.models.OwnerStatusByAccountModel;
import com.nvidia.apikeys.services.ServicesService;
import com.nvidia.apikeys.vo.KeyByOwnerAndAccountAndServiceVo;
import com.nvidia.apikeys.vo.KeyByOwnerAndServiceVo;
import com.nvidia.apikeys.vo.KeyOwnerStatus;
import com.nvidia.apikeys.vo.KeyOwnerType;
import com.nvidia.boot.jwt.services.mapping.EncryptedModelConverter;
import com.nvidia.boot.migration.notification.service.DataMigration;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import jakarta.annotation.PostConstruct;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.javacrumbs.shedlock.core.LockExtender;
import org.apache.commons.collections4.SetUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
@DataMigration(
        keyspace = "${spring.cassandra.keyspace-name}",
        newTables = {KeyByOwnerAndAccountAndServiceModel.TABLE_NAME, OwnerStatusByAccountModel.TABLE_NAME},
        newColumns = {KeyModel.TABLE_NAME + "." + KeyModel.COLUMN_NCA_ID,
                KeyByOwnerAndServiceModel.TABLE_NAME + "." + KeyByOwnerAndServiceModel.COLUMN_NCA_ID},
        requiresTables = {KeyModel.TABLE_NAME, KeyByOwnerAndServiceModel.TABLE_NAME, "row_update_lock", "lock"},
        description = "Copy legacy keys, credential NCA IDs and account-scoped owner statuses")
public class MultiTenantApiKeysMigrationTask {
    public static final String COMPLETION_MARKER_TABLE_NAME = "multi_tenant_api_keys_migration";
    public static final String COMPLETION_MARKER_RECORD_KEY = "completed";
    private static final String KEYS_METRIC = "nvcf_api_keys_multi_tenant_migration_keys_total";
    private static final String RUNS_METRIC = "nvcf_api_keys_multi_tenant_migration_runs_total";
    private static final String COMPLETED_METRIC = "nvcf_api_keys_multi_tenant_migration_completed";
    private static final String OWNER_STATUS_METRIC = "nvcf_api_keys_multi_tenant_migration_owner_status_total";
    private static final Set<String> OWNER_STATUS_RESULTS = Set.of("copied", "already_copied", "skipped", "retry", "failed");
    private static final Set<String> KEY_RESULTS = Set.of("copied", "already_copied", "skipped", "unmapped",
            "conflict", "retry", "orphan", "failed");
    private static final Set<String> OUTCOMES = Set.of("clean", "changed", "failed", "interrupted");
    // created_at is derived from key_details and shares its source write time.
    private static final Map<String, String> LEGACY_COLUMN_BY_ACCOUNT_COLUMN = Map.of(
            KeyByOwnerAndAccountAndServiceModel.COLUMN_KEY_DETAILS, KeyByOwnerAndServiceModel.COLUMN_KEY_DETAILS,
            KeyByOwnerAndAccountAndServiceModel.COLUMN_CREATED_AT, KeyByOwnerAndServiceModel.COLUMN_KEY_DETAILS,
            KeyByOwnerAndAccountAndServiceModel.COLUMN_KEY_STATUS, KeyByOwnerAndServiceModel.COLUMN_KEY_STATUS,
            KeyByOwnerAndAccountAndServiceModel.COLUMN_EXPIRES_AT, KeyByOwnerAndServiceModel.COLUMN_EXPIRES_AT,
            KeyByOwnerAndAccountAndServiceModel.COLUMN_DELETES_AT, KeyByOwnerAndServiceModel.COLUMN_DELETES_AT);

    private final MultiTenantApiKeysMigrationDao dao;
    private final RowUpdateLockDao rowUpdateLockDao;
    private final NakProperties nakProperties;
    private final MultiTenantApiKeysMigrationProperties migrationProperties;
    private final ServicesService servicesService;
    private final EncryptedModelConverter<KeyByOwnerAndServiceModel, KeyByOwnerAndServiceVo> legacyKeyConverter;
    private final EncryptedModelConverter<KeyByOwnerAndAccountAndServiceModel,
            KeyByOwnerAndAccountAndServiceVo> accountKeyConverter;
    private final MeterRegistry meterRegistry;
    private final OpenTelemetry openTelemetry;
    private final Clock clock;
    private final AtomicInteger markerPresent = new AtomicInteger();

    @PostConstruct
    void initializeMetrics() {
        KEY_RESULTS.forEach(result -> meterRegistry.counter(KEYS_METRIC, "result", result));
        OUTCOMES.forEach(outcome -> meterRegistry.counter(RUNS_METRIC, "outcome", outcome));
        OWNER_STATUS_RESULTS.forEach(result -> meterRegistry.counter(OWNER_STATUS_METRIC, "result", result));
        meterRegistry.gauge(COMPLETED_METRIC, markerPresent);
        markerPresent.set(rowUpdateLockDao.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY) ? 1 : 0);
    }

    public void run() {
        if (!migrationProperties.isEnabled()) {
            return;
        }
        runMigration();
    }

    private String configuredNcaId() {
        return nakProperties.getNcaId();
    }

    @VisibleForTesting
    public void runMigration() {
        var atMost = migrationProperties.getLockAtMostFor();
        var atLeast = migrationProperties.getLockAtLeastFor();
        runMigration(new LockRenewal(() -> LockExtender.extendActiveLock(atMost, atLeast),
                atMost.dividedBy(3), System::nanoTime));
    }

    @VisibleForTesting
    void runMigration(Runnable renewLock) {
        var span = openTelemetry.getTracer("com.nvidia.apikeys.migration")
                .spanBuilder("apikeys.multi-tenant-migration.run").startSpan();
        span.setAttribute("nvcf.org.id", configuredNcaId());
        var scanResult = new ScanResult();
        var outcome = "failed";
        try (var ignored = span.makeCurrent()) {
            markerPresent.set(rowUpdateLockDao.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY) ? 1 : 0);
            scan(scanResult, renewLock);
            if (!scanResult.blocksCompletion && markerPresent.get() == 0) {
                sleepRenewingLock(migrationProperties.getSettleDelay(), renewLock);
                scan(scanResult, renewLock);
                if (!scanResult.blocksCompletion) {
                    rowUpdateLockDao.markCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY, clock.instant());
                    markerPresent.set(rowUpdateLockDao.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY) ? 1 : 0);
                }
            }
            outcome = scanResult.resultCounts.containsKey("failed") || scanResult.resultCounts.containsKey("owner_status_failed")
                    || scanResult.resultCounts.containsKey("conflict")
                    ? "failed" : !scanResult.blocksCompletion ? "clean" : "changed";
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            outcome = "interrupted";
            span.setAttribute("error", true).setStatus(StatusCode.ERROR, "Interrupted");
            log.warn("Multi-tenant API Keys migration interrupted");
        } catch (RuntimeException e) {
            span.recordException(e).setAttribute("error", true)
                    .setStatus(StatusCode.ERROR, e.getClass().getSimpleName());
            log.atError().setCause(e).log("Multi-tenant API Keys migration failed");
        } finally {
            meterRegistry.counter(RUNS_METRIC, "outcome", outcome).increment();
            log.atInfo().addKeyValue("outcome", outcome).addKeyValue("results", scanResult.resultCounts)
                    .addKeyValue("completed", markerPresent.get() == 1)
                    .log("Multi-tenant API Keys migration run finished");
            span.end();
        }
    }

    private void scan(ScanResult scanResult, Runnable renewLock) throws InterruptedException {
        var ownerStatusScan = new OwnerStatusScan();
        forEachRow(state -> dao.legacyKeyPage(state, migrationProperties.getPageSize()),
                row -> migrateLegacyRow(row, scanResult, ownerStatusScan), renewLock);
        forEachRow(state -> dao.accountKeyPage(state, migrationProperties.getPageSize()),
                row -> removeIfOrphan(row, scanResult), renewLock);
    }

    private void migrateLegacyRow(RowWithWriteTimes<KeyByOwnerAndServiceModel> legacyRow, ScanResult scanResult,
            OwnerStatusScan ownerStatusScan) {
        var legacyModel = legacyRow.model();
        try {
            if (StringUtils.isBlank(legacyModel.getKeyId())) {
                copyOwnerStatus(legacyRow, configuredNcaId(), scanResult, ownerStatusScan);
                recordKeyResult(scanResult, "skipped", false);
                return;
            }
            var legacyKey = legacyKeyConverter.modelToVo(legacyModel);
            if (StringUtils.isBlank(legacyKey.getKeyHash())) {
                throw new IllegalStateException("Key hash is missing from owner-index details");
            }
            var credentialRow = dao.findCredential(legacyKey.getKeyHash());
            var keyAccountId = resolveKeyAccount(legacyKey, credentialRow, scanResult);
            if (keyAccountId.isEmpty()) {
                return;
            }
            copyOwnerStatus(legacyRow, configuredNcaId(), scanResult, ownerStatusScan);
            copyKey(legacyRow, legacyKey, credentialRow, keyAccountId.get(), scanResult);
        } catch (RuntimeException e) {
            Span.current().recordException(e).setAttribute("error", true).setStatus(StatusCode.ERROR);
            log.atError().addKeyValue("keyId", legacyModel.getKeyId()).setCause(e)
                    .log("Failed to copy account-index key");
            recordKeyResult(scanResult, "failed", true);
        }
    }

    private Optional<String> resolveKeyAccount(KeyByOwnerAndServiceVo legacyKey,
            Optional<RowWithWriteTimes<KeyModel>> credentialRow, ScanResult scanResult) {
        var accountAssignments = Stream.of(legacyKey.getNcaId(), legacyKey.getNcaIdInDetails(),
                        credentialRow.map(row -> row.model().getNcaId()).orElse(null))
                .map(StringUtils::trimToNull).filter(StringUtils::isNotBlank)
                .collect(Collectors.toSet());
        if (accountAssignments.size() > 1) {
            log.atError().addKeyValue("keyId", legacyKey.getKeyId())
                    .addKeyValue("ncaIds", accountAssignments).log("Conflicting key NCA IDs block migration");
            recordKeyResult(scanResult, "conflict", true);
            return Optional.empty();
        }
        return Optional.of(accountAssignments.stream().findFirst().orElse(configuredNcaId()));
    }

    private void copyKey(RowWithWriteTimes<KeyByOwnerAndServiceModel> legacyRow, KeyByOwnerAndServiceVo legacyKey,
            Optional<RowWithWriteTimes<KeyModel>> credentialRow, String keyAccountId, ScanResult scanResult) {
        if (servicesService.getServiceById(legacyKey.getIssuerServiceId()).isEmpty()) {
            recordKeyResult(scanResult, "unmapped", false);
        }
        var accountKey = new KeyByOwnerAndAccountAndServiceVo(legacyKey, keyAccountId).toBuilder()
                .createdAt(legacyKey.getCreatedAt() == null ? null : legacyKey.getCreatedAt().truncatedTo(ChronoUnit.MILLIS))
                .issuerServiceId(servicesService.toCanonicalId(legacyKey.getIssuerServiceId()))
                .audienceServiceIds(SetUtils.emptyIfNull(legacyKey.getAudienceServiceIds()).stream()
                        .map(servicesService::toCanonicalId).collect(Collectors.toSet()))
                .ncaIdInDetails(StringUtils.isBlank(legacyKey.getNcaIdInDetails()) ? keyAccountId : legacyKey.getNcaIdInDetails())
                .build();
        var accountKeyModel = accountKeyConverter.voToModel(accountKey);
        var storedAccountKey = dao.findAccountKey(accountKeyModel);
        var changed = false;
        if (storedAccountKey.isEmpty() || !accountKeyMatches(storedAccountKey.get(), accountKey, legacyRow)) {
            dao.copyAccountKeyPerColumn(accountKeyModel, legacyRow);
            changed = true;
            var writtenAccountKey = dao.findAccountKey(accountKeyModel);
            if (writtenAccountKey.isEmpty() || !accountKeyMatches(writtenAccountKey.get(), accountKey, legacyRow)) {
                recordKeyRetry(accountKeyModel, "Account-index copy verification failed", scanResult);
                return;
            }
        }
        if (StringUtils.isBlank(legacyRow.model().getNcaId())) {
            dao.setLegacyKeyNcaId(legacyRow.model(), keyAccountId, legacyRow.rowWriteTimeMicros());
            changed = true;
            var writtenLegacyKey = dao.findLegacyKey(legacyRow.model());
            if (writtenLegacyKey.isEmpty() || !keyAccountId.equals(writtenLegacyKey.get().getNcaId())) {
                recordKeyRetry(accountKeyModel, "Owner-index NCA ID backfill verification failed", scanResult);
                return;
            }
        }
        if (credentialRow.isPresent() && StringUtils.isBlank(credentialRow.get().model().getNcaId())) {
            var storedCredentialRow = credentialRow.get();
            dao.setCredentialNcaId(legacyKey.getKeyHash(), keyAccountId, storedCredentialRow.rowWriteTimeMicros());
            changed = true;
            var writtenCredentialRow = dao.findCredential(legacyKey.getKeyHash());
            if (writtenCredentialRow.isEmpty() || !keyAccountId.equals(writtenCredentialRow.get().model().getNcaId())) {
                recordKeyRetry(accountKeyModel, "Credential NCA ID backfill verification failed", scanResult);
                return;
            }
        }
        recordKeyResult(scanResult, changed ? "copied" : "already_copied", changed);
    }

    private boolean accountKeyMatches(RowWithWriteTimes<KeyByOwnerAndAccountAndServiceModel> storedAccountKey,
            KeyByOwnerAndAccountAndServiceVo accountKey, RowWithWriteTimes<KeyByOwnerAndServiceModel> legacyRow) {
        if (!accountKeyConverter.modelToVo(storedAccountKey.model()).equals(accountKey)) {
            return false;
        }
        for (var columns : LEGACY_COLUMN_BY_ACCOUNT_COLUMN.entrySet()) {
            var legacyWriteTimeMicros = legacyRow.columnWriteTimes().get(columns.getValue());
            var accountWriteTimeMicros = storedAccountKey.columnWriteTimes().get(columns.getKey());
            if (legacyWriteTimeMicros != null
                    && (accountWriteTimeMicros == null || accountWriteTimeMicros < legacyWriteTimeMicros)) {
                return false;
            }
        }
        return true;
    }

    private void copyOwnerStatus(RowWithWriteTimes<KeyByOwnerAndServiceModel> legacyRow, String ncaId, ScanResult scanResult,
            OwnerStatusScan ownerStatusScan) {
        var legacyModel = legacyRow.model();
        var legacyStatusWriteTimeMicros = legacyRow.columnWriteTimes().get(KeyByOwnerAndServiceModel.COLUMN_OWNER_STATUS);
        var snapshot = new OwnerStatusSnapshot(ncaId, legacyModel.getOwnerType(), legacyModel.getOwnerId(),
                legacyModel.getOwnerStatus(), legacyStatusWriteTimeMicros, legacyModel.getOwnerStatusUpdatedAt());
        if (snapshot.equals(ownerStatusScan.last)) {
            return;
        }
        ownerStatusScan.last = snapshot;
        try {
            if (legacyModel.getOwnerStatus() == null) {
                recordOwnerStatusResult(scanResult, "skipped", false);
                return;
            }
            if (legacyStatusWriteTimeMicros == null) {
                throw new IllegalStateException("Legacy owner status write timestamp is missing");
            }
            var updatedAt = legacyModel.getOwnerStatusUpdatedAt();
            if (updatedAt == null) {
                updatedAt = Instant.ofEpochMilli(Math.floorDiv(legacyStatusWriteTimeMicros, 1000));
            }
            var accountStatus = OwnerStatusByAccountModel.builder()
                    .ncaId(ncaId).ownerType(legacyModel.getOwnerType()).ownerId(legacyModel.getOwnerId())
                    .ownerStatus(legacyModel.getOwnerStatus()).createdAt(updatedAt).updatedAt(updatedAt).build();
            var storedAccountStatus = dao.findAccountStatus(accountStatus);
            if (storedAccountStatus.filter(row -> accountStatusIsCurrent(row, accountStatus, legacyStatusWriteTimeMicros))
                    .isPresent()) {
                recordOwnerStatusResult(scanResult, "already_copied", false);
                return;
            }
            dao.insertAccountStatusAt(accountStatus, legacyStatusWriteTimeMicros);
            if (dao.findAccountStatus(accountStatus)
                    .filter(row -> accountStatusIsCurrent(row, accountStatus, legacyStatusWriteTimeMicros)).isEmpty()) {
                log.atWarn().addKeyValue("ownerType", legacyModel.getOwnerType()).addKeyValue("ownerId", legacyModel.getOwnerId())
                        .addKeyValue("keyId", legacyModel.getKeyId()).addKeyValue("ncaId", ncaId)
                        .log("Owner-status copy verification failed; migration will retry: "
                                        + "ownerType=\"{}\" ownerId=\"{}\" keyId=\"{}\" ncaId=\"{}\"",
                                legacyModel.getOwnerType(), legacyModel.getOwnerId(), legacyModel.getKeyId(), ncaId);
                recordOwnerStatusResult(scanResult, "retry", true);
                return;
            }
            recordOwnerStatusResult(scanResult, "copied", true);
        } catch (RuntimeException e) {
            Span.current().recordException(e).setAttribute("error", true).setStatus(StatusCode.ERROR);
            log.atError().addKeyValue("ownerType", legacyModel.getOwnerType()).addKeyValue("ownerId", legacyModel.getOwnerId())
                    .addKeyValue("ncaId", ncaId).setCause(e).log("Failed to copy account-scoped owner status");
            recordOwnerStatusResult(scanResult, "failed", true);
        }
    }

    private boolean accountStatusIsCurrent(RowWithWriteTimes<OwnerStatusByAccountModel> storedAccountStatus,
            OwnerStatusByAccountModel accountStatus, long legacyStatusWriteTimeMicros) {
        return storedAccountStatus.model().getOwnerStatus() != null
                && (storedAccountStatus.rowWriteTimeMicros() > legacyStatusWriteTimeMicros
                || (storedAccountStatus.rowWriteTimeMicros() == legacyStatusWriteTimeMicros
                && storedAccountStatus.model().getOwnerStatus() == accountStatus.getOwnerStatus()));
    }

    private void recordOwnerStatusResult(ScanResult scanResult, String result, boolean blocksCompletion) {
        meterRegistry.counter(OWNER_STATUS_METRIC, "result", result).increment();
        scanResult.resultCounts.merge("owner_status_" + result, 1L, Long::sum);
        scanResult.blocksCompletion |= blocksCompletion;
    }

    private void removeIfOrphan(RowWithWriteTimes<KeyByOwnerAndAccountAndServiceModel> accountKeyRow, ScanResult scanResult) {
        var accountKey = accountKeyRow.model();
        try {
            var legacyIssuerIds = servicesService.storedServiceIds(accountKey.getIssuerServiceId());
            if (dao.legacyKeyExists(accountKey, legacyIssuerIds)) {
                return;
            }
            var orphanCutoffMicros = clock.instant().minus(migrationProperties.getOrphanMinAge()).toEpochMilli() * 1000;
            if (accountKeyRow.rowWriteTimeMicros() > orphanCutoffMicros) {
                recordKeyRetry(accountKey, "Account-index orphan is younger than the minimum age", scanResult);
                return;
            }
            if (dao.legacyKeyExists(accountKey, legacyIssuerIds)) {
                recordKeyRetry(accountKey, "Legacy key reappeared during orphan verification", scanResult);
                return;
            }
            dao.deleteAccountKeyAt(accountKey, Math.addExact(accountKeyRow.rowWriteTimeMicros(), 1));
            if (dao.findAccountKey(accountKey).isPresent()) {
                recordKeyRetry(accountKey, "Account-index orphan deletion verification failed", scanResult);
                return;
            }
            recordKeyResult(scanResult, "orphan", true);
        } catch (RuntimeException e) {
            Span.current().recordException(e).setAttribute("error", true).setStatus(StatusCode.ERROR);
            log.atError().addKeyValue("keyId", accountKey.getKeyId()).addKeyValue("ncaId", accountKey.getNcaId())
                    .setCause(e).log("Failed to check account-index orphan");
            recordKeyResult(scanResult, "failed", true);
        }
    }

    private <T> void forEachRow(Function<ByteBuffer, Page<T>> fetchPage,
            Consumer<RowWithWriteTimes<T>> processRow, Runnable renewLock) throws InterruptedException {
        ByteBuffer pagingState = null;
        do {
            renewLock.run();
            var currentPagingState = pagingState;
            var page = fetchPageWithRetry(() -> fetchPage.apply(currentPagingState), renewLock);
            for (var row : page.rows()) {
                renewLock.run();
                processRow.accept(row);
            }
            renewLock.run();
            pagingState = page.nextPagingState();
            sleepRenewingLock(migrationProperties.getBatchDelay(), renewLock);
        } while (pagingState != null);
    }

    private <T> Page<T> fetchPageWithRetry(Supplier<Page<T>> fetchPage, Runnable renewLock) {
        RuntimeException failure = null;
        for (var attempt = 0; attempt < migrationProperties.getPageFetchAttempts(); attempt++) {
            renewLock.run();
            try {
                return fetchPage.get();
            } catch (RuntimeException e) {
                failure = e;
            }
        }
        throw failure;
    }

    private void sleepRenewingLock(Duration delay, Runnable renewLock) throws InterruptedException {
        var remaining = delay.toMillis();
        var chunk = Math.max(1, Math.min(30_000, migrationProperties.getLockAtMostFor().toMillis() / 3));
        while (remaining > 0) {
            renewLock.run();
            var step = Math.min(remaining, chunk);
            Thread.sleep(step);
            remaining -= step;
        }
    }

    private void recordKeyRetry(KeyByOwnerAndAccountAndServiceModel accountKey, String reason, ScanResult scanResult) {
        log.atWarn().addKeyValue("keyId", accountKey.getKeyId()).addKeyValue("ncaId", accountKey.getNcaId())
                .addKeyValue("ownerType", accountKey.getOwnerType()).addKeyValue("ownerId", accountKey.getOwnerId())
                .addKeyValue("issuerServiceId", accountKey.getIssuerServiceId()).addKeyValue("reason", reason)
                .log("Multi-tenant API Keys migration will retry key: keyId=\"{}\" ncaId=\"{}\" "
                                + "ownerType=\"{}\" ownerId=\"{}\" issuerServiceId=\"{}\" reason=\"{}\"",
                        accountKey.getKeyId(), accountKey.getNcaId(), accountKey.getOwnerType(), accountKey.getOwnerId(),
                        accountKey.getIssuerServiceId(), reason);
        recordKeyResult(scanResult, "retry", true);
    }

    private void recordKeyResult(ScanResult scanResult, String result, boolean blocksCompletion) {
        meterRegistry.counter(KEYS_METRIC, "result", result).increment();
        scanResult.resultCounts.merge(result, 1L, Long::sum);
        scanResult.blocksCompletion |= blocksCompletion;
    }

    private record OwnerStatusSnapshot(String ncaId, KeyOwnerType ownerType, String ownerId,
            KeyOwnerStatus status, Long legacyStatusWriteTimeMicros, Instant updatedAt) { }

    private static class OwnerStatusScan {
        private OwnerStatusSnapshot last;
    }

    private static class ScanResult {
        private final Map<String, Long> resultCounts = new HashMap<>();
        private boolean blocksCompletion;
    }

    static final class LockRenewal implements Runnable {
        private final Runnable extend;
        private final long intervalNanos;
        private final LongSupplier nanoTime;
        private long lastRenewal;
        private boolean renewed;

        LockRenewal(Runnable extend, Duration interval, LongSupplier nanoTime) {
            this.extend = extend;
            this.intervalNanos = interval.toNanos();
            this.nanoTime = nanoTime;
        }

        @Override
        public void run() {
            var now = nanoTime.getAsLong();
            if (!renewed || now - lastRenewal >= intervalNanos) {
                extend.run();
                lastRenewal = now;
                renewed = true;
            }
        }
    }
}
