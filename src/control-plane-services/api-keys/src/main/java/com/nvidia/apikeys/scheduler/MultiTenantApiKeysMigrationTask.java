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
import com.nvidia.apikeys.persistance.dao.MultiTenantApiKeysMigrationDao.TimedRow;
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
    public static final String COMPLETION_MARKER_NAME = "multi_tenant_api_keys_migration";
    public static final String COMPLETION_MARKER_RECORD = "completed";
    private static final String KEYS_METRIC = "nvcf_api_keys_multi_tenant_migration_keys_total";
    private static final String RUNS_METRIC = "nvcf_api_keys_multi_tenant_migration_runs_total";
    private static final String COMPLETED_METRIC = "nvcf_api_keys_multi_tenant_migration_completed";
    private static final String OWNER_STATUS_METRIC = "nvcf_api_keys_multi_tenant_migration_owner_status_total";
    private static final Set<String> STATUS_RESULTS = Set.of("copied", "already_copied", "skipped", "retry", "failed");
    private static final Set<String> RESULTS = Set.of("copied", "already_copied", "skipped", "unmapped",
            "conflict", "retry", "orphan", "failed");
    private static final Set<String> OUTCOMES = Set.of("clean", "changed", "failed", "interrupted");

    private final MultiTenantApiKeysMigrationDao dao;
    private final RowUpdateLockDao markers;
    private final NakProperties properties;
    private final MultiTenantApiKeysMigrationProperties migrationProperties;
    private final ServicesService services;
    private final EncryptedModelConverter<KeyByOwnerAndServiceModel, KeyByOwnerAndServiceVo> ownerConverter;
    private final EncryptedModelConverter<KeyByOwnerAndAccountAndServiceModel,
            KeyByOwnerAndAccountAndServiceVo> accountConverter;
    private final MeterRegistry registry;
    private final OpenTelemetry openTelemetry;
    private final Clock clock;
    private final AtomicInteger completed = new AtomicInteger();

    @PostConstruct
    void initializeMetrics() {
        RESULTS.forEach(result -> registry.counter(KEYS_METRIC, "result", result));
        OUTCOMES.forEach(outcome -> registry.counter(RUNS_METRIC, "outcome", outcome));
        STATUS_RESULTS.forEach(result -> registry.counter(OWNER_STATUS_METRIC, "result", result));
        registry.gauge(COMPLETED_METRIC, completed);
        completed.set(markers.isCompleted(COMPLETION_MARKER_NAME, COMPLETION_MARKER_RECORD) ? 1 : 0);
    }

    public void run() {
        if (!migrationProperties.isEnabled()) {
            return;
        }
        runUnchecked();
    }

    @VisibleForTesting
    public void runUnchecked() {
        var atMost = migrationProperties.getLockAtMostFor();
        var atLeast = migrationProperties.getLockAtLeastFor();
        runUnchecked(new LockRenewal(() -> LockExtender.extendActiveLock(atMost, atLeast),
                atMost.dividedBy(3), System::nanoTime));
    }

    @VisibleForTesting
    void runUnchecked(Runnable renewLock) {
        var span = openTelemetry.getTracer("com.nvidia.apikeys.migration")
                .spanBuilder("apikeys.multi-tenant-migration.run").startSpan();
        span.setAttribute("nvcf.org.id", properties.getNcaId());
        var summary = new Summary();
        var outcome = "failed";
        try (var ignored = span.makeCurrent()) {
            completed.set(markers.isCompleted(COMPLETION_MARKER_NAME, COMPLETION_MARKER_RECORD) ? 1 : 0);
            scan(summary, renewLock);
            if (summary.clean && completed.get() == 0) {
                pause(migrationProperties.getSettleDelay(), renewLock);
                scan(summary, renewLock);
                if (summary.clean) {
                    markers.markCompleted(COMPLETION_MARKER_NAME, COMPLETION_MARKER_RECORD, clock.instant());
                    completed.set(markers.isCompleted(COMPLETION_MARKER_NAME, COMPLETION_MARKER_RECORD) ? 1 : 0);
                }
            }
            outcome = summary.counts.containsKey("failed") || summary.counts.containsKey("owner_status_failed")
                    || summary.counts.containsKey("conflict")
                    ? "failed" : summary.clean ? "clean" : "changed";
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
            registry.counter(RUNS_METRIC, "outcome", outcome).increment();
            log.atInfo().addKeyValue("outcome", outcome).addKeyValue("results", summary.counts)
                    .addKeyValue("completed", completed.get() == 1)
                    .log("Multi-tenant API Keys migration run finished");
            span.end();
        }
    }

    private void scan(Summary summary, Runnable renewLock) throws InterruptedException {
        var ownerStatusScan = new OwnerStatusScan();
        pages(state -> dao.ownerPage(state, migrationProperties.getPageSize()),
                row -> copy(row, summary, ownerStatusScan), renewLock);
        pages(state -> dao.accountPage(state, migrationProperties.getPageSize()), row -> removeOrphan(row, summary), renewLock);
    }

    private void copy(TimedRow<KeyByOwnerAndServiceModel> source, Summary summary, OwnerStatusScan ownerStatusScan) {
        var model = source.model();
        try {
            if (StringUtils.isBlank(model.getKeyId())) {
                copyOwnerStatus(source, properties.getNcaId(), summary, ownerStatusScan);
                record(summary, "skipped", false);
                return;
            }
            var key = ownerConverter.modelToVo(model);
            if (StringUtils.isBlank(key.getKeyHash())) {
                throw new IllegalStateException("Key hash is missing from owner-index details");
            }
            var credential = dao.credential(key.getKeyHash());
            var ncaId = resolveNcaId(key, credential, summary);
            if (ncaId.isEmpty()) {
                return;
            }
            copyOwnerStatus(source, properties.getNcaId(), summary, ownerStatusScan);
            copyKey(source, key, credential, ncaId.get(), summary);
        } catch (RuntimeException e) {
            Span.current().recordException(e).setAttribute("error", true).setStatus(StatusCode.ERROR);
            log.atError().addKeyValue("keyId", model.getKeyId()).setCause(e)
                    .log("Failed to copy account-index key");
            record(summary, "failed", true);
        }
    }

    private Optional<String> resolveNcaId(KeyByOwnerAndServiceVo key,
            Optional<TimedRow<KeyModel>> credential, Summary summary) {
        var assignments = Stream.of(key.getNcaId(), key.getNcaIdInDetails(),
                        credential.map(row -> row.model().getNcaId()).orElse(null))
                .map(StringUtils::trimToNull).filter(StringUtils::isNotBlank)
                .collect(Collectors.toSet());
        if (assignments.size() > 1) {
            log.atError().addKeyValue("keyId", key.getKeyId())
                    .addKeyValue("ncaIds", assignments).log("Conflicting key NCA IDs block migration");
            record(summary, "conflict", true);
            return Optional.empty();
        }
        return Optional.of(assignments.stream().findFirst().orElse(properties.getNcaId()));
    }

    private void copyKey(TimedRow<KeyByOwnerAndServiceModel> source, KeyByOwnerAndServiceVo key,
            Optional<TimedRow<KeyModel>> credential, String ncaId, Summary summary) {
        if (services.getServiceById(key.getIssuerServiceId()).isEmpty()) {
            record(summary, "unmapped", false);
        }
        var target = new KeyByOwnerAndAccountAndServiceVo(key, ncaId).toBuilder()
                .createdAt(key.getCreatedAt() == null ? null : key.getCreatedAt().truncatedTo(ChronoUnit.MILLIS))
                .issuerServiceId(services.toCanonicalId(key.getIssuerServiceId()))
                .audienceServiceIds(SetUtils.emptyIfNull(key.getAudienceServiceIds()).stream()
                        .map(services::toCanonicalId).collect(Collectors.toSet()))
                .ncaIdInDetails(StringUtils.isBlank(key.getNcaIdInDetails()) ? ncaId : key.getNcaIdInDetails())
                .build();
        var targetModel = accountConverter.voToModel(target);
        var stored = dao.account(targetModel);
        var changed = false;
        if (stored.isEmpty() || !sameAccount(stored.get().model(), target)) {
            dao.copy(targetModel, source);
            changed = true;
            var written = dao.account(targetModel);
            if (written.isEmpty() || !sameAccount(written.get().model(), target)) {
                recordKeyRetry(targetModel, "Account-index copy verification failed", summary);
                return;
            }
        }
        if (credential.isPresent() && StringUtils.isBlank(credential.get().model().getNcaId())) {
            var current = credential.get();
            dao.setCredentialNcaId(key.getKeyHash(), ncaId, current.timestamp());
            changed = true;
            var written = dao.credential(key.getKeyHash());
            if (written.isEmpty() || !ncaId.equals(written.get().model().getNcaId())) {
                recordKeyRetry(targetModel, "Credential NCA ID backfill verification failed", summary);
                return;
            }
        }
        record(summary, changed ? "copied" : "already_copied", changed);
    }

    private boolean sameAccount(KeyByOwnerAndAccountAndServiceModel model,
            KeyByOwnerAndAccountAndServiceVo target) {
        return accountConverter.modelToVo(model).equals(target);
    }

    private void copyOwnerStatus(TimedRow<KeyByOwnerAndServiceModel> source, String ncaId, Summary summary,
            OwnerStatusScan scan) {
        var owner = source.model();
        var timestamp = source.writeTimes().get(KeyByOwnerAndServiceModel.COLUMN_OWNER_STATUS);
        var snapshot = new OwnerStatusSnapshot(ncaId, owner.getOwnerType(), owner.getOwnerId(),
                owner.getOwnerStatus(), timestamp, owner.getOwnerStatusUpdatedAt());
        if (snapshot.equals(scan.last)) {
            return;
        }
        scan.last = snapshot;
        try {
            if (owner.getOwnerStatus() == null) {
                recordOwnerStatus(summary, "skipped", false);
                return;
            }
            if (timestamp == null) {
                throw new IllegalStateException("Legacy owner status write timestamp is missing");
            }
            var updatedAt = owner.getOwnerStatusUpdatedAt();
            if (updatedAt == null) {
                updatedAt = Instant.ofEpochMilli(Math.floorDiv(timestamp, 1000));
            }
            var target = OwnerStatusByAccountModel.builder()
                    .ncaId(ncaId).ownerType(owner.getOwnerType()).ownerId(owner.getOwnerId())
                    .ownerStatus(owner.getOwnerStatus()).createdAt(updatedAt).updatedAt(updatedAt).build();
            var stored = dao.ownerStatus(target);
            if (stored.filter(row -> statusCopied(row, target, timestamp)).isPresent()) {
                recordOwnerStatus(summary, "already_copied", false);
                return;
            }
            dao.copyOwnerStatus(target, timestamp);
            if (dao.ownerStatus(target).filter(row -> statusCopied(row, target, timestamp)).isEmpty()) {
                log.atWarn().addKeyValue("ownerType", owner.getOwnerType()).addKeyValue("ownerId", owner.getOwnerId())
                        .addKeyValue("keyId", owner.getKeyId()).addKeyValue("ncaId", ncaId)
                        .log("Owner-status copy verification failed; migration will retry: "
                                        + "ownerType=\"{}\" ownerId=\"{}\" keyId=\"{}\" ncaId=\"{}\"",
                                owner.getOwnerType(), owner.getOwnerId(), owner.getKeyId(), ncaId);
                recordOwnerStatus(summary, "retry", true);
                return;
            }
            recordOwnerStatus(summary, "copied", true);
        } catch (RuntimeException e) {
            Span.current().recordException(e).setAttribute("error", true).setStatus(StatusCode.ERROR);
            log.atError().addKeyValue("ownerType", owner.getOwnerType()).addKeyValue("ownerId", owner.getOwnerId())
                    .addKeyValue("ncaId", ncaId).setCause(e).log("Failed to copy account-scoped owner status");
            recordOwnerStatus(summary, "failed", true);
        }
    }

    private boolean statusCopied(TimedRow<OwnerStatusByAccountModel> stored,
            OwnerStatusByAccountModel source, long timestamp) {
        return stored.model().getOwnerStatus() != null && (stored.timestamp() > timestamp
                || (stored.timestamp() == timestamp && stored.model().getOwnerStatus() == source.getOwnerStatus()));
    }

    private void recordOwnerStatus(Summary summary, String result, boolean dirty) {
        registry.counter(OWNER_STATUS_METRIC, "result", result).increment();
        summary.counts.merge("owner_status_" + result, 1L, Long::sum);
        summary.clean &= !dirty;
    }

    private void removeOrphan(TimedRow<KeyByOwnerAndAccountAndServiceModel> row, Summary summary) {
        var key = row.model();
        try {
            var issuers = services.storedServiceIds(key.getIssuerServiceId());
            if (dao.ownerExists(key, issuers)) {
                return;
            }
            var oldestAllowed = clock.instant().minus(migrationProperties.getOrphanMinAge()).toEpochMilli() * 1000;
            if (row.timestamp() > oldestAllowed) {
                recordKeyRetry(key, "Account-index orphan is younger than the minimum age", summary);
                return;
            }
            if (dao.ownerExists(key, issuers)) {
                recordKeyRetry(key, "Legacy key reappeared during orphan verification", summary);
                return;
            }
            dao.deleteOrphan(key, Math.addExact(row.timestamp(), 1));
            if (dao.account(key).isPresent()) {
                recordKeyRetry(key, "Account-index orphan deletion verification failed", summary);
                return;
            }
            record(summary, "orphan", true);
        } catch (RuntimeException e) {
            Span.current().recordException(e).setAttribute("error", true).setStatus(StatusCode.ERROR);
            log.atError().addKeyValue("keyId", key.getKeyId()).addKeyValue("ncaId", key.getNcaId())
                    .setCause(e).log("Failed to check account-index orphan");
            record(summary, "failed", true);
        }
    }

    private <T> void pages(Function<ByteBuffer, Page<T>> fetch,
            Consumer<TimedRow<T>> process, Runnable renewLock) throws InterruptedException {
        ByteBuffer cursor = null;
        do {
            renewLock.run();
            var state = cursor;
            var page = fetch(() -> fetch.apply(state), renewLock);
            for (var row : page.rows()) {
                renewLock.run();
                process.accept(row);
            }
            renewLock.run();
            cursor = page.nextPage();
            pause(migrationProperties.getBatchDelay(), renewLock);
        } while (cursor != null);
    }

    private <T> Page<T> fetch(Supplier<Page<T>> fetch, Runnable renewLock) {
        RuntimeException failure = null;
        for (var attempt = 0; attempt < migrationProperties.getPageFetchAttempts(); attempt++) {
            renewLock.run();
            try {
                return fetch.get();
            } catch (RuntimeException e) {
                failure = e;
            }
        }
        throw failure;
    }

    private void pause(Duration delay, Runnable renewLock) throws InterruptedException {
        var remaining = delay.toMillis();
        var chunk = Math.max(1, Math.min(30_000, migrationProperties.getLockAtMostFor().toMillis() / 3));
        while (remaining > 0) {
            renewLock.run();
            var step = Math.min(remaining, chunk);
            Thread.sleep(step);
            remaining -= step;
        }
    }

    private void recordKeyRetry(KeyByOwnerAndAccountAndServiceModel key, String reason, Summary summary) {
        log.atWarn().addKeyValue("keyId", key.getKeyId()).addKeyValue("ncaId", key.getNcaId())
                .addKeyValue("ownerType", key.getOwnerType()).addKeyValue("ownerId", key.getOwnerId())
                .addKeyValue("issuerServiceId", key.getIssuerServiceId()).addKeyValue("reason", reason)
                .log("Multi-tenant API Keys migration will retry key: keyId=\"{}\" ncaId=\"{}\" "
                                + "ownerType=\"{}\" ownerId=\"{}\" issuerServiceId=\"{}\" reason=\"{}\"",
                        key.getKeyId(), key.getNcaId(), key.getOwnerType(), key.getOwnerId(),
                        key.getIssuerServiceId(), reason);
        record(summary, "retry", true);
    }

    private void record(Summary summary, String result, boolean dirty) {
        registry.counter(KEYS_METRIC, "result", result).increment();
        summary.counts.merge(result, 1L, Long::sum);
        summary.clean &= !dirty;
    }

    private record OwnerStatusSnapshot(String ncaId, KeyOwnerType ownerType, String ownerId,
            KeyOwnerStatus status, Long timestamp, Instant updatedAt) { }

    private static class OwnerStatusScan {
        private OwnerStatusSnapshot last;
    }

    private static class Summary {
        private final Map<String, Long> counts = new HashMap<>();
        private boolean clean = true;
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
