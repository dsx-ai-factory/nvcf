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

package com.nvidia.apikeys.persistance.dao;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.nvidia.apikeys.persistance.models.KeyByOwnerAndAccountAndServiceModel;
import com.nvidia.apikeys.persistance.models.KeyByOwnerAndServiceModel;
import com.nvidia.apikeys.persistance.models.KeyModel;
import com.nvidia.apikeys.persistance.models.OwnerStatusByAccountModel;
import com.nvidia.apikeys.persistance.repositories.KeyByOwnerAndAccountAndServiceRepository;
import com.nvidia.apikeys.persistance.repositories.KeyByOwnerAndServiceRepository;
import com.nvidia.apikeys.persistance.repositories.KeyRepository;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.StreamSupport;
import lombok.RequiredArgsConstructor;
import org.springframework.data.cassandra.core.CassandraTemplate;
import org.springframework.data.cassandra.core.DeleteOptions;
import org.springframework.data.cassandra.core.InsertOptions;
import org.springframework.stereotype.Service;
import org.springframework.util.Assert;

@Service
@RequiredArgsConstructor
public class MultiTenantApiKeysMigrationDao {
    private static final String WRITE_TIME_ALIAS_PREFIX = "wt_";
    private final CassandraTemplate template;
    private final CqlSession session;
    private final KeyByOwnerAndServiceRepository legacyKeyRepository;
    private final KeyByOwnerAndAccountAndServiceRepository accountKeyRepository;
    private final KeyRepository credentialRepository;
    private final OpenTelemetry openTelemetry;

    public record RowWithWriteTimes<T>(T model, long rowWriteTimeMicros, Map<String, Long> columnWriteTimes) {
        public RowWithWriteTimes(T model, long rowWriteTimeMicros) {
            this(model, rowWriteTimeMicros, Map.of());
        }
    }
    public record Page<T>(List<RowWithWriteTimes<T>> rows, ByteBuffer nextPagingState) { }

    public Page<KeyByOwnerAndServiceModel> legacyKeyPage(ByteBuffer pagingState, int pageSize) {
        return page("SELECT " + KeyByOwnerAndServiceModel.COLUMN_OWNER_TYPE
                        + ", " + KeyByOwnerAndServiceModel.COLUMN_OWNER_ID
                        + ", " + KeyByOwnerAndServiceModel.COLUMN_ISSUER_SERVICE_ID
                        + ", " + KeyByOwnerAndServiceModel.COLUMN_KEY_ID
                        + ", " + KeyByOwnerAndServiceModel.COLUMN_NCA_ID
                        + ", " + KeyByOwnerAndServiceModel.COLUMN_OWNER_STATUS
                        + ", " + KeyByOwnerAndServiceModel.COLUMN_OWNER_STATUS_UPDATED_AT
                        + ", " + KeyByOwnerAndServiceModel.COLUMN_EXPIRES_AT
                        + ", " + KeyByOwnerAndServiceModel.COLUMN_DELETES_AT
                        + ", " + KeyByOwnerAndServiceModel.COLUMN_KEY_STATUS
                        + ", " + KeyByOwnerAndServiceModel.COLUMN_KEY_DETAILS
                        + ", WRITETIME(" + KeyByOwnerAndServiceModel.COLUMN_OWNER_STATUS + ") AS " + WRITE_TIME_ALIAS_PREFIX
                        + KeyByOwnerAndServiceModel.COLUMN_OWNER_STATUS
                        + ", WRITETIME(" + KeyByOwnerAndServiceModel.COLUMN_NCA_ID + ") AS " + WRITE_TIME_ALIAS_PREFIX
                        + KeyByOwnerAndServiceModel.COLUMN_NCA_ID
                        + ", WRITETIME(" + KeyByOwnerAndServiceModel.COLUMN_EXPIRES_AT + ") AS " + WRITE_TIME_ALIAS_PREFIX
                        + KeyByOwnerAndServiceModel.COLUMN_EXPIRES_AT
                        + ", WRITETIME(" + KeyByOwnerAndServiceModel.COLUMN_DELETES_AT + ") AS " + WRITE_TIME_ALIAS_PREFIX
                        + KeyByOwnerAndServiceModel.COLUMN_DELETES_AT
                        + ", WRITETIME(" + KeyByOwnerAndServiceModel.COLUMN_KEY_STATUS + ") AS " + WRITE_TIME_ALIAS_PREFIX
                        + KeyByOwnerAndServiceModel.COLUMN_KEY_STATUS
                        + ", WRITETIME(" + KeyByOwnerAndServiceModel.COLUMN_KEY_DETAILS + ") AS " + WRITE_TIME_ALIAS_PREFIX
                        + KeyByOwnerAndServiceModel.COLUMN_KEY_DETAILS
                        + " FROM " + KeyByOwnerAndServiceModel.TABLE_NAME,
                pagingState, pageSize, KeyByOwnerAndServiceModel.class);
    }

    public Page<KeyByOwnerAndAccountAndServiceModel> accountKeyPage(ByteBuffer pagingState, int pageSize) {
        return page("SELECT " + KeyByOwnerAndAccountAndServiceModel.COLUMN_NCA_ID
                        + ", " + KeyByOwnerAndAccountAndServiceModel.COLUMN_OWNER_TYPE
                        + ", " + KeyByOwnerAndAccountAndServiceModel.COLUMN_OWNER_ID
                        + ", " + KeyByOwnerAndAccountAndServiceModel.COLUMN_ISSUER_SERVICE_ID
                        + ", " + KeyByOwnerAndAccountAndServiceModel.COLUMN_KEY_ID
                        + ", " + KeyByOwnerAndAccountAndServiceModel.COLUMN_KEY_STATUS
                        + ", " + KeyByOwnerAndAccountAndServiceModel.COLUMN_CREATED_AT
                        + ", " + KeyByOwnerAndAccountAndServiceModel.COLUMN_EXPIRES_AT
                        + ", " + KeyByOwnerAndAccountAndServiceModel.COLUMN_DELETES_AT
                        + ", " + KeyByOwnerAndAccountAndServiceModel.COLUMN_KEY_DETAILS
                        + ", WRITETIME(" + KeyByOwnerAndAccountAndServiceModel.COLUMN_KEY_STATUS + ") AS " + WRITE_TIME_ALIAS_PREFIX
                        + KeyByOwnerAndAccountAndServiceModel.COLUMN_KEY_STATUS
                        + ", WRITETIME(" + KeyByOwnerAndAccountAndServiceModel.COLUMN_CREATED_AT + ") AS " + WRITE_TIME_ALIAS_PREFIX
                        + KeyByOwnerAndAccountAndServiceModel.COLUMN_CREATED_AT
                        + ", WRITETIME(" + KeyByOwnerAndAccountAndServiceModel.COLUMN_EXPIRES_AT + ") AS " + WRITE_TIME_ALIAS_PREFIX
                        + KeyByOwnerAndAccountAndServiceModel.COLUMN_EXPIRES_AT
                        + ", WRITETIME(" + KeyByOwnerAndAccountAndServiceModel.COLUMN_DELETES_AT + ") AS " + WRITE_TIME_ALIAS_PREFIX
                        + KeyByOwnerAndAccountAndServiceModel.COLUMN_DELETES_AT
                        + ", WRITETIME(" + KeyByOwnerAndAccountAndServiceModel.COLUMN_KEY_DETAILS + ") AS " + WRITE_TIME_ALIAS_PREFIX
                        + KeyByOwnerAndAccountAndServiceModel.COLUMN_KEY_DETAILS
                        + " FROM " + KeyByOwnerAndAccountAndServiceModel.TABLE_NAME,
                pagingState, pageSize, KeyByOwnerAndAccountAndServiceModel.class);
    }

    public Optional<RowWithWriteTimes<KeyModel>> findCredential(String hash) {
        return Optional.ofNullable(traced("read-row", () -> credentialRepository.findMigrationRow(hash).one()))
                .map(row -> toRowWithWriteTimes(row, KeyModel.class));
    }

    public Optional<KeyByOwnerAndServiceModel> findLegacyKey(KeyByOwnerAndServiceModel legacyKey) {
        return traced("read-row", () -> legacyKeyRepository.findByOwnerTypeAndOwnerIdAndIssuerServiceIdAndKeyId(
                legacyKey.getOwnerType(), legacyKey.getOwnerId(), legacyKey.getIssuerServiceId(), legacyKey.getKeyId()));
    }

    public Optional<RowWithWriteTimes<KeyByOwnerAndAccountAndServiceModel>> findAccountKey(
            KeyByOwnerAndAccountAndServiceModel accountKey) {
        return Optional.ofNullable(traced("read-row", () -> accountKeyRepository.findMigrationRow(
                        accountKey.getNcaId(), accountKey.getOwnerType(), accountKey.getOwnerId(),
                        accountKey.getIssuerServiceId(), accountKey.getKeyId()).one()))
                .map(row -> toRowWithWriteTimes(row, KeyByOwnerAndAccountAndServiceModel.class));
    }

    public boolean legacyKeyExists(KeyByOwnerAndAccountAndServiceModel accountKey, Set<String> issuerIds) {
        for (var issuer : issuerIds) {
            if (traced("read-row", () -> legacyKeyRepository.findByOwnerTypeAndOwnerIdAndIssuerServiceIdAndKeyId(
                    accountKey.getOwnerType(), accountKey.getOwnerId(), issuer, accountKey.getKeyId())).isPresent()) {
                return true;
            }
        }
        return false;
    }

    public void insertAccountKeyAt(KeyByOwnerAndAccountAndServiceModel accountKey, long rowWriteTimeMicros) {
        traced("copy-account", () -> template.insert(accountKey,
                InsertOptions.builder().timestamp(rowWriteTimeMicros).withInsertNulls(false).idempotent(true).build()));
    }

    public void copyAccountKeyPerColumn(KeyByOwnerAndAccountAndServiceModel accountKey,
            RowWithWriteTimes<KeyByOwnerAndServiceModel> legacyRow) {
        var writes = new LinkedHashMap<Long, KeyByOwnerAndAccountAndServiceModel>();
        var columnWriteTimes = legacyRow.columnWriteTimes();
        var detailsWriteTimeMicros = columnWriteTimes.get(KeyByOwnerAndServiceModel.COLUMN_KEY_DETAILS);
        Assert.notNull(detailsWriteTimeMicros, "Source key details must have a write timestamp");
        // Write decryptable details first so an interrupted copy can be repaired on the next scan.
        var details = partialRowAt(writes, accountKey, detailsWriteTimeMicros);
        details.setKeyDetails(accountKey.getKeyDetails());
        details.setCreatedAt(accountKey.getCreatedAt());
        if (columnWriteTimes.containsKey(KeyByOwnerAndServiceModel.COLUMN_KEY_STATUS)) {
            partialRowAt(writes, accountKey, columnWriteTimes.get(KeyByOwnerAndServiceModel.COLUMN_KEY_STATUS))
                    .setKeyStatus(accountKey.getKeyStatus());
        }
        if (columnWriteTimes.containsKey(KeyByOwnerAndServiceModel.COLUMN_EXPIRES_AT)) {
            partialRowAt(writes, accountKey, columnWriteTimes.get(KeyByOwnerAndServiceModel.COLUMN_EXPIRES_AT))
                    .setExpiresAt(accountKey.getExpiresAt());
        }
        if (columnWriteTimes.containsKey(KeyByOwnerAndServiceModel.COLUMN_DELETES_AT)) {
            partialRowAt(writes, accountKey, columnWriteTimes.get(KeyByOwnerAndServiceModel.COLUMN_DELETES_AT))
                    .setDeletesAt(accountKey.getDeletesAt());
        }
        // Unset fields stay absent; never fabricate a timestamp for a null source cell.
        writes.forEach((rowWriteTimeMicros, partial) -> insertAccountKeyAt(partial, rowWriteTimeMicros));
    }

    private KeyByOwnerAndAccountAndServiceModel partialRowAt(
            Map<Long, KeyByOwnerAndAccountAndServiceModel> writes,
            KeyByOwnerAndAccountAndServiceModel accountKey, long rowWriteTimeMicros) {
        return writes.computeIfAbsent(rowWriteTimeMicros, ignored -> KeyByOwnerAndAccountAndServiceModel.builder()
                .ncaId(accountKey.getNcaId()).ownerType(accountKey.getOwnerType()).ownerId(accountKey.getOwnerId())
                .issuerServiceId(accountKey.getIssuerServiceId()).keyId(accountKey.getKeyId()).build());
    }

    public void deleteAccountKeyAt(KeyByOwnerAndAccountAndServiceModel accountKey, long rowWriteTimeMicros) {
        traced("delete-orphan", () -> template.delete(accountKey,
                DeleteOptions.builder().timestamp(rowWriteTimeMicros).idempotent(true).build()));
    }

    public void setCredentialNcaId(String hash, String ncaId, long rowWriteTimeMicros) {
        traced("assign-nca", () -> credentialRepository.setNcaIdAtTimestamp(hash, ncaId, rowWriteTimeMicros));
    }

    public void setLegacyKeyNcaId(KeyByOwnerAndServiceModel legacyKey, String ncaId, long rowWriteTimeMicros) {
        traced("assign-legacy-nca", () -> legacyKeyRepository.setNcaIdAtTimestamp(legacyKey.getOwnerType(),
                legacyKey.getOwnerId(), legacyKey.getIssuerServiceId(), legacyKey.getKeyId(), ncaId, rowWriteTimeMicros));
    }

    public Optional<RowWithWriteTimes<OwnerStatusByAccountModel>> findAccountStatus(OwnerStatusByAccountModel accountStatus) {
        var query = SimpleStatement.builder("SELECT " + OwnerStatusByAccountModel.COLUMN_NCA_ID
                        + ", " + OwnerStatusByAccountModel.COLUMN_OWNER_TYPE
                        + ", " + OwnerStatusByAccountModel.COLUMN_OWNER_ID
                        + ", " + OwnerStatusByAccountModel.COLUMN_OWNER_STATUS
                        + ", " + OwnerStatusByAccountModel.COLUMN_CREATED_AT
                        + ", " + OwnerStatusByAccountModel.COLUMN_UPDATED_AT
                        + ", WRITETIME(" + OwnerStatusByAccountModel.COLUMN_OWNER_STATUS + ") AS " + WRITE_TIME_ALIAS_PREFIX
                        + OwnerStatusByAccountModel.COLUMN_OWNER_STATUS + " FROM "
                        + OwnerStatusByAccountModel.TABLE_NAME
                        + " WHERE " + OwnerStatusByAccountModel.COLUMN_NCA_ID + "=?"
                        + " AND " + OwnerStatusByAccountModel.COLUMN_OWNER_TYPE + "=?"
                        + " AND " + OwnerStatusByAccountModel.COLUMN_OWNER_ID + "=?")
                .addPositionalValues(accountStatus.getNcaId(), accountStatus.getOwnerType().name(), accountStatus.getOwnerId())
                .setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM).setIdempotence(true).build();
        return Optional.ofNullable(traced("read-owner-status", () -> session.execute(query).one()))
                .map(row -> toRowWithWriteTimes(row, OwnerStatusByAccountModel.class));
    }

    public void insertAccountStatusAt(OwnerStatusByAccountModel accountStatus, long rowWriteTimeMicros) {
        traced("copy-owner-status", () -> template.insert(accountStatus,
                InsertOptions.builder().timestamp(rowWriteTimeMicros).withInsertNulls(false).idempotent(true).build()));
    }

    private <T> Page<T> page(String cql, ByteBuffer pagingState, int pageSize, Class<T> type) {
        var query = SimpleStatement.builder(cql)
                .setPageSize(pageSize)
                .setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM)
                .setIdempotence(true);
        if (pagingState != null) {
            query.setPagingState(pagingState.duplicate());
        }
        var result = traced("scan-page", () -> session.execute(query.build()));
        var available = result.getAvailableWithoutFetching();
        var iterator = result.iterator();
        var rows = new ArrayList<RowWithWriteTimes<T>>(available);
        for (var i = 0; i < available; i++) {
            rows.add(toRowWithWriteTimes(iterator.next(), type));
        }
        return new Page<>(List.copyOf(rows), result.getExecutionInfo().getPagingState());
    }

    private <T> RowWithWriteTimes<T> toRowWithWriteTimes(Row row, Class<T> type) {
        var columnWriteTimes = new HashMap<String, Long>();
        StreamSupport.stream(row.getColumnDefinitions().spliterator(), false)
                .map(column -> column.getName().asInternal())
                .filter(column -> column.startsWith(WRITE_TIME_ALIAS_PREFIX) && !row.isNull(column))
                .forEach(column -> columnWriteTimes.put(column.substring(WRITE_TIME_ALIAS_PREFIX.length()), row.getLong(column)));
        // Static owner updates must not promote stale key cells to a newer timestamp.
        var rowWriteTimeMicros = columnWriteTimes.entrySet().stream()
                .filter(entry -> type != KeyByOwnerAndServiceModel.class
                        || !entry.getKey().equals(KeyByOwnerAndServiceModel.COLUMN_OWNER_STATUS))
                .mapToLong(Map.Entry::getValue).max().orElse(0);
        return new RowWithWriteTimes<>(template.getConverter().read(type, row), rowWriteTimeMicros, Map.copyOf(columnWriteTimes));
    }

    private <T> T traced(String operation, Supplier<T> action) {
        var span = openTelemetry.getTracer("com.nvidia.apikeys.migration")
                .spanBuilder("apikeys.multi-tenant-migration." + operation)
                .setSpanKind(SpanKind.CLIENT).startSpan();
        try (var ignored = span.makeCurrent()) {
            return action.get();
        } catch (RuntimeException e) {
            span.recordException(e).setAttribute("error", true).setStatus(StatusCode.ERROR);
            throw e;
        } finally {
            span.end();
        }
    }
}
