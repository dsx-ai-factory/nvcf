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

import static com.nvidia.apikeys.TestData.API_KEY_HASH_1;
import static com.nvidia.apikeys.TestData.KEY_BY_OWNER_AND_SERVICE_MODEL_1;
import static com.nvidia.apikeys.TestData.KEY_BY_OWNER_AND_SERVICE_VO_1;
import static com.nvidia.apikeys.TestData.KEY_ID_1;
import static com.nvidia.apikeys.TestData.KEY_OWNER_VO_1;
import static com.nvidia.apikeys.TestData.KEY_VO_1;
import static com.nvidia.apikeys.TestData.SERVICE_ID_1;
import static com.nvidia.apikeys.TestData.TEST_TIME;
import static com.nvidia.apikeys.TestData.USER_KEY_OWNER_ID_1;
import static com.nvidia.apikeys.utils.TestUtils.assertThrowsExceptionWithDetails;
import static com.nvidia.apikeys.vo.KeyOwnerType.USER;
import static com.nvidia.apikeys.vo.KeyStatus.ACTIVE;
import static com.nvidia.apikeys.scheduler.MultiTenantApiKeysMigrationTask.COMPLETION_MARKER_RECORD_KEY;
import static com.nvidia.apikeys.scheduler.MultiTenantApiKeysMigrationTask.COMPLETION_MARKER_TABLE_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.nvidia.apikeys.config.exceptions.CassandraException;
import com.nvidia.apikeys.config.NakProperties;
import com.nvidia.apikeys.converters.KeyOwnerVoBuilder;
import com.nvidia.apikeys.persistance.repositories.KeyByOwnerAndAccountAndServiceRepository;
import com.nvidia.apikeys.persistance.models.KeyByOwnerAndAccountAndServiceModel;
import com.nvidia.apikeys.persistance.models.KeyModel;
import com.nvidia.apikeys.persistance.models.KeyByOwnerAndServiceModel;
import com.nvidia.apikeys.persistance.models.OwnerStatusByAccountModel;
import com.nvidia.apikeys.persistance.repositories.OwnerStatusByAccountRepository;
import com.nvidia.apikeys.vo.KeyOwnerVo;
import com.nvidia.apikeys.vo.KeyOwnerStatus;
import com.nvidia.boot.exceptions.UnprocessableEntityException;
import com.nvidia.apikeys.persistance.repositories.KeyByOwnerAndServiceRepository;
import com.nvidia.apikeys.persistance.repositories.KeyRepository;
import com.nvidia.apikeys.services.KeyNcaIdResolver;
import com.nvidia.apikeys.services.ServicesService;
import com.nvidia.apikeys.vo.KeyByOwnerAndAccountAndServiceVo;
import com.nvidia.apikeys.vo.SavedKeyVo;
import com.nvidia.boot.exceptions.ServiceUnavailableException;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.time.Clock;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.http.HttpHeaders;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Answers;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.cassandra.CassandraWriteTimeoutException;
import org.springframework.data.cassandra.core.CassandraBatchOperations;
import org.springframework.data.cassandra.core.CassandraTemplate;
import org.springframework.data.cassandra.core.cql.CqlOperations;
import org.springframework.data.cassandra.core.DeleteOptions;
import org.springframework.data.cassandra.core.InsertOptions;
import org.springframework.data.cassandra.core.WriteResult;


@ExtendWith(MockitoExtension.class)
class KeysDaoTest {

    private static final long NOW_MICROS = 1_791_965_640_123_456L;
    private static final String NCA_ID = "test-nca-id";
    private static final KeyByOwnerAndAccountAndServiceVo KEY_BY_ACCOUNT_VO_1 =
            new KeyByOwnerAndAccountAndServiceVo(KEY_BY_OWNER_AND_SERVICE_VO_1, NCA_ID).toBuilder()
                    .ncaIdInDetails(NCA_ID).build();
    private static final KeyByOwnerAndAccountAndServiceModel KEY_BY_ACCOUNT_MODEL_1 =
            KeyByOwnerAndAccountAndServiceModel.builder()
                    .ncaId(NCA_ID)
                    .ownerType(USER)
                    .ownerId(USER_KEY_OWNER_ID_1)
                    .issuerServiceId(SERVICE_ID_1)
                    .keyId(KEY_ID_1)
                    .build();
    private static final OwnerStatusByAccountModel OWNER_STATUS_MODEL_1 =
            OwnerStatusByAccountModel.builder()
                    .ncaId(NCA_ID).ownerType(USER).ownerId(USER_KEY_OWNER_ID_1)
                    .ownerStatus(KEY_OWNER_VO_1.getOwnerStatus())
                    .createdAt(TEST_TIME).updatedAt(KEY_OWNER_VO_1.getOwnerStatusUpdatedAt()).build();
    private static final InsertOptions DIRECT_INSERT_OPTIONS =
            InsertOptions.builder().timestamp(NOW_MICROS).idempotent(true).build();
    private static final DeleteOptions DIRECT_DELETE_OPTIONS =
            DeleteOptions.builder().timestamp(NOW_MICROS).idempotent(true).build();

    @Mock
    private RowUpdateLockDao markers;
    @Mock
    private NakProperties properties;
    @Mock
    private KeyByOwnerAndAccountAndServiceRepository accountRepository;
    @Mock
    private OwnerStatusByAccountRepository ownerStatusRepository;
    @Mock
    private KeyOwnerVoBuilder keyOwnerVoBuilder;
    @Mock
    private KeyModel modelMock;
    @Mock
    private KeyRepository keyRepositoryMock;
    @Mock
    private KeyByOwnerAndServiceRepository keyByOwnerAndServiceRepositoryMock;
    @Mock
    private KeyModelConverter converterMock;
    @Mock
    private KeyByOwnerAndServiceModelConverter keyByOwnerAndServiceConverterMock;
    @Mock
    private KeyByOwnerAndAccountAndServiceModelConverter keyByAccountConverterMock;
    @Mock
    private KeyNcaIdResolver ncaIdResolverMock;
    @Mock
    private ServicesService servicesServiceMock;
    @Spy
    private MeterRegistry meterRegistry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    @Mock
    private CassandraTemplate cassandraTemplateMock;
    @Mock
    private CassandraBatchOperations cassandraBatchOperationsMock;
    @Mock
    private CqlOperations cqlOperations;
    @Mock
    private WriteResult writeResultMock;
    @Mock
    private Clock clockMock;
    @Mock(answer = Answers.RETURNS_DEEP_STUBS)
    private CqlSession sessionMock;

    @InjectMocks
    private KeysDao dao;

    private final KeyModel expectedDeletedKeyModel = KeyModel.builder()
            .keyHash(API_KEY_HASH_1)
            .keyStatus(ACTIVE)
            .build();

    @Test
    void save() {
        mockSaveBatch();
        when(cassandraBatchOperationsMock.execute()).thenReturn(writeResultMock);
        when(writeResultMock.wasApplied()).thenReturn(true);
        mockReadBack();

        assertThat(dao.save(KEY_VO_1, KEY_OWNER_VO_1)).isEqualTo(expectedSavedKey());
        verify(cassandraTemplateMock, never()).insert(any(), any(InsertOptions.class));
        verify(cassandraBatchOperationsMock).insert(List.of(KEY_BY_ACCOUNT_MODEL_1));
        assertThat(writes("keys", "batch")).isEqualTo(1);
        assertThat(writes("keys_by_owner_and_service", "batch")).isEqualTo(1);
        assertThat(writes("keys_by_owner_and_account_and_service", "batch")).isEqualTo(1);
    }

    @Test
    void create_doesNotReadBack() {
        mockSaveBatch();
        when(cassandraBatchOperationsMock.execute()).thenReturn(writeResultMock);
        when(writeResultMock.wasApplied()).thenReturn(true);

        dao.create(KEY_VO_1, KEY_OWNER_VO_1);

        verify(cassandraBatchOperationsMock).execute();
        verifyNoInteractions(keyRepositoryMock, keyByOwnerAndServiceRepositoryMock);
    }

    @Test
    void save_throwsIfFailedToWrite() {
        mockSaveBatch();
        when(cassandraBatchOperationsMock.execute()).thenReturn(writeResultMock);
        when(writeResultMock.wasApplied()).thenReturn(false);

        assertThrowsExceptionWithDetails(
                CassandraException.class, () -> dao.save(KEY_VO_1, KEY_OWNER_VO_1),
                "Failed to write key into db");
        assertThat(writes("keys_by_owner_and_account_and_service", "failed")).isEqualTo(1);
    }

    @Test
    void save_writesRowsDirectlyWhenBatchlogWriteTimesOut() {
        mockSaveBatch();
        when(cassandraBatchOperationsMock.execute()).thenThrow(batchlogTimeout());
        mockReadBack();

        assertThat(dao.save(KEY_VO_1, KEY_OWNER_VO_1)).isEqualTo(expectedSavedKey());

        InOrder inOrder = inOrder(cassandraTemplateMock);
        inOrder.verify(cassandraTemplateMock).insert(
                KEY_BY_OWNER_AND_SERVICE_MODEL_1, DIRECT_INSERT_OPTIONS);
        inOrder.verify(cassandraTemplateMock).insert(
                OWNER_STATUS_MODEL_1, DIRECT_INSERT_OPTIONS);
        inOrder.verify(cassandraTemplateMock).insert(
                KEY_BY_ACCOUNT_MODEL_1, DIRECT_INSERT_OPTIONS);
        inOrder.verify(cassandraTemplateMock).insert(modelMock, DIRECT_INSERT_OPTIONS);
        assertThat(writes("keys", "direct")).isEqualTo(1);
        assertThat(writes("keys_by_owner_and_service", "direct")).isEqualTo(1);
        assertThat(writes("keys_by_owner_and_account_and_service", "direct")).isEqualTo(1);
    }

    @Test
    void save_doesNotWriteKeyIfAccountRowFailsDirectly() {
        mockSaveBatch();
        when(cassandraBatchOperationsMock.execute()).thenThrow(batchlogTimeout());
        when(cassandraTemplateMock.insert(any(), any(InsertOptions.class)))
                .thenAnswer(invocation -> {
                    if (KEY_BY_ACCOUNT_MODEL_1.equals(invocation.getArgument(0))) {
                        throw writeTimeout("SIMPLE");
                    }
                    return null;
                });

        var ex = assertThrowsExceptionWithDetails(
                ServiceUnavailableException.class, () -> dao.save(KEY_VO_1, KEY_OWNER_VO_1),
                "Key storage is temporarily unavailable, the outcome of the write is unknown");

        assertThat(ex.getHeaders().containsHeader(HttpHeaders.RETRY_AFTER)).isFalse();
        verify(cassandraTemplateMock, never()).insert(eq(modelMock), any(InsertOptions.class));
        assertThat(writes("keys_by_owner_and_service", "direct")).isEqualTo(1);
        assertThat(writes("keys_by_owner_and_account_and_service", "failed")).isEqualTo(1);
        assertThat(writes("keys", "direct")).isZero();
    }

    @Test
    void save_throwsUnavailableIfDirectWriteFails() {
        mockSaveBatch();
        when(cassandraBatchOperationsMock.execute()).thenThrow(batchlogTimeout());
        when(cassandraTemplateMock.insert(eq(KEY_BY_OWNER_AND_SERVICE_MODEL_1),
                                          any(InsertOptions.class)))
                .thenThrow(writeTimeout("SIMPLE"));

        var ex = assertThrowsExceptionWithDetails(
                ServiceUnavailableException.class, () -> dao.save(KEY_VO_1, KEY_OWNER_VO_1),
                "Key storage is temporarily unavailable, the outcome of the write is unknown");
        assertThat(ex.getHeaders().containsHeader(HttpHeaders.RETRY_AFTER)).isFalse();
        verify(cassandraTemplateMock, never()).insert(eq(modelMock), any(InsertOptions.class));
    }

    @Test
    void getKeyByHash() {
        when(keyRepositoryMock.findByKeyHash(API_KEY_HASH_1)).thenReturn(Optional.of(modelMock));
        when(modelMock.getKeyStatus()).thenReturn(ACTIVE);
        when(modelMock.getKeyDetails()).thenReturn("details");
        when(converterMock.modelToVo(modelMock)).thenReturn(KEY_VO_1);

        assertThat(dao.getKeyByHash(API_KEY_HASH_1)).isEqualTo(Optional.of(KEY_VO_1));
    }

    @Test
    void deleteKey() {
        mockDeleteBatch();
        when(cassandraBatchOperationsMock.execute()).thenReturn(writeResultMock);
        when(writeResultMock.wasApplied()).thenReturn(true);

        dao.deleteKey(KEY_BY_OWNER_AND_SERVICE_VO_1);

        verify(cassandraBatchOperationsMock).delete(List.of(KEY_BY_OWNER_AND_SERVICE_MODEL_1));
        verify(cassandraBatchOperationsMock).delete(List.of(expectedDeletedKeyModel));
        verify(cassandraBatchOperationsMock).delete(List.of(KEY_BY_ACCOUNT_MODEL_1));
        verify(cassandraBatchOperationsMock).execute();
        verify(cassandraTemplateMock, never()).delete(any(), any(DeleteOptions.class));
    }

    @Test
    void deleteKey_throwsIfFailsToExecute() {
        mockDeleteBatch();
        when(cassandraBatchOperationsMock.execute()).thenReturn(writeResultMock);
        when(writeResultMock.wasApplied()).thenReturn(false);

        assertThrowsExceptionWithDetails(
                CassandraException.class, () -> dao.deleteKey(KEY_BY_OWNER_AND_SERVICE_VO_1),
                "Failed to delete key.");
    }

    @Test
    void deleteKey_deletesRowsDirectlyWhenBatchlogWriteTimesOut() {
        mockDeleteBatch();
        when(cassandraBatchOperationsMock.execute()).thenThrow(batchlogTimeout());

        dao.deleteKey(KEY_BY_OWNER_AND_SERVICE_VO_1);

        InOrder inOrder = inOrder(cassandraTemplateMock);
        inOrder.verify(cassandraTemplateMock).delete(
                expectedDeletedKeyModel, DIRECT_DELETE_OPTIONS);
        inOrder.verify(cassandraTemplateMock).delete(
                KEY_BY_OWNER_AND_SERVICE_MODEL_1, DIRECT_DELETE_OPTIONS);
        inOrder.verify(cassandraTemplateMock).delete(
                KEY_BY_ACCOUNT_MODEL_1, DIRECT_DELETE_OPTIONS);
    }

    @Test
    void deleteKey_throwsUnavailableIfDirectDeleteFails() {
        mockDeleteBatch();
        when(cassandraBatchOperationsMock.execute()).thenThrow(batchlogTimeout());
        when(cassandraTemplateMock.delete(eq(expectedDeletedKeyModel), any(DeleteOptions.class)))
                .thenThrow(writeTimeout("SIMPLE"));

        var ex = assertThrowsExceptionWithDetails(
                ServiceUnavailableException.class,
                () -> dao.deleteKey(KEY_BY_OWNER_AND_SERVICE_VO_1),
                "Key storage is temporarily unavailable, the outcome of the write is unknown");
        assertThat(ex.getHeaders().containsHeader(HttpHeaders.RETRY_AFTER)).isFalse();
    }

    @Test
    void metricsArePresentAtZeroOnFirstScrape() {
        dao.initializeMetrics();

        var scrape = ((PrometheusMeterRegistry) meterRegistry).scrape();
        for (var table : List.of("keys", "keys_by_owner_and_service",
                "keys_by_owner_and_account_and_service", "owner_status_by_account")) {
            for (var result : List.of("batch", "direct", "failed")) {
                assertThat(scrape).contains("nvcf_api_keys_dual_write_total{result=\""
                        + result + "\",table=\"" + table + "\"} 0.0");
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"false,0", "false,1", "false,2", "false,3",
            "true,0", "true,1", "true,2", "true,3"})
    void createStopsAtFailedDirectWrite(boolean accountFirst, int failedRow) {
        mockSaveBatch();
        when(cassandraBatchOperationsMock.execute()).thenThrow(batchlogTimeout());
        when(markers.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY))
                .thenReturn(accountFirst);
        var rows = accountFirst
                ? List.of(OWNER_STATUS_MODEL_1, KEY_BY_OWNER_AND_SERVICE_MODEL_1,
                        KEY_BY_ACCOUNT_MODEL_1, modelMock)
                : List.of(KEY_BY_OWNER_AND_SERVICE_MODEL_1, OWNER_STATUS_MODEL_1,
                        KEY_BY_ACCOUNT_MODEL_1, modelMock);
        when(cassandraTemplateMock.insert(any(), any(InsertOptions.class)))
                .thenAnswer(invocation -> {
                    if (rows.get(failedRow).equals(invocation.getArgument(0))) {
                        throw writeTimeout("SIMPLE");
                    }
                    return null;
                });

        var ex = assertThrowsExceptionWithDetails(
                ServiceUnavailableException.class, () -> dao.create(KEY_VO_1, KEY_OWNER_VO_1),
                "Key storage is temporarily unavailable, the outcome of the write is unknown");

        assertThat(ex.getHeaders().containsHeader(HttpHeaders.RETRY_AFTER)).isFalse();
        var order = inOrder(cassandraTemplateMock);
        for (var i = 0; i <= failedRow; i++) {
            order.verify(cassandraTemplateMock).insert(rows.get(i), DIRECT_INSERT_OPTIONS);
        }
        for (var i = failedRow + 1; i < rows.size(); i++) {
            verify(cassandraTemplateMock, never()).insert(eq(rows.get(i)), any(InsertOptions.class));
        }
        verifyNoInteractions(keyRepositoryMock, keyByOwnerAndServiceRepositoryMock);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void deleteStopsAtFailedDirectWrite(int failedRow) {
        mockDeleteBatch();
        when(cassandraBatchOperationsMock.execute()).thenThrow(batchlogTimeout());
        var rows = List.of(expectedDeletedKeyModel,
                KEY_BY_OWNER_AND_SERVICE_MODEL_1, KEY_BY_ACCOUNT_MODEL_1);
        when(cassandraTemplateMock.delete(any(), any(DeleteOptions.class)))
                .thenAnswer(invocation -> {
                    if (rows.get(failedRow).equals(invocation.getArgument(0))) {
                        throw writeTimeout("SIMPLE");
                    }
                    return null;
                });

        var ex = assertThrowsExceptionWithDetails(
                ServiceUnavailableException.class,
                () -> dao.deleteKey(KEY_BY_OWNER_AND_SERVICE_VO_1),
                "Key storage is temporarily unavailable, the outcome of the write is unknown");

        assertThat(ex.getHeaders().containsHeader(HttpHeaders.RETRY_AFTER)).isFalse();
        var order = inOrder(cassandraTemplateMock);
        for (var i = 0; i <= failedRow; i++) {
            order.verify(cassandraTemplateMock).delete(rows.get(i), DIRECT_DELETE_OPTIONS);
        }
        for (var i = failedRow + 1; i < rows.size(); i++) {
            verify(cassandraTemplateMock, never()).delete(eq(rows.get(i)), any(DeleteOptions.class));
        }
    }

    @Test
    void managementReadsSwitchOnEveryMarkerChange() {
        when(markers.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY)).thenReturn(false, true, false);
        when(properties.getNcaId()).thenReturn(NCA_ID);
        when(servicesServiceMock.toCanonicalId(SERVICE_ID_1)).thenReturn(SERVICE_ID_1);
        when(keyByOwnerAndServiceRepositoryMock.findByOwnerTypeAndOwnerIdAndIssuerServiceId(
                USER, USER_KEY_OWNER_ID_1, SERVICE_ID_1))
                .thenReturn(List.of(KEY_BY_OWNER_AND_SERVICE_MODEL_1));
        when(keyByOwnerAndServiceConverterMock.modelToVo(KEY_BY_OWNER_AND_SERVICE_MODEL_1))
                .thenReturn(KEY_BY_OWNER_AND_SERVICE_VO_1);
        when(accountRepository.findByNcaIdAndOwnerTypeAndOwnerIdAndIssuerServiceId(
                NCA_ID, USER, USER_KEY_OWNER_ID_1, SERVICE_ID_1)).thenReturn(List.of(KEY_BY_ACCOUNT_MODEL_1));
        var accountKey = KEY_BY_OWNER_AND_SERVICE_VO_1.toBuilder().description("account row").build();
        when(keyByAccountConverterMock.modelToVo(KEY_BY_ACCOUNT_MODEL_1)).thenReturn(accountKey);

        assertThat(dao.list(USER, USER_KEY_OWNER_ID_1, SERVICE_ID_1))
                .containsExactly(KEY_BY_OWNER_AND_SERVICE_VO_1);
        assertThat(dao.list(USER, USER_KEY_OWNER_ID_1, SERVICE_ID_1)).containsExactly(accountKey);
        assertThat(dao.list(USER, USER_KEY_OWNER_ID_1, SERVICE_ID_1))
                .containsExactly(KEY_BY_OWNER_AND_SERVICE_VO_1);
    }

    @Test
    void accountReadsDeduplicateCanonicalAliases() {
        when(markers.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY)).thenReturn(true);
        when(properties.getNcaId()).thenReturn(NCA_ID);
        when(servicesServiceMock.toCanonicalId("legacy")).thenReturn(SERVICE_ID_1);
        when(servicesServiceMock.toCanonicalId(SERVICE_ID_1)).thenReturn(SERVICE_ID_1);
        when(accountRepository.findByNcaIdAndOwnerTypeAndOwnerIdAndIssuerServiceId(
                NCA_ID, USER, USER_KEY_OWNER_ID_1, SERVICE_ID_1)).thenReturn(List.of(KEY_BY_ACCOUNT_MODEL_1));
        when(keyByAccountConverterMock.modelToVo(KEY_BY_ACCOUNT_MODEL_1))
                .thenReturn(KEY_BY_OWNER_AND_SERVICE_VO_1);

        assertThat(dao.list(USER, USER_KEY_OWNER_ID_1, List.of("legacy", SERVICE_ID_1)))
                .containsExactly(KEY_BY_OWNER_AND_SERVICE_VO_1);
        verify(accountRepository).findByNcaIdAndOwnerTypeAndOwnerIdAndIssuerServiceId(
                NCA_ID, USER, USER_KEY_OWNER_ID_1, SERVICE_ID_1);
        verifyNoInteractions(keyByOwnerAndServiceRepositoryMock);
    }

    @Test
    void managementPointReadUsesAccountPartitionAndCanonicalIssuer() {
        when(markers.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY)).thenReturn(true);
        when(properties.getNcaId()).thenReturn(NCA_ID);
        when(servicesServiceMock.toCanonicalId("legacy")).thenReturn(SERVICE_ID_1);
        when(accountRepository.findKey(NCA_ID, USER, USER_KEY_OWNER_ID_1, SERVICE_ID_1, KEY_ID_1))
                .thenReturn(Optional.of(KEY_BY_ACCOUNT_MODEL_1));
        when(keyByAccountConverterMock.modelToVo(KEY_BY_ACCOUNT_MODEL_1))
                .thenReturn(KEY_BY_OWNER_AND_SERVICE_VO_1);

        assertThat(dao.getKeyByOwnerAndServiceAndId(USER, USER_KEY_OWNER_ID_1, "legacy", KEY_ID_1))
                .contains(KEY_BY_OWNER_AND_SERVICE_VO_1);
        verifyNoInteractions(keyByOwnerAndServiceRepositoryMock);
    }

    @Test
    void accountReadFailureDoesNotFallBack() {
        when(markers.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY)).thenReturn(true);
        when(properties.getNcaId()).thenReturn(NCA_ID);
        var failure = new IllegalStateException("account read failed");
        when(accountRepository.findByNcaIdAndOwnerTypeAndOwnerId(NCA_ID, USER, USER_KEY_OWNER_ID_1))
                .thenThrow(failure);

        assertThatThrownBy(() -> dao.list(USER, USER_KEY_OWNER_ID_1)).isSameAs(failure);
        verifyNoInteractions(keyByOwnerAndServiceRepositoryMock);
    }

    @Test
    void markerFailureDoesNotFallBack() {
        var failure = new IllegalStateException("marker read failed");
        when(markers.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY)).thenThrow(failure);

        assertThatThrownBy(() -> dao.getKeyOwner(USER, USER_KEY_OWNER_ID_1)).isSameAs(failure);
        assertThatThrownBy(() -> dao.list(USER, USER_KEY_OWNER_ID_1)).isSameAs(failure);
        assertThatThrownBy(() -> dao.list(USER, USER_KEY_OWNER_ID_1, SERVICE_ID_1)).isSameAs(failure);
        assertThatThrownBy(() -> dao.list(USER, USER_KEY_OWNER_ID_1, List.of(SERVICE_ID_1)))
                .isSameAs(failure);
        assertThatThrownBy(() -> dao.getKeyByOwnerAndServiceAndId(
                USER, USER_KEY_OWNER_ID_1, SERVICE_ID_1, KEY_ID_1)).isSameAs(failure);
        verifyNoInteractions(keyByOwnerAndServiceRepositoryMock, accountRepository);
    }

    @Test
    void ownerStatusReadsSwitchBothWaysWithTheSharedMarker() {
        when(markers.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY)).thenReturn(false, true, false);
        when(properties.getNcaId()).thenReturn(NCA_ID);
        var accountStatus = OWNER_STATUS_MODEL_1.toBuilder().ownerStatus(KeyOwnerStatus.SUSPENDED)
                .updatedAt(TEST_TIME.minusSeconds(60)).build();
        var accountOwner = KEY_OWNER_VO_1.toBuilder().ownerStatus(accountStatus.getOwnerStatus())
                .ownerStatusUpdatedAt(accountStatus.getUpdatedAt()).build();
        var legacyStatus = KEY_BY_OWNER_AND_SERVICE_MODEL_1;
        when(keyByOwnerAndServiceRepositoryMock.findFirstByOwnerTypeAndOwnerId(USER, USER_KEY_OWNER_ID_1))
                .thenReturn(Optional.of(legacyStatus));
        when(keyOwnerVoBuilder.getKeyOwnerVoFromModel(legacyStatus)).thenReturn(KEY_OWNER_VO_1);
        when(ownerStatusRepository.findByNcaIdAndOwnerTypeAndOwnerId(NCA_ID, USER, USER_KEY_OWNER_ID_1))
                .thenReturn(Optional.of(accountStatus));
        when(keyOwnerVoBuilder.getKeyOwnerVoFromModel(accountStatus)).thenReturn(accountOwner);

        assertThat(dao.getKeyOwner(USER, USER_KEY_OWNER_ID_1)).contains(KEY_OWNER_VO_1);
        assertThat(dao.getKeyOwner(USER, USER_KEY_OWNER_ID_1)).contains(accountOwner);
        assertThat(dao.getKeyOwner(USER, USER_KEY_OWNER_ID_1)).contains(KEY_OWNER_VO_1);
    }

    @Test
    void missingAccountStatusDoesNotFallBackToLegacyAfterCompletion() {
        when(markers.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY)).thenReturn(true);
        when(properties.getNcaId()).thenReturn(NCA_ID);

        assertThat(dao.getKeyOwner(USER, USER_KEY_OWNER_ID_1)).isEmpty();

        verify(ownerStatusRepository).findByNcaIdAndOwnerTypeAndOwnerId(NCA_ID, USER, USER_KEY_OWNER_ID_1);
        verifyNoInteractions(keyByOwnerAndServiceRepositoryMock, keyOwnerVoBuilder);
    }

    @Test
    void suspensionThatReachedOnlyTheAccountRowSurvivesAMarkerReset() {
        var suspended = KEY_OWNER_VO_1.toBuilder().ownerStatus(KeyOwnerStatus.SUSPENDED)
                .ownerStatusUpdatedAt(TEST_TIME.plusSeconds(60)).build();
        var accountStatus = OWNER_STATUS_MODEL_1.toBuilder().ownerStatus(KeyOwnerStatus.SUSPENDED)
                .updatedAt(suspended.getOwnerStatusUpdatedAt()).build();
        mockOwnerStatusBatch(suspended);
        when(cassandraBatchOperationsMock.execute()).thenThrow(batchlogTimeout());
        when(markers.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY))
                .thenReturn(true, false);
        when(cassandraTemplateMock.getCqlOperations()).thenReturn(cqlOperations);
        when(cqlOperations.execute(any(SimpleStatement.class))).thenAnswer(invocation -> {
            SimpleStatement statement = invocation.getArgument(0);
            if (statement.getQuery().contains("keys_by_owner_and_service (")) {
                throw writeTimeout("SIMPLE");
            }
            return true;
        });
        assertThatThrownBy(() -> dao.save(suspended)).isInstanceOf(ServiceUnavailableException.class);

        when(ownerStatusRepository.findByNcaIdAndOwnerTypeAndOwnerId(NCA_ID, USER, USER_KEY_OWNER_ID_1))
                .thenReturn(Optional.of(accountStatus));
        when(keyByOwnerAndServiceRepositoryMock.findFirstByOwnerTypeAndOwnerId(USER, USER_KEY_OWNER_ID_1))
                .thenReturn(Optional.of(KEY_BY_OWNER_AND_SERVICE_MODEL_1));
        when(keyOwnerVoBuilder.getKeyOwnerVoFromModel(accountStatus)).thenReturn(suspended);

        assertThat(dao.getKeyOwner(USER, USER_KEY_OWNER_ID_1)).contains(suspended);
    }

    @Test
    void accountSuspensionWinsWhenTheLegacyStatusHasNoTime() {
        var legacy = KEY_BY_OWNER_AND_SERVICE_MODEL_1.toBuilder().ownerStatusUpdatedAt(null).build();
        var suspended = KEY_OWNER_VO_1.toBuilder().ownerStatus(KeyOwnerStatus.SUSPENDED).build();
        var accountStatus = OWNER_STATUS_MODEL_1.toBuilder().ownerStatus(KeyOwnerStatus.SUSPENDED).build();
        assertAccountStatusWinsAfterMarkerReset(legacy, accountStatus, suspended);
    }

    @Test
    void accountSuspensionWinsWhenTheStatusTimesAreEqual() {
        var legacy = KEY_BY_OWNER_AND_SERVICE_MODEL_1.toBuilder().ownerStatusUpdatedAt(TEST_TIME).build();
        var suspended = KEY_OWNER_VO_1.toBuilder().ownerStatus(KeyOwnerStatus.SUSPENDED).build();
        var accountStatus = OWNER_STATUS_MODEL_1.toBuilder().ownerStatus(KeyOwnerStatus.SUSPENDED)
                .updatedAt(TEST_TIME).build();
        assertAccountStatusWinsAfterMarkerReset(legacy, accountStatus, suspended);
    }

    private void assertAccountStatusWinsAfterMarkerReset(KeyByOwnerAndServiceModel legacy,
            OwnerStatusByAccountModel accountStatus, KeyOwnerVo expected) {
        when(markers.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY)).thenReturn(false);
        when(properties.getNcaId()).thenReturn(NCA_ID);
        when(ownerStatusRepository.findByNcaIdAndOwnerTypeAndOwnerId(NCA_ID, USER, USER_KEY_OWNER_ID_1))
                .thenReturn(Optional.of(accountStatus));
        when(keyByOwnerAndServiceRepositoryMock.findFirstByOwnerTypeAndOwnerId(USER, USER_KEY_OWNER_ID_1))
                .thenReturn(Optional.of(legacy));
        when(keyOwnerVoBuilder.getKeyOwnerVoFromModel(accountStatus)).thenReturn(expected);

        assertThat(dao.getKeyOwner(USER, USER_KEY_OWNER_ID_1)).contains(expected);
    }

    @Test
    void legacyStatusStillWinsBeforeCutoverWhenItIsNewer() {
        var accountStatus = OWNER_STATUS_MODEL_1.toBuilder().ownerStatus(KeyOwnerStatus.SUSPENDED)
                .updatedAt(TEST_TIME.minusSeconds(60)).build();
        when(markers.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY)).thenReturn(false);
        when(properties.getNcaId()).thenReturn(NCA_ID);
        when(ownerStatusRepository.findByNcaIdAndOwnerTypeAndOwnerId(NCA_ID, USER, USER_KEY_OWNER_ID_1))
                .thenReturn(Optional.of(accountStatus));
        when(keyByOwnerAndServiceRepositoryMock.findFirstByOwnerTypeAndOwnerId(USER, USER_KEY_OWNER_ID_1))
                .thenReturn(Optional.of(KEY_BY_OWNER_AND_SERVICE_MODEL_1));
        when(keyOwnerVoBuilder.getKeyOwnerVoFromModel(KEY_BY_OWNER_AND_SERVICE_MODEL_1)).thenReturn(KEY_OWNER_VO_1);

        assertThat(dao.getKeyOwner(USER, USER_KEY_OWNER_ID_1)).contains(KEY_OWNER_VO_1);
    }

    @Test
    void accountStatusReadFailureDoesNotFallBackToLegacy() {
        when(markers.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY)).thenReturn(true);
        when(properties.getNcaId()).thenReturn(NCA_ID);
        var failure = new IllegalStateException("account status read failed");
        when(ownerStatusRepository.findByNcaIdAndOwnerTypeAndOwnerId(NCA_ID, USER, USER_KEY_OWNER_ID_1))
                .thenThrow(failure);

        assertThatThrownBy(() -> dao.getKeyOwner(USER, USER_KEY_OWNER_ID_1)).isSameAs(failure);

        verifyNoInteractions(keyByOwnerAndServiceRepositoryMock);
    }

    @Test
    void keyWriteBatchesAccountOwnerStatusAtTheSameTimestamp() {
        mockSaveBatch();
        when(cassandraBatchOperationsMock.execute()).thenReturn(writeResultMock);
        when(writeResultMock.wasApplied()).thenReturn(true);

        dao.create(KEY_VO_1, KEY_OWNER_VO_1);

        verify(cassandraBatchOperationsMock).withTimestamp(NOW_MICROS);
        verify(cassandraBatchOperationsMock).insert(List.of(OWNER_STATUS_MODEL_1));
        assertThat(writes("owner_status_by_account", "batch")).isEqualTo(1);
    }

    @Test
    void newAccountOwnerStatusRowTakesTheOwnerStatusTimeAsCreatedAt() {
        var legacyStatusTime = TEST_TIME.minusSeconds(3600);
        var owner = KEY_OWNER_VO_1.toBuilder().ownerStatusUpdatedAt(legacyStatusTime).build();
        mockOwnerStatusBatch(owner);
        when(ownerStatusRepository.findByNcaIdAndOwnerTypeAndOwnerId(
                NCA_ID, owner.getOwnerType(), owner.getOwnerId())).thenReturn(Optional.empty());
        when(cassandraBatchOperationsMock.execute()).thenReturn(writeResultMock);
        when(writeResultMock.wasApplied()).thenReturn(true);
        mockOwnerReadBack(owner);

        dao.save(owner);

        var statements = ArgumentCaptor.forClass(SimpleStatement.class);
        verify(cassandraBatchOperationsMock, times(2)).addStatement(statements.capture());
        assertThat(statements.getAllValues().get(1).getPositionalValues()).containsExactly(
                NCA_ID, owner.getOwnerType().name(), owner.getOwnerId(),
                owner.getOwnerStatus().name(), legacyStatusTime, legacyStatusTime);
    }

    @Test
    void newAccountOwnerStatusRowFallsBackToTheWriteTimeWithoutAStatusTime() {
        var owner = KEY_OWNER_VO_1.toBuilder().ownerStatusUpdatedAt(null).build();
        mockOwnerStatusBatch(owner);
        when(ownerStatusRepository.findByNcaIdAndOwnerTypeAndOwnerId(
                NCA_ID, owner.getOwnerType(), owner.getOwnerId())).thenReturn(Optional.empty());
        when(clockMock.instant()).thenReturn(TEST_TIME);
        when(cassandraBatchOperationsMock.execute()).thenReturn(writeResultMock);
        when(writeResultMock.wasApplied()).thenReturn(true);
        mockOwnerReadBack(owner);

        dao.save(owner);

        var statements = ArgumentCaptor.forClass(SimpleStatement.class);
        verify(cassandraBatchOperationsMock, times(2)).addStatement(statements.capture());
        assertThat(statements.getAllValues().get(1).getPositionalValues()).containsExactly(
                NCA_ID, owner.getOwnerType().name(), owner.getOwnerId(),
                owner.getOwnerStatus().name(), TEST_TIME, null);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void keyWriteUsesConfiguredAccountForStatusAndResolvedAccountForKey(boolean batchTimeout) {
        mockSaveBatch("configured-account");
        var expectedStatus = OWNER_STATUS_MODEL_1.toBuilder().ncaId("configured-account").build();
        if (batchTimeout) {
            when(cassandraBatchOperationsMock.execute()).thenThrow(batchlogTimeout());
        } else {
            when(cassandraBatchOperationsMock.execute()).thenReturn(writeResultMock);
            when(writeResultMock.wasApplied()).thenReturn(true);
        }

        dao.create(KEY_VO_1, KEY_OWNER_VO_1);

        verify(cassandraBatchOperationsMock).insert(List.of(expectedStatus));
        verify(cassandraBatchOperationsMock).insert(List.of(KEY_BY_ACCOUNT_MODEL_1));
        if (batchTimeout) {
            verify(cassandraTemplateMock).insert(expectedStatus, DIRECT_INSERT_OPTIONS);
            verify(cassandraTemplateMock).insert(KEY_BY_ACCOUNT_MODEL_1, DIRECT_INSERT_OPTIONS);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void keyFallbackWritesTheStatusReadSourceFirst(boolean accountFirst) {
        mockSaveBatch();
        when(cassandraBatchOperationsMock.execute()).thenThrow(batchlogTimeout());
        when(markers.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY))
                .thenReturn(accountFirst);

        dao.create(KEY_VO_1, KEY_OWNER_VO_1);

        var order = inOrder(cassandraTemplateMock);
        if (accountFirst) {
            order.verify(cassandraTemplateMock).insert(OWNER_STATUS_MODEL_1, DIRECT_INSERT_OPTIONS);
            order.verify(cassandraTemplateMock).insert(
                    KEY_BY_OWNER_AND_SERVICE_MODEL_1, DIRECT_INSERT_OPTIONS);
        } else {
            order.verify(cassandraTemplateMock).insert(
                    KEY_BY_OWNER_AND_SERVICE_MODEL_1, DIRECT_INSERT_OPTIONS);
            order.verify(cassandraTemplateMock).insert(OWNER_STATUS_MODEL_1, DIRECT_INSERT_OPTIONS);
        }
        order.verify(cassandraTemplateMock).insert(KEY_BY_ACCOUNT_MODEL_1, DIRECT_INSERT_OPTIONS);
        order.verify(cassandraTemplateMock).insert(modelMock, DIRECT_INSERT_OPTIONS);
    }

    @Test
    void ownerStatusUpdateBatchesBothCopiesAndPreservesCreatedAt() {
        var owner = KEY_OWNER_VO_1.toBuilder().ownerStatus(KeyOwnerStatus.SUSPENDED)
                .ownerStatusUpdatedAt(TEST_TIME.plusSeconds(60)).build();
        mockOwnerStatusBatch(owner);
        when(cassandraBatchOperationsMock.execute()).thenReturn(writeResultMock);
        when(writeResultMock.wasApplied()).thenReturn(true);
        mockOwnerReadBack(owner);

        assertThat(dao.save(owner)).isEqualTo(owner);

        verify(cassandraBatchOperationsMock).withTimestamp(NOW_MICROS);
        var statements = ArgumentCaptor.forClass(SimpleStatement.class);
        verify(cassandraBatchOperationsMock, times(2)).addStatement(statements.capture());
        assertOwnerStatusStatement(statements.getAllValues().get(0), false, owner);
        assertOwnerStatusStatement(statements.getAllValues().get(1), true, owner);
        verifyNoInteractions(cqlOperations);
        assertThat(writes("keys_by_owner_and_service", "batch")).isEqualTo(1);
        assertThat(writes("owner_status_by_account", "batch")).isEqualTo(1);
    }

    @Test
    void nullOwnerStatusIsWrittenExplicitlyToBothCopies() {
        var owner = KEY_OWNER_VO_1.toBuilder().ownerStatus(null).build();
        mockOwnerStatusBatch(owner);
        when(cassandraBatchOperationsMock.execute()).thenReturn(writeResultMock);
        when(writeResultMock.wasApplied()).thenReturn(true);
        mockOwnerReadBack(owner);

        assertThat(dao.save(owner)).isEqualTo(owner);

        var statements = ArgumentCaptor.forClass(SimpleStatement.class);
        verify(cassandraBatchOperationsMock, times(2)).addStatement(statements.capture());
        assertOwnerStatusStatement(statements.getAllValues().get(0), false, owner);
        assertOwnerStatusStatement(statements.getAllValues().get(1), true, owner);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void ownerStatusFallbackWritesTheStatusReadSourceFirst(boolean accountFirst) {
        mockOwnerStatusBatch(KEY_OWNER_VO_1);
        when(cassandraBatchOperationsMock.execute()).thenThrow(batchlogTimeout());
        when(markers.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY))
                .thenReturn(accountFirst);
        when(cassandraTemplateMock.getCqlOperations()).thenReturn(cqlOperations);
        if (accountFirst) {
            when(keyOwnerVoBuilder.getKeyOwnerVoFromModel(OWNER_STATUS_MODEL_1)).thenReturn(KEY_OWNER_VO_1);
        } else {
            mockOwnerReadBack(KEY_OWNER_VO_1);
        }

        assertThat(dao.save(KEY_OWNER_VO_1)).isEqualTo(KEY_OWNER_VO_1);

        var statements = ArgumentCaptor.forClass(SimpleStatement.class);
        verify(cqlOperations, times(2)).execute(statements.capture());
        assertOwnerStatusStatement(statements.getAllValues().get(0), accountFirst, KEY_OWNER_VO_1);
        assertOwnerStatusStatement(statements.getAllValues().get(1), !accountFirst, KEY_OWNER_VO_1);
        assertThat(writes("keys_by_owner_and_service", "direct")).isEqualTo(1);
        assertThat(writes("owner_status_by_account", "direct")).isEqualTo(1);
    }

    @ParameterizedTest
    @CsvSource({"false,0", "false,1", "true,0", "true,1"})
    void ownerStatusFallbackStopsAtFailedWrite(boolean accountFirst, int failedRow) {
        mockOwnerStatusBatch(KEY_OWNER_VO_1);
        when(cassandraBatchOperationsMock.execute()).thenThrow(batchlogTimeout());
        when(markers.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY))
                .thenReturn(accountFirst);
        when(cassandraTemplateMock.getCqlOperations()).thenReturn(cqlOperations);
        var failedTable = accountFirst == (failedRow == 0)
                ? "owner_status_by_account" : "keys_by_owner_and_service";
        when(cqlOperations.execute(any(SimpleStatement.class))).thenAnswer(invocation -> {
            SimpleStatement statement = invocation.getArgument(0);
            if (statement.getQuery().contains(failedTable + " (")) {
                throw writeTimeout("SIMPLE");
            }
            return true;
        });

        var ex = assertThrowsExceptionWithDetails(ServiceUnavailableException.class,
                () -> dao.save(KEY_OWNER_VO_1),
                "Key storage is temporarily unavailable, the outcome of the write is unknown");

        assertThat(ex.getHeaders().containsHeader(HttpHeaders.RETRY_AFTER)).isFalse();
        var statements = ArgumentCaptor.forClass(SimpleStatement.class);
        verify(cqlOperations, times(failedRow + 1)).execute(statements.capture());
        for (var i = 0; i <= failedRow; i++) {
            assertOwnerStatusStatement(statements.getAllValues().get(i),
                    accountFirst == (i == 0), KEY_OWNER_VO_1);
        }
        verifyNoInteractions(keyByOwnerAndServiceRepositoryMock);
    }

    @Test
    void ownerStatusBatchNotAppliedFailsWithoutDirectWrites() {
        mockOwnerStatusBatch(KEY_OWNER_VO_1);
        when(cassandraBatchOperationsMock.execute()).thenReturn(writeResultMock);
        when(writeResultMock.wasApplied()).thenReturn(false);

        assertThatThrownBy(() -> dao.save(KEY_OWNER_VO_1))
                .isInstanceOf(UnprocessableEntityException.class);

        verifyNoInteractions(cqlOperations);
        assertThat(writes("owner_status_by_account", "failed")).isEqualTo(1);
    }

    @Test
    void ownerStatusMarkerFailureDoesNotGuessFallbackOrder() {
        mockOwnerStatusBatch(KEY_OWNER_VO_1);
        when(cassandraBatchOperationsMock.execute()).thenThrow(batchlogTimeout());
        var failure = new IllegalStateException("marker read failed");
        when(markers.isCompleted(COMPLETION_MARKER_TABLE_NAME, COMPLETION_MARKER_RECORD_KEY))
                .thenThrow(failure);

        assertThatThrownBy(() -> dao.save(KEY_OWNER_VO_1)).isSameAs(failure);

        verifyNoInteractions(cqlOperations);
    }

    private void mockOwnerStatusBatch(KeyOwnerVo owner) {
        mockBatch();
        when(properties.getNcaId()).thenReturn(NCA_ID);
        when(ownerStatusRepository.findByNcaIdAndOwnerTypeAndOwnerId(
                NCA_ID, owner.getOwnerType(), owner.getOwnerId()))
                .thenReturn(Optional.of(OWNER_STATUS_MODEL_1));
        when(cassandraBatchOperationsMock.addStatement(any())).thenReturn(cassandraBatchOperationsMock);
    }

    private void mockOwnerReadBack(KeyOwnerVo owner) {
        var legacyStatus = KeyByOwnerAndServiceModel.builder()
                .ownerType(owner.getOwnerType()).ownerId(owner.getOwnerId())
                .ownerStatus(owner.getOwnerStatus()).ownerStatusUpdatedAt(owner.getOwnerStatusUpdatedAt())
                .build();
        when(keyByOwnerAndServiceRepositoryMock.findFirstByOwnerTypeAndOwnerId(
                owner.getOwnerType(), owner.getOwnerId())).thenReturn(Optional.of(legacyStatus));
        lenient().when(keyOwnerVoBuilder.getKeyOwnerVoFromModel(legacyStatus)).thenReturn(owner);
        // both copies of one write carry the same status, so the account row reads back as the same owner
        lenient().when(keyOwnerVoBuilder.getKeyOwnerVoFromModel(OWNER_STATUS_MODEL_1)).thenReturn(owner);
    }

    private static void assertOwnerStatusStatement(SimpleStatement statement,
            boolean accountScoped, KeyOwnerVo owner) {
        assertThat(statement.getQueryTimestamp()).isEqualTo(NOW_MICROS);
        assertThat(statement.isIdempotent()).isTrue();
        var status = owner.getOwnerStatus() == null ? null : owner.getOwnerStatus().name();
        if (accountScoped) {
            assertThat(statement.getQuery()).contains("INSERT INTO owner_status_by_account (");
            assertThat(statement.getPositionalValues()).containsExactly(NCA_ID, owner.getOwnerType().name(),
                    owner.getOwnerId(), status, TEST_TIME, owner.getOwnerStatusUpdatedAt());
        } else {
            assertThat(statement.getQuery()).contains("INSERT INTO keys_by_owner_and_service (");
            assertThat(statement.getPositionalValues()).containsExactly(owner.getOwnerType().name(),
                    owner.getOwnerId(), status, owner.getOwnerStatusUpdatedAt());
        }
    }

    private void mockBatch() {
        when(sessionMock.getContext().getTimestampGenerator().next()).thenReturn(NOW_MICROS);
        when(cassandraTemplateMock.batchOps()).thenReturn(cassandraBatchOperationsMock);
        when(cassandraBatchOperationsMock.withTimestamp(NOW_MICROS))
                .thenReturn(cassandraBatchOperationsMock);
    }

    private void mockSaveBatch() {
        mockSaveBatch(NCA_ID);
    }

    private void mockSaveBatch(String configuredNcaId) {
        mockBatch();
        when(properties.getNcaId()).thenReturn(configuredNcaId);
        when(converterMock.voToModel(KEY_VO_1)).thenReturn(modelMock);
        when(keyByOwnerAndServiceConverterMock.voToModel(KEY_BY_OWNER_AND_SERVICE_VO_1))
                .thenReturn(KEY_BY_OWNER_AND_SERVICE_MODEL_1);
        when(cassandraBatchOperationsMock.insert(List.of(modelMock)))
                .thenReturn(cassandraBatchOperationsMock);
        when(cassandraBatchOperationsMock.insert(List.of(KEY_BY_OWNER_AND_SERVICE_MODEL_1)))
                .thenReturn(cassandraBatchOperationsMock);
        mockAccountRow();
        when(cassandraBatchOperationsMock.insert(List.of(KEY_BY_ACCOUNT_MODEL_1)))
                .thenReturn(cassandraBatchOperationsMock);
        when(cassandraBatchOperationsMock.insert(List.of(OWNER_STATUS_MODEL_1.toBuilder().ncaId(configuredNcaId).build())))
                .thenReturn(cassandraBatchOperationsMock);
    }

    private void mockAccountRow() {
        when(servicesServiceMock.toCanonicalId(SERVICE_ID_1)).thenReturn(SERVICE_ID_1);
        when(ncaIdResolverMock.resolve(
                KEY_BY_OWNER_AND_SERVICE_VO_1.getNcaId(),
                KEY_BY_OWNER_AND_SERVICE_VO_1.getNcaIdInDetails())).thenReturn(NCA_ID);
        when(keyByAccountConverterMock.voToModel(KEY_BY_ACCOUNT_VO_1))
                .thenReturn(KEY_BY_ACCOUNT_MODEL_1);
    }

    private double writes(String table, String result) {
        return meterRegistry.counter(
                "nvcf_api_keys_dual_write_total", "table", table, "result", result).count();
    }

    private void mockDeleteBatch() {
        mockBatch();
        when(servicesServiceMock.storedServiceIds(SERVICE_ID_1)).thenReturn(Set.of(SERVICE_ID_1));
        when(keyByOwnerAndServiceConverterMock.voToModel(KEY_BY_OWNER_AND_SERVICE_VO_1))
                .thenReturn(KEY_BY_OWNER_AND_SERVICE_MODEL_1);
        when(cassandraBatchOperationsMock.delete(List.of(expectedDeletedKeyModel)))
                .thenReturn(cassandraBatchOperationsMock);
        when(cassandraBatchOperationsMock.delete(List.of(KEY_BY_OWNER_AND_SERVICE_MODEL_1)))
                .thenReturn(cassandraBatchOperationsMock);
        mockAccountRow();
        when(cassandraBatchOperationsMock.delete(List.of(KEY_BY_ACCOUNT_MODEL_1)))
                .thenReturn(cassandraBatchOperationsMock);
    }

    private void mockReadBack() {
        when(keyRepositoryMock.findByKeyHash(API_KEY_HASH_1)).thenReturn(Optional.of(modelMock));
        when(modelMock.getKeyStatus()).thenReturn(ACTIVE);
        when(modelMock.getKeyDetails()).thenReturn("details");
        when(converterMock.modelToVo(modelMock)).thenReturn(KEY_VO_1);
        when(keyByOwnerAndServiceRepositoryMock.findByOwnerTypeAndOwnerIdAndIssuerServiceIdAndKeyId(
                USER, USER_KEY_OWNER_ID_1, SERVICE_ID_1, KEY_ID_1))
                .thenReturn(Optional.of(KEY_BY_OWNER_AND_SERVICE_MODEL_1));
        when(keyByOwnerAndServiceConverterMock.modelToVo(KEY_BY_OWNER_AND_SERVICE_MODEL_1))
                .thenReturn(KEY_BY_OWNER_AND_SERVICE_VO_1);
    }

    private static SavedKeyVo expectedSavedKey() {
        return SavedKeyVo.builder()
                .keyByOwnerAndServiceVo(KEY_BY_OWNER_AND_SERVICE_VO_1)
                .keyVo(KEY_VO_1)
                .build();
    }

    private static CassandraWriteTimeoutException batchlogTimeout() {
        return writeTimeout("BATCH_LOG");
    }

    private static CassandraWriteTimeoutException writeTimeout(String writeType) {
        return new CassandraWriteTimeoutException(writeType, "Cassandra timeout during "
                + writeType + " write query at consistency TWO", null);
    }
}
