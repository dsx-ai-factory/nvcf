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

package com.nvidia.apikeys.persistance;

import static com.nvidia.apikeys.config.IntegrationTestConfiguration.KEY_SPACE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;

import com.datastax.driver.core.Session;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.nvidia.apikeys.config.IntegrationTestConfiguration;
import com.nvidia.apikeys.config.IntegrationTestConfiguration.TestCleanerExtension;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(TestCleanerExtension.class)
class ApiKeysSchemaMigrationIntegrationTest {

    private static final String M1_MIGRATION = "05_add_multi_tenant_schema.up.sql";
    private static final String MANAGEMENT_TABLE = "keys_by_owner_and_account_and_service";

    @Test
    void upgradeIndexesExistingM0RowsAndPreservesTheirDataWhenReapplied() throws IOException {
        Session session = IntegrationTestConfiguration.CQL_SESSION;
        var keyspace = "api_keys_test_" + UUID.randomUUID().toString().replace("-", "");
        session.execute("CREATE KEYSPACE " + keyspace + " WITH replication = "
                + "{'class': 'SimpleStrategy', 'replication_factor': 1}");
        try {
            applyMigration(session, keyspace, "m0_init_tables.cql");
            applyMigration(session, keyspace, "04_add_nca_id_and_keys_by_account.up.sql");
            session.execute("INSERT INTO " + keyspace + ".keys (api_key_hash, nca_id, status, key_details)"
                    + " VALUES ('existing-hash', 'account-a', 'ACTIVE', 'existing-details')");
            session.execute("INSERT INTO " + keyspace + ".keys_by_owner_and_service"
                    + " (owner_type, owner_id, issuer_service_id, key_id, nca_id, key_status)"
                    + " VALUES ('USER', 'alice', 'service-a', 'key-a', 'account-a', 'ACTIVE')");
            insertManagementKeys(session, keyspace);

            applyMigration(session, keyspace, M1_MIGRATION);
            awaitIndexedQueries(() -> assertManagementQueries(session, keyspace));
            assertOwnerStatusesDiscoverable(session, keyspace);
            assertBulkOperationCanBeStored(session, keyspace);

            applyMigration(session, keyspace, M1_MIGRATION);
            assertManagementQueries(session, keyspace);
            assertThat(session.execute("SELECT nca_id, status, key_details FROM " + keyspace
                    + ".keys WHERE api_key_hash = 'existing-hash'").all())
                    .extracting(row -> row.getString("nca_id"), row -> row.getString("status"),
                            row -> row.getString("key_details"))
                    .containsExactly(tuple("account-a", "ACTIVE", "existing-details"));
            assertThat(session.execute("SELECT nca_id, key_status FROM " + keyspace
                    + ".keys_by_owner_and_service WHERE owner_type = 'USER' AND owner_id = 'alice'"
                    + " AND issuer_service_id = 'service-a' AND key_id = 'key-a'").all())
                    .extracting(row -> row.getString("nca_id"), row -> row.getString("key_status"))
                    .containsExactly(tuple("account-a", "ACTIVE"));
        } finally {
            session.execute("DROP KEYSPACE " + keyspace);
        }
    }

    @Test
    void deploymentBaselineSupportsM1BeforeLaterMigrationsRun() throws IOException {
        Session session = IntegrationTestConfiguration.CQL_SESSION;
        var keyspace = "api_keys_test_" + UUID.randomUUID().toString().replace("-", "");
        session.execute("CREATE KEYSPACE " + keyspace + " WITH replication = "
                + "{'class': 'SimpleStrategy', 'replication_factor': 1}");
        try {
            applyMigration(session, keyspace, "03_init_tables.up.sql");
            insertManagementKeys(session, keyspace);
            awaitIndexedQueries(() -> assertManagementQueries(session, keyspace));
            assertOwnerStatusesDiscoverable(session, keyspace);
            assertBulkOperationCanBeStored(session, keyspace);

            applyMigration(session, keyspace, "04_add_nca_id_and_keys_by_account.up.sql");
            applyMigration(session, keyspace, M1_MIGRATION);
            assertManagementQueries(session, keyspace);
        } finally {
            session.execute("DROP KEYSPACE " + keyspace);
        }
    }

    @Test
    void localSchemaSupportsManagementQueriesAndOwnerStatusesWithoutKeys() {
        Session session = IntegrationTestConfiguration.CQL_SESSION;
        insertManagementKeys(session, KEY_SPACE);
        awaitIndexedQueries(() -> assertManagementQueries(session, KEY_SPACE));
        session.execute("DELETE FROM " + KEY_SPACE + "." + MANAGEMENT_TABLE
                + " WHERE nca_id = 'account-a' AND owner_type = 'USER' AND owner_id = 'alice'"
                + " AND issuer_service_id = 'service-a' AND key_id = 'key-a'");
        session.execute("DELETE FROM " + KEY_SPACE + "." + MANAGEMENT_TABLE
                + " WHERE nca_id = 'account-b' AND owner_type = 'USER' AND owner_id = 'alice'"
                + " AND issuer_service_id = 'service-b' AND key_id = 'key-b'");
        assertOwnerStatusesDiscoverable(session, KEY_SPACE);
        assertBulkOperationCanBeStored(session, KEY_SPACE);
    }

    private static void insertManagementKeys(Session session, String keyspace) {
        var insert = "INSERT INTO " + keyspace + "." + MANAGEMENT_TABLE
                + " (nca_id, owner_type, owner_id, issuer_service_id, key_id, key_status, created_at)"
                + " VALUES (?, ?, ?, ?, ?, ?, toTimestamp(now()))";
        session.execute(insert, "account-a", "USER", "alice", "service-a", "key-a", "ACTIVE");
        session.execute(insert, "account-b", "USER", "alice", "service-b", "key-b", "SUSPENDED");
        session.execute(insert, "account-b", "USER", "bob", "service-b", "key-c", "ACTIVE");
    }

    private static void assertManagementQueries(Session session, String keyspace) {
        var select = "SELECT key_id FROM " + keyspace + "." + MANAGEMENT_TABLE + " WHERE ";
        var cases = Map.of(
                "nca_id = 'account-a'", Set.of("key-a"),
                "owner_id = 'alice'", Set.of("key-a", "key-b"),
                "owner_type = 'USER'", Set.of("key-a", "key-b", "key-c"),
                "issuer_service_id = 'service-b'", Set.of("key-b", "key-c"),
                "key_status = 'ACTIVE'", Set.of("key-a", "key-c"),
                "created_at <= toTimestamp(now())", Set.of("key-a", "key-b", "key-c"),
                "owner_id = 'alice' AND issuer_service_id = 'service-b' AND key_status = 'SUSPENDED'",
                Set.of("key-b"));
        cases.forEach((filter, expected) -> assertThat(session.execute(select + filter).all())
                .as("Management filter %s", filter)
                .extracting(row -> row.getString("key_id"))
                .containsExactlyInAnyOrderElementsOf(expected));
    }

    private static void assertOwnerStatusesDiscoverable(Session session, String keyspace) {
        var accounts = keyspace + ".owner_status_by_account";
        var services = keyspace + ".owner_status_by_account_and_service";
        var insertAccount = "INSERT INTO " + accounts
                + " (nca_id, owner_type, owner_id, owner_status) VALUES (?, 'USER', ?, ?)";
        session.execute(insertAccount, "account-a", "alice", "ACTIVE");
        session.execute(insertAccount, "account-b", "alice", "SUSPENDED");
        session.execute(insertAccount, "account-a", "bob", "SUSPENDED");

        var insertService = "INSERT INTO " + services
                + " (nca_id, owner_type, owner_id, issuer_service_id, owner_status)"
                + " VALUES (?, 'USER', ?, ?, ?)";
        session.execute(insertService, "account-a", "alice", "service-a", "ACTIVE");
        session.execute(insertService, "account-a", "alice", "service-b", "SUSPENDED");
        session.execute(insertService, "account-b", "alice", "service-a", "SUSPENDED");
        session.execute(insertService, "account-a", "bob", "service-a", "SUSPENDED");

        awaitIndexedQueries(() -> {
            assertThat(session.execute("SELECT nca_id, owner_status FROM " + accounts
                    + " WHERE owner_id = 'alice'").all())
                    .extracting(row -> row.getString("nca_id"), row -> row.getString("owner_status"))
                    .containsExactlyInAnyOrder(
                            tuple("account-a", "ACTIVE"), tuple("account-b", "SUSPENDED"));
            assertThat(session.execute("SELECT nca_id, issuer_service_id, owner_status FROM "
                    + services + " WHERE owner_id = 'alice'").all())
                    .extracting(row -> row.getString("nca_id"), row -> row.getString("issuer_service_id"),
                            row -> row.getString("owner_status"))
                    .containsExactlyInAnyOrder(
                            tuple("account-a", "service-a", "ACTIVE"),
                            tuple("account-a", "service-b", "SUSPENDED"),
                            tuple("account-b", "service-a", "SUSPENDED"));
        });
    }

    private static void assertBulkOperationCanBeStored(Session session, String keyspace) {
        var operationId = UUID.randomUUID();
        var table = keyspace + ".key_operations_by_id";
        session.execute("INSERT INTO " + table
                + " (operation_id, nca_ids, issuer_service_ids, user_ids, paging_state, operation_status)"
                + " VALUES (?, {'account-a'}, {'service-a', 'service-b'}, {'alice'}, 'cursor', 'RUNNING')",
                operationId);
        assertThat(session.execute("SELECT nca_ids, issuer_service_ids, user_ids, paging_state,"
                + " operation_status FROM " + table + " WHERE operation_id = ?", operationId).all())
                .extracting(row -> row.getSet("nca_ids", String.class),
                        row -> row.getSet("issuer_service_ids", String.class),
                        row -> row.getSet("user_ids", String.class),
                        row -> row.getString("paging_state"), row -> row.getString("operation_status"))
                .containsExactly(tuple(Set.of("account-a"), Set.of("service-a", "service-b"),
                        Set.of("alice"), "cursor", "RUNNING"));
    }

    private static void awaitIndexedQueries(Runnable assertions) {
        // Cassandra builds indexes on existing data asynchronously.
        await().atMost(Duration.ofSeconds(30))
                .ignoreException(InvalidQueryException.class)
                .untilAsserted(assertions::run);
    }

    private static void applyMigration(Session session, String keyspace, String filename)
            throws IOException {
        try (var resource = ApiKeysSchemaMigrationIntegrationTest.class
                .getResourceAsStream("/api_keys_api/" + filename)) {
            assertThat(resource).as("Schema resource %s", filename).isNotNull();
            var cql = new String(resource.readAllBytes(), StandardCharsets.UTF_8)
                    .replace("api_keys_api.", keyspace + ".");
            for (String statement : cql.replaceAll("(?m)--.*$", "").split(";")) {
                if (!statement.isBlank()) {
                    session.execute(statement);
                }
            }
        }
    }
}
