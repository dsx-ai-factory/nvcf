-- Canonical schema for api_keys_api keyspace.

CREATE TABLE IF NOT EXISTS api_keys_api.keys
(
    api_key_hash TEXT,
    nca_id       TEXT,
    status       TEXT,
    expires_at   TIMESTAMP,
    deletes_at   TIMESTAMP,
    key_details  TEXT,
    PRIMARY KEY ((api_key_hash))
);

CREATE TABLE IF NOT EXISTS api_keys_api.keys_by_owner_and_service
(
    owner_type              TEXT,
    owner_id                TEXT,
    issuer_service_id       TEXT,
    key_id                  TEXT,
    nca_id                  TEXT,
    owner_status            TEXT STATIC,
    owner_status_updated_at TIMESTAMP STATIC,
    expires_at              TIMESTAMP,
    deletes_at              TIMESTAMP,
    key_status              TEXT,
    key_details             TEXT,
    PRIMARY KEY ((owner_type, owner_id), issuer_service_id, key_id)
);

CREATE TABLE IF NOT EXISTS api_keys_api.keys_by_owner_and_account_and_service
(
    nca_id            TEXT,
    owner_type        TEXT,
    owner_id          TEXT,
    issuer_service_id TEXT,
    key_id            TEXT,
    key_status        TEXT,
    created_at        TIMESTAMP,
    expires_at        TIMESTAMP,
    deletes_at        TIMESTAMP,
    key_details       TEXT,
    PRIMARY KEY ((nca_id, owner_type, owner_id), issuer_service_id, key_id)
);

CREATE TABLE IF NOT EXISTS api_keys_api.lock
(
    name      TEXT,
    lockuntil TIMESTAMP,
    lockedat  TIMESTAMP,
    lockedby  TEXT,
    PRIMARY KEY ((name))
);

--
-- This table helps enforce updates frequency in other tables. The primary key consist of the
-- table tobe updated and record key is combination of descriptive partition key name plus key
-- value. updated_at is when record was last written and TTL on the row signals when record can be
-- written again.
-- This check happens in this table to avoid LWTs in tables which engaged in critical flows.
-- For example, we don't want to lock KEYS table with LWT. When we get to millions of keys we can
-- distribute locking to more tables.
--
CREATE TABLE IF NOT EXISTS api_keys_api.row_update_lock
(
    table_name TEXT,
    record_key TEXT,
    updated_at TIMESTAMP,
    PRIMARY KEY ((table_name, record_key))
);

-- Add M1 indexes and tables after the M0 account-aware schema.

CREATE CUSTOM INDEX IF NOT EXISTS keys_by_scope_nca_idx
    ON api_keys_api.keys_by_owner_and_account_and_service (nca_id)
    USING 'StorageAttachedIndex';

CREATE CUSTOM INDEX IF NOT EXISTS keys_by_scope_owner_idx
    ON api_keys_api.keys_by_owner_and_account_and_service (owner_id)
    USING 'StorageAttachedIndex';

CREATE CUSTOM INDEX IF NOT EXISTS keys_by_scope_owner_type_idx
    ON api_keys_api.keys_by_owner_and_account_and_service (owner_type)
    USING 'StorageAttachedIndex';

CREATE CUSTOM INDEX IF NOT EXISTS keys_by_scope_service_idx
    ON api_keys_api.keys_by_owner_and_account_and_service (issuer_service_id)
    USING 'StorageAttachedIndex';

CREATE CUSTOM INDEX IF NOT EXISTS keys_by_scope_status_idx
    ON api_keys_api.keys_by_owner_and_account_and_service (key_status)
    USING 'StorageAttachedIndex';

CREATE CUSTOM INDEX IF NOT EXISTS keys_by_scope_created_at_idx
    ON api_keys_api.keys_by_owner_and_account_and_service (created_at)
    USING 'StorageAttachedIndex';

CREATE TABLE IF NOT EXISTS api_keys_api.owner_status_by_account
(
    nca_id       TEXT,
    owner_type   TEXT,
    owner_id     TEXT,
    owner_status TEXT,
    created_at   TIMESTAMP,
    updated_at   TIMESTAMP,
    PRIMARY KEY ((nca_id, owner_type, owner_id))
);

CREATE TABLE IF NOT EXISTS api_keys_api.owner_status_by_account_and_service
(
    nca_id            TEXT,
    owner_type        TEXT,
    owner_id          TEXT,
    issuer_service_id TEXT,
    owner_status      TEXT,
    created_at        TIMESTAMP,
    updated_at        TIMESTAMP,
    PRIMARY KEY ((nca_id, owner_type, owner_id, issuer_service_id))
);

-- Discover owner status across accounts independently of key records.
CREATE CUSTOM INDEX IF NOT EXISTS owner_status_by_account_owner_idx
    ON api_keys_api.owner_status_by_account (owner_id)
    USING 'StorageAttachedIndex';

CREATE CUSTOM INDEX IF NOT EXISTS owner_status_by_account_and_service_owner_idx
    ON api_keys_api.owner_status_by_account_and_service (owner_id)
    USING 'StorageAttachedIndex';

CREATE TABLE IF NOT EXISTS api_keys_api.key_operations_by_id
(
    operation_id       UUID,
    actor_type         TEXT,
    actor_id           TEXT,
    operation          TEXT,
    nca_ids            FROZEN<SET<TEXT>>,
    issuer_service_ids FROZEN<SET<TEXT>>,
    user_ids           FROZEN<SET<TEXT>>,
    operation_status   TEXT,
    matched_count      BIGINT,
    completed_count    BIGINT,
    failed_count       BIGINT,
    selection_state    TEXT,
    paging_state       TEXT,
    reason             TEXT,
    cutoff_at          TIMESTAMP,
    created_at         TIMESTAMP,
    updated_at         TIMESTAMP,
    PRIMARY KEY ((operation_id))
);
