ALTER TABLE api_keys_api.keys ADD IF NOT EXISTS nca_id TEXT;
ALTER TABLE api_keys_api.keys_by_owner_and_service ADD IF NOT EXISTS nca_id TEXT;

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
