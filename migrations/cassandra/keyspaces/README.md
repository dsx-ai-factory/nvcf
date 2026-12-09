# Keyspace Migrations

## Overview

Each keyspace directory contains the Cassandra DDL migrations for a single keyspace.
Migrations are applied in filename order and follow the naming convention:

```text
NN_description.up.sql
```

Each `03_init_tables.up.sql` provides a baseline schema. Fresh installations apply
the baseline and all later migrations. Upgrades apply migrations newer than the
version recorded for the keyspace.

---

## Schema Sources

| Keyspace          | Local Schema                                                              | Pinned Version | Commit     |
|-------------------|---------------------------------------------------------------------------|----------------|------------|
| `api_keys_api`    | [api_keys_api/03_init_tables.up.sql](api_keys_api/03_init_tables.up.sql)       | `main`         | `01eae99b` |
| `ess_api`         | [ess_api/03_init_tables.up.sql](ess_api/03_init_tables.up.sql)                 | `v0.48.26`     | `200fd74d` |
| `event_ledger`    | [event_ledger/03_init_tables.up.sql](event_ledger/03_init_tables.up.sql)       | `0.10.0`       | `adc2ff44` |
| `nvcf_autoscaler` | [nvcf_autoscaler/03_init_tables.up.sql](nvcf_autoscaler/03_init_tables.up.sql) | `v1.15.0`      | `bff903c`  |
| `nvcf_api`        | [nvcf_api/03_init_tables.up.sql](nvcf_api/03_init_tables.up.sql)               | `v1.10.0`      | `fcaea0c1` |
| `nvct_api`        | [nvct_api/03_init_tables.up.sql](nvct_api/03_init_tables.up.sql)               | `v1.5.2`       | `a0247478` |
| `sis_api`         | [sis_api/03_init_tables.up.sql](sis_api/03_init_tables.up.sql)                 | `v1.531.2`     | `8a492a2e` |

> Note: The upstream source of truth for `sis_api` is under active clarification. The schema
> was sourced from `nvcf/nvcf-spot/spot@v1.517.0`. A competing source
> (`kaizen-data/helenus/schemas/gfn-core/spot`) was identified during analysis but
> has not been confirmed as authoritative. Review before the next schema update.

---

## Schema Files Per Keyspace

| File                      | Purpose                                                                                                                                                                                                            |
|---------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `01_init_keyspace.up.sql` | Creates the keyspace with `NetworkTopologyStrategy` replication. Uses `${REPLICA_COUNT}`, which the entrypoint substitutes before migration.                                                                    |
| `02_init_roles.up.sql`    | Creates the application role, grants privileges, and sets the service login password via `${SERVICE_ROLE_PASSWORD}`.                                                                                               |
| `03_init_tables.up.sql`   | Complete canonical schema with all UDTs, tables, and indexes at the pinned upstream version.                                                                                                                       |
| `04_*` and later          | Incremental deltas for rolling upgrades. These add tables/columns that are not in `03_init_tables.up.sql` at the version that was applied on existing clusters. `ess_api/04_*` is a data seed (deployment-specific values). The `sis_api` and `nvcf_api` deltas are DDL. |

---

## Conventions and Rules

### API Keys

The API Keys baseline includes the account-aware key table, management indexes,
and owner-status tables for fresh installations. Migration
[`04_add_nca_id_and_keys_by_account.up.sql`](api_keys_api/04_add_nca_id_and_keys_by_account.up.sql)
adds the same schema to existing clusters. Existing key rows stay in their
current tables.

### Upstream vs. Our Values

We are consumers/specializations of upstream services. When updating schemas from
upstream:

- DDL (table/type definitions): follow the upstream source of truth exactly.
- Data seeds and configuration values: use our values (service endpoints,
  client IDs, etc.), not the upstream's local dev defaults. The upstream's seed
  files (e.g. `ncp.cql` in ess-api-service) are for their own test environments
  and are not authoritative for our deployment.

### Updating a Schema

1. Identify the target upstream service version/tag.
2. Fetch the canonical schema file from the upstream repo at that tag via the
   repository API:

   ```bash
   curl --header "PRIVATE-TOKEN: $GITLAB_TOKEN" \
     "$SCHEMA_RAW_URL" \
     -o /tmp/upstream_schema.cql
   ```

3. Diff against the current `03_init_tables.up.sql` and subsequent migrations. Identify:
   - Net-new tables or columns
   - Dropped tables or columns
   - Any data/config values that must use our deployment's values
4. Add a numbered migration for changes that must reach existing deployments.
5. Update the Schema Sources table in this README if the baseline version or
   commit SHA changes.
