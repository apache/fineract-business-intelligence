<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Apache Fineract Business Intelligence — Architecture & System Design

This document describes the system topology, data flow, exact warehouse schema layers, data grain, security boundaries, and key design decisions. It does not contain installation or setup steps  see [README.md](../README.md) for those.



---

## 1. System Topology

Apache Fineract Business Intelligence is an **independent, downstream analytics system**. It connects to Fineract via a single read-only database connection. The BI stack joins the external `fineract_default` Docker network so the extractor container can reach the Fineract database container by name; no application-layer state or volumes are shared.

`bootstrap_source.sh` connects to the source container via `docker exec` and grants the `fineract_reader` role `SELECT` on both the `public` schema and the `bi_connector_source` compatibility schema.

```
Apache Fineract — PostgreSQL: fineract_default
┌───────────────────────────────┐   ┌─────────────────────────────┐
│ schema: public                │   │ schema: bi_connector_source │
│ (Fineract operational tables) │   │ (read-only views — added by │
│                               │   │  bootstrap_source.sh)       │
└───────────────────────────────┘   └─────────────────────────────┘

                     TCP — role: fineract_reader (SELECT only)
                                    │
                                    ▼

① STEP 1 — EXTRACT & LOAD — Extractor (Python)
┌────────────────────────────────────────────────────────────────┐
│ Container: fineract-bi-extractor (Python 3.11)                 │
│                                                                │
│ • Watermark-based polling, per-table cursor in meta.extract_watermarks │
│ • Incremental + backfill modes                                 │
│ • Replica lag check before each extraction run                 │
│                                                                │
│ ACTION: queries bi_connector_source views, loads raw rows      │
│ into the warehouse raw schema                                  │
└────────────────────────────────────────────────────────────────┘
                    │
     LOAD (INSERT / ON CONFLICT UPDATE)
                    │
                    ▼

② STEP 2 — TRANSFORM — dbt (ELT inside the Warehouse)
┌──────────────────────────────────────────────────────────┐
│ Container: fineract-bi-dbt (dbt-postgres <2.0)           │
│ (long-running, exec target)                              │
│                                                          │
│ raw ──▶ staging ──▶ intermediate ──▶ analytics           │
│ (land)  (cleaned,   (joins/pivots)   (dims/facts/marts)  │
│          type cast)                                      │
│                                                          │
│ ACTION: dbt builds and materializes models across schema │
│ layers inside the Analytics Warehouse                    │
└──────────────────────────────────────────────────────────┘
                    │
                    ▼

Analytics Warehouse (PostgreSQL 18)
Container: fineract-bi-warehouse · Port: 5434
┌────────┬──────────┬──────────────┬───────────┬───────────────────┐
│ raw    │ staging  │ intermediate │ analytics │ meta              │
├────────┼──────────┼──────────────┼───────────┼───────────────────┤
│ (land) │ (cleaned │ (joins /     │ (dims,    │ (watermarks,      │
│        │  views)  │  pivots)     │  facts,   │  pipeline_state,  │
│        │          │              │  marts)   │  user_office_map) │
└────────┴──────────┴──────────────┴───────────┴───────────────────┘
                    │
       TCP — role: analytics_reader (SELECT only)
                    │
                    ▼

③ STEP 3 — VISUALIZE — Apache Superset
┌─────────────────────────────────────────────────────────────┐
│ Container: fineract-bi-superset (Superset 4.x) · Port: 8088 │
│                                                             │
│ • Virtual datasets with Jinja2 RLS templates                │
│ • Reads office scope from meta.user_office_mapping          │
│                                                             │
│ ACTION: connects using analytics_reader, queries the        │
│ pre-aggregated analytics schema to render dashboards        │
└─────────────────────────────────────────────────────────────┘
                    │
                    ▼
                 USERS
   Per-office scoped access to dashboards and reports

Access control matrix
┌───────────────────────┬────────────────────┬─────────────┬────────────────────────────┐
│ Component             │ Role / Connection  │ Access Type │ Purpose                    │
├───────────────────────┼────────────────────┼─────────────┼────────────────────────────┤
│ fineract-bi-extractor │ fineract_reader    │ SELECT only │ Read views from Fineract   │
│ fineract-bi-dbt       │ local to warehouse │ DML / DDL   │ Transform inside warehouse │
│ fineract-bi-superset  │ analytics_reader   │ SELECT only │ Query analytics schema     │
└───────────────────────┴────────────────────┴─────────────┴────────────────────────────┘
```

---

## 2. Pipeline Execution Loop

The extractor container runs `scripts/run_pipeline.sh` in a loop. The shell script coordinates all three stages and enforces strict ordering. At the start of the dbt stage it runs `dbt deps`, so the declared packages are present even on a fresh checkout.

```
Container Start
All containers start: fineract-bi-extractor, fineract-bi-dbt,
fineract-bi-superset, fineract-bi-warehouse
       │
       ▼
sleep 30s — wait for Superset to finish initialising
       │
       ▼
run_pipeline.sh backfill — kick off initial backfill pipeline
       │
       ▼
══════════════════ INITIAL BACKFILL RUN (ONE-TIME) ═══════════════════

  1/3  Extractor (backfill)
       $ python -m extractor.cli backfill
       Upserts all rows from bi_connector_source into raw.*
       ✗ If this fails → ABORT (dbt and Superset are skipped)
         │
         ▼
  2/3  dbt deps, then dbt build --full-refresh
       Installs declared packages, then rebuilds all models
       ✗ If this fails → ABORT (Superset refresh is skipped)
         │
         ▼
  3/3  Superset refresh
       $ refresh_superset_assets.sh
       Updates dataset schemas and chart metadata
       ⚠ Non-fatal — failure is logged but pipeline continues

════════════════════════════════════════════════════════════════════
       │
       ▼
loop every PIPELINE_INTERVAL_SECONDS (default: 3600)
       │
       ▼
═════════════════ RECURRING PIPELINE (EVERY INTERVAL) ════════════════

  1/3  Extractor (incremental)
       $ python -m extractor.cli incremental
       Fetches only rows changed since the last watermark
         │
         ▼
  2/3  dbt deps, then dbt build (no --full-refresh)
       Installs declared packages, builds models incrementally
         │
         ▼
  3/3  Superset refresh
       Updates dataset schemas and chart metadata
       ⚠ Non-fatal — failure is logged but pipeline continues

════════════════════════════════════════════════════════════════════
       │
       ▼
Pipeline continues... next run after PIPELINE_INTERVAL_SECONDS  ──┐
       ▲                                                          │
       └──────────────────────── loop ───────────────────────────┘

Notes:
 • Backfill run happens once at startup after a 30s delay.
 • If Extractor fails → pipeline aborts (no dbt or Superset).
 • If dbt fails → pipeline aborts (no Superset refresh).
 • Superset refresh failures are logged but ignored.
 • Thereafter, the pipeline loops every PIPELINE_INTERVAL_SECONDS.

Components: Extractor (Python 3.11) · dbt (dbt-postgres <2.0) ·
Superset (Apache Superset 4.x) · Analytics Warehouse (PostgreSQL 18)

Warehouse schema flow: raw (landing) → staging (cleaned views) →
intermediate (joins/pivots) → analytics (dims/facts/marts) → meta (metadata)
```

The pipeline log prefix is `[pipeline]` with a UTC timestamp:

```
[pipeline] 2026-08-11T16:00:00Z === Starting pipeline run (mode=incremental) ===
[pipeline] 2026-08-11T16:00:00Z Step 1/3 — Extractor (incremental)
[pipeline] 2026-08-11T16:00:05Z Step 1/3 — Extractor OK
[pipeline] 2026-08-11T16:00:05Z Step 2/3 — dbt (dbt build)
[pipeline] 2026-08-11T16:00:30Z Step 2/3 — dbt OK
[pipeline] 2026-08-11T16:00:30Z Step 3/3 — Superset asset refresh
[pipeline] 2026-08-11T16:00:32Z Step 3/3 — Superset OK
[pipeline] 2026-08-11T16:00:32Z === Pipeline run complete in 32s ===
```

---

## 3. Watermark-Based Incremental Extraction

To avoid full-table scans on every pipeline run, the extractor uses a **watermark table** in the warehouse to track the most recent row seen for each source table.

> This section describes the **Python engine**. Log-based CDC (Debezium, Kafka and a Java sink) is available as a second engine and is described in [cdc-ingestion.md](cdc-ingestion.md) and section 8 below. The rest of this paragraph applies to the Python engine only: it is watermark-based polling, not log-based CDC. The extractor issues a `SELECT ... WHERE last_modified_on_utc > <watermark>` query against `bi_connector_source` on each run — it does not read the Postgres replication log. This is sufficient for Fineract's audit-column update pattern and needs no logical replication setup on the source, but it has one consequence worth knowing: **incremental mode doesn't see deletes on tables with a cursor column.** A row removed at the source has no `last_modified_on_utc` to poll for, so on those tables it lingers in the warehouse until it is caught another way — see "Delete Detection" below.

### Delete Detection

The extractor also supports a `reconcile` mode (`python -m extractor.cli reconcile`) that diffs primary keys between source and warehouse and soft-deletes rows no longer present at the source (it writes them through `meta.apply_staged_batch()` as deletes, so they are kept with `_is_deleted = true`). The incremental run only does this for tables without a usable cursor column (`python_cursor` is null in the contract, for example `m_office` and `m_currency`). With Airflow, the `fbi_python_delete_reconcile` DAG (`airflow/dags/fbi_ingestion.py`) runs `reconcile` daily. Without Airflow, `scripts/run_pipeline.sh`'s incremental loop does not run it, so for tables with a cursor, deleted source rows stay until a `backfill` run or a manual `reconcile` invocation.

```
Fineract source (bi_connector_source.m_loan)
┌────┬────────┬─────────────────────────┐
│ id │ amount │ last_modified_on_utc    │
├────┼────────┼─────────────────────────┤
│ 10 │  5 000 │ 2026-08-11 09:00:00 UTC │  ← already extracted
│ 11 │  7 500 │ 2026-08-11 10:15:00 UTC │  ← new
│ 12 │  3 000 │ 2026-08-11 10:45:00 UTC │  ← new
└────┴────────┴─────────────────────────┘

meta.extract_watermarks (in Analytics Warehouse)
┌──────────┬──────────────┬───────────────┬─────────────────────────┐
│ tenant_id│ table_name   │ cursor_column │ last_cursor_value       │
├──────────┼──────────────┼───────────────┼─────────────────────────┤
│ default  │ m_loan       │last_modified_ │ 2026-08-11 09:00:00 UTC │
│          │              │on_utc         │                         │
└──────────┴──────────────┴───────────────┴─────────────────────────┘

Query issued to source:
  WHERE last_modified_on_utc > '2026-08-11 08:50:00 UTC'
                            ↑
                  watermark − EXTRACT_LOOKBACK_SECONDS (600s)
                  Lookback compensates for clock skew and
                  in-flight transactions at the previous cut.

Extracted rows: ids 11, 12
  → raw.raw_m_loan via meta.apply_staged_batch(), keyed on (source_id, tenant_id, id)
```

### Extraction Properties

| Property | Value | Source |
|---|---|---|
| Cursor column | `last_modified_on_utc` (per-table, configured in extractor spec) | `extractor/extractor.py` |
| Lookback window | `EXTRACT_LOOKBACK_SECONDS` (default: 600 s) | `extractor/config.py` |
| Upsert conflict key | `(source_id, tenant_id, id)`, applied through `meta.apply_staged_batch()` | `warehouse/schema/platform.sql` |
| State table | `meta.extract_watermarks` (source_id, table_name, target → cursor value and last primary key) | `warehouse/schema/platform.sql` |
| Replica lag guard | Aborts if source replication lag > `REPLICA_LAG_THRESHOLD_SECONDS` (default: 300 s) | `extractor/replica_lag_check.py` |
| Delete detection | Not part of incremental mode for tables with a cursor; daily `reconcile` via the `fbi_python_delete_reconcile` DAG — see "Delete Detection" above | `extractor/cli.py` (`reconcile` mode) |

---

## 4. Analytics Warehouse Schema Layers

The warehouse (PostgreSQL 18) is a single database (`analytics`) partitioned into five schemas. Three are managed by dbt, one is the extractor landing zone, and one is the pipeline control plane.

```
PostgreSQL database: analytics
│
├── schema: raw          (managed by extractor)
│     raw.raw_m_loan
│     raw.raw_m_client
│     raw.raw_m_office
│     raw.raw_m_currency
│     raw.raw_m_product_loan
│     raw.raw_m_loan_transaction
│     raw.raw_m_loan_repayment_schedule
│     raw.raw_m_loan_delinquency_tag_history
│     raw.raw_m_delinquency_range
│     raw.raw_m_delinquency_bucket
│     raw.raw_m_delinquency_bucket_mappings
│     raw.raw_batch_job_execution
│     raw.raw_batch_job_instance
│     Columns added by the write path: source_id, tenant_id, _source_lsn, _source_ts,
     _ingested_at, _ingest_engine, _is_deleted
│
├── schema: raw_views    (managed by extractor — dbt source aliases)
│     Internal use only: lets dbt declare typed sources over raw tables.
│     Not accessible to analytics_reader.
│
├── schema: staging      (dbt — materialized as views)
│     staging.stg_m_loan
│     staging.stg_m_client     ← retains client_id, account_no, external_id
│                                 adds client_hash (HMAC-SHA256 pseudonym, see §5)
│                                 and age_band
│     staging.stg_m_office
│     staging.stg_m_product_loan
│     staging.stg_m_loan_transaction
│     staging.stg_m_loan_repayment_schedule
│     staging.stg_m_delinquency (tag_history, range, bucket of the loan's product)
│     Role: column normalisation, type casting. NOT a PII-free zone — see §5.
│
├── schema: intermediate  (dbt — ephemeral, no physical tables)
│     Used for complex joins and pivots between staging and mart models.
│     Consumed only within the dbt DAG — never queried directly.
│
├── schema: analytics    (dbt — materialized as tables or incremental)
│   │
│   ├── Dimensions (materialized: table, rebuilt on each run)
│   │     analytics.dim_office
│   │     analytics.dim_client
│   │     analytics.dim_product
│   │     analytics.dim_currency
│   │     analytics.dim_date
│   │     analytics.dim_delinquency_bucket
│   │
│   ├── Facts (materialized: incremental, grain = one row per entity per day)
│   │     analytics.fact_loan_snapshot      grain: (loan_id, snapshot_date)
│   │                                        retains client_id and client_hash
│   │     analytics.fact_delinquency_event  grain: delinquency lifecycle event
│   │
│   └── Presentations / Marts
│         analytics.mart_portfolio_health   mat: table
│                                            grain: office × product × currency × date
│         analytics.mart_delinquency_par    mat: table
│                                            grain: office × product × bucket × date
│         analytics.mart_repayment_behavior mat: incremental
│                                            unique_key: (tenant_id, reporting_date,
│                                              office_id, product_id, currency_code,
│                                              client_hash)
│
└── schema: meta         (managed by warehouse init scripts, see warehouse/schema/platform.sql)
      Extraction state:  meta.extract_watermarks, meta.pipeline_state, meta.ingestion_progress
      Sources and flag:  meta.source_registry, meta.ingestion_ownership, meta.ingestion_ownership_audit,
                         meta.cutover_approval, meta.reconciliation_run
      CDC bookkeeping:   meta.consumer_offsets, meta.connector_state, meta.replay_ledger, meta.ingestion_audit
      dbt change log:    meta.entity_change_log, meta.dbt_change_cursor, meta.dbt_mart_cursor, meta.dbt_mart_dirty
      Alerts:            meta.alert_state, meta.alert_outbox
      Access and PII:    meta.user_office_mapping (username → office_id + role_name for RLS), meta.pii_hash_key
      Settings:          meta.platform_settings, meta.table_contract
      See docs/cdc-ingestion.md for the CDC, feature-flag and alerting tables.
```

### Data Grain Reference

| Model | Grain | Materialization |
|---|---|---|
| `fact_loan_snapshot` | One row per `(loan_id, snapshot_date)` | Incremental |
| `fact_delinquency_event` | One row per delinquency tag lifecycle event | Incremental |
| `mart_portfolio_health` | One row per `(office_id, product_id, currency_code, snapshot_date)` | Table |
| `mart_delinquency_par` | One row per `(office_id, product_id, bucket, snapshot_date)` | Table |
| `mart_repayment_behavior` | One row per `(tenant_id, reporting_date, office_id, product_id, currency_code, client_hash)` — incremental, keyed by client hash not loan/installment | Incremental |

---

## 5. PII Handling & Data Anonymisation

PII reduction occurs at the **staging** layer only — staging is not fully PII-free. Several identifiers carry through into the analytics layer.

| Field | Transformation | Carried into analytics layer? |
|---|---|---|
| `date_of_birth` | Replaced with `age_band` in `stg_m_client`. With `FBI_EXCLUDE_PII=true` (the default), `age_band` is always `'Not collected'` and `date_of_birth` is not read. With `FBI_EXCLUDE_PII=false`, `age_band` is derived from `date_of_birth` (6 values: `Unknown`, `18-24`, `25-34`, `35-44`, `45-54`, `55+`) | No — original not exposed |
| `id` (client) | Added as `client_hash = meta.client_hash(source_id, tenant_id, id)` in `stg_m_client`: hex HMAC-SHA256 of `source_id \|\| '::' \|\| tenant_id \|\| '::' \|\| id`, keyed by `meta.pii_hash_key` | `client_hash` propagates; original `client_id` also propagates |
| `account_no`, `external_id` | Renamed in staging (`client_account_no`, `client_external_id`) but retained | Present in staging views |
| Loan fields | Not transformed — `client_id` is retained in `fact_loan_snapshot` | Yes — `client_id` present in fact table |
| Mart aggregations | `mart_portfolio_health` and `mart_delinquency_par` aggregate at office × product level — no individual rows | N/A |
| `mart_repayment_behavior` | Keyed at `(tenant_id, reporting_date, office_id, product_id, currency_code, client_hash)` — individual client represented via hash | `client_hash` present |

> **`client_hash` is pseudonymous, not anonymous.** It is an HMAC-SHA256 keyed by `meta.pii_hash_key`, a random 32-byte key generated inside each warehouse. Only the warehouse admin and the `fbi_control_plane` group can read the key; `analytics_reader` cannot. Anyone who can read the key can recompute the hash from a client ID and link hashes back to clients, so treat access to the key like access to `client_id`. `fact_loan_snapshot` also carries `client_id` next to `client_hash`, which links the two without the key. Hashes are stable only while the key is: `meta.rotate_pii_hash_key()` (admin only) replaces it and every client gets a new `client_hash`. Run `dbt build --full-refresh` after rotating, or rows that incremental models wrote earlier keep hashes made with the old key.

> **Superset datasets** (`superset/datasets/*.sql`) use `analytics_reader` which does not have access to `raw_views` or `staging` schemas. Superset queries only `analytics.*` models and `meta.*` tables.

---

## 6. Row-Level Security Model

Row-level security is implemented as **Jinja2-templated virtual datasets** in Superset. Each dataset SQL file uses `current_username()` and looks up the user's office scope in `meta.user_office_mapping`.

```
Superset authenticates user → current_username() = 'north_manager'
         │
         ▼
Dataset SQL (e.g. portfolio_health_secure_latest.sql):
─────────────────────────────────────────────────
{% set username = (current_username() or '') | replace("'", "''") %}
select *
from analytics.mart_portfolio_health
where snapshot_date = (select max(snapshot_date) from analytics.mart_portfolio_health)
and (
    '{{ username }}' != ''
    and (
        exists (
            select 1 from meta.user_office_mapping uom
            where uom.username = '{{ username }}' and uom.role_name = 'ADMIN'
        )
        or office_id in (
            select office_id from meta.user_office_mapping
            where username = '{{ username }}' and office_id is not null
        )
    )
)
─────────────────────────────────────────────────
         │
         ├─ ADMIN role (office_id IS NULL in mapping) → sees all offices
         └─ BRANCH_MANAGER role → sees only their office_id rows
```

### RLS Lookup Table (populated at warehouse init)

```
meta.user_office_mapping
┌────────────────┬───────────┬──────────────────┐
│ username       │ office_id │ role_name        │
├────────────────┼───────────┼──────────────────┤
│ admin          │ NULL      │ ADMIN            │
│ north_manager  │ 101       │ BRANCH_MANAGER   │
│ south_manager  │ 102       │ BRANCH_MANAGER   │
└────────────────┴───────────┴──────────────────┘
```

---

## 7. Container Specifications

| Container | Image | Role | Ports |
|---|---|---|---|
| `fineract-bi-warehouse` | `postgres:18.3` | Analytics PostgreSQL warehouse | host `5434` → container `5432` |
| `fineract-bi-extractor` | Custom (Python 3.11) | Watermark extraction controller + loop runner | internal only |
| `fineract-bi-dbt` | Custom (dbt-postgres <2.0) | SQL transformation model runner (exec target) | internal only |
| `fineract-bi-superset` | Custom (Apache Superset 4.x) | Dashboard UI + RLS enforcement | host `8088` → container `8088` |

The extractor container mounts `/var/run/docker.sock` to issue `docker compose exec` commands that trigger dbt builds and Superset refreshes as part of the pipeline loop.

---

## 8. Scalable Ingestion: Kafka CDC, Control Plane and Feature Flag

Sections 1 to 3 describe the Python extraction path. The platform has a second ingestion engine that reads each Fineract database's change log instead of polling it. Both engines write through the same warehouse function, so the `raw` rows are identical whichever engine produced them.

```
 Fineract PostgreSQL databases (DB 1 ... DB N)
        |                               |
        | scheduled polling             | change log (WAL)
        v                               v
 Python extractor                 Debezium (Kafka Connect, one connector per source)
        |                               |
        |                               v
        |                        Kafka: one topic per table  --> dead-letter topic
        |                               |
        |                               v
        |                        Java sink (batches, offsets saved with the data)
        v                               v
   meta.apply_staged_batch()   <- the single write path (fencing, ordering guard,
        |                         soft deletes, change log)
        v
   raw.*   (raw_shadow.* while an engine switch is being verified)
        |
        v
   dbt (only changed loans are recomputed) --> marts --> Superset (RLS by source + office)

 Control plane: Airflow + the controlplane package + meta.* tables
   (source registry, ownership / feature flag, connector reconciler, audit).
   It orchestrates; it never carries data.
```

| Concern | Where |
|---|---|
| Which engine owns each source and table (the feature flag) | `meta.ingestion_ownership`, `controlplane/ownership.py` |
| Single write path, fencing, ordering guard, soft deletes | `meta.apply_staged_batch()` in `warehouse/schema/platform.sql` |
| Debezium connectors from the registry | `controlplane/connectors.py`, `controlplane/reconciler.py` |
| Kafka to warehouse writer | `ingestion/ingestion-sink`, `ingestion/ingestion-core` |
| Orchestration | `airflow/dags/` |
| Row-level security for many banks | `meta.user_office_mapping`, `meta.v_user_access_scope`, `superset/datasets/` |

For commands, configuration, scaling dials and troubleshooting, see [cdc-ingestion.md](cdc-ingestion.md).
