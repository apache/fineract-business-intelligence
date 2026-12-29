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

# Source-to-report loan verification

Run from the BI repository root with the Python tools described in `docs/testing.md`.
This optional developer tool replays an interest-free loan history against a
**disposable local Fineract instance**. Every run creates new records and leaves
them for inspection. It never retries POST requests or changes the global business
date. The original proposal was discussed on dev@ as “End to end report verification
for Fineract BI”; this local implementation is an initial Gross Loan Portfolio slice.

## Quick start for maintainers

Start a disposable Fineract and BI stack using the repository quickstart.
Use a clean source or isolated test tenant. Register that source for Python
extraction and complete one successful pipeline run so the raw and dbt tables
exist. Pause scheduled refreshes for this test stack while running the fixture.

From the BI checkout, activate the Python environment used to run the extractor
and dbt. Load the Fineract and warehouse credentials privately. The
[checkpoint configuration](#postgresql-checkpoint-configuration) below lists
the read credentials. For the bundled refresh, also load the extractor's
configured source and writer settings and dbt's `PGHOST`, `PGPORT`,
`PGDATABASE`, `PGUSER` and `PGPASSWORD` for the same disposable warehouse.
Install dbt packages once with `dbt deps --project-dir dbt --profiles-dir dbt`.
If bootstrapping with host commands, use the same environment for the first
successful pipeline run:

```bash
python -m extractor.cli backfill --source-id "$BI_SOURCE_ID"
dbt build --project-dir dbt --profiles-dir dbt
```

The extractor normally requires a successful Close of Business (COB) run.
On a brand-new disposable tenant with no COB history, complete COB first or
set `COB_GATE_ENABLED=false` for the isolated replay. Retain the normal gate
for shared environments.

```bash
export BI_VERIFY_REFRESH_ARGV='["python","-m","loadtest.verification.refresh"]'
replay_args=(
  --base-url "$FINERACT_BASE_URL"
  --tenant "$FINERACT_TENANT"
  --source-id "$BI_SOURCE_ID"
  --office-id "$FINERACT_OFFICE_ID"
  --reconcile
)

python -m loadtest.verification.replay "${replay_args[@]}" --check-setup
python -m loadtest.verification.replay "${replay_args[@]}" --output reversal-evidence.jsonl
```

Set `FINERACT_BASE_URL` to the loopback API v1 endpoint, such as
`http://127.0.0.1:8443/fineract-provider/api/v1` for a local HTTP setup.
`BI_SOURCE_ID` must match the registered source. When the business-date API
is disabled, add `--business-date YYYY-MM-DD` with the server's current date
to both commands.

The setup check validates the fixture and reads the API business date, warehouse
tables, and report dataset. It checks that the configured report identity can
see the requested office and source. It creates no records, executes no refresh
and writes no journal. A successful check confirms read access. The replay
itself verifies loan creation, pipeline progress and reporting.

The bundled refresh backfills the selected source on disbursement, extracts
incrementally after later steps, and runs a full-project `dbt build` after each
successful extraction. The Python and dbt executables must be in the same
environment. If your stack runs the extractor and dbt in containers or uses a
different ingestion path, use an operator-provided refresh command instead.

## Run a history

Set `FINERACT_USERNAME` and `FINERACT_PASSWORD` privately in your environment.
The business-date API is checked; when disabled, supply the server’s actual date
with `--business-date`. URLs must be loopback addresses (port forwarding is fine).

```bash
python -m loadtest.verification.replay \
  --base-url "$FINERACT_BASE_URL" --tenant "$FINERACT_TENANT" \
  --source-id "$BI_SOURCE_ID" --office-id "$FINERACT_OFFICE_ID" \
  --verify-bi --output reversal-evidence.jsonl
```

The default fixture disburses 1,000, repays 200, and reverses that repayment,
expecting principal/GLP of 1,000 → 800 → 1,000. Use
`--fixture loadtest/verification/scenario-writeoff.json` for 1,000 → 800 → 0;
its own checks assert written-off status, principal written off and the unchanged
repayment reversal flag. Checks belong to each fixture, not to the runner.
A REST-only replay records `bi_checked=false` even on completion. Output files
must not already exist.

## Reconcile transaction history

Use `--reconcile` in place of `--verify-bi` with either bundled fixture. The
runner reads the loan's transaction history at each money checkpoint and
reconstructs outstanding principal from disbursements, principal repayments and
principal write-offs. Reversed entries contribute zero. The journal records
the breakdown and compares it with the Fineract API loan balance.

After the normal BI checks, the runner compares live transaction IDs, types,
amounts and reversal flags with the warehouse rows for that source, tenant and
loan. A discrepancy reports missing, extra, changed or duplicate IDs and stops
the replay. This catches stale transaction details even when the outstanding
balance agrees.

Use this prototype for the bundled interest-free fixtures. Other transaction
types and non-principal repayment or write-off amounts fail as incomplete.
The replay creates synthetic loans. A read-only check of existing loan books
and general ledger reconciliation would require separate support.

### Compare a historical regression

`scenario-fineract-3595.json` is an interest-free reproduction of the cumulative
multi-disbursement write-off bug. It approves USD 1,000, disburses USD 600,
repays USD 155 and expects a write-off of USD 445. Run it on disposable local
Fineract before and after applying the candidate fix. Use the same business
date and a clean source or separate test scope for each run. With the
`replay_args` above pointed at the baseline instance, run:

```bash
fixture=loadtest/verification/scenario-fineract-3595.json
python -m loadtest.verification.replay "${replay_args[@]}" --fixture "$fixture" --check-setup
python -m loadtest.verification.replay "${replay_args[@]}" --fixture "$fixture" --output before.jsonl
```

The baseline should exit nonzero at write-off. Check that `before.jsonl`
records `SOURCE_MISMATCH` at `source_history`, with API principal zero and
reconstructed principal −155. Keep the journal. Point the environment and
`replay_args` at the candidate instance, run the same setup check, and repeat
with `--output after.jsonl`. The candidate should verify all three
checkpoints and record a write-off of USD 445.

```bash
python -m loadtest.verification.compare before.jsonl after.jsonl
```

The comparison runs offline. It displays API principal, reconstructed principal,
write-off amounts and the first recorded failing layer. It exits successfully
only when the candidate journal completes with verified BI and reconciliation
checkpoints. The comparison checks the fixture ID, business date and overlapping
expected balances. Use the same fixture file for both executions.

## PostgreSQL checkpoint configuration

All connections are operator-supplied. No Docker executable, container name,
Superset metadata database or fixed port/network is required by the runner.
Install `extractor/requirements.txt` and `requirements-dev.txt` for pg8000 and
Jinja2. Configure these environment variables without committing credentials:

| Variable | Purpose |
| --- | --- |
| `WAREHOUSE_DB_HOST`, `WAREHOUSE_DB_PORT`, `WAREHOUSE_DB_NAME` | Warehouse endpoint |
| `WAREHOUSE_DB_USER`, `WAREHOUSE_DB_PASSWORD` | Read access to raw and snapshot tables |
| `WAREHOUSE_DB_SSL_MODE` | Explicit TLS mode, following `controlplane.db.PgConfig` |
| `BI_VERIFY_REPORT_USER`, `BI_VERIFY_REPORT_PASSWORD` | Separate dashboard reader credentials on the same warehouse |
| `BI_VERIFY_USERNAME` | Existing Superset user identity for the shipped dataset’s access rules |
| `BI_VERIFY_REFRESH_ARGV` | Optional JSON argv array for the operator’s ingestion/dbt refresh command |

Both database sessions are read-only. The adapter queries the raw loan, its daily
snapshot, and the actual `portfolio_health_secure_latest.sql` dataset using the
reader connection. Every query filters source, tenant, currency and fixture IDs;
the report additionally filters the freshly created product and date. Do not
reuse a shared product as a substitute for the fixture-created product.

Use a dedicated test tenant or fixture-scoped read-only compatibility views when
an existing local Fineract instance contains unrelated experimental records. Such
views must retain the compatibility schema’s auxiliary columns, including
`batch_job_execution.job_name` for the COB gate. Fixture isolation must not alter
source transaction types or disable failing dbt data tests. On a fresh warehouse,
build the full dbt project before relying on tests that reference multiple marts.

A refresh command receives the stage as its final argument and the checkpoint
event JSON on stdin. It must finish ingestion and dbt before exiting successfully.
It may run host processes, managed services or operator-selected containers; its
implementation is separate from this runner. A failed/partial repair must propagate
a nonzero exit code (including the behavior added in BI #193). Output is captured
and not copied into evidence. Without a refresh command, the operator must arrange
pipeline completion separately; stale or absent values do not pass verification.

For a different deployment adapter, replace `--verify-bi` with
`--checkpoint command.json`, a nonempty JSON argv array. This is trusted local
configuration, not downloaded fixture code. The protocol receives one event and
returns raw/snapshot/report principal, currency, snapshot date and exact scope
`{source_id, tenant_id, product_id}`; see `checkpoint.observe` for the contract.

## Results and boundaries

The journal distinguishes `SOURCE_MISMATCH`, `WAREHOUSE_MISMATCH`,
`REPORT_MISMATCH` and `INCOMPLETE`. `WAREHOUSE_LAG` is emitted only when an adapter
provides confirmed comparable numeric source/applied positions; the bundled
PostgreSQL adapter does not infer lag from a wrong amount or elapsed time.
Failures stop the history before the next mutation and have no final completion
record. Missing values, duplicate raw/snapshot rows, wrong dates and denied
report access cannot silently become a zero or a pass.

This checks principal and GLP after each step, not chart rendering, a complete
ledger audit, ingestion exactly-once guarantees, Kafka offsets, or a restart by
itself. The default report uses the dataset’s existing latest-source-date and
access semantics. The verifier does not broaden those permissions or modify
reporting SQL. Restart orchestration belongs to a refresh adapter; repeatability
and process failure behavior are tested without assuming a specific engine.

## Tests

```bash
pytest tests/unit/verification -q
pytest tests/integration/test_report_verification.py -q
```

The integration tests require an explicitly configured disposable PostgreSQL
database whose name begins `fbi_verify_`, using `BI_VERIFY_TEST_DB_HOST`,
`BI_VERIFY_TEST_DB_PORT`, `BI_VERIFY_TEST_DB_NAME`, `BI_VERIFY_TEST_DB_USER` and
`BI_VERIFY_TEST_DB_PASSWORD`. They create synthetic raw/snapshot/mart tables and
access-rule functions in that test database and include tenant/currency decoys.
They test the actual dataset SQL and database reads; they do not substitute for a
full live Fineract → extractor → dbt replay. No Docker availability probe is used.
