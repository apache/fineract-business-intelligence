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
Without `--verify-bi`, this is a REST-only replay; the journal explicitly records
`bi_checked=false`, even on completion. Output files must not already exist.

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
