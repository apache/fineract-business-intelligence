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

# Moving Apache Fineract from MariaDB or MySQL to PostgreSQL

[FSIP-9](https://cwiki.apache.org/confluence/spaces/FINERACT/pages/406622736/FSIP-9+Standardize+on+PostgreSQL)
makes PostgreSQL the only database Apache Fineract supports. This folder has scripts and a guide for moving an
existing Fineract database from MariaDB or MySQL to PostgreSQL with [Apache SeaTunnel](https://seatunnel.apache.org/),
and for proving the copy is complete with a reconciliation report a bank can keep for its auditors and supervisor.

This is best-effort volunteer work, not part of a Fineract release (FSIP-9 leaves migration tooling to the
community). It was discussed on dev@fineract.apache.org in "[Discuss] FSIP-9: Standardize on PostgreSQL (Next
steps) zero downtime migrations" and is tracked in
[#151](https://github.com/apache/fineract-business-intelligence/issues/151). Try it on a copy of your data
first, and please report what you find.

## Contents

- [Scope](#scope)
- [Licences](#licences)
- [What you need](#what-you-need)
- [Precautions](#precautions)
- [The steps](#the-steps)
- [Step 1: the source](#step-1-the-source)
- [Step 2: the target](#step-2-the-target)
- [Step 3a: offline copy](#step-3a-offline-copy)
- [Step 3b: copy with CDC while Fineract keeps running](#step-3b-copy-with-cdc-while-fineract-keeps-running)
- [Step 4: reconcile](#step-4-reconcile)
- [Step 5: check Fineract on the copy](#step-5-check-fineract-on-the-copy)
- [Go-live](#go-live)
- [Rollback](#rollback)
- [What the scripts handle](#what-the-scripts-handle)
- [Differences users will notice](#differences-users-will-notice)
- [MySQL as the source](#mysql-as-the-source)
- [Trying it with Docker Compose](#trying-it-with-docker-compose)
- [What has been tested](#what-has-been-tested)
- [Scripts](#scripts)

## Scope

- **In scope**: a planned move from MariaDB or MySQL to PostgreSQL on the **same Fineract release**, in a
  maintenance window. Two ways:
  - an **offline copy**: Fineract is stopped for the whole copy;
  - a **CDC sync**: SeaTunnel copies everything while Fineract keeps running, then follows the binary log, so the
    window only has to cover the last changes. Meant for large databases.
- **Every tenant**: each tenant database and the tenant store.
- **A reconciliation report** for each database, written before go-live.
- **Rollback**, before go-live (point Fineract back at the untouched source) and after go-live (copy PostgreSQL
  back into a new MariaDB database).
- **Not supported**: zero-downtime migration (writing to both databases, or a parallel run with a switch-over, as a
  bank open 24x365 would need); upgrading Fineract in the same window; rewriting report SQL that users wrote
  for MySQL.

Each step is a script that exits 0 on success and 1 on failure, so a scheduler (cron, Airflow) can run and track
the steps. No scheduler is provided yet.

## Licences

Everything here, and everything it tells you to download, is Category A (Apache-compatible): Apache SeaTunnel and
Apache Fineract (Apache 2.0), the PostgreSQL JDBC driver (BSD) and these scripts. No JDBC driver for MariaDB or MySQL
is Category A, so, as for running Fineract itself on MariaDB or MySQL, you download one yourself: SeaTunnel's MySQL
connectors need MySQL Connector/J (GPL with the FOSS exception), also for MariaDB. Neither is in this repository.

## What you need

- **Apache SeaTunnel 3.1.0** with its `connector-jdbc` and `connector-cdc-mysql` connectors, MySQL Connector/J and
  the PostgreSQL JDBC driver in its `lib/` folder (commands below). It runs on **Java 17 or 21**; on Java 23 and
  later its engine fails with `getSubject is not supported`.
- **Python 3.11 or later** (standard library only), **bash** and **curl**.
- The **command-line clients**: `mariadb` or `mysql`, and `psql`. Or run them from container images: each client
  setting is a command (see `.env.example`).
- **The same Fineract release** as the source, to create the PostgreSQL schema with Fineract's own Liquibase
  (the `liquibase-only` Spring profile). For a build of Fineract's develop branch, that means the same build:
  develop's schema changes from one build to the next. The scripts stop if the two sides differ
  (`scripts/same_release.py`, which compares the latest changelog in each folder, excluding the PostgreSQL-only 0301 trigram indexes), and the
  reconciliation report records it.
- **Accounts**:
  - on the source, an account that can read every Fineract database (`SELECT`); for CDC it also creates a
    replication account (`CREATE USER`, `GRANT`), and for the rollback a database;
  - on PostgreSQL, a superuser (`rds_superuser` on Amazon RDS): the copy loads with
    `session_replication_role=replica`, so foreign keys don't block tables loaded in parallel (they are checked
    once the copy is done);
  - the account Fineract uses on PostgreSQL. It owns the tables the scripts create for user datatables.

Download SeaTunnel and the drivers (check the signatures as with any Apache release):

```sh
mkdir -p downloads tools && cd downloads
B=https://downloads.apache.org/seatunnel/3.1.0
curl -O $B/apache-seatunnel-3.1.0-bin.tar.gz -O $B/apache-seatunnel-3.1.0-bin.tar.gz.asc \
     -O $B/apache-seatunnel-3.1.0-bin.tar.gz.sha512 -o SEATUNNEL-KEYS https://downloads.apache.org/seatunnel/KEYS
gpg --import SEATUNNEL-KEYS && gpg --verify apache-seatunnel-3.1.0-bin.tar.gz.asc apache-seatunnel-3.1.0-bin.tar.gz
tar xzf apache-seatunnel-3.1.0-bin.tar.gz -C ../tools && S=../tools/apache-seatunnel-3.1.0 M=https://repo1.maven.org/maven2
for c in connector-jdbc connector-cdc-mysql; do
  curl -o $S/connectors/$c-3.1.0.jar $M/org/apache/seatunnel/$c/3.1.0/$c-3.1.0.jar
done
curl -o $S/lib/mysql-connector-j-9.7.0.jar $M/com/mysql/mysql-connector-j/9.7.0/mysql-connector-j-9.7.0.jar
curl -o $S/lib/postgresql-42.7.13.jar $M/org/postgresql/postgresql/42.7.13/postgresql-42.7.13.jar
cd ..
```

Then `cp .env.example .env` and fill it in: the source and target servers and accounts, the client commands, the
commands that run Fineract's Liquibase, and `SEATUNNEL_JAVA_HOME`. The scripts run from this folder, keep their
files in `out/` (`out/<database>/` for tenants other than `fineract_default`) and SeaTunnel's checkpoints in
`data/`. Both hold data and are written readable by your account only. The generated SeaTunnel jobs hold both
servers' passwords: a batch job is deleted as soon as it has run, and the CDC job (needed to resume the sync) at the
end of the cutover. A password may hold any character except a `${name}` placeholder such as `${table_name}`,
which SeaTunnel replaces in every job setting: the scripts stop if one does.

## Precautions

Agreed on the dev@ thread. The scripts enforce what they can; the rest is the bank's own process.

- **Rehearse first**: run the whole move on a recent copy of production (the dry run), timed, and keep its
  reconciliation report. It tells you how long the window must be and what needs fixing by hand.
- **Back up** the source just before the window and check that the backup restores.
- **Stop every Fineract instance and batch worker** that uses the source before the copy. The copy scripts stop if
  any other session is still connected to the Fineract databases. Then record the source numbers (the "before"
  snapshot), then copy.
- **Keep scheduled jobs, webhooks and external events off** on the copy while it is checked
  ([step 5](#step-5-check-fineract-on-the-copy)).
- **Check that every Fineract that wrote to the source ran in UTC** (Fineract's Docker image sets
  `-Duser.timezone=UTC`). The source's `DATETIME` columns have no time zone; PostgreSQL's `timestamp with time zone`
  columns do, and the copy reads the source in UTC. If some Fineract ran in another zone, the copy shifts those
  values in a way the reconciliation can't see.
- **Keep the clocks** of the Fineract hosts and the source database in sync (NTP): the CDC cutover finds rows
  changed during the sync by their timestamps, with a 5-minute margin.
- **Make the go/no-go decision before users work on PostgreSQL** (see [Rollback](#rollback)).

## The steps

| Step | Offline copy | With CDC |
|---|---|---|
| 1. The source | check the settings | also turn on the binary log (needs a restart) |
| 2. The target | an empty PostgreSQL schema of the same release, by Fineract's Liquibase | same |
| 3. The copy | `copy_all_tenants.sh`, Fineract stopped the whole time | `cdc_start.sh` while Fineract runs; in the window, `cdc_cutover.sh` |
| 4. Reconcile | `snapshot.py` on both sides, `compare.py --report` (done by `copy_all_tenants.sh`) | same |
| 5. Check Fineract on the copy | API comparison; write and job tests on a clone | same |
| Go-live | point Fineract at PostgreSQL, turn webhooks and jobs back on | same |

## Step 1: the source

- **Fineract stopped** for the copy (the whole copy offline, the cutover with CDC). The scripts stop if any
  session other than their own is connected to the tenant store or to any tenant's database.
- **For CDC only**, the binary log must be on, row-based, with full row images, and kept longer than the longest
  pause of the sync. `log_bin` needs a restart. For example (`config/mariadb/conf.d/binlog.cnf`):

  ```ini
  [mariadb]
  server_id = 1
  log_bin = mariadb-bin
  binlog_format = ROW
  binlog_row_image = FULL
  binlog_expire_logs_seconds = 604800
  ```

  It grows fast: 138 MB in 30 minutes of test traffic here. On a managed database these are parameters of the
  provider (on Amazon RDS, `mysql.rds_set_configuration('binlog retention hours', …)`).
- **Values that only match when case is ignored.** MariaDB and MySQL compare text without case by default,
  PostgreSQL exactly. A datatable dropdown column pointing at code `TST_TST_TST` when the code is stored as
  `tst_tst_tst` works on MariaDB and offers no choices on PostgreSQL. Look for such links before the move.
- **Rows that miss their parent on the source.** A row can point at a parent row that no longer exists, for
  example when it was loaded or deleted with `FOREIGN_KEY_CHECKS=0`. The copy loads without foreign-key checks
  and checks PostgreSQL's keys afterwards, so such a row would stop it only after it ran. The copy and the CDC
  sync therefore check the source's rows against PostgreSQL's keys first (the target schema exists by then, and
  it may have a key the source doesn't), and stop with the list (`out/source-foreign-keys.txt`).
  `copy_all_tenants.sh` reads this from the "before" snapshot it has just taken, so each tenant is scanned once.
  Check it yourself early, during the dry run, once the target schema exists:

  ```sh
  python3 scripts/check_foreign_keys.py --server source --database fineract_default --keys-from target
  ```

  Each line names the table, the column and the missing parent. If the parent table itself is only on
  PostgreSQL, every row with a value in that column is listed: the copy empties that table, so none of them would
  find a parent. Decide with the people who know the data whether
  to delete those rows or put back their parent rows; the scripts don't change the source. Then run the check
  again.

## Step 2: the target

1. Create the PostgreSQL databases (the tenant store and each tenant database) and Fineract's account, as for a
   new Fineract install on PostgreSQL. `config/postgresql/initdb/01-init.sh` does this for the test setup.
2. Create the schema with **the same Fineract release** as the source, with the `liquibase-only` Spring profile:
   it runs every Liquibase changeset for the tenant store and each tenant database, then exits without starting
   the application or any job (about 30 seconds). Set the same command in `TARGET_SCHEMA_CMD`: the scripts run it
   again when they add tenants.
3. Save the PostgreSQL SQL of the seeded reports from the fresh target, before anything is copied into it. The
   copied rows carry MySQL SQL, so the copy puts these back afterwards:

   ```sh
   ./scripts/save_report_sql.sh        # writes out/pg-report-sql-fixups.sql
   ```

4. Find seeded reports the bank has edited on the source: the copy replaces their SQL with the release's
   PostgreSQL SQL, so those edits must be redone. It compares with a stock install of the same release, built once
   with `SOURCE_SCHEMA_CMD` (MariaDB only):

   ```sh
   DB=<database> ./scripts/find_edited_reports.sh      # lists them in out/reports-edited.txt
   ```

Keep a dump of the fresh target if you want a third Fineract on it later, to tell copy problems from PostgreSQL
problems ([step 5](#step-5-check-fineract-on-the-copy)).

## Step 3a: offline copy

With every Fineract instance stopped:

```sh
./scripts/copy_all_tenants.sh
```

For each tenant in the source's tenant store, it takes the "before" snapshot of the source, copies, takes the
"after" snapshot of PostgreSQL and compares them; then the same for the tenant store. It exits 1 if any tenant
fails or doesn't reconcile. One tenant at a time: `DB=<database> ./scripts/copy_with_seatunnel.sh` (then step 4).

What a copy does (it first stops if rows on the source already miss their parent row, see
[Step 1](#step-1-the-source)):

1. Empties the Liquibase-created target, keeping Liquibase's own history (it belongs to PostgreSQL's dialect), and
   creates the user datatables the way Fineract does on PostgreSQL (`scripts/gen_datatables_ddl.py`).
2. Stops if a source table has no table on PostgreSQL (a custom or backup table): SeaTunnel would create it with
   its own types. Lists views, routines, triggers and events, which are not copied (`out/source-objects.txt`).
3. Copies every non-empty table with SeaTunnel (`scripts/gen_seatunnel_job.py` writes the job).
4. Moves every sequence past the copied ids, and Spring Batch's sequences to the values of the source's
   `BATCH_*_SEQ` tables. Then checks every foreign key: the copy loaded without them, so a row whose parent row is
   missing would otherwise go unnoticed (`scripts/check_foreign_keys.py`).
5. Puts back the PostgreSQL SQL of the seeded reports, with checks (see [What the scripts handle](#what-the-scripts-handle)).
6. Copies the tenant store's settings (`scripts/copy_tenant_store.py`): each tenant's name, time zone, country and
   dates, the connection pool settings and the OIDC settings. It keeps PostgreSQL's host, user and password, and
   prints what must be set by hand (for example MySQL-only JDBC parameters). A tenant PostgreSQL doesn't have yet
   stops it, unless `--create-missing`: then it creates the tenant's database and rows with the server and account of
   an existing connection, and `copy_all_tenants.sh` runs `TARGET_SCHEMA_CMD` so Liquibase creates its schema.
   OIDC client secrets stay encrypted, so the master password must be the same on both sides.

## Step 3b: copy with CDC while Fineract keeps running

For large databases, where the offline copy would make the window too long. SeaTunnel copies every table once
while Fineract keeps running on the source, then follows the binary log and applies every insert, update and
delete to PostgreSQL. A sync that stops (on purpose or by a crash) resumes from where it was, without copying
everything again.

```sh
DB=<database> ./scripts/cdc_start.sh     # CDC account, empty target, job, engine; first copy, then the binlog
DB=<database> ./scripts/cdc_pause.sh     # optional: stop with a savepoint
DB=<database> ./scripts/cdc_resume.sh    # after a pause or a crash
# maintenance window: stop every Fineract instance and batch worker, then
DB=<database> ./scripts/cdc_cutover.sh   # catch up, stop the sync, the rest; then step 4
```

One sync per tenant database, side by side, each with its own job name and replica ids. In the window, the
cutovers run one after the other. The SeaTunnel engine runs as a server (its REST API on port 8080) and keeps its
checkpoints in `data/seatunnel/checkpoints` (`seatunnel/engine.yaml.template`), not in `/tmp`, so a reboot doesn't
lose them.

The cutover:

1. Stops if a datatable or any column was added or changed since the start: the sync only follows the tables and
   columns it started with. Don't upgrade Fineract during the sync.
2. Writes a value into a heartbeat table on the source (its own database, `cdc_heartbeat`) and waits until it
   arrives on PostgreSQL: then everything written before it has arrived too.
3. Stops the sync with a savepoint, and only goes on if the savepoint completed (`SAVEPOINT_DONE`). Before this
   point nothing is changed on PostgreSQL, so you can still go back to the source.
4. Catches up the tables the sync can't follow (below), copying only what changed since the start: one job
   upserts by key, another appends to the tables whose changed rows it deleted first.
5. Checks that the large-object tables are still empty, then resets sequences, checks the foreign keys, puts back
   the report SQL and copies the tenant store settings, as the offline copy does.

If a step after the savepoint fails, fix the cause and run `./scripts/cdc_cutover.sh --after-stop`, which runs those
steps again. Don't resume the sync then.

The sync can't follow every table. They are copied at the start, and at cutover only their changes:

| Table | Why | At cutover |
|---|---|---|
| `m_command` (MariaDB) | its MariaDB `UUID` column is unknown to SeaTunnel's CDC source | rows with a new id, or a timestamp after the start (less 5 minutes), are upserted |
| `m_trial_balance` | no key | rows from the last `created_date` at the start |
| `BATCH_JOB_EXECUTION_PARAMS` | no key | rows from the last `JOB_EXECUTION_ID` at the start |
| `c_external_service_properties`, `m_deposit_product_interest_rate_chart`, `m_template_m_templatemappers` | no primary key | copied again in full (a few settings rows) |

If one of them then has a different row count on the two sides (a row deleted on the source during the sync),
it is copied again in full. Tables with only a unique key are not synced by that key: SeaTunnel then needs
`exactly_once = true`, and with it a test sync here lost rows written during the sync.

The CDC account (`CDC_USER`, created by `cdc_start.sh`) gets `RELOAD, SHOW DATABASES, REPLICATION SLAVE,
REPLICATION CLIENT` and `SELECT` on the Fineract and heartbeat databases only.

## Step 4: reconcile

```sh
python3 -I scripts/snapshot.py --server source --database <database> --out out/before
python3 -I scripts/snapshot.py --server target --database <database> --out out/after
python3 -I scripts/compare.py out/before out/after --report out/reconciliation.md
# the tenant store: the same with --database fineract_tenants --tenant-tables
```

`copy_all_tenants.sh` does this for every tenant; after a CDC cutover, run it yourself. Take the "before"
snapshot with Fineract stopped. The snapshot compares:

- the row count of every table;
- the sum of every decimal column;
- the count and sum, in UTC to the microsecond, of every date and timestamp column, and of every `TIME` column;
- for those three, in tables with an integer `id`, also the sum weighted by the id (`SUM(id * value)`): a plain
  sum doesn't change when two rows swap their values;
- every other column (integers, booleans, text, UUID, JSON, binary): a checksum of MD5(id | value) over the rows,
  so a changed value, or a value moved to another row (a swapped foreign key), shows up;
- in tables without an integer `id` (link tables such as `m_appuser_role` and `m_role_permission`, Spring Batch's
  tables, `m_trial_balance`): also a checksum of every whole row, all its values taken together (the
  `(whole row)` line of `content_sums.tsv`). Plain sums there don't change when two rows swap a value, for example
  a role given to the wrong user;
- on the target, every foreign key: rows whose parent row is missing;
- the Fineract release on both sides (the latest Liquibase changelog in each folder);
- the trial balance per GL account and side, and every loan and savings account balance;
- in the tenant store: each tenant's name, time zone, country and joined date, the pool settings and the OIDC
  settings.

It doesn't compare, on purpose: Liquibase's history and Spring Batch's sequence tables (not copied), the report
SQL (replaced), and where each tenant database is and how to log in to it (set for PostgreSQL). `--report` writes
the result, with a SHA-256 of every snapshot file, to a Markdown file to keep with the migration records.

## Step 5: check Fineract on the copy

Before Fineract starts on the copy, turn its webhooks off, so the checks don't call the bank's partners, and keep
scheduled jobs and external events off (`FINERACT_MODE_BATCH_MANAGER_ENABLED`, `FINERACT_MODE_BATCH_WORKER_ENABLED`,
`FINERACT_EXTERNAL_EVENTS_ENABLED`):

```sh
psql ... -d <database> -f sql/quiet_target.sql     # sql/unquiet_target.sql turns the same ones back on at go-live
```

Then compare the API of both sides, with scheduled jobs off on both, so neither side changes:

```sh
python3 -I scripts/compare_api.py --source https://<fineract on the source> --target https://<fineract on the copy>
```

It makes the same read-only calls on both sides, with every id taken from the source: reference data, every
client, group and center, every loan with its schedule and transactions, every savings, deposit and share account,
the datatable rows and every report. `--fresh` adds a third Fineract on a fresh PostgreSQL install of the same
release: a call that fails on the copy is tried there too, to tell copy problems from PostgreSQL ones.

Tests that write must never run on the database that goes live. Run them on a throw-away clone of the copy
(`CREATE DATABASE <clone> TEMPLATE <database>`, with its own tenant store pointing at it), with Fineract on the clone:

```sh
python3 -I scripts/write_test.py --target https://<fineract on the clone> --database <clone>
python3 -I scripts/jobs_test.py --target https://<fineract on the clone, jobs on> --database <clone>
```

`write_test.py` creates a client, takes a loan through apply, approve, disburse and repayment, deposits into a
savings account, and adds rows to a copied datatable and to a new one; new ids must follow the copied ones.
`jobs_test.py` runs three jobs (including Loan COB) and checks Spring Batch's ids continue after the copied ones.
Their defaults (`--product`, `--savings`, `--datatable`) are ids of the test data: pass your own.

## Go-live

The copy is the same everywhere; what changes is the switch-over:

- **systemd or bare metal**: stop every Fineract service and batch worker on every host, change the datasource
  settings (`FINERACT_HIKARI_*`, the tenant store connection) and start them again.
- **Docker Compose**: the same, with environment variables.
- **Kubernetes**: scale the Fineract and batch worker deployments to 0, change the ConfigMap or Secret, roll out.
- **Managed databases**: the copy's superuser needs `session_replication_role` (`rds_superuser` on Amazon RDS;
  other providers not checked); TLS settings go in `SOURCE_JDBC_PARAMS`, `TARGET_JDBC_PARAMS` and the client
  commands.

Then run `sql/unquiet_target.sql` and turn scheduled jobs and external events back on. In production Fineract
should use its own account on the source, not `root`: then `SET GLOBAL read_only = ON` can block writes on the
source during the window (accounts with `SUPER` or `READ_ONLY ADMIN` bypass it). Check the release notes of the
release being moved for changed defaults.

## Rollback

**Before go-live**, the source is untouched after the copy (its snapshot still matches the one taken before):
rolling back is starting Fineract on the source again. Anything done on PostgreSQL after the switch is not in the
source, so make the go/no-go decision before users work on PostgreSQL.

**After go-live**, going back means copying PostgreSQL back, with the business's agreement and in a window of its
own (Fineract stopped). `scripts/rollback_to_mariadb.sh` does it per tenant database, into a new MariaDB database
(default `<database>_rollback`), and leaves the old one as it was. MariaDB only.

```sh
DB=<database> ./scripts/rollback_to_mariadb.sh
python3 -I scripts/snapshot.py --server target --database <database> --out out/rollback/source
python3 -I scripts/snapshot.py --server source --database <database>_rollback --out out/rollback/target
python3 -I scripts/compare.py out/rollback/source out/rollback/target --report out/rollback/reconciliation.md
# then point the tenant store at the new database (the script prints the SQL) and start Fineract on MariaDB
```

1. An empty schema of the same release, by Fineract's own Liquibase (`SOURCE_SCHEMA_CMD`).
2. Checks before anything is copied: values that differ only by case under a unique key of MariaDB (usernames,
   codes or external ids created on PostgreSQL would clash), and datatables created or changed on PostgreSQL after
   go-live (create them on MariaDB by hand first). If a check fails, the new database is dropped again.
3. The user datatables, with the DDL of the old MariaDB database.
4. SeaTunnel copies every table back. `m_command`, whose `UUID` column SeaTunnel doesn't know, goes through
   PostgreSQL's `COPY` and MariaDB's `LOAD DATA LOCAL` (`local_infile` must be on for the server and the client).
5. Spring Batch's sequence tables are set from PostgreSQL's sequences.
6. Every report gets back the MySQL SQL it had in the old MariaDB database; reports created on PostgreSQL are
   listed, as their SQL needs rewriting for MySQL.

## What the scripts handle

1. **SeaTunnel needs MySQL Connector/J for MariaDB too.** Its JDBC connector has no MariaDB dialect. It logs
   `Unsupported MySQL version: 12.2.2-MariaDB` and works.
2. **MariaDB's `UUID` type** (`m_command.command_id`) is unknown to SeaTunnel: the copy reads it as text and
   PostgreSQL casts it back.
3. **Large-object columns**: Fineract's PostgreSQL schema stores OAuth tokens and credit reports as `oid`, which
   SeaTunnel can't write. They must be empty (tokens only mean users log in again); the scripts stop if they aren't.
4. **Case of names**: Spring Batch's tables and columns are upper case on MariaDB and lower case on PostgreSQL;
   user datatables keep their exact names (Fineract quotes them on PostgreSQL).
5. **User datatables** are created the way Fineract creates them on PostgreSQL, owned by Fineract's account.
   SeaTunnel's own table creation gets them wrong (owner, identity, foreign keys, column types).
6. **Seeded reference data has different ids per database**: for example 91 `m_permission` ids mean different
   permissions on MariaDB and PostgreSQL. So all reference data comes from the source.
7. **Report SQL**: the seeded reports carry MySQL SQL on the source. Their PostgreSQL SQL is put back from a fresh
   install of the same release. What it replaces is saved first (`out/report-sql-before-fixup.tsv`), each update stops
   the script if its report isn't on the copy with the same id and name, and reports users wrote themselves are listed
   in `out/reports-to-rewrite.txt`: they need rewriting for PostgreSQL by hand.
8. **Time zones**: SeaTunnel runs in UTC and reads the source in UTC (see the precaution above).
9. **Tables the target doesn't have** stop the copy instead of being created with SeaTunnel's own types.

## Differences users will notice

The same on any PostgreSQL install, because PostgreSQL compares text exactly:

| | MariaDB | PostgreSQL |
|---|---|---|
| Log in as `MIFOS` (user is `mifos`) | works | 401 |
| Tenant header `DEFAULT` (tenant is `default`) | works | 400 |
| Client search `aziel` (client is `Aziel`) | found | not found |
| Create `Bob` when `bob` exists (a unique code, username or external id) | rejected as a duplicate | accepted |

Two more seen in the tests:

- A datatable dropdown column whose code only matches when case is ignored (see [step 1](#step-1-the-source))
  offers no choices on PostgreSQL. Writing a value still works.
- `/loans` reports `totalFilteredRecords` 0 on MariaDB and the real number on PostgreSQL: Fineract counts rows with
  `SQL_CALC_FOUND_ROWS` on MySQL and MariaDB only.

Some seeded reports give different results on PostgreSQL, or fail there, in some releases. They are Fineract
issues, not copy problems: they fail the same way on a fresh PostgreSQL install. See FINERACT-2976 (fixed for the
next release), [FINERACT-3377](https://issues.apache.org/jira/browse/FINERACT-3377) and
[FINERACT-3378](https://issues.apache.org/jira/browse/FINERACT-3378). Run `compare_api.py` to see them for your
release. Lists without an `ORDER BY` may come back in another order.

## MySQL as the source

Set `SOURCE_ENGINE=mysql`. What differs from MariaDB:

1. **Booleans**: MySQL 8 declares Fineract's boolean columns as plain `TINYINT`, so SeaTunnel sends numbers, which
   PostgreSQL refuses. While copying, `sql/mysql_boolean_cast.sql` adds a cast from smallint to boolean (0 and 1;
   any other value fails); the scripts drop it again.
2. **`m_command.command_id` is `CHAR(36)`**, so CDC follows `m_command` like any other table.
3. **MySQL 8.4 works with SeaTunnel's MySQL-CDC source**, although its documentation lists MySQL 5.5 to 8.0.
4. **Not scripted for MySQL**: the rollback after go-live and the edited-report check.

## Trying it with Docker Compose

`compose.yaml` is a test setup, not a production one: MariaDB 12.2 (`localhost:3306`), MySQL 8.4 (profile
`mysql`, `localhost:3307`), PostgreSQL 18.3 (`localhost:5432`) and Fineract on each, from the official release jar
(Fineract connects as `root` and with the `test` Spring profile, which the seeding needs: don't copy these
settings). `compose.develop.yaml` runs every Fineract on the image of Fineract's develop branch instead
(`COMPOSE_FILE=compose.yaml:compose.develop.yaml`, Docker Compose 2.24.4 or newer for `!override`). The values in `.env.example` match it. Without `psql` and
`mariadb` installed, use the client commands from the images, as `.env.example` shows (add
`--skip-ssl-verify-server-cert` to the MariaDB one for the test setup's self-signed certificate).

```sh
cp .env.example .env
mkdir -p downloads && cd downloads
B=https://downloads.apache.org/fineract/1.16.1
curl -O $B/apache-fineract-bin-1.16.1.tar.gz -O $B/apache-fineract-bin-1.16.1.tar.gz.asc -O https://downloads.apache.org/fineract/KEYS
gpg --import KEYS && gpg --verify apache-fineract-bin-1.16.1.tar.gz.asc apache-fineract-bin-1.16.1.tar.gz
tar xzf apache-fineract-bin-1.16.1.tar.gz apache-fineract-bin-1.16.1/fineract-provider-1.16.1.jar --strip-components=1
curl -O https://repo1.maven.org/maven2/org/mariadb/jdbc/mariadb-java-client/3.5.10/mariadb-java-client-3.5.10.jar
cd ..
docker compose up -d mariadb fineract-mariadb      # Fineract creates its schema on first start (about 2 minutes)
docker compose up -d postgres && docker compose run --rm fineract-postgres-schema
```

Seed the source by running Fineract's integration tests of the same tag against it (they talk to
`https://localhost:8443` by default), for example:

```sh
git clone --branch 1.16.1 --depth 1 https://github.com/apache/fineract.git && cd fineract
./gradlew -Dorg.gradle.jvmargs=-Xmx9g :integration-tests:compileTestJava
./gradlew :integration-tests:test -x rat --continue --tests '*.ClientLoanIntegrationTest' --tests '*.SavingsAccountsTest' \
  --tests '*.AccountingScenarioIntegrationTest' --tests '*.DatatableIntegrationTest' --tests '*.ShareAccountIntegrationTests'
```

Then stop `fineract-mariadb` and follow steps 2 to 5. `scripts/traffic.sh` keeps Fineract on the source busy during a
CDC sync (inserts, updates and deletes through the API).

The [migration workflow](../../.github/workflows/migration.yml) runs on changes to this directory or
the workflow itself with MariaDB as source. On Mondays at 02:23 UTC it runs against Fineract develop with
MySQL 8.4 for offline copy and MariaDB for CDC. Each develop job resolves the image once and pins both Fineract services to that digest.
The job summary and artifact include the image reference even if the copy fails. Successful runs also record it
in each reconciliation report.

The scheduled MariaDB job deposits funds through the API while SeaTunnel runs, kills the engine,
deposits again during the outage and resumes from a checkpoint. It checks the replicated balance
after recovery and another deposit, stops Fineract and reconciles the cutover. It then rolls PostgreSQL
back into a fresh MariaDB database and compares it with the PostgreSQL snapshot.

Each offline job starts a fresh Compose stack for 1.16.1 or develop, creates a client and a savings
account through the API, checks a deposit, stops Fineract and clones the source into a second tenant with a
different product name. It runs `scripts/copy_all_tenants.sh` and uploads the three reconciliation reports.
The JDBC drivers are downloaded for the job only. CI caches the SeaTunnel and Fineract 1.16.1 archives and
verifies their Apache signatures and SeaTunnel’s SHA-512 on every use.

On MariaDB, after the clean copy, `scripts/ci_negative.py` adds small test tables to the disposable default tenant on both
servers. It checks a matching baseline, then changes one thing at a time on PostgreSQL. Reconciliation must
flag both the decimal totals and the account balance when the seeded savings balance changes from 123.45 to
123.46, then pass again after restoration. Other cases cover swapped foreign keys, a shifted date, SQL NULL
changed to the text `NULL`, and an orphan. Swapping two memberships without changing either column sum must change only
the whole-row checksum.
Finally, a source row that violates a PostgreSQL-only foreign key must stop the copy before it empties the target.
The negative snapshots stay under `out/negative/` and do not replace the clean reports.

## What has been tested

On the Docker Compose setup, with databases seeded by Fineract's integration tests (small: a few tens of MB, about
85,000 rows per tenant), two tenants:

| | Result |
|---|---|
| Fineract 1.16.1, MariaDB 12.2 → PostgreSQL 18.3, offline | every check matches; in `compare_api.py`, all client, group, loan, savings, share and datatable data the same, the differences being those listed above |
| Fineract 1.16.1, MySQL 8.4 → PostgreSQL 18.3, offline and CDC | every check matches |
| CDC with live API traffic and scheduled jobs on, a pause and resume, the engine killed (`kill -9`) and resumed | every check matches; cutover window 11 to 22 s per tenant |
| Rollback after go-live, after new work on PostgreSQL | every check matches; Fineract on the rolled-back MariaDB takes new work and runs jobs |
| Fineract's develop branch (1.17.0-SNAPSHOT): 1.16.1 data upgraded by develop's Liquibase, then all of the above (MariaDB) | every check matches, no script change |

Not tested: large databases, managed databases (Amazon RDS and the like), MariaDB GTIDs. The proof of concept this
comes from, with the full results and logs, is at
<https://github.com/Abhishek6122008/fineract-postgres-migration-poc>.

## Scripts

| Script | What it does |
|---|---|
| `scripts/copy_all_tenants.sh` | offline copy and reconciliation of every tenant and the tenant store |
| `scripts/copy_with_seatunnel.sh` | offline copy of one tenant database (`DB=`) |
| `scripts/cdc_start.sh`, `cdc_pause.sh`, `cdc_resume.sh`, `cdc_cutover.sh` | the CDC sync of one tenant database |
| `scripts/snapshot.py`, `scripts/compare.py` | the reconciliation |
| `scripts/check_foreign_keys.py`, `scripts/same_release.py` | rows without their parent row; the same Fineract release on both sides |
| `scripts/save_report_sql.sh`, `scripts/find_edited_reports.sh` | report SQL, before the copy |
| `scripts/copy_tenant_store.py` | the tenant store settings |
| `scripts/rollback_to_mariadb.sh` | rollback after go-live |
| `scripts/compare_api.py`, `scripts/write_test.py`, `scripts/jobs_test.py` | checks of Fineract on the copy |
| `scripts/gen_*.py`, `scripts/cdc_followup.py`, `scripts/rollback_prepare.py` | used by the scripts above |
| `scripts/dbconn.py`, `scripts/lib.sh` | settings and database connections |
| `scripts/traffic.sh` | test traffic during a CDC sync (test setup only) |
| `sql/` | SQL the scripts run on PostgreSQL; `quiet_target.sql` and `unquiet_target.sql` by hand |
