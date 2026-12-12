# shellcheck shell=bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.
#
# Shared by the copy scripts (sourced from migration/postgresql): settings, database helpers, SeaTunnel's Java.

# Settings from .env; a variable already set in the environment wins (as in dbconn.py), so one run can
# override a setting, e.g. SOURCE_ENGINE=mysql SOURCE_PORT=3307 ./scripts/copy_all_tenants.sh
preset=$(export -p)
if [ -f .env ]; then set -a; . ./.env; set +a; fi
eval "$preset"
# Generated jobs and logs hold passwords and customer data: only this account can read them.
umask 077
DB=${DB:-fineract_default}
TENANT_STORE=${TENANT_STORE:-fineract_tenants}
SEATUNNEL_HOME=${SEATUNNEL_HOME:-tools/apache-seatunnel-3.1.0}
# Files of one tenant database (generated jobs, lists, logs): out/ for the default tenant, out/<database>/ for
# the others. Files shared by every tenant (report SQL, engine settings, tenant store) stay in out/.
OUT=out; [ "$DB" = fineract_default ] || OUT=out/$DB
mkdir -p "$OUT"

# The source (MariaDB, or MySQL with SOURCE_ENGINE=mysql) and the target (PostgreSQL), reached through their
# command-line clients with the settings in .env (see .env.example and scripts/dbconn.py). A client setting is
# a command, so it can be a client in a container image; passwords go in MYSQL_PWD and PGPASSWORD.
SOURCE_ENGINE=${SOURCE_ENGINE:-mariadb}
case "$SOURCE_ENGINE" in mariadb|mysql) ;; *) echo "SOURCE_ENGINE must be mariadb or mysql" >&2; exit 1 ;; esac
export SOURCE_ENGINE DB TENANT_STORE
read -ra SOURCE_CLI <<< "${SOURCE_CLIENT:-$SOURCE_ENGINE}"
read -ra TARGET_CLI <<< "${TARGET_CLIENT:-psql}"
# The source server as its admin account, any database: src [client options] [database]
src() {
  MYSQL_PWD="$SOURCE_PASSWORD" "${SOURCE_CLI[@]}" -h"${SOURCE_HOST:-127.0.0.1}" -P"${SOURCE_PORT:-3306}" \
    -u"${SOURCE_USER:-root}" --default-character-set=utf8mb4 -N -B "$@"
}
# The tenant database $DB on the source.
maria() { src "$DB" "$@"; }
# psql on $DB as the superuser (session_replication_role, dropping leftovers), and as Fineract's own account.
pg() {
  PGPASSWORD="$TARGET_PASSWORD" PGOPTIONS="-c client_min_messages=warning" "${TARGET_CLI[@]}" \
    -h "${TARGET_HOST:-127.0.0.1}" -p "${TARGET_PORT:-5432}" -U "${TARGET_USER:-postgres}" -d "$DB" -X -q -v ON_ERROR_STOP=1 "$@"
}
# shellcheck disable=SC2120  # callers pass options when they need them
pg_app() {
  PGPASSWORD="$TARGET_APP_PASSWORD" PGOPTIONS="-c client_min_messages=warning" "${TARGET_CLI[@]}" \
    -h "${TARGET_HOST:-127.0.0.1}" -p "${TARGET_PORT:-5432}" -U "${TARGET_APP_USER:-fineract}" -d "$DB" -X -q -v ON_ERROR_STOP=1 "$@"
}
step() { printf '%-46s' "$1"; }
took() { echo "$(( $(date +%s) - $1 ))s"; }

fineract_on_mariadb_stopped() {
  # Any session on a Fineract database (a Fineract node, a batch worker, a report tool) could still write: on
  # this tenant's database, the tenant store, or any other tenant's database (a node serves every tenant).
  # This connection, the CDC sync's account and the server's own threads are expected.
  local databases others who
  databases=$( { echo "$DB"; echo "$TENANT_STORE"; src "$TENANT_STORE" -e "SELECT schema_name FROM tenant_server_connections"; } \
    | sed "/^\$/d; s/'/''/g; s/.*/'&'/" | LC_ALL=C sort -u | paste -sd, -)
  who="id <> CONNECTION_ID() AND user NOT IN ('${CDC_USER:-seatunnel_cdc}', 'system user', 'event_scheduler')
    AND db IN ($databases)"
  others=$(src -e "SELECT COUNT(*) FROM information_schema.processlist WHERE $who")
  if [ "$others" != 0 ]; then
    echo "FAILED: $others other sessions are connected to the Fineract databases ($databases): a Fineract node, a batch worker or a tool. Stop them first." >&2
    src -e "SELECT id, user, host, db, command, time FROM information_schema.processlist WHERE $who" >&2
    exit 1
  fi
}

source_foreign_keys() {
  # The copy loads without foreign-key checks and checks PostgreSQL's foreign keys afterwards, so a row that
  # already misses its parent on the source would stop the copy only after it ran. Check the source's rows against
  # the target's keys first and say what to do. SOURCE_FOREIGN_KEYS_TSV: the foreign_keys.tsv of a "before"
  # snapshot just taken with --keys-from target (copy_all_tenants.sh), read instead of scanning again.
  local bad rc=0
  if [ -n "${SOURCE_FOREIGN_KEYS_TSV:-}" ]; then
    # The same lines and file as the check below, so both ways leave a current out/source-foreign-keys.txt.
    awk -F'\t' 'NR > 1 { keys++ } NR > 1 && $5 != "0" { bad++; printf "FAILED: %s rows of %s (%s) have no row in %s (foreign key %s)\n", $5, $2, $3, $4, $1 }
      END { printf "%d foreign keys checked, %d with rows that miss their parent\n", keys, bad }' \
      "$SOURCE_FOREIGN_KEYS_TSV" > "$OUT/source-foreign-keys.txt"
    bad=$(grep FAILED "$OUT/source-foreign-keys.txt" || true)
  else
    python3 -I scripts/check_foreign_keys.py --server source --database "$DB" --keys-from target \
      > "$OUT/source-foreign-keys.txt" 2>&1 || rc=$?
    bad=$(grep FAILED "$OUT/source-foreign-keys.txt" || true)
    if [ "$rc" != 0 ] && [ -z "$bad" ]; then  # the check itself failed, not the data
      echo "FAILED: the foreign-key check of the source didn't run:" >&2; cat "$OUT/source-foreign-keys.txt" >&2
      exit 1
    fi
  fi
  if [ -n "$bad" ]; then
    echo "FAILED: rows on the source ($DB) already miss their parent row:" >&2
    echo "$bad" | sed 's/^FAILED: /     /' >&2
    echo "The copy would load them and then fail its foreign-key check. Fix them on the source first (see the" >&2
    echo "README, \"Rows that miss their parent on the source\"), then run this again." >&2
    exit 1
  fi
}

# Run a generated SeaTunnel batch job and delete it: it holds the database passwords. No job file means nothing
# to copy (the generator found every table empty). Usage: run_batch_job <job file> <log>
run_batch_job() {
  local conf=$1 log=$2 rc=0
  [ -f "$conf" ] || return 0
  JAVA_OPTS="-Duser.timezone=UTC" "$SEATUNNEL_HOME/bin/seatunnel.sh" --config "$conf" -m local > "$log" 2>&1 || rc=$?
  rm -f "$conf"
  [ "$rc" = 0 ] || { echo "FAILED, see $log"; exit 1; }
}
# And if a script stops before that (an error, Ctrl-C). The CDC job (cdc-sync.conf) is kept for a resume until
# cdc_cutover.sh removes it.
trap 'rm -f "$OUT/full-copy.conf" "$OUT"/recopy*.conf "$OUT/rollback/rollback.conf"' EXIT

# MySQL source: a cast that lets SeaTunnel's smallint values into boolean columns while copying (see the SQL).
boolean_cast_on()  { [ "$SOURCE_ENGINE" != mysql ] || pg < sql/mysql_boolean_cast.sql; }
boolean_cast_off() { pg < sql/mysql_boolean_cast_drop.sql; }

# The seeded reports' PostgreSQL SQL (scripts/save_report_sql.sh). What it replaces is saved first, each UPDATE
# stops the script if its report isn't on the copy, and reports that keep the source's SQL (written by users,
# so MySQL SQL that needs rewriting) are listed.
restore_report_sql() {
  # (Not again on a re-run after a failure: the file would then hold the PostgreSQL SQL.)
  [ -n "${KEEP_REPORT_SQL_BEFORE:-}" ] && [ -s "$OUT/report-sql-before-fixup.tsv" ] || \
  pg -c "COPY (SELECT 'report', id, report_name, report_sql FROM stretchy_report UNION ALL
                SELECT 'parameter', id, parameter_name, parameter_sql FROM stretchy_parameter ORDER BY 1, 2) TO STDOUT" \
    > "$OUT/report-sql-before-fixup.tsv"
  pg < out/pg-report-sql-fixups.sql > /dev/null
  local fixed
  fixed=$(sed -n 's/.*WHERE id = \([0-9]*\) AND report_name = .*/\1/p' out/pg-report-sql-fixups.sql | paste -sd, -)
  pg -Atc "SELECT id || ' ' || report_name FROM stretchy_report WHERE id NOT IN (${fixed:-0}) ORDER BY id" \
    > "$OUT/reports-to-rewrite.txt"
  [ -s "$OUT/reports-to-rewrite.txt" ] && echo "     $(wc -l < "$OUT/reports-to-rewrite.txt") reports keep their MariaDB SQL and need rewriting: $OUT/reports-to-rewrite.txt"
  return 0
}

# SeaTunnel 3.1.0's engine needs Java 17 or 21 (Java 23 and later drop Subject.getSubject, which it uses).
# bin/seatunnel.sh runs the first "java" on PATH, so the chosen one goes first.
seatunnel_java() {
  export JAVA_HOME="${SEATUNNEL_JAVA_HOME:-${JAVA_HOME:-}}"
  [ -n "$JAVA_HOME" ] && export PATH="$JAVA_HOME/bin:$PATH"
  local major
  major=$(java -XshowSettings:properties -version 2>&1 | sed -n 's/^ *java.specification.version = //p')
  case "$major" in
    17|21) ;;
    *) echo "SeaTunnel 3.1.0 is tested here on Java 17 and 21, found '${major:-none}': set SEATUNNEL_JAVA_HOME in .env." >&2
       exit 1 ;;
  esac
  # Engine settings with checkpoints on durable disk (see seatunnel/engine.yaml.template).
  mkdir -p data/seatunnel/checkpoints
  sed "s|@CHECKPOINT_DIR@|$PWD/data/seatunnel/checkpoints|" seatunnel/engine.yaml.template > out/seatunnel-engine.yaml
  export SEATUNNEL_CONFIG="$PWD/out/seatunnel-engine.yaml"
}

# The SeaTunnel engine (Zeta) as a long-running server, for the CDC sync; its REST API answers on :8080.
start_engine() {
  curl -sf localhost:8080/overview > /dev/null 2>&1 && return 0
  # UTC, like the batch copy: the sink binds dates and timestamps in the JVM's time zone.
  JAVA_OPTS="-Duser.timezone=UTC" "$SEATUNNEL_HOME/bin/seatunnel-cluster.sh" -d > /dev/null
  for _ in $(seq 60); do curl -sf localhost:8080/overview > /dev/null 2>&1 && return 0; sleep 2; done
  echo "the SeaTunnel engine didn't start, see $SEATUNNEL_HOME/logs/" >&2; exit 1
}
# One sync per tenant database, each with its own name and its own range of replica ids (server-id).
CDC_JOB_NAME=fineract-cdc-sync-$DB
# The replica ids of this tenant's sync: the next free block of 5 from 5400, given once and kept in
# $OUT/cdc-server-ids, so no two tenants share ids and a tenant keeps its block. CDC_SERVER_IDS (a range such as
# 7000-7004) overrides it, e.g. when the source has replicas with ids in that range.
cdc_server_ids() {
  if [ -n "${CDC_SERVER_IDS:-}" ]; then echo "$CDC_SERVER_IDS"; return; fi
  if [ ! -s "$OUT/cdc-server-ids" ]; then
    local last first
    # (Some of these files don't exist yet: that is not an error.)
    last=$({ cat out/cdc-server-ids out/*/cdc-server-ids 2>/dev/null || true; } | cut -d- -f2 | sort -n | tail -1)
    first=$(( ${last:-5399} + 1 ))
    echo "$first-$(( first + 4 ))" > "$OUT/cdc-server-ids"
  fi
  cat "$OUT/cdc-server-ids"
}
# The id of the CDC job that ran last, kept so a resume restores that job and not some other checkpoint.
export CDC_JOB_FILE=$OUT/cdc-job-id
# Id of the running CDC job (empty if none); found by name, since a job restored from a checkpoint gets a new id.
# Both print nothing (and succeed) when the engine is down or doesn't know the job.
cdc_running_job() {
  { curl -sf localhost:8080/running-jobs 2>/dev/null || echo '[]'; } | python3 -c \
    'import json, sys; print(next((j["jobId"] for j in json.load(sys.stdin) if j.get("jobName") == sys.argv[1]), ""))' \
    "$CDC_JOB_NAME"
}
# Every column of the Fineract database, to notice a schema change during the CDC sync.
schema_columns() {
  maria -e "SELECT table_name, column_name, column_type, is_nullable FROM information_schema.columns
    WHERE table_schema = DATABASE()" | LC_ALL=C sort
}
job_status() {
  { curl -sf "localhost:8080/job-info/$1" 2>/dev/null || echo '{}'; } | python3 -c \
    'import json, sys; print((json.load(sys.stdin) or {}).get("jobStatus", ""))'
}

# The values Spring Batch's MariaDB sequence tables hold, for sql/after_copy.sql.
reset_sequences() {
  local job exe stp
  read -r job exe stp < <(maria -e "SELECT (SELECT ID FROM BATCH_JOB_SEQ), (SELECT ID FROM BATCH_JOB_EXECUTION_SEQ), (SELECT ID FROM BATCH_STEP_EXECUTION_SEQ)")
  pg -v batch_job_seq="$job" -v batch_job_execution_seq="$exe" -v batch_step_execution_seq="$stp" < sql/after_copy.sql > /dev/null
}

# Empty the Liquibase-created target and create the user datatables the way Fineract does (owned by its account).
prepare_target() {
  # User datatables of an earlier copy (perhaps from another source) aren't Liquibase's: drop them first.
  pg -At -c "SELECT format('DROP TABLE IF EXISTS %I CASCADE;', registered_table_name) FROM x_registered_table" | pg > /dev/null
  pg < sql/prepare_target.sql
  python3 -I scripts/gen_datatables_ddl.py --database "$DB" --out "$OUT/datatables.sql" > /dev/null
  { grep '^DROP TABLE' "$OUT/datatables.sql" || true; } | pg > /dev/null   # none when there are no datatables
  pg_app < "$OUT/datatables.sql"
}

# Fineract's own Liquibase, run by the command in SOURCE_SCHEMA_CMD or TARGET_SCHEMA_CMD (Fineract with the
# liquibase-only Spring profile: it creates or updates the schema of the tenant store and of every tenant
# database it lists, then exits). SCHEMA_TENANT_STORE and SCHEMA_DATABASE tell the command which tenant store
# and default tenant database to use. Usage: run_liquibase SOURCE_SCHEMA_CMD|TARGET_SCHEMA_CMD <log>
run_liquibase() {
  local cmd=${!1:-} log=$2
  [ -n "$cmd" ] || { echo "FAILED: set $1 in .env: the command that runs Fineract's Liquibase (see .env.example)." >&2; exit 1; }
  export SCHEMA_TENANT_STORE=${SCHEMA_TENANT_STORE:-$TENANT_STORE} SCHEMA_DATABASE=${SCHEMA_DATABASE:-fineract_default}
  bash -c "$cmd" > "$log" 2>&1 || { echo "FAILED, see $log" >&2; exit 1; }
}

# An empty Fineract schema on the source server in a new database $1 (the release's own Liquibase, with a
# throw-away tenant store): the target of a rollback, or the stock install that find_edited_reports.sh compares with.
fresh_mariadb_schema() {
  local target=$1 store=${1}_tenants_tmp log=${2:-out/liquibase-$1.log}
  src -e "CREATE DATABASE \`$target\` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
          CREATE DATABASE \`$store\` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
  SCHEMA_TENANT_STORE=$store SCHEMA_DATABASE=$target run_liquibase SOURCE_SCHEMA_CMD "$log"
  src -e "DROP DATABASE \`$store\`"
}
