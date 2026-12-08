#!/usr/bin/env bash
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
# Phase 3b: finish a CDC sync (scripts/cdc_start.sh) in the maintenance window.
# Every Fineract instance writing to MariaDB must be stopped first; this is the part that needs downtime.
# Several tenants: DB=<database> scripts/cdc_cutover.sh for each, in the same window.
# If a step after the savepoint (4 and later) fails: fix the cause, then scripts/cdc_cutover.sh --after-stop,
# which runs steps 4 to 9 again. Don't resume the sync then.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
seatunnel_java
fineract_on_mariadb_stopped

all=$(date +%s)
if [ "${1:-}" = --after-stop ]; then
  JOB_ID=$(cat "$CDC_JOB_FILE" 2>/dev/null || true)
  start_engine
  [ -n "$JOB_ID" ] && [ "$(job_status "$JOB_ID")" = SAVEPOINT_DONE ] && [ -z "$(cdc_running_job)" ] || {
    echo "FAILED: --after-stop needs the sync stopped with a savepoint (job ${JOB_ID:-unknown}: $(job_status "${JOB_ID:-0}"))." >&2
    exit 1; }
  echo "the sync (job $JOB_ID) stopped with a savepoint before: going on from step 4"
  export KEEP_REPORT_SQL_BEFORE=1   # read by restore_report_sql (scripts/lib.sh)
else
JOB_ID=$(cdc_running_job)
[ -n "$JOB_ID" ] || { echo "FAILED: the CDC sync is not running (scripts/cdc_resume.sh starts it again)." >&2; exit 1; }

t=$(date +%s); step "1. no schema change since the start"
# The job only follows the tables and columns that existed when it started: a datatable or column added later
# isn't copied.
now=$(maria -e "SELECT registered_table_name FROM x_registered_table" | LC_ALL=C sort)
was=$(sed -n 's/^CREATE TABLE "\([^"]*\)".*/\1/p' "$OUT/datatables.sql" | LC_ALL=C sort)
if [ "$now" != "$was" ]; then
  echo "FAILED: datatables changed during the sync (now: $(echo $now)); start the sync again." >&2
  exit 1
fi
if ! schema_columns | diff -q "$OUT/cdc-columns-at-start.tsv" - > /dev/null; then
  echo "FAILED: columns changed during the sync (diff $OUT/cdc-columns-at-start.tsv with the source); start the sync again." >&2
  exit 1
fi
took "$t"

t=$(date +%s); step "2. wait until PostgreSQL has caught up"
# A value written on MariaDB now arrives on PostgreSQL after every change written before it.
mark="cutover-$DB-$(date +%s%N)"
maria -e "UPDATE cdc_heartbeat.cdc_marker SET value = '$mark', written_at = UTC_TIMESTAMP(6) WHERE id = 1"
for _ in $(seq 600); do
  [ "$(pg -Atc "SELECT value FROM cdc_marker WHERE id = 1")" = "$mark" ] && break
  sleep 1
done
[ "$(pg -Atc "SELECT value FROM cdc_marker WHERE id = 1")" = "$mark" ] || { echo "FAILED: not caught up after 10 minutes." >&2; exit 1; }
took "$t"

t=$(date +%s); step "3. stop the sync with a savepoint"
# The savepoint writes out everything the job has read, then stops it.
"$SEATUNNEL_HOME/bin/seatunnel.sh" -s "$JOB_ID" > "$OUT/cdc-stop.log" 2>&1 || { echo "FAILED, see $OUT/cdc-stop.log"; exit 1; }
for _ in $(seq 120); do
  case "$(job_status "$JOB_ID")" in SAVEPOINT_DONE|FAILED|FINISHED|CANCELED) break ;; esac
  sleep 1
done
took "$t"; status=$(job_status "$JOB_ID"); echo "     job $JOB_ID: $status"
# Only a savepoint guarantees everything read was written; anything else could leave the sync still writing.
if [ "$status" != SAVEPOINT_DONE ] || [ -n "$(cdc_running_job)" ]; then
  echo "FAILED: the sync did not stop with a savepoint (status '$status'); nothing was changed on PostgreSQL yet." >&2
  echo "        See $OUT/cdc-stop.log. Start Fineract on MariaDB again, or resume the sync (scripts/cdc_resume.sh) and retry." >&2
  exit 1
fi
fi
# From here on the sync is stopped; every step below can be run again (--after-stop).

t=$(date +%s); step "4. copy what changed in the other tables"
# The tables the sync can't follow were copied at the start; only rows changed since then are copied now
# (scripts/cdc_followup.py), so this step doesn't grow with the database.
if [ -s "$OUT/cdc-recopy-tables.txt" ]; then
  python3 -I scripts/cdc_followup.py plan --database "$DB" --out-dir "$OUT" > "$OUT/cdc-followup.txt"
  pg < "$OUT/cdc-followup-delete.sql"
  # Two jobs: SeaTunnel's upsert setting is one for the whole job. Tables appended to (their changed rows were
  # deleted on PostgreSQL just now, or the whole table) and tables upserted by key (m_command).
  for mode in append upsert; do
    rm -f "$OUT/cdc-recopy-$mode.log"
    python3 -I scripts/gen_seatunnel_job.py --database "$DB" --tables "$OUT/cdc-recopy-tables.txt" \
      --where "$OUT/cdc-followup-where.json" --mode "$mode" --out "$OUT/recopy-$mode.conf" --out-dir "$OUT" > /dev/null
    run_batch_job "$OUT/recopy-$mode.conf" "$OUT/cdc-recopy-$mode.log"
  done
  took "$t"
  for mode in append upsert; do
    [ -f "$OUT/cdc-recopy-$mode.log" ] || continue
    grep -E "Total (Read|Write) Count" "$OUT/cdc-recopy-$mode.log" | sed "s/^/     $mode: /"
  done
  # A row deleted on MariaDB after the start isn't seen by the follow-up copy: then copy that table in full.
  # The lists are read on file descriptor 3: a client run in a container ("docker run -i") would swallow stdin.
  while read -r table <&3; do
    [ -z "$table" ] && continue
    pt=$table; case "$table" in BATCH_*) pt=$(tr '[:upper:]' '[:lower:]' <<< "$table") ;; esac
    if [ "$(maria -e "SELECT COUNT(*) FROM \`$table\`")" != "$(pg -Atc "SELECT count(*) FROM \"$pt\"")" ]; then
      echo "     $table: row counts differ, copying it again in full"
      echo "$table" > "$OUT/recopy-full.txt"
      pg -c "TRUNCATE \"$pt\""
      python3 -I scripts/gen_seatunnel_job.py --database "$DB" --tables "$OUT/recopy-full.txt" \
        --out "$OUT/recopy-full.conf" --out-dir "$OUT" > /dev/null
      run_batch_job "$OUT/recopy-full.conf" "$OUT/cdc-recopy-full.log"
    fi
  done 3< "$OUT/cdc-recopy-tables.txt"
else
  took "$t"
fi

t=$(date +%s); step "5. large-object tables are still empty"
while read -r table <&3; do
  [ -z "$table" ] && continue
  n=$(maria -e "SELECT COUNT(*) FROM \`$table\`")
  [ "$n" = 0 ] || { echo "FAILED: $table has $n rows, which SeaTunnel can't write to PostgreSQL." >&2; exit 1; }
done 3< "$OUT/cdc-must-be-empty.txt"
took "$t"

t=$(date +%s); step "6. reset sequences"; reset_sequences; took "$t"
t=$(date +%s); step "6b. every row has its parent (foreign keys)"
python3 -I scripts/check_foreign_keys.py --server target --database "$DB" > "$OUT/foreign-keys.txt" \
  || { echo "FAILED:"; grep FAILED "$OUT/foreign-keys.txt" | sed 's/^/     /'; exit 1; }
took "$t"
t=$(date +%s); step "7. restore PostgreSQL report SQL"; restore_report_sql; took "$t"
t=$(date +%s); step "8. copy the tenant store settings"; python3 -I scripts/copy_tenant_store.py > out/tenant-store.log; took "$t"
grep -v '^copied' out/tenant-store.log | sed 's/^/     /' || true
t=$(date +%s); step "9. remove the heartbeat table"; pg -c 'DROP TABLE IF EXISTS cdc_marker'; boolean_cast_off
rm -f "$OUT/cdc-sync.conf"   # the sync's job, kept for a resume until now: it holds the passwords
took "$t"
echo "total: $(took "$all")   next: snapshot both sides, compare.py --report, then sql/quiet_target.sql"
