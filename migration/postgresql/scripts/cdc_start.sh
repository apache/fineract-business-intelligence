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
# Phase 3b: start the CDC sync. SeaTunnel copies every table once, then follows MariaDB's binlog and
# applies each change to PostgreSQL, while Fineract keeps running on MariaDB. The few tables the sync can't
# follow are copied here too, and only their changes since then at cutover (scripts/cdc_followup.py).
# One sync per tenant database: DB=<database> scripts/cdc_start.sh (default fineract_default).
# Pause:   scripts/cdc_pause.sh   (stops with a savepoint)
# Resume:  scripts/cdc_resume.sh   (after a pause or a crash, from where it stopped)
# Finish:  stop Fineract on MariaDB, then scripts/cdc_cutover.sh
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
seatunnel_java

if [ -n "$(cdc_running_job)" ]; then
  echo "The CDC sync is already running (job $(cdc_running_job))." >&2
  exit 1
fi

# The target schema must come from the release that wrote the source (TARGET_SCHEMA_CMD).
python3 -I scripts/same_release.py --database "$DB" > "$OUT/same-release.txt" || { cat "$OUT/same-release.txt" >&2; exit 1; }
# Rows that already miss their parent on the source would fail the check after the copy: stop before it.
source_foreign_keys

CDC=${CDC_USER:-seatunnel_cdc}
# SQL string literals: a quote or a backslash in the password stays part of it.
cdc_password=${CDC_PASSWORD//\\/\\\\}; cdc_password=${cdc_password//\'/\'\'}
t=$(date +%s); step "1. CDC account and heartbeat on MariaDB"
src <<SQL
CREATE DATABASE IF NOT EXISTS cdc_heartbeat;
CREATE TABLE IF NOT EXISTS cdc_heartbeat.cdc_marker (
  id INT PRIMARY KEY, value VARCHAR(64) NOT NULL, written_at DATETIME(6) NOT NULL);
INSERT IGNORE INTO cdc_heartbeat.cdc_marker VALUES (1, 'start', UTC_TIMESTAMP(6));
CREATE USER IF NOT EXISTS '$CDC'@'%' IDENTIFIED BY '$cdc_password';
-- Reads the binlog like a replica does, and reads only the Fineract and heartbeat databases.
GRANT RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '$CDC'@'%';
GRANT SELECT ON \`$DB\`.* TO '$CDC'@'%';
GRANT SELECT ON cdc_heartbeat.* TO '$CDC'@'%';
SQL
took "$t"

t=$(date +%s); step "2. empty the target, create user datatables"
prepare_target
pg -c 'DROP TABLE IF EXISTS cdc_marker'
took "$t"

boolean_cast_on   # MySQL source; removed at cutover
t=$(date +%s); step "3. generate the CDC job"
python3 -I scripts/gen_seatunnel_cdc_job.py --database "$DB" --out "$OUT/cdc-sync.conf" --out-dir "$OUT" \
  --job-name "$CDC_JOB_NAME" --server-ids "$(cdc_server_ids)" > "$OUT/cdc-job.txt"
schema_columns > "$OUT/cdc-columns-at-start.tsv"
took "$t"
sed 's/^/     /' "$OUT/cdc-job.txt"

t=$(date +%s); step "4. start the SeaTunnel engine"; start_engine; took "$t"

t=$(date +%s); step "5. submit the CDC job"
"$SEATUNNEL_HOME/bin/seatunnel.sh" --config "$OUT/cdc-sync.conf" --async \
  > "$OUT/cdc-submit.log" 2>&1 || { echo "FAILED, see $OUT/cdc-submit.log"; exit 1; }
for _ in $(seq 30); do [ -n "$(cdc_running_job)" ] && break; sleep 2; done
took "$t"
[ -n "$(cdc_running_job)" ] || { echo "FAILED: the job didn't start, see $SEATUNNEL_HOME/logs/" >&2; exit 1; }
cdc_running_job > "$CDC_JOB_FILE"

t=$(date +%s); step "6. copy the tables the sync can't follow"
# Where each one stands first, so the cutover only needs what changed after this point.
python3 -I scripts/cdc_followup.py mark --database "$DB" --out-dir "$OUT" > "$OUT/cdc-marks.log"
if [ -s "$OUT/cdc-recopy-tables.txt" ]; then
  python3 -I scripts/gen_seatunnel_job.py --database "$DB" --tables "$OUT/cdc-recopy-tables.txt" \
    --out "$OUT/recopy-start.conf" --out-dir "$OUT" > /dev/null
  run_batch_job "$OUT/recopy-start.conf" "$OUT/cdc-recopy-start.log"
fi
took "$t"
echo "job $(cdc_running_job) running; status: curl -s localhost:8080/running-jobs   engine log: $SEATUNNEL_HOME/logs/"
