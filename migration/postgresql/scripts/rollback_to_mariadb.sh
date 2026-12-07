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
# Rollback after go-live: copy a tenant database back from PostgreSQL into a new, empty MariaDB database of the
# same release, with the same tools, then reconcile it in the other direction.
#   DB=<database> scripts/rollback_to_mariadb.sh [target]   (target default: <database>_rollback)
# DB is the PostgreSQL database and the old MariaDB database the move started from (still there, untouched):
# the user datatables' DDL and the reports' MySQL SQL come from it. Every Fineract instance on PostgreSQL must
# be stopped first. Afterwards: reconcile (snapshot.py PostgreSQL vs MariaDB target, compare.py), then point
# the MariaDB tenant store at the target (printed at the end) and start Fineract on MariaDB.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
[ "$SOURCE_ENGINE" = mariadb ] || { echo "The rollback copies back into MariaDB only (not tested for MySQL)." >&2; exit 1; }
TARGET=${1:-${DB}_rollback}
RB=$OUT/rollback; mkdir -p "$RB"
mt() { src "$@"; }
seatunnel_java

others=$(pg -Atc "SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND backend_type = 'client backend' AND datname IN ('$DB', '$TENANT_STORE')")
[ "$others" = 0 ] || { echo "FAILED: $others sessions are still connected to PostgreSQL $DB or $TENANT_STORE: stop every Fineract first." >&2; exit 1; }
[ -n "$(mt -e "SHOW DATABASES LIKE '$DB'")" ] || { echo "FAILED: the old MariaDB database $DB is needed (datatable DDL, report SQL)." >&2; exit 1; }

all=$(date +%s)
t=$(date +%s); step "1. empty MariaDB schema in $TARGET"
if [ -n "$(mt -e "SHOW DATABASES LIKE '$TARGET'")" ]; then
  echo; echo "FAILED: MariaDB database $TARGET exists already: drop it first (DROP DATABASE \`$TARGET\`)." >&2; exit 1
fi
fresh_mariadb_schema "$TARGET" "$RB/liquibase.log"
took "$t"

t=$(date +%s); step "2. checks, datatable DDL, report SQL"; echo
if ! python3 -I scripts/rollback_prepare.py --source "$DB" --old "$DB" --target "$TARGET" --out-dir "$RB" > "$RB/prepare.txt"; then
  sed 's/^/     /' "$RB/prepare.txt"
  mt -e "DROP DATABASE \`$TARGET\`"   # still empty: dropped, so the rollback can simply be run again
  exit 1
fi
sed 's/^/     /' "$RB/prepare.txt"

t=$(date +%s); step "3. empty the target, create user datatables"
mt "$TARGET" -e "SELECT CONCAT('TRUNCATE TABLE \`', table_name, '\`;') FROM information_schema.tables
  WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE'
    AND table_name NOT IN ('DATABASECHANGELOG', 'DATABASECHANGELOGLOCK', 'BATCH_JOB_SEQ', 'BATCH_JOB_EXECUTION_SEQ', 'BATCH_STEP_EXECUTION_SEQ')" \
  | { echo "SET FOREIGN_KEY_CHECKS = 0;"; cat; } | mt "$TARGET"
mt "$TARGET" < "$RB/rollback-datatables.sql"
took "$t"

t=$(date +%s); step "4. copy with SeaTunnel"
# SeaTunnel's MySQL catalog doesn't know MariaDB's UUID type (m_command.command_id), so tables with such a
# column are copied in step 4b instead.
direct=$(mt "$TARGET" -e "SELECT DISTINCT table_name FROM information_schema.columns WHERE table_schema = DATABASE() AND data_type = 'uuid'")
python3 -I scripts/gen_seatunnel_rollback_job.py --source "$DB" --target "$TARGET" --out "$RB/rollback.conf" \
  --exclude "$(echo $direct | tr ' ' ,)" > "$RB/job.txt"
JAVA_OPTS="-Duser.timezone=UTC" "$SEATUNNEL_HOME/bin/seatunnel.sh" --config "$RB/rollback.conf" -m local > "$RB/seatunnel.log" 2>&1 \
  || { echo "FAILED, see $RB/seatunnel.log"; exit 1; }
took "$t"
grep -E "Total (Read|Write|Failed) Count" "$RB/seatunnel.log" | sed 's/^/     /'

t=$(date +%s); step "4b. copy the tables with a UUID column"
# PostgreSQL's COPY text format and MariaDB's LOAD DATA use the same escapes (\N for NULL, \t, \n, \\);
# booleans become 0/1 and timestamps with a time zone are written in UTC. The rows go through a local file,
# which the MariaDB client sends (LOAD DATA LOCAL: local_infile must be on for the server and the client).
for table in $direct; do
  cols=$(pg -Atc "SELECT string_agg(format('\`%s\`', column_name), ',' ORDER BY ordinal_position) FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = '$table'")
  sel=$(pg -Atc "SELECT string_agg(CASE data_type WHEN 'boolean' THEN format('%I::int', column_name)
    WHEN 'timestamp with time zone' THEN format('%I AT TIME ZONE ''UTC''', column_name) ELSE format('%I', column_name) END,
    ', ' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_schema = 'public' AND table_name = '$table'")
  pg -c "COPY (SELECT $sel FROM \"$table\") TO STDOUT" > "$RB/rollback-$table.tsv"
  # From standard input, so it also works with a client in a container.
  mt --local-infile=1 "$TARGET" -e \
    "SET FOREIGN_KEY_CHECKS = 0; LOAD DATA LOCAL INFILE '/dev/stdin' INTO TABLE \`$table\` ($cols); SHOW WARNINGS;" \
    < "$RB/rollback-$table.tsv" > "$RB/load-$table.log"
  rm -f "$RB/rollback-$table.tsv"
  [ ! -s "$RB/load-$table.log" ] || { echo "FAILED: warnings while loading $table, see $RB/load-$table.log"; exit 1; }
done
took "$t"

t=$(date +%s); step "5. Spring Batch's sequence tables"
read -r job exe stp < <(pg -Atc "SELECT (SELECT last_value FROM batch_job_seq), (SELECT last_value FROM batch_job_execution_seq),
  (SELECT last_value FROM batch_step_execution_seq)" | tr '|' ' ')
mt "$TARGET" -e "UPDATE BATCH_JOB_SEQ SET ID = GREATEST(ID, $job); UPDATE BATCH_JOB_EXECUTION_SEQ SET ID = GREATEST(ID, $exe);
  UPDATE BATCH_STEP_EXECUTION_SEQ SET ID = GREATEST(ID, $stp)"
took "$t"

t=$(date +%s); step "6. put back the MySQL report SQL"
python3 -I - "$RB/rollback-report-sql.json" <<'PY' | mt "$TARGET"
import json, sys
def lit(v):
    return "NULL" if v is None else "'" + v.replace("\\", "\\\\").replace("'", "''") + "'"
for f in json.load(open(sys.argv[1])):
    table, col, name = ("stretchy_report", "report_sql", "report_name") if f["kind"] == "report" else \
                       ("stretchy_parameter", "parameter_sql", "parameter_name")
    print(f"UPDATE {table} SET {col} = {lit(f['sql'])} WHERE id = {f['id']} AND {name} = {lit(f['name'])};")
PY
took "$t"
[ -s "$RB/rollback-reports-to-rewrite.txt" ] && echo "     reports created on PostgreSQL, to rewrite for MySQL: $RB/rollback-reports-to-rewrite.txt"

echo "total: $(took "$all")"
echo "next: python3 -I scripts/snapshot.py --server target --database $DB --out $RB/source"
echo "      python3 -I scripts/snapshot.py --server source --database $TARGET --out $RB/target"
echo "      python3 -I scripts/compare.py $RB/source $RB/target --report $RB/reconciliation.md"
echo "then point the MariaDB tenant store at it (Fineract stopped):"
echo "      UPDATE $TENANT_STORE.tenant_server_connections SET schema_name = '$TARGET' WHERE schema_name = '$DB';"
