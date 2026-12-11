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
# Phase 3: offline copy of the Fineract tenant database from MariaDB to PostgreSQL with SeaTunnel.
# Every Fineract instance writing to MariaDB must be stopped first.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
LOG=$OUT/seatunnel-copy.log
seatunnel_java
fineract_on_mariadb_stopped
# The target schema must come from the release that wrote the source (TARGET_SCHEMA_CMD).
python3 -I scripts/same_release.py --database "$DB" > "$OUT/same-release.txt" || { cat "$OUT/same-release.txt" >&2; exit 1; }
# Rows that already miss their parent on the source would fail the check after the copy: stop before it.
source_foreign_keys

all=$(date +%s)
t=$(date +%s); step "1. empty the target, create user datatables"; prepare_target; took "$t"
t=$(date +%s); step "2. generate the SeaTunnel job"; python3 -I scripts/gen_seatunnel_job.py --database "$DB" --out "$OUT/full-copy.conf" --out-dir "$OUT" > /dev/null; took "$t"

t=$(date +%s); step "3. copy with SeaTunnel"
boolean_cast_on
rm -f "$LOG"
run_batch_job "$OUT/full-copy.conf" "$LOG"
took "$t"
{ grep -E "Total (Read|Write|Failed) Count" "$LOG" 2>/dev/null || echo "nothing to copy"; } | sed 's/^/     /'

boolean_cast_off
t=$(date +%s); step "4. reset sequences"; reset_sequences; took "$t"
t=$(date +%s); step "4b. every row has its parent (foreign keys)"
python3 -I scripts/check_foreign_keys.py --server target --database "$DB" > "$OUT/foreign-keys.txt" \
  || { echo "FAILED:"; grep FAILED "$OUT/foreign-keys.txt" | sed 's/^/     /'; exit 1; }
took "$t"
t=$(date +%s); step "5. restore PostgreSQL report SQL"; restore_report_sql; took "$t"
t=$(date +%s); step "6. copy the tenant store settings"; python3 -I scripts/copy_tenant_store.py > out/tenant-store.log; took "$t"
grep -v '^copied' out/tenant-store.log | sed 's/^/     /' || true
echo "total: $(took "$all")   next: snapshot both sides, compare.py --report, then sql/quiet_target.sql"
