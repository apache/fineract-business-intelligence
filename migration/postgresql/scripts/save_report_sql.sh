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
# Phase 2: save the PostgreSQL SQL of the reports and report parameters that Liquibase seeds, from the
# fresh target before anything is copied into it. The copied rows carry MariaDB/MySQL SQL, so the copy
# scripts put these back afterwards (out/pg-report-sql-fixups.sql).
# Usage: scripts/save_report_sql.sh [database]   (default fineract_default)
set -euo pipefail
cd "$(dirname "$0")/.."
DB=${1:-fineract_default}
. scripts/lib.sh
OUT=out/pg-report-sql-fixups.sql
q() { pg -At -c "$1"; }

# The DO blocks are quoted with $fixup$, which the SQL itself must not contain.
if [ "$(q "SELECT (SELECT count(*) FROM stretchy_report WHERE report_sql LIKE '%\$fixup\$%')
             + (SELECT count(*) FROM stretchy_parameter WHERE parameter_sql LIKE '%\$fixup\$%')")" != 0 ]; then
  echo "FAILED: a report's or report parameter's SQL contains \$fixup\$" >&2; exit 1
fi
# A fresh install has no clients; after a copy it has MariaDB's rows, and MySQL SQL would be saved.
if [ "$(q 'SELECT count(*) FROM m_client')" != 0 ]; then
  echo "FAILED: $DB already holds copied data. Run this on the fresh target, before any copy." >&2
  exit 1
fi
{
  echo "-- PostgreSQL SQL of the reports and report parameters that Liquibase seeds, taken from a fresh PostgreSQL install of the same release."
  echo "-- Applied after the copy, because the copied rows carry MariaDB/MySQL SQL."
  echo "-- Each UPDATE stops the script (ON_ERROR_STOP) if its report or parameter isn't on the copy with the same id and name."
  q "SELECT format(E'DO \$fixup\$ BEGIN UPDATE stretchy_report SET report_sql = %L WHERE id = %s AND report_name = %L;\nIF NOT FOUND THEN RAISE EXCEPTION USING MESSAGE = %L; END IF; END \$fixup\$;', report_sql, id, report_name, format('report %s (%s) is not on the copy', id, report_name)) FROM stretchy_report ORDER BY id"
  q "SELECT format(E'DO \$fixup\$ BEGIN UPDATE stretchy_parameter SET parameter_sql = %L WHERE id = %s AND parameter_name = %L;\nIF NOT FOUND THEN RAISE EXCEPTION USING MESSAGE = %L; END IF; END \$fixup\$;', parameter_sql, id, parameter_name, format('report parameter %s (%s) is not on the copy', id, parameter_name)) FROM stretchy_parameter ORDER BY id"
} > "$OUT.tmp"
mv "$OUT.tmp" "$OUT"
echo "wrote $OUT: $(grep -c '^DO \$fixup\$ BEGIN UPDATE stretchy_report' "$OUT") reports, $(grep -c '^DO \$fixup\$ BEGIN UPDATE stretchy_parameter' "$OUT") parameters"
