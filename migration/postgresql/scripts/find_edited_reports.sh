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
# Phase 2: find the seeded reports a bank has edited. The copy replaces every seeded report's SQL with the stock
# PostgreSQL SQL of the release, so such edits would be lost without anyone noticing. Compares each seeded
# report and parameter on MariaDB with a stock MariaDB install of the same release (database fineract_stock,
# created once by the release's Liquibase) and lists those that differ in $OUT/reports-edited.txt: redo
# those edits in the PostgreSQL SQL after the copy. Usage: DB=<database> scripts/find_edited_reports.sh
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
[ "$SOURCE_ENGINE" = mariadb ] || { echo "The stock install is built on MariaDB only (not scripted for MySQL)." >&2; exit 1; }
STOCK=fineract_stock
# The stock install must be the same release as the source: compare the Liquibase changesets both have run.
changesets() { maria -e "SELECT COUNT(*), COALESCE(MAX(ID), '') FROM \`$1\`.DATABASECHANGELOG" 2>/dev/null; }
if [ -n "$(maria -e "SHOW DATABASES LIKE '$STOCK'")" ] && [ "$(changesets "$STOCK")" != "$(changesets "$DB")" ]; then
  echo "$STOCK is another release than $DB ($(changesets "$STOCK" | cut -f1) against $(changesets "$DB" | cut -f1) changesets): building it again"
  maria -e "DROP DATABASE \`$STOCK\`"
fi
[ -n "$(maria -e "SHOW DATABASES LIKE '$STOCK'")" ] || { step "stock MariaDB install ($STOCK)"; fresh_mariadb_schema "$STOCK"; echo "done"; }
if [ "$(changesets "$STOCK")" != "$(changesets "$DB")" ]; then
  echo "FAILED: the stock install still differs from $DB ($(changesets "$STOCK" | cut -f1) against $(changesets "$DB" | cut -f1) changesets): run it with the Fineract release $DB is on." >&2
  exit 1
fi

maria -e "
SELECT CONCAT('report ', s.id, ' ', s.report_name) FROM stretchy_report s
  JOIN \`$STOCK\`.stretchy_report k ON k.id = s.id AND k.report_name = s.report_name
 WHERE NOT (s.report_sql <=> k.report_sql)
UNION ALL
SELECT CONCAT('parameter ', s.id, ' ', s.parameter_name) FROM stretchy_parameter s
  JOIN \`$STOCK\`.stretchy_parameter k ON k.id = s.id AND k.parameter_name = s.parameter_name
 WHERE NOT (s.parameter_sql <=> k.parameter_sql)" > "$OUT/reports-edited.txt"
if [ -s "$OUT/reports-edited.txt" ]; then
  echo "$(wc -l < "$OUT/reports-edited.txt") seeded reports or parameters were edited on $DB (their edits are lost by the copy):"
  sed 's/^/  /' "$OUT/reports-edited.txt"
else
  echo "no seeded report or parameter was edited on $DB"
fi
