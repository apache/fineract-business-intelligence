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
# Offline copy of every tenant listed in the MariaDB tenant store, each reconciled on its own.
#   1. scripts/copy_tenant_store.py --create-missing   (new tenants: PostgreSQL database and tenant store rows)
#   2. TARGET_SCHEMA_CMD                               (Liquibase creates the schema in the new databases)
#   3. for each tenant database: snapshot MariaDB, copy (copy_with_seatunnel.sh), snapshot PostgreSQL, compare
#   4. the tenant store: snapshot both, compare
# Reports: out/<database>/reconciliation.md for each tenant (out/ for fineract_default), out/reconciliation-tenants.md.
# Every Fineract instance on MariaDB must be stopped first. Exits 1 if any tenant fails or doesn't reconcile.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
fineract_on_mariadb_stopped
S="python3 -I scripts/snapshot.py"

step "1. tenant store rows for new tenants"
python3 -I scripts/copy_tenant_store.py --create-missing > out/tenant-store.log; echo
if grep -q '^created' out/tenant-store.log; then
  grep '^created' out/tenant-store.log | sed 's/^/     /'
  step "2. Liquibase for the new tenant databases"
  run_liquibase TARGET_SCHEMA_CMD out/liquibase-new-tenants.log
  echo "done"
fi

failed=()
databases=$(src "$TENANT_STORE" -e "SELECT c.schema_name FROM tenants t JOIN tenant_server_connections c ON c.id = t.oltp_id ORDER BY t.id")
for db in $databases; do
  out=out; [ "$db" = fineract_default ] || out=out/$db
  echo "== tenant database $db"
  # Again for each tenant, right before its copy: a node started meanwhile would change it.
  DB=$db fineract_on_mariadb_stopped
  # Its foreign_keys.tsv (checked against PostgreSQL's keys) is the copy's pre-flight: one scan, not two.
  $S --server source --database "$db" --out "$out/before" --keys-from target > /dev/null
  if DB=$db SOURCE_FOREIGN_KEYS_TSV=$out/before/foreign_keys.tsv ./scripts/copy_with_seatunnel.sh | sed 's/^/   /' \
     && $S --server target --database "$db" --out "$out/after" > /dev/null \
     && python3 -I scripts/compare.py "$out/before" "$out/after" --report "$out/reconciliation.md" | sed 's/^/   /'; then
    :
  else
    failed+=("$db")
  fi
done

echo "== tenant store"
$S --server source --database "$TENANT_STORE" --tenant-tables --out out/before-tenants > /dev/null
$S --server target --database "$TENANT_STORE" --tenant-tables --out out/after-tenants > /dev/null
python3 -I scripts/compare.py out/before-tenants out/after-tenants --report out/reconciliation-tenants.md | sed 's/^/   /' \
  || failed+=(tenant-store)

if [ ${#failed[@]} -gt 0 ]; then echo "FAILED: ${failed[*]}"; exit 1; fi
echo "every tenant copied and reconciled: $(echo $databases)"
