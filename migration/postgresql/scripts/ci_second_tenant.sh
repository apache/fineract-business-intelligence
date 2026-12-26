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
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh

src "$TENANT_STORE" <<'SQL'
CREATE DATABASE fineract_second;
INSERT INTO tenant_server_connections
    (schema_server, schema_server_port, schema_username, schema_password, master_password_hash, schema_name, auto_update)
SELECT schema_server, schema_server_port, schema_username, schema_password, master_password_hash, 'fineract_second', auto_update
FROM tenant_server_connections WHERE schema_name = 'fineract_default';
INSERT INTO tenants (identifier, name, timezone_id, oltp_id, report_id)
VALUES ('second', 'Second tenant', 'UTC', LAST_INSERT_ID(), LAST_INSERT_ID());
SQL

dump=mariadb-dump
if [[ "$SOURCE_ENGINE" == mysql ]]; then dump=mysqldump; fi
MYSQL_PWD="$SOURCE_PASSWORD" docker exec -e MYSQL_PWD "pgmig-$SOURCE_ENGINE" "$dump" -uroot fineract_default |
  src fineract_second
changed=$(src fineract_second -e "UPDATE m_savings_product SET name = 'Second tenant savings' WHERE short_name = 'MIGS'; SELECT ROW_COUNT();")
if [[ $changed != 1 ]]; then
  echo "Expected to rename one savings product in fineract_second, updated $changed" >&2
  exit 1
fi
