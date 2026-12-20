#!/usr/bin/env python3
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
"""Copy the tenant store settings from MariaDB to PostgreSQL (database TENANT_STORE on both sides).

Phase 2's Liquibase run creates the PostgreSQL tenant store from Fineract's environment variables, so its
settings are not the bank's. This puts the source's settings in place for every tenant that already has a
PostgreSQL database and connection row:

  tenants                    name, time zone, country, dates (a wrong time zone shifts every business date)
  tenant_server_connections  auto_update and the pool settings
  m_tenant_oidc_config       every row (client secrets stay encrypted: the master password must be the same)

It keeps PostgreSQL's host, port, schema name, user and password, which are encrypted with the master
password and differ on purpose. It prints the settings that must be set by hand (read-only connections,
extra JDBC parameters, a separate reporting connection).

A source tenant with no PostgreSQL row stops it, unless --create-missing: then it creates the tenant's
PostgreSQL database (same name as on MariaDB, owned by Fineract's account) and its tenants and connection
rows, with the server, user and encrypted password of an existing PostgreSQL connection (every tenant
database on the same server, with the same account). Then run Liquibase once more (Fineract with the
liquibase-only profile, TARGET_SCHEMA_CMD), which creates the schema in every new tenant database.

Usage: scripts/copy_tenant_store.py [--create-missing]   (Fineract stopped on both sides)
"""

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.dont_write_bytecode = True  # no __pycache__ in the repo
sys.path.insert(0, str(ROOT / "scripts"))
import dbconn  # noqa: E402

TENANT_COLS = ["name", "timezone_id", "country_id", "joined_date", "created_date", "lastmodified_date"]
POOL_COLS = ["auto_update", "pool_initial_size", "pool_validation_interval", "pool_remove_abandoned",
             "pool_remove_abandoned_timeout", "pool_log_abandoned", "pool_abandon_when_percentage_full",
             "pool_test_on_borrow", "pool_max_active", "pool_min_idle", "pool_max_idle", "pool_suspect_timeout",
             "pool_time_between_eviction_runs_millis", "pool_min_evictable_idle_time_millis"]
BY_HAND = ["schema_connection_parameters", "readonly_schema_server", "readonly_schema_name",
           "readonly_schema_server_port", "readonly_schema_username", "readonly_schema_connection_parameters"]
OIDC_COLS = ["id", "tenant_id", "provider_type", "issuer_uri", "client_id", "client_secret", "jwks_uri",
             "username_claim", "scopes", "post_logout_redirect_uri", "enabled", "created_at", "updated_at"]


def maria_rows(sql_select_json):
    """Rows as dicts: the query must return one JSON_OBJECT per row (JSON keeps NULLs and escapes)."""
    out = dbconn.source(dbconn.TENANT_STORE).run(sql_select_json, raw=True)
    return [json.loads(line) for line in out.splitlines() if line.strip()]


def pg(sql):
    return dbconn.target(dbconn.TENANT_STORE).run(sql)


def lit(v):
    if v is None:
        return "NULL"
    if isinstance(v, (int, float)):
        return str(v)
    return "'" + str(v).replace("'", "''") + "'"


def json_select(table, cols, extra=""):
    pairs = ", ".join(f"'{c}', {c}" for c in cols)
    return f"SELECT JSON_OBJECT({pairs}) FROM {table} {extra};"


def create_missing(src, missing):
    """Create the PostgreSQL database and tenant store rows of each missing tenant."""
    template = pg("SELECT schema_server, schema_server_port, schema_username, schema_password, "
                  "master_password_hash FROM tenant_server_connections ORDER BY id LIMIT 1;").strip()
    if not template:
        sys.exit("FAILED: no PostgreSQL connection row to take the server and account from.")
    server, port, user, password, mph = template.split("\t")
    postgres = dbconn.target("postgres")
    for r in src:
        if r["identifier"] not in missing:
            continue
        name = r["schema_name"]
        if not postgres.value(f"SELECT 1 FROM pg_database WHERE datname = {lit(name)};"):
            postgres.run(f'CREATE DATABASE "{name}" OWNER "{user}";')
        cols = ["schema_server", "schema_server_port", "schema_username", "schema_password", "master_password_hash",
                "schema_name"] + POOL_COLS
        vals = [server, port, user, password, mph or None, name] + [r[c] for c in POOL_COLS]
        pg(f"""BEGIN;
WITH c AS (INSERT INTO tenant_server_connections ({', '.join(cols)})
           VALUES ({', '.join(lit(v) for v in vals)}) RETURNING id)
INSERT INTO tenants (identifier, {', '.join(TENANT_COLS)}, oltp_id, report_id)
SELECT {lit(r['identifier'])}, {', '.join(lit(r[c]) for c in TENANT_COLS)}, id, id FROM c;
COMMIT;
""")
        print(f"created tenant {r['identifier']}: database {name} and its tenant store rows")
    print("NEXT: run Liquibase for the new tenant databases (Fineract with the liquibase-only profile)")


def main():
    create = "--create-missing" in sys.argv[1:]
    src = maria_rows(json_select("tenants t JOIN tenant_server_connections c ON c.id = t.oltp_id",
                                      ["t.identifier", "t.report_id", "t.oltp_id", "c.schema_name"]
                                      + [f"t.{c}" for c in TENANT_COLS] + [f"c.{c}" for c in POOL_COLS + BY_HAND],
                                      "ORDER BY t.identifier"))
    # JSON_OBJECT keys keep the "t."/"c." prefix: drop it.
    src = [{k.split(".", 1)[-1]: v for k, v in row.items()} for row in src]
    oidc = maria_rows(json_select("m_tenant_oidc_config", OIDC_COLS, "ORDER BY id"))
    on_pg = set(pg("SELECT identifier FROM tenants;").split())

    missing = [r["identifier"] for r in src if r["identifier"] not in on_pg]
    if missing and create:
        create_missing(src, set(missing))
        on_pg = set(pg("SELECT identifier FROM tenants;").split())
        missing = []
    if missing:
        sys.exit(f"FAILED: tenants {missing} have no row in the PostgreSQL tenant store. Create each tenant's "
                 f"PostgreSQL database and connection row first (--create-missing does), then run this again.")

    sql = ["BEGIN;"]
    for r in src:
        ident = lit(r["identifier"])
        sql.append(f"UPDATE tenants SET {', '.join(f'{c} = {lit(r[c])}' for c in TENANT_COLS)} "
                   f"WHERE identifier = {ident};")
        sql.append(f"UPDATE tenant_server_connections SET {', '.join(f'{c} = {lit(r[c])}' for c in POOL_COLS)} "
                   f"WHERE id = (SELECT oltp_id FROM tenants WHERE identifier = {ident});")
    sql.append("DELETE FROM m_tenant_oidc_config;")
    for r in oidc:
        sql.append(f"INSERT INTO m_tenant_oidc_config ({', '.join(OIDC_COLS)}) "
                   f"VALUES ({', '.join(lit(r[c]) for c in OIDC_COLS)});")
    sql.append("SELECT setval(pg_get_serial_sequence('m_tenant_oidc_config', 'id'), "
               "COALESCE((SELECT max(id) FROM m_tenant_oidc_config), 0) + 1, false);")
    sql.append("COMMIT;")
    pg("\n".join(sql) + "\n")
    print(f"copied the settings of {len(src)} tenant(s) and {len(oidc)} OIDC configuration(s)")

    for r in src:
        by_hand = {c: r[c] for c in BY_HAND if r[c] not in (None, "")}
        if r["report_id"] != r["oltp_id"]:
            by_hand["report connection"] = f"separate connection row {r['report_id']} on MariaDB"
        if by_hand:
            print(f"SET BY HAND for tenant {r['identifier']} (source values, may not suit PostgreSQL): {by_hand}")
    extra = sorted(on_pg - {r["identifier"] for r in src})
    if extra:
        print(f"NOTE: the PostgreSQL tenant store has tenants that MariaDB doesn't: {extra}")


if __name__ == "__main__":
    main()
