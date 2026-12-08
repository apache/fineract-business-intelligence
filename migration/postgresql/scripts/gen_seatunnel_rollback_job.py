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
"""Generate the SeaTunnel batch job that copies a Fineract database back from PostgreSQL to MariaDB
(rollback after go-live, scripts/rollback_to_mariadb.sh).

Every non-empty PostgreSQL table is copied into the table of the same name on the MariaDB target, which must
exist (Liquibase created Fineract's, the rollback script the user datatables). Spring Batch's tables are upper
case on MariaDB, columns too, except batch_custom_job_parameters: those go through a second pipeline that
upper-cases names. Liquibase's history isn't copied; Spring Batch's sequences are set afterwards.
"""

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / "scripts"))
import dbconn  # noqa: E402

SKIP = {"databasechangelog", "databasechangeloglock"}
ROLLBACK_SINK_PARAMS = "sessionVariables=FOREIGN_KEY_CHECKS=0&rewriteBatchedStatements=true"


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--source", required=True, help="the PostgreSQL database")
    p.add_argument("--target", required=True, help="the MariaDB database (empty Fineract schema)")
    p.add_argument("--out", required=True)
    p.add_argument("--parallelism", type=int, default=2)
    p.add_argument("--exclude", default="", help="comma-separated tables copied another way")
    a = p.parse_args()
    pg, maria = dbconn.target(a.source).rows, dbconn.source(a.target).rows

    tables = [r[0] for r in pg("SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' "
                               "AND table_type = 'BASE TABLE' ORDER BY 1;") if r[0] not in SKIP]
    tables = [t for t in tables if t not in set(a.exclude.split(","))]
    non_empty = {r[0] for r in pg(" UNION ALL ".join(
        f"SELECT '{t}', EXISTS(SELECT 1 FROM \"{t}\")" for t in tables) + ";") if r[1] == "t"}
    copied = [t for t in tables if t in non_empty]
    oid = {r[0] for r in pg("SELECT DISTINCT table_name FROM information_schema.columns "
                            "WHERE table_schema = 'public' AND data_type = 'oid';")}
    blocked = sorted(set(copied) & oid)
    if blocked:
        sys.exit(f"FAILED: these tables have data in large-object (oid) columns, which SeaTunnel can't read: {blocked}")
    target = {r[0] for r in maria("SELECT table_name FROM information_schema.tables "
                                  "WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE';")}
    lower = {t.lower(): t for t in target}
    missing = sorted(t for t in copied if t.lower() not in lower)
    if missing:
        sys.exit(f"FAILED: these PostgreSQL tables have no table on the MariaDB target: {missing}")
    upper = [t for t in copied if lower[t.lower()] != t and lower[t.lower()] == t.upper()]
    same = [t for t in copied if t not in upper]
    odd = [t for t in same if lower[t.lower()] != t]
    if odd:
        sys.exit(f"FAILED: these tables differ in case other than all upper case on MariaDB: {odd}")

    uuid_cols = {}
    for t, c in pg("SELECT table_name, column_name FROM information_schema.columns "
                   "WHERE table_schema = 'public' AND data_type = 'uuid';"):
        uuid_cols.setdefault(t, []).append(c)
    columns = {}
    for t, c in pg("SELECT table_name, column_name FROM information_schema.columns "
                   "WHERE table_schema = 'public' ORDER BY table_name, ordinal_position;"):
        columns.setdefault(t, []).append(c)

    def entry(t):
        if t not in uuid_cols:
            return f'      {{ table_path = "{a.source}.public.{t}" }}'
        select = ", ".join(f'"{c}"::text AS "{c}"' if c in uuid_cols[t] else f'"{c}"' for c in columns[t])
        query = json.dumps(f'SELECT {select} FROM "{t}"')
        return f'      {{ table_path = "{a.source}.public.{t}", query = {query} }}'

    def source(name, ts):
        return f"""  Jdbc {{
    plugin_output = "{name}"
    url = {dbconn.hocon(dbconn.jdbc_target(a.source))}
    driver = "org.postgresql.Driver"
    username = {dbconn.hocon(dbconn.setting('TARGET_USER', 'postgres'))}
    password = {dbconn.hocon(dbconn.job_secret('TARGET_PASSWORD'))}
    table_list = [
{",".join(chr(10) + entry(t) for t in ts).lstrip(chr(10))}
    ]
  }}
"""

    def sink(name):
        return f"""  Jdbc {{
    plugin_input = "{name}"
    # Same driver as the forward copy. Foreign keys are off for this session while tables load in any order.
    url = {dbconn.hocon(dbconn.jdbc_source(a.target, ROLLBACK_SINK_PARAMS))}
    driver = "com.mysql.cj.jdbc.Driver"
    username = {dbconn.hocon(dbconn.setting('SOURCE_USER', 'root'))}
    password = {dbconn.hocon(dbconn.job_secret('SOURCE_PASSWORD'))}
    generate_sink_sql = true
    database = "{a.target}"
    table = "${{table_name}}"
    schema_save_mode = "ERROR_WHEN_SCHEMA_NOT_EXIST"
    data_save_mode = "APPEND_DATA"
    batch_size = 5000
  }}
"""

    conf = f"""# Generated by scripts/gen_seatunnel_rollback_job.py.
# PostgreSQL {a.source} -> MariaDB {a.target}, {len(copied)} tables.
env {{
  parallelism = {a.parallelism}
  job.mode = "BATCH"
}}

source {{
{source("pg", same)}{source("pg_batch", upper) if upper else ""}}}

transform {{
{'''  TableRename {
    plugin_input = "pg_batch"
    plugin_output = "batch_tables_renamed"
    convert_case = "UPPER"
  }
  FieldRename {
    plugin_input = "batch_tables_renamed"
    plugin_output = "batch_renamed"
    convert_case = "UPPER"
  }
''' if upper else ""}}}

sink {{
{sink("pg")}{sink("batch_renamed") if upper else ""}}}
"""
    out = ROOT / a.out
    dbconn.write_private(out, conf)
    print(f"wrote {a.out}: {len(copied)} tables ({len(upper)} with upper-case names on MariaDB), "
          f"{len(tables) - len(copied)} empty")


if __name__ == "__main__":
    main()
