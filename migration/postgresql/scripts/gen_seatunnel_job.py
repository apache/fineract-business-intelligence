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
"""Generate the SeaTunnel batch job that copies every Fineract table from MariaDB to PostgreSQL.

Tables that must not be copied:
  databasechangelog, databasechangeloglock   Liquibase history; the target has its own
                                             (dialect-specific changesets differ).
  batch_*_seq                                MariaDB-only tables that emulate Spring Batch
                                             sequences; PostgreSQL has real sequences, set afterwards.
"""

import argparse
import json
import sys
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
import dbconn  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
# stringtype=unspecified lets PostgreSQL cast text values into json/jsonb, uuid and other typed columns.
# session_replication_role=replica skips foreign-key triggers while tables load in any order.
SINK_PARAMS = "stringtype=unspecified&options=-c%20session_replication_role%3Dreplica"
SKIP = {"databasechangelog", "databasechangeloglock",
        "batch_job_seq", "batch_job_execution_seq", "batch_step_execution_seq"}


def check_target_and_list_objects(maria, pg_tables, tables, out_dir):
    """Stop if a table to copy has no table on PostgreSQL: SeaTunnel would create it with the wrong types (a
    custom or backup table, a datatable Fineract doesn't know). Write <out-dir>/source-objects.txt: the views, routines,
    triggers and events on MariaDB, which no copy takes along."""
    target = {t.lower() for t in pg_tables}
    missing = sorted(t for t in tables if t.lower() not in target)
    if missing:
        raise SystemExit(f"FAILED: these MariaDB tables have no table on PostgreSQL: {missing}. Create them there "
                         f"first (with the right types) or drop them from the source if they aren't Fineract's.")
    objects = maria("SELECT 'view', table_name FROM information_schema.views WHERE table_schema = DATABASE() "
                    "UNION ALL SELECT routine_type, routine_name FROM information_schema.routines "
                    "WHERE routine_schema = DATABASE() "
                    "UNION ALL SELECT 'trigger', trigger_name FROM information_schema.triggers "
                    "WHERE trigger_schema = DATABASE() "
                    "UNION ALL SELECT 'event', event_name FROM information_schema.events "
                    "WHERE event_schema = DATABASE();")
    (ROOT / out_dir).mkdir(parents=True, exist_ok=True)
    (ROOT / out_dir / "source-objects.txt").write_text("".join(f"{k}\t{n}\n" for k, n in objects))
    if objects:
        print(f"NOTE: {len(objects)} views, routines, triggers or events on MariaDB are not copied "
              f"({out_dir}/source-objects.txt): recreate them on PostgreSQL by hand if they are needed.")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--database", default="fineract_default")
    p.add_argument("--out", default="out/full-copy.conf")
    p.add_argument("--out-dir", default="out", help="where source-objects.txt goes")
    p.add_argument("--parallelism", type=int, default=2)
    p.add_argument("--tables", help="file with the tables to copy, one per line (default: all)")
    p.add_argument("--where", help="JSON file: table -> {where: SQL condition or null, upsert: bool} "
                                   "(the CDC cutover's follow-up copy, see cdc_followup.py)")
    p.add_argument("--mode", choices=["append", "upsert"], default="append",
                   help="with --where: only the tables with that upsert flag (the follow-up runs one job of each)")
    a = p.parse_args()
    src, dst = dbconn.source(a.database), dbconn.target(a.database)

    tables = [r[0] for r in src.rows(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE' ORDER BY table_name;")]
    candidates = [t for t in tables if t.lower() not in SKIP]
    if a.tables:
        wanted = set((ROOT / a.tables).read_text().split())
        candidates = [t for t in candidates if t in wanted]
    where = json.loads((ROOT / a.where).read_text()) if a.where else {}
    upsert = a.mode == "upsert"
    if a.where:
        # SeaTunnel's enable_upsert is one flag for the whole job: tables upserted by key and tables appended to
        # (rows deleted on PostgreSQL first) go in separate jobs.
        candidates = [t for t in candidates if bool((where.get(t) or {}).get("upsert")) == upsert]

    pg_tables = {r[0] for r in dst.rows("SELECT table_name FROM information_schema.tables "
                                        "WHERE table_schema = 'public' AND table_type = 'BASE TABLE';")}
    check_target_and_list_objects(src.rows, pg_tables, candidates, a.out_dir)

    # Empty source tables need no copy (the target was emptied before), which also keeps out the
    # tables SeaTunnel can't write: the PostgreSQL schema stores oauth tokens and credit reports as
    # large objects (oid), a type SeaTunnel's PostgreSQL catalog doesn't support.
    exists = " UNION ALL ".join(f"SELECT '{t}', EXISTS(SELECT 1 FROM `{t}`)" for t in candidates)
    non_empty = {r[0] for r in src.rows(exists + ";") if r[1] == "1"} if candidates else set()
    copied = [t for t in candidates if t in non_empty]
    oid_tables = {r[0] for r in dst.rows("SELECT DISTINCT table_name FROM information_schema.columns "
                                         "WHERE table_schema = 'public' AND data_type = 'oid';")}
    blocked = sorted(t for t in copied if t.lower() in oid_tables)
    if blocked:
        raise SystemExit(f"these tables have data but large-object (oid) columns on PostgreSQL, "
                         f"copy them separately: {blocked}")

    # MariaDB's native UUID type (m_command.command_id) is unknown to SeaTunnel's MySQL catalog,
    # so such tables are read with a query that returns the UUID as text; PostgreSQL casts it back
    # into its uuid column (stringtype=unspecified on the sink).
    by_table = {}
    for t, c, dt in src.rows("SELECT table_name, column_name, data_type FROM information_schema.columns "
                             "WHERE table_schema = DATABASE() ORDER BY table_name, ordinal_position;"):
        by_table.setdefault(t, []).append((c, dt))

    def entry(t):
        columns = by_table[t]
        cond = (where.get(t) or {}).get("where")
        if not any(dt == "uuid" for _, dt in columns) and not cond:
            return f'      {{ table_path = "{a.database}.{t}" }}'
        select = ", ".join(f"CAST(`{c}` AS CHAR(36)) AS `{c}`" if dt == "uuid" else f"`{c}`" for c, dt in columns)
        query = f"SELECT {select} FROM `{t}`" + (f" WHERE {cond}" if cond else "")
        return f'      {{ table_path = "{a.database}.{t}", query = {json.dumps(query)} }}'

    table_list = ",\n".join(entry(t) for t in copied)

    conf = f"""# Generated by scripts/gen_seatunnel_job.py: copies the {len(copied)} non-empty of {len(tables)} tables.
env {{
  parallelism = {a.parallelism}
  job.mode = "BATCH"
}}

source {{
  Jdbc {{
    plugin_output = "mariadb"
    # SeaTunnel's JDBC connector has no MariaDB dialect. Its MySQL dialect needs MySQL Connector/J
    # (it uses com.mysql.cj classes and a streaming fetch size the MariaDB driver rejects).
    url = {dbconn.hocon(dbconn.jdbc_source(a.database))}
    driver = "com.mysql.cj.jdbc.Driver"
    username = {dbconn.hocon(dbconn.setting('SOURCE_USER', 'root'))}
    password = {dbconn.hocon(dbconn.job_secret('SOURCE_PASSWORD'))}
    table_list = [
{table_list}
    ]
  }}
}}

# Spring Batch creates its tables unquoted: upper case on MariaDB (BATCH_JOB_INSTANCE.JOB_INSTANCE_ID),
# folded to lower case on PostgreSQL. Lower-case only those; user datatables keep their exact names,
# because Fineract quotes datatable names on PostgreSQL.
transform {{
  TableRename {{
    plugin_input = "mariadb"
    plugin_output = "batch_tables_renamed"
    table_match_regex = "{a.database}\\\\.BATCH_.*"
    convert_case = "LOWER"
  }}
  FieldRename {{
    plugin_input = "batch_tables_renamed"
    plugin_output = "renamed"
    table_match_regex = "{a.database}\\\\.batch_.*"
    convert_case = "LOWER"
  }}
}}

sink {{
  Jdbc {{
    plugin_input = "renamed"
    # stringtype=unspecified lets PostgreSQL cast text values into json/jsonb and other typed columns.
    # session_replication_role=replica skips foreign-key triggers while tables load in any order
    # (needs a superuser, or rds_superuser on Amazon RDS).
    url = {dbconn.hocon(dbconn.jdbc_target(a.database, SINK_PARAMS))}
    driver = "org.postgresql.Driver"
    username = {dbconn.hocon(dbconn.setting('TARGET_USER', 'postgres'))}
    password = {dbconn.hocon(dbconn.job_secret('TARGET_PASSWORD'))}
    generate_sink_sql = true
    database = "{a.database}"
    table = "public.${{table_name}}"
    # Every table exists already: Liquibase created Fineract's, prepare_target created the user datatables the way
    # Fineract does. A missing table is an error, not something for SeaTunnel to create with its own types.
    schema_save_mode = "ERROR_WHEN_SCHEMA_NOT_EXIST"
    # The target is emptied first (sql/prepare_target.sql, or the follow-up copy's deletes at CDC cutover).
    data_save_mode = "APPEND_DATA"
    # Only the follow-up copy at CDC cutover upserts (rows that changed since they were copied), by primary key,
    # in a job of its own (--mode upsert).
    enable_upsert = {"true" if upsert else "false"}
    batch_size = 5000
  }}
}}
"""
    out = ROOT / a.out
    if not copied:
        out.unlink(missing_ok=True)
        print(f"nothing to copy: {len(candidates)} tables, all empty on the source")
        return
    dbconn.write_private(out, conf)
    print(f"wrote {a.out}: {len(copied)} tables to copy, {len(candidates) - len(copied)} empty, "
          f"never copied: {sorted(t for t in tables if t.lower() in SKIP)}")


if __name__ == "__main__":
    main()
