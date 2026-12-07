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
"""Generate the SeaTunnel streaming job that keeps PostgreSQL in sync with MariaDB through the binlog (CDC).

The job first copies every table (snapshot) and then applies each change from MariaDB's binlog, while
Fineract keeps running on MariaDB. Every table is sorted into one of four groups:

  synced                 has a primary key: inserts, updates and deletes are applied by key
  synced with a key      no primary key, but a unique key that PostgreSQL has too: that key is declared
  copied at cutover      no key at all (updates and deletes can't be matched), or a column of MariaDB's
                         UUID type (unknown to SeaTunnel's MySQL catalog, and the CDC source has no
                         per-table query to read it as text): left out of the sync, copied by the batch
                         job at the start and their changes at cutover (<out-dir>/cdc-recopy-tables.txt,
                         scripts/cdc_followup.py)
  must stay empty        large-object (oid) columns on PostgreSQL, which SeaTunnel can't write
                         (<out-dir>/cdc-must-be-empty.txt, checked at cutover)

Plus the heartbeat table cdc_heartbeat.cdc_marker: the cutover writes a value into it on MariaDB and waits
until it arrives on PostgreSQL, to know the sync has caught up.
"""

import argparse
import sys
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
import dbconn  # noqa: E402
from gen_seatunnel_job import SINK_PARAMS, SKIP, check_target_and_list_objects  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
HEARTBEAT = "cdc_heartbeat.cdc_marker"


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--database", default="fineract_default")
    p.add_argument("--out", default="out/cdc-sync.conf")
    p.add_argument("--out-dir", default="out", help="where the table lists and source-objects.txt go")
    p.add_argument("--job-name", default="fineract-cdc-sync-fineract_default")
    p.add_argument("--server-ids", default="5400-5404", help="MariaDB replica ids, unique for each running sync")
    p.add_argument("--parallelism", type=int, default=2)
    p.add_argument("--checkpoint-ms", type=int, default=10000)
    a = p.parse_args()
    maria, pg = dbconn.source(a.database).rows, dbconn.target(a.database).rows

    tables = [r[0] for r in maria("SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE() "
                                  "AND table_type = 'BASE TABLE' ORDER BY table_name;") if r[0].lower() not in SKIP]
    pg_tables = {r[0] for r in pg("SELECT table_name FROM information_schema.tables "
                                  "WHERE table_schema = 'public' AND table_type = 'BASE TABLE';")}
    check_target_and_list_objects(maria, pg_tables, tables, a.out_dir)
    with_pk = {r[0] for r in maria("SELECT table_name FROM information_schema.table_constraints "
                                   "WHERE table_schema = DATABASE() AND constraint_type = 'PRIMARY KEY';")}
    unique = {}
    for t, _idx, cols in maria("SELECT table_name, index_name, GROUP_CONCAT(column_name ORDER BY seq_in_index) "
                              "FROM information_schema.statistics WHERE table_schema = DATABASE() AND non_unique = 0 "
                              "GROUP BY table_name, index_name ORDER BY table_name, index_name;"):
        unique.setdefault(t, []).append(cols.split(","))
    pg_unique = {}
    for t, cols in pg("SELECT c.conrelid::regclass::text, string_agg(a.attname, ',' ORDER BY k.n) FROM pg_constraint c "
                      "CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY k(attnum, n) "
                      "JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum "
                      "WHERE c.contype IN ('p', 'u') AND c.connamespace = 'public'::regnamespace GROUP BY c.oid;"):
        pg_unique.setdefault(t.strip('"').lower(), []).append(cols.lower().split(","))
    uuid_tables = {r[0] for r in maria("SELECT DISTINCT table_name FROM information_schema.columns "
                                       "WHERE table_schema = DATABASE() AND data_type = 'uuid';")}
    oid_tables = {r[0] for r in pg("SELECT DISTINCT table_name FROM information_schema.columns "
                                   "WHERE table_schema = 'public' AND data_type = 'oid';")}

    synced, declared, recopy, empty = [], {}, [], []
    for t in tables:
        if t.lower() in oid_tables:
            empty.append(t)
        elif t in uuid_tables:
            recopy.append(t)
        elif t in with_pk:
            synced.append(t)
        else:
            keys = [k for k in unique.get(t, []) if [c.lower() for c in k] in pg_unique.get(t.lower(), [])]
            if keys:
                synced.append(t)
                declared[t] = keys[0]
            else:
                recopy.append(t)

    names = ",\n".join(f'      "{a.database}.{t}"' for t in synced) + f',\n      "{HEARTBEAT}"'
    keys_conf = ",\n".join(
        f'      {{ table = "{a.database}.{t}", primaryKeys = [{", ".join(chr(34) + c + chr(34) for c in k)}] }}'
        for t, k in declared.items())

    conf = f"""# Generated by scripts/gen_seatunnel_cdc_job.py: {len(synced)} tables synced through the binlog,
# {len(recopy)} copied again at cutover (no key), {len(empty)} must stay empty (large objects on PostgreSQL).
env {{
  # The scripts find the running sync by this name (a job restored from a checkpoint gets a new id).
  job.name = "{a.job_name}"
  parallelism = {a.parallelism}
  job.mode = "STREAMING"
  checkpoint.interval = {a.checkpoint_ms}
}}

source {{
  MySQL-CDC {{
    plugin_output = "mariadb"
    # Same driver as the batch copy: SeaTunnel's MySQL connectors need MySQL Connector/J.
    base-url = "{dbconn.jdbc_source(a.database)}"
    username = "{dbconn.setting('CDC_USER', 'seatunnel_cdc')}"
    password = "{dbconn.setting('CDC_PASSWORD')}"
    database-names = ["{a.database}", "cdc_heartbeat"]
    table-names = [
{names}
    ]
    # Tables without a primary key but with a unique key that PostgreSQL has too.
    table-names-config = [
{keys_conf}
    ]
    # Copy everything first, then follow the binlog from the position the copy started at.
    startup.mode = "initial"
    # Each binlog reader registers with MariaDB like a replica, so it needs a server id no one else uses.
    server-id = "{a.server_ids}"
    server-time-zone = "UTC"
  }}
}}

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
    url = "{dbconn.jdbc_target(a.database, SINK_PARAMS)}"
    driver = "org.postgresql.Driver"
    username = "{dbconn.setting('TARGET_USER', 'postgres')}"
    password = "{dbconn.setting('TARGET_PASSWORD')}"
    generate_sink_sql = true
    database = "{a.database}"
    table = "public.${{table_name}}"
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    data_save_mode = "APPEND_DATA"
    # Changes are applied by key: insert or update (ON CONFLICT), delete by key. Replayed changes after a
    # restart from a checkpoint end in the same rows.
    enable_upsert = true
    batch_size = 1000
  }}
}}
"""
    out = ROOT / a.out
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(conf)
    (ROOT / a.out_dir).mkdir(parents=True, exist_ok=True)
    (ROOT / a.out_dir / "cdc-recopy-tables.txt").write_text("".join(t + "\n" for t in recopy))
    (ROOT / a.out_dir / "cdc-must-be-empty.txt").write_text("".join(t + "\n" for t in empty))
    print(f"wrote {out.relative_to(ROOT)}: {len(synced)} synced ({len(declared)} with a declared key: "
          f"{sorted(declared)}), copied at cutover: {recopy}, must stay empty: {empty}")


if __name__ == "__main__":
    main()
