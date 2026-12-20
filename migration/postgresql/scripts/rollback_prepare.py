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
"""Checks and inputs for a rollback after go-live (scripts/rollback_to_mariadb.sh), before anything is copied.

  1. Values that differ only by case. MariaDB's collation compares text without case (and without accents), so
     two values PostgreSQL keeps apart, such as usernames "Bob" and "bob", break a unique key on MariaDB.
     Every unique key of the MariaDB target with text columns is checked on PostgreSQL (case only: values that
     differ only by accents are not found here, and the copy stops on them with a duplicate-key error).
  2. User datatables. They are created on the target with the DDL of the old MariaDB database (the one the
     move started from), so a datatable created or changed on PostgreSQL after go-live stops the rollback:
     create it on MariaDB by hand first (not scripted).
  3. Report SQL. The copy brings PostgreSQL SQL back; each report gets back the MySQL SQL it had in the old
     MariaDB database (the bank's own edits included), else the stock SQL of the release (from the empty
     target). Reports created on PostgreSQL after go-live are listed: their SQL needs rewriting for MySQL.

Writes <out-dir>/rollback-datatables.sql, <out-dir>/rollback-report-sql.json and
<out-dir>/rollback-reports-to-rewrite.txt.
Usage: rollback_prepare.py --source <PostgreSQL db> --old <old MariaDB db> --target <empty MariaDB db> --out-dir DIR
"""

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / "scripts"))
import dbconn  # noqa: E402

TEXT = {"char", "varchar", "tinytext", "text", "mediumtext", "longtext"}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--source", required=True)
    p.add_argument("--old", required=True)
    p.add_argument("--target", required=True)
    p.add_argument("--out-dir", required=True)
    a = p.parse_args()
    out = ROOT / a.out_dir
    out.mkdir(parents=True, exist_ok=True)

    pg = dbconn.target(a.source).rows

    def maria(db, sql, raw=False):
        return dbconn.source(db).run(sql, raw)

    problems = []

    # 1. case-only duplicates under the target's unique keys
    keys = {}
    for t, idx, col, dt in (line.split("\t") for line in maria(a.target, """
            SELECT s.table_name, s.index_name, s.column_name, c.data_type FROM information_schema.statistics s
            JOIN information_schema.columns c ON c.table_schema = s.table_schema AND c.table_name = s.table_name
             AND c.column_name = s.column_name
            WHERE s.table_schema = DATABASE() AND s.non_unique = 0 ORDER BY s.table_name, s.index_name, s.seq_in_index;
            """).splitlines()):
        keys.setdefault((t, idx), []).append((col, dt))
    pg_tables = {r[0] for r in pg("SELECT table_name FROM information_schema.tables WHERE table_schema = 'public';")}
    checked = 0
    for (t, idx), cols in keys.items():
        if not any(dt in TEXT for _, dt in cols):
            continue
        pt = t.lower() if t.lower() in pg_tables else t
        if pt not in pg_tables:
            continue
        def name(c, pt=pt, t=t):
            return c.lower() if pt != t else c
        exprs = ", ".join(f'lower("{name(c)}"::text)' if dt in TEXT else f'"{name(c)}"' for c, dt in cols)
        not_null = " AND ".join(f'"{c.lower() if pt != t else c}" IS NOT NULL' for c, _ in cols)  # NULLs never clash
        rows = pg(f'SELECT {exprs}, count(*) FROM "{pt}" WHERE {not_null} '
                  f'GROUP BY {exprs} HAVING count(*) > 1 LIMIT 5;')
        checked += 1
        for r in rows:
            problems.append(f"{t} ({idx}): {r[-1]} rows that differ only by case: {r[:-1]}")
    print(f"case-only duplicates: {checked} unique keys with text checked")

    # 2. datatables: DDL from the old MariaDB database
    dts = [r[0] for r in pg("SELECT registered_table_name FROM x_registered_table ORDER BY 1;")]
    old_tables = set(maria(a.old, "SELECT table_name FROM information_schema.tables "
                                  "WHERE table_schema = DATABASE();").split())
    ddl = []
    for t in dts:
        if t not in old_tables:
            problems.append(f"datatable {t} was created on PostgreSQL after go-live: create it on MariaDB first")
            continue
        old_cols = maria(a.old, f"SELECT column_name FROM information_schema.columns WHERE table_schema = DATABASE() "
                                f"AND table_name = '{t}' ORDER BY column_name;").split()
        new_cols = sorted(r[0] for r in pg(f"SELECT column_name FROM information_schema.columns "
                                           f"WHERE table_schema = 'public' AND table_name = '{t}';"))
        if sorted(c.lower() for c in old_cols) != sorted(c.lower() for c in new_cols):
            problems.append(f"datatable {t} has other columns on PostgreSQL than on the old MariaDB: "
                            f"change it on MariaDB first")
            continue
        create = maria(a.old, f"SHOW CREATE TABLE `{t}`;", raw=True).split("\t", 1)[1].strip()
        ddl.append(f"DROP TABLE IF EXISTS `{t}`;\n{create};")
    (out / "rollback-datatables.sql").write_text("SET FOREIGN_KEY_CHECKS = 0;\n" + "\n".join(ddl) + "\n")
    print(f"datatables: {len(ddl)} of {len(dts)} taken from {a.old}")

    # 3. report SQL: the old database's, else stock; PostgreSQL-only reports listed
    def reports(db):
        out = maria(db, "SELECT JSON_OBJECT('kind', 'report', 'id', id, 'name', report_name, 'sql', report_sql) "
                        "FROM stretchy_report UNION ALL SELECT JSON_OBJECT('kind', 'parameter', 'id', id, 'name', "
                        "parameter_name, 'sql', parameter_sql) FROM stretchy_parameter;", raw=True)
        return {(r["kind"], r["id"], r["name"]): r["sql"] for r in map(json.loads, out.splitlines())}
    old, stock = reports(a.old), reports(a.target)
    fixups, rewrite = [], []
    on_pg = [("report", int(i), n) for i, n in pg("SELECT id, report_name FROM stretchy_report ORDER BY id;")] + \
            [("parameter", int(i), n) for i, n in pg("SELECT id, parameter_name FROM stretchy_parameter ORDER BY id;")]
    for k in on_pg:
        if k in old:
            fixups.append({"kind": k[0], "id": k[1], "name": k[2], "sql": old[k], "from": a.old})
        elif k in stock:
            fixups.append({"kind": k[0], "id": k[1], "name": k[2], "sql": stock[k], "from": "stock"})
        elif k[0] == "report":
            rewrite.append(f"{k[1]} {k[2]}")
    (out / "rollback-report-sql.json").write_text(json.dumps(fixups, indent=1) + "\n")
    (out / "rollback-reports-to-rewrite.txt").write_text("".join(r + "\n" for r in rewrite))
    print(f"report SQL: {sum(f['from'] != 'stock' for f in fixups)} from {a.old}, "
          f"{sum(f['from'] == 'stock' for f in fixups)} stock, {len(rewrite)} to rewrite by hand")

    if problems:
        print("FAILED: fix these on PostgreSQL or MariaDB first:\n  " + "\n  ".join(problems))
        sys.exit(1)


if __name__ == "__main__":
    main()
