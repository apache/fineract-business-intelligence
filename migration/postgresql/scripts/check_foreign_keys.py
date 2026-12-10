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
"""Count the rows whose parent row is missing, for every foreign key of a Fineract database.

The copy loads PostgreSQL with session_replication_role=replica, and the rollback loads MariaDB with
FOREIGN_KEY_CHECKS=0, so that tables can load in any order: then nothing checks the foreign keys while loading,
and a row whose parent is missing would load without an error. This checks them afterwards. A row with a NULL in
any column of the key needs no parent (MATCH SIMPLE, as on both engines).

  check_foreign_keys.py --server target --database fineract_default   (PostgreSQL)
  check_foreign_keys.py --server source --database fineract_default   (MariaDB or MySQL)

Prints every foreign key with rows that miss their parent and exits 1 if there is any. snapshot.py writes the
same counts to foreign_keys.tsv, and compare.py fails the reconciliation if any count on the target is not 0.
"""

import argparse
import sys
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
import dbconn  # noqa: E402

PG_KEYS = """
SELECT c.conname, cl.relname, pl.relname,
       string_agg(a.attname, ',' ORDER BY k.ord), string_agg(pa.attname, ',' ORDER BY k.ord)
FROM pg_constraint c
JOIN pg_namespace n ON n.oid = c.connamespace
JOIN pg_class cl ON cl.oid = c.conrelid
JOIN pg_class pl ON pl.oid = c.confrelid
CROSS JOIN LATERAL unnest(c.conkey, c.confkey) WITH ORDINALITY AS k(child, parent, ord)
JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.child
JOIN pg_attribute pa ON pa.attrelid = c.confrelid AND pa.attnum = k.parent
WHERE c.contype = 'f' AND n.nspname = 'public'
GROUP BY c.conname, cl.relname, pl.relname
ORDER BY 2, 1;
"""
MARIADB_KEYS = """
SELECT constraint_name, table_name, referenced_table_name,
       GROUP_CONCAT(column_name ORDER BY ordinal_position),
       GROUP_CONCAT(referenced_column_name ORDER BY ordinal_position)
FROM information_schema.key_column_usage
WHERE table_schema = DATABASE() AND referenced_table_name IS NOT NULL
GROUP BY constraint_name, table_name, referenced_table_name
ORDER BY 2, 1;
"""


def orphan_count_sql(quote, table, parent, columns, parent_columns):
    """SELECT the number of rows of table whose key (all columns not NULL) has no row in parent."""
    child_cols, parent_cols = columns.split(","), parent_columns.split(",")
    not_null = " AND ".join(f"c.{quote(c)} IS NOT NULL" for c in child_cols)
    match = " AND ".join(f"p.{quote(pc)} = c.{quote(c)}" for c, pc in zip(child_cols, parent_cols, strict=True))
    return (f"SELECT COUNT(*) FROM {quote(table)} c WHERE {not_null} "
            f"AND NOT EXISTS (SELECT 1 FROM {quote(parent)} p WHERE {match});")


def orphans(db: dbconn.Db) -> list[list[str]]:
    """[constraint, table, columns, parent table, rows without a parent] for every foreign key."""
    keys = db.rows(PG_KEYS if db.engine == "postgres" else MARIADB_KEYS)
    rows = []
    for i in range(0, len(keys), 50):
        chunk = keys[i:i + 50]
        counts = db.run("\n".join(orphan_count_sql(db.quote, t, p, c, pc) for _, t, p, c, pc in chunk)).split()
        if len(counts) != len(chunk):
            sys.exit("check_foreign_keys: unexpected number of result rows")
        for (name, t, parent, c, _), n in zip(chunk, counts, strict=True):
            rows.append([name, t.lower(), c.lower(), parent.lower(), n])
    return rows


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--server", choices=["source", "target"], required=True)
    p.add_argument("--database", required=True)
    a = p.parse_args()
    rows = orphans(dbconn.Db(a.server, a.database))
    bad = [r for r in rows if r[4] != "0"]
    for name, t, c, parent, n in bad:
        print(f"FAILED: {n} rows of {t} ({c}) have no row in {parent} (foreign key {name})")
    print(f"{len(rows)} foreign keys checked, {len(bad)} with rows that miss their parent")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
