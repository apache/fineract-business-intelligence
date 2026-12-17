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
  check_foreign_keys.py --server source --database fineract_default --keys-from target

--keys-from target checks the source's rows against PostgreSQL's foreign keys: those are the keys checked after
the copy, and PostgreSQL may have a key the source doesn't. The copy scripts run it before copying.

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


def orphan_count_sql(quote, table, parent, columns, parent_columns, parent_missing=False):
    """SELECT the number of rows of table whose key (all columns not NULL) has no row in parent. parent_missing:
    the parent table isn't on this database, so every such row counts."""
    child_cols, parent_cols = columns.split(","), parent_columns.split(",")
    not_null = " AND ".join(f"c.{quote(c)} IS NOT NULL" for c in child_cols)
    if parent_missing:
        return f"SELECT COUNT(*) FROM {quote(table)} c WHERE {not_null};"
    match = " AND ".join(f"p.{quote(pc)} = c.{quote(c)}" for c, pc in zip(child_cols, parent_cols, strict=True))
    return (f"SELECT COUNT(*) FROM {quote(table)} c WHERE {not_null} "
            f"AND NOT EXISTS (SELECT 1 FROM {quote(parent)} p WHERE {match});")


SOURCE_TABLES = ("SELECT table_name FROM information_schema.tables "
                 "WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE';")


def foreign_keys(db: dbconn.Db) -> list[list[str]]:
    """[constraint, table, parent table, columns, parent columns] for every foreign key of db."""
    return db.rows(PG_KEYS if db.engine == "postgres" else MARIADB_KEYS)


def on_source(db: dbconn.Db, keys: list[list[str]]) -> list[list[str]]:
    """The target's keys with table names spelt as on the source (MariaDB's names keep their case, BATCH_*).
    Keys whose table the source doesn't have are left out: nothing of it is copied. A key whose parent table the
    source doesn't have is kept and marked (a sixth item, "parent_missing"): the copy empties that table on
    PostgreSQL, so every row with a key would miss its parent there."""
    names = {t.lower(): t for (t,) in db.rows(SOURCE_TABLES)}
    keys_on_source = []
    for n, t, p, c, pc in keys:
        if t.lower() not in names:
            continue
        if p.lower() in names:
            keys_on_source.append([n, names[t.lower()], names[p.lower()], c, pc])
        else:
            keys_on_source.append([n, names[t.lower()], p, c, pc, "parent_missing"])
    return keys_on_source


def orphans(db: dbconn.Db, keys: list[list[str]] | None = None) -> list[list[str]]:
    """[constraint, table, columns, parent table, rows without a parent] for every foreign key (of db, or the
    given keys)."""
    keys = foreign_keys(db) if keys is None else keys
    rows = []
    for i in range(0, len(keys), 50):
        chunk = keys[i:i + 50]
        counts = db.run("\n".join(orphan_count_sql(db.quote, t, p, c, pc, bool(missing))
                                   for _, t, p, c, pc, *missing in chunk)).split()
        if len(counts) != len(chunk):
            sys.exit("check_foreign_keys: unexpected number of result rows")
        for (name, t, parent, c, *_), n in zip(chunk, counts, strict=True):
            rows.append([name, t.lower(), c.lower(), parent.lower(), n])
    return rows


def keys_for(db: dbconn.Db, server: str, database: str, keys_from: str | None) -> list[list[str]] | None:
    """The keys to check on db: None for its own, else the target's, mapped to the source's names. (Only the
    target's keys can be checked on the other server: the source's would need the names mapped the other way.)"""
    if keys_from in (None, server):
        return None
    return on_source(db, foreign_keys(dbconn.Db(keys_from, database)))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--server", choices=["source", "target"], required=True)
    p.add_argument("--database", required=True)
    p.add_argument("--keys-from", choices=["target"],
                   help="check PostgreSQL's foreign keys (default: the --server's own)")
    a = p.parse_args()
    db = dbconn.Db(a.server, a.database)
    rows = orphans(db, keys_for(db, a.server, a.database, a.keys_from))
    bad = [r for r in rows if r[4] != "0"]
    for name, t, c, parent, n in bad:
        print(f"FAILED: {n} rows of {t} ({c}) have no row in {parent} (foreign key {name})")
    print(f"{len(rows)} foreign keys checked, {len(bad)} with rows that miss their parent")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
