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
"""Stop unless the source and the target database were built by the same Fineract release (or develop build).

The copy needs the target schema, and the stock install that save_report_sql.sh reads the PostgreSQL report SQL
from, to come from the release that wrote the source. Fineract's own record of what it built is Liquibase's
history (databasechangelog): its changelog files are numbered in each folder, and a newer release or develop
build adds files with higher numbers. So the release is taken as the latest changelog file Liquibase ran in each
folder (tenant/parts, tenant/module/loan/parts, ...). Engine-specific indexes cannot identify a shared release.

  same_release.py --database fineract_default                   (the source and the target database of that name)
  same_release.py --source-database fineract_default --target-database fineract_default_rollback --target-server source

Prints the release of each side and exits 1 if they differ. snapshot.py writes the same list to
schema_version.tsv, so the reconciliation report records it and compare.py fails if it differs.
"""

import argparse
import sys
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
import dbconn  # noqa: E402


def schema_version(db: dbconn.Db) -> list[list[str]]:
    """[changelog folder, latest file Liquibase ran there] for the database, sorted by folder."""
    if db.engine == "postgres":
        names = db.rows("SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' "
                        "AND lower(table_name) = 'databasechangelog';")
    else:
        names = db.rows("SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE() "
                        "AND lower(table_name) = 'databasechangelog';")
    if not names:
        sys.exit(f"FAILED: {db.server} database {db.database} has no Liquibase history (databasechangelog): "
                 f"is it a Fineract database?")
    latest: dict[str, str] = {}
    for (filename,) in db.rows(f"SELECT DISTINCT filename FROM {db.quote(names[0][0])};"):
        # classpath:/db/changelog/tenant/parts/0042_x.xml and db/changelog/tenant/parts/0042_x.xml are the same file
        path = filename.split("db/changelog/", 1)[-1]
        # All changes in this file require the PostgreSQL context, even on the same develop build.
        if db.engine == "postgres" and path == "tenant/parts/0301_add_client_text_search_trigram_indexes.xml":
            continue
        folder, _, name = path.rpartition("/")
        if name > latest.get(folder, ""):
            latest[folder] = name
    return [[folder, latest[folder]] for folder in sorted(latest)]


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--database", help="the same name on both sides")
    p.add_argument("--source-database")
    p.add_argument("--target-database")
    p.add_argument("--source-server", choices=["source", "target"], default="source")
    p.add_argument("--target-server", choices=["source", "target"], default="target")
    a = p.parse_args()
    src_name, dst_name = a.source_database or a.database, a.target_database or a.database
    if not src_name or not dst_name:
        p.error("give --database, or --source-database and --target-database")
    src = dict(schema_version(dbconn.Db(a.source_server, src_name)))
    dst = dict(schema_version(dbconn.Db(a.target_server, dst_name)))
    diffs = [(f, src.get(f, "-"), dst.get(f, "-")) for f in sorted(set(src) | set(dst)) if src.get(f) != dst.get(f)]
    if diffs:
        print(f"FAILED: {src_name} ({a.source_server}) and {dst_name} ({a.target_server}) were built by different "
              f"Fineract releases or develop builds. Build the target with the release that wrote the source "
              f"(TARGET_SCHEMA_CMD, see the README). Latest Liquibase changelog per folder:")
        for folder, s, d in diffs:
            print(f"  {folder}: {a.source_server} {s}, {a.target_server} {d}")
        sys.exit(1)
    print(f"same Fineract release on both sides: latest of {len(src)} changelog folders the same "
          f"(tenant/parts: {src.get('tenant/parts', '-')})")


if __name__ == "__main__":
    main()
