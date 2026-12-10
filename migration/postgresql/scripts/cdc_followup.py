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
"""The tables the CDC sync can't follow, copied while the sync runs and caught up at cutover.

gen_seatunnel_cdc_job.py lists them in <out>/cdc-recopy-tables.txt. They used to be copied again in full at
cutover, which made the window grow with the database. Now cdc_start.sh records where each one stands
("mark"), copies it in full while Fineract keeps running, and cdc_cutover.sh copies only what changed since
the mark ("plan"):

  m_command                   primary key id; every write sets one of its timestamps (created_at,
                              updated_at, executed_at, approved_at, rejected_at), so rows with a new id or a
                              timestamp after the mark (less a margin for clock differences) are upserted
  m_trial_balance             no key; only inserted, one batch per new date: rows with created_date on or
                              after the last one at the mark (or none) are deleted on PostgreSQL and copied
  BATCH_JOB_EXECUTION_PARAMS  no key; written once per job execution: the same, by JOB_EXECUTION_ID
  any other                   copied again in full (small settings tables such as
                              c_external_service_properties, and two with only a unique key)

The cutover then checks that each table has the same number of rows on both sides (a row deleted on
MariaDB since the mark would not be caught otherwise) and copies the table again in full if not.

  cdc_followup.py mark --database DB --out-dir OUT   writes OUT/cdc-marks.json
  cdc_followup.py plan --database DB --out-dir OUT   writes OUT/cdc-followup-where.json (for gen_seatunnel_job.py)
                                                     and OUT/cdc-followup-delete.sql (run on PostgreSQL first)
"""

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / "scripts"))
import dbconn  # noqa: E402

MARGIN_SECONDS = 300
UPSERT = {"m_command": ("id", ["created_at", "updated_at", "executed_at", "approved_at", "rejected_at"])}
PARTITION = {"m_trial_balance": "created_date", "BATCH_JOB_EXECUTION_PARAMS": "JOB_EXECUTION_ID"}


def maria(db, sql):
    return dbconn.source(db).value(sql)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("command", choices=["mark", "plan"])
    p.add_argument("--database", default="fineract_default")
    p.add_argument("--out-dir", default="out")
    a = p.parse_args()
    out = ROOT / a.out_dir
    tables = (out / "cdc-recopy-tables.txt").read_text().split()

    if a.command == "mark":
        marks = {"utc": maria(a.database, f"SELECT UTC_TIMESTAMP(6) - INTERVAL {MARGIN_SECONDS} SECOND;")}
        for t in tables:
            if t in UPSERT:
                marks[t] = maria(a.database, f"SELECT COALESCE(MAX(`{UPSERT[t][0]}`), 0) FROM `{t}`;")
            elif t in PARTITION:
                marks[t] = maria(a.database, f"SELECT MAX(`{PARTITION[t]}`) FROM `{t}`;")
        (out / "cdc-marks.json").write_text(json.dumps(marks, indent=2) + "\n")
        print(f"marks: {marks}")
        return

    marks = json.loads((out / "cdc-marks.json").read_text())
    where, delete = {}, []
    for t in tables:
        pg_name = t.lower() if t.upper().startswith("BATCH_") else t
        if t in UPSERT and t in marks:
            key, stamps = UPSERT[t]
            changed = " OR ".join(f"`{c}` >= '{marks['utc']}'" for c in stamps)
            where[t] = {"where": f"`{key}` > {int(marks[t])} OR {changed}", "upsert": True}
        elif t in PARTITION and t in marks and marks[t] not in ("NULL", ""):
            col = PARTITION[t]
            where[t] = {"where": f"`{col}` >= '{marks[t]}' OR `{col}` IS NULL", "upsert": False}
            c = col.lower()
            delete.append(f'DELETE FROM "{pg_name}" WHERE "{c}" >= \'{marks[t]}\' OR "{c}" IS NULL;')
        else:
            where[t] = {"where": None, "upsert": False}
            delete.append(f'TRUNCATE "{pg_name}";')
    (out / "cdc-followup-where.json").write_text(json.dumps(where, indent=2) + "\n")
    (out / "cdc-followup-delete.sql").write_text("\n".join(delete) + "\n")
    for t, w in where.items():
        how = "all rows" if not w["where"] else ("upsert " if w["upsert"] else "") + "WHERE " + w["where"]
        print(f"     {t}: {how}")


if __name__ == "__main__":
    main()
