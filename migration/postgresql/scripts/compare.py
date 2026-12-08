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
"""Compare two snapshots taken by snapshot.py (source before the copy, target after it).

Prints one line per check and every difference, and exits non-zero if anything differs.
Tables that are deliberately not copied are left out, and so are the report SQL columns, which the copy
replaces on purpose with the PostgreSQL SQL of the same release.

  compare.py out/before out/after [--report out/reconciliation.md]

--report also writes the result as a Markdown file to keep with the migration records: when and on what it
ran, a checksum of every snapshot file, every check and difference, and what is not checked.
"""

import argparse
import datetime
import hashlib
import json
import sys
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
NOT_COPIED = {"databasechangelog", "databasechangeloglock",
              "batch_job_seq", "batch_job_execution_seq", "batch_step_execution_seq"}
# Columns the copy replaces on purpose: the seeded reports' MySQL SQL becomes the PostgreSQL SQL of the release.
REPLACED = {("stretchy_report", "report_sql"), ("stretchy_parameter", "parameter_sql")}
# Tenant store: where each tenant's database is and how to log in to it differ on purpose (set for PostgreSQL).
REPLACED |= {("tenant_server_connections", c) for c in [
    "schema_server", "schema_server_port", "schema_username", "schema_password", "master_password_hash",
    "schema_connection_parameters", "readonly_schema_server", "readonly_schema_name", "readonly_schema_server_port",
    "readonly_schema_username", "readonly_schema_password", "readonly_schema_connection_parameters"]}
OUTPUT = []


def say(line=""):
    print(line)
    OUTPUT.append(line)


def read(path, skip_not_copied=True):
    lines = path.read_text(encoding="utf-8").splitlines()
    rows = [line.split("\t") for line in lines[1:]]
    return [r for r in rows if not (skip_not_copied and (r[0] in NOT_COPIED or tuple(r[:2]) in REPLACED))]


def num(v):
    return None if v == "null" else Decimal(v)


def same(a, b):
    """Values equal as numbers when both are numbers, otherwise as text."""
    try:
        return num(a) == num(b)
    except Exception:
        return a == b


def compare_keyed(name, src, dst, key_cols):
    s = {tuple(r[:key_cols]): r[key_cols:] for r in src}
    d = {tuple(r[:key_cols]): r[key_cols:] for r in dst}
    problems = []
    for k in sorted(set(s) | set(d)):
        if k not in d:
            problems.append(f"missing in target: {k}")
        elif k not in s:
            problems.append(f"only in target: {k} {d[k]}")
        elif len(s[k]) != len(d[k]) or not all(same(x, y) for x, y in zip(s[k], d[k], strict=True)):
            problems.append(f"differs: {k} source={s[k]} target={d[k]}")
    say(f"{'OK  ' if not problems else 'FAIL'} {name}: {len(s)} compared, {len(problems)} differences")
    for p in problems[:25]:
        say("       " + p)
    if len(problems) > 25:
        say(f"       ... and {len(problems) - 25} more")
    return not problems


def check_foreign_keys(dst_file, src_file):
    """Every row on the target has its parent (the copy loads without foreign-key checks). Not compared with the
    source: the engines name constraints differently."""
    rows = read(dst_file, skip_not_copied=False)
    bad = [r for r in rows if r[4] != "0"]
    say(f"{'OK  ' if not bad else 'FAIL'} foreign keys on the target, rows without their parent row: "
        f"{len(rows)} checked, {len(bad)} with missing parents")
    src_rows = read(src_file, skip_not_copied=False) if src_file.exists() else []
    src_bad = {(r[1], r[2]) for r in src_rows if r[4] != "0"}
    for name, table, columns, parent, n in bad[:25]:
        note = " (also on the source)" if (table, columns) in src_bad else ""
        say(f"       {table} ({columns}) -> {parent}: {n} rows, foreign key {name}{note}")
    if len(bad) > 25:
        say(f"       ... and {len(bad) - 25} more")
    return not bad


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("source")
    p.add_argument("target")
    p.add_argument("--report", help="also write the result to this Markdown file")
    a = p.parse_args()
    src, dst = ROOT / a.source, ROOT / a.target

    ok = True
    # name, file, number of key columns, skip the tables that aren't copied
    checks = [("same Fineract release (latest Liquibase changelog per folder)", "schema_version.tsv", 1, False),
              ("row counts per table", "row_counts.tsv", 1, True),
              ("every decimal column (sum, sum weighted by id)", "decimal_sums.tsv", 2, True),
              ("every date/time column (count, sum in UTC, sum weighted by id)", "date_sums.tsv", 2, True),
              ("every TIME column (count, sum, sum weighted by id)", "time_sums.tsv", 2, True),
              ("every other column (count, checksum of id and value)", "content_sums.tsv", 2, True),
              ("trial balance per GL account", "trial_balance.tsv", 2, False),
              ("loan balances", "loans.tsv", 1, False),
              ("savings balances", "savings.tsv", 1, False),
              ("tenants (name, time zone, country, joined)", "tenants.tsv", 1, False),
              ("tenant connection pool settings", "tenant_connections.tsv", 1, False),
              ("OIDC settings per tenant", "oidc.tsv", 1, False)]
    ran = []
    for name, file, keys, skip in checks:
        if (src / file).exists() or (dst / file).exists():
            if not ((src / file).exists() and (dst / file).exists()):
                say(f"FAIL {name}: {file} is missing on one side (take both snapshots with the same snapshot.py)")
                ok = False
                continue
            ok &= compare_keyed(name, read(src / file, skip), read(dst / file, skip), keys)
            ran.append(file)
    if (dst / "foreign_keys.tsv").exists():
        ok &= check_foreign_keys(dst / "foreign_keys.tsv", src / "foreign_keys.tsv")
        ran.append("foreign_keys.tsv")
    say("RESULT: " + ("everything matches" if ok else "DIFFERENCES FOUND"))
    if a.report:
        write_report(ROOT / a.report, src, dst, ran, ok)
    sys.exit(0 if ok else 1)


def write_report(path, src, dst, files, ok):
    def summary(d):
        f = d / "summary.json"
        return json.loads(f.read_text()) if f.exists() else {}
    s, d = summary(src), summary(dst)
    lines = [
        "# Reconciliation report", "",
        f"- Written: {datetime.datetime.now(datetime.UTC):%Y-%m-%d %H:%M:%S} UTC",
        f"- Source snapshot: `{src.relative_to(ROOT)}` ({s.get('engine', '?')}, database `{s.get('database', '?')}`)",
        f"- Target snapshot: `{dst.relative_to(ROOT)}` ({d.get('engine', '?')}, database `{d.get('database', '?')}`)",
        f"- Result: **{'everything matches' if ok else 'DIFFERENCES FOUND'}**", "",
        "## Checks", "", "```", *OUTPUT, "```", "",
        "## Snapshot files (SHA-256)", "",
    ]
    for side in (src, dst):
        for f in ["summary.json"] + files:
            if (side / f).exists():
                digest = hashlib.sha256((side / f).read_bytes()).hexdigest()
                lines.append(f"- `{(side / f).relative_to(ROOT)}` {digest}")
    lines += ["", "## Not compared, or handled by hand", "",
              "- Tables not copied on purpose: " + ", ".join(sorted(NOT_COPIED)) + " (the target keeps its own"
              " Liquibase history; Spring Batch's sequence tables become PostgreSQL sequences).",
              "- Report SQL (`stretchy_report.report_sql`, `stretchy_parameter.parameter_sql`): replaced with the"
              " PostgreSQL SQL of a fresh install of the same release (out/pg-report-sql-fixups.sql); reports users"
              " wrote themselves are listed in out/reports-to-rewrite.txt and need rewriting by hand.",
              "- Large-object tables (oauth tokens, credit reports): must be empty; the copy stops otherwise.",
              "- Tenant connection host, user and password: set for PostgreSQL, not copied.",
              "- Views, routines, triggers and events on the source: listed in out/source-objects.txt, not copied.",
              "- Text that only matches without case (codes, usernames): see the README, phase 4.",
              ""]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines))
    print(f"wrote {path.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
