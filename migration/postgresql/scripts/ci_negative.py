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
"""Check reconciliation failures on the disposable Compose databases after a successful offline copy."""

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import dbconn  # noqa: E402

DB = "fineract_default"
BEFORE = "out/negative/before"
AFTER = "out/negative/after"
SCHEMA = """
CREATE TABLE ci_client (id INTEGER PRIMARY KEY);
CREATE TABLE ci_payment (
    id INTEGER PRIMARY KEY, client_id INTEGER NOT NULL, posted DATE, memo VARCHAR(20)
);
CREATE TABLE ci_membership (group_id INTEGER, client_id INTEGER, PRIMARY KEY (group_id, client_id));
INSERT INTO ci_client VALUES (1), (2);
"""
ROWS = """
INSERT INTO ci_payment VALUES (1, 1, '2024-01-15', NULL), (2, 2, '2024-01-16', 'paid');
INSERT INTO ci_membership VALUES (10, 1), (20, 2);
"""
KEY = "ALTER TABLE ci_payment ADD CONSTRAINT ci_payment_client FOREIGN KEY (client_id) REFERENCES ci_client(id);"
ORPHAN = "UPDATE ci_payment SET client_id = 99 WHERE id = 1;"
CLIENT_DIFF = "differs: ('ci_payment', 'client_id')"
CASES = [
    ("swapped foreign keys", "UPDATE ci_payment SET client_id = 3 - client_id;", [CLIENT_DIFF]),
    ("shifted date", "UPDATE ci_payment SET posted = posted + 1 WHERE id = 1;",
     ["differs: ('ci_payment', 'posted')"]),
    ("SQL NULL versus text", "UPDATE ci_payment SET memo = 'NULL' WHERE id = 1;",
     ["differs: ('ci_payment', 'memo')"]),
    ("whole row only", "UPDATE ci_membership SET client_id = 3 - client_id;",
     ["differs: ('ci_membership', '(whole row)')"]),
    ("orphan", "SET session_replication_role = replica; " + ORPHAN,
     [CLIENT_DIFF, "ci_payment (client_id) -> ci_client: 1 rows, foreign key ci_payment_client"]),
]


def snapshot(server, directory, *options):
    subprocess.run([sys.executable, "-I", "scripts/snapshot.py", "--server", server, "--database", DB,
                    "--out", directory, *options], cwd=ROOT, check=True, stdout=subprocess.DEVNULL)


def compare(name, expected):
    snapshot("target", AFTER)
    result = subprocess.run([sys.executable, "-I", "scripts/compare.py", BEFORE, AFTER],
                            cwd=ROOT, text=True, stdout=subprocess.PIPE)
    differences = [line.strip().partition(" source=")[0] for line in result.stdout.splitlines()
                   if line[:1].isspace()]
    expected_exit = 1 if expected else 0
    if result.returncode != expected_exit or differences != expected:
        sys.exit(f"{name}: expected {expected}, got exit {result.returncode}\n{result.stdout}")
    print(f"OK: {name} (exit {result.returncode})", *differences, sep="\n  ", flush=True)
    return result.stdout


def check_savings_balance(target):
    account = target.value("SELECT id FROM m_savings_account WHERE account_balance_derived = 123.45;")
    if not account.isdecimal():
        sys.exit("Expected exactly one savings account with balance 123.45")
    try:
        target.run(f"UPDATE m_savings_account SET account_balance_derived = 123.46 WHERE id = {int(account)};")
        output = compare("savings balance 123.45 to 123.46", [
            "differs: ('m_savings_account', 'account_balance_derived')",
            f"differs: ('{account}',)",
        ])
        if "FAIL every decimal column" not in output or "FAIL savings balances" not in output:
            sys.exit(f"Expected both decimal and savings balance failures\n{output}")
    finally:
        target.run(f"UPDATE m_savings_account SET account_balance_derived = 123.45 WHERE id = {int(account)};")
    compare("restored savings balance", [])


def check_preflight(source, target):
    source.run(ORPHAN)
    target.run("INSERT INTO ci_client VALUES (100);")
    snapshot("source", BEFORE, "--keys-from", "target")
    result = subprocess.run(["scripts/copy_with_seatunnel.sh"], cwd=ROOT, text=True,
                            env={**os.environ, "DB": DB, "SOURCE_FOREIGN_KEYS_TSV": f"{BEFORE}/foreign_keys.tsv"},
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    reason = "1 rows of ci_payment (client_id) have no row in ci_client (foreign key ci_payment_client)"
    if result.returncode != 1 or reason not in result.stdout:
        sys.exit(f"Expected PostgreSQL-only key to stop the copy, exit {result.returncode}\n{result.stdout}")
    if target.value("SELECT COUNT(*) FROM ci_client WHERE id = 100;") != "1":
        sys.exit("Pre-flight failed after the target was emptied")
    print("OK: PostgreSQL-only foreign key stopped the copy before target preparation")


def main():
    source, target = dbconn.source(DB), dbconn.target(DB)
    if "pgmig-mariadb" not in source.client or "pgmig-postgres" not in target.client:
        sys.exit("Run only on the disposable migration CI containers")
    cleanup = "DROP TABLE IF EXISTS ci_membership, ci_payment, ci_client;"
    try:
        source.run(SCHEMA + ROWS)
        target.run(SCHEMA + KEY + ROWS)
        snapshot("source", BEFORE, "--keys-from", "target")
        compare("clean fixtures", [])
        check_savings_balance(target)
        for name, change, expected in CASES:
            target.run(change)
            compare(name, expected)
            target.run("DELETE FROM ci_membership; DELETE FROM ci_payment;" + ROWS)
        check_preflight(source, target)
    finally:
        try:
            target.run(cleanup)
        finally:
            source.run(cleanup)


if __name__ == "__main__":
    main()
