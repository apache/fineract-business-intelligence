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
"""Check that Fineract can do new work on the copied PostgreSQL database (or make traffic for a CDC sync).

Creates a client and renames it, takes a loan through apply, approve, disburse and a repayment (with
journal entries), deposits into a savings account, adds two rows to a copied datatable and deletes one,
and creates a new datatable with a row (deleted again). Every insert takes its id from a sequence that
the copy had to move past the copied ids, so a missed sequence shows up as a duplicate key error.
Afterwards it checks that the new ids follow the copied ones and that the new journal entries balance.

Usage: write_test.py [--target https://localhost:8444] [--database fineract_default]
Run it against the copy only, after compare_api.py (it changes the data). With --engine mariadb
--target https://localhost:8443 --no-ddl it is the traffic on MariaDB during a CDC sync: inserts,
updates and deletes, but no new tables.
"""

import argparse
import base64
import datetime
import json
import ssl
import sys
import urllib.error
import urllib.request
from pathlib import Path
from zoneinfo import ZoneInfo

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
import dbconn  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
CTX = ssl._create_unverified_context()
FMT = {"locale": "en", "dateFormat": "dd MMMM yyyy"}
TABLES = ["m_client", "m_loan", "m_loan_transaction", "m_savings_account_transaction", "acc_gl_journal_entry",
          "m_portfolio_command_source"]


class Api:
    def __init__(self, base, tenant):
        self.base, self.tenant = base + "/fineract-provider/api/v1/", tenant
        self.auth = "Basic " + base64.b64encode(b"mifos:password").decode()

    def call(self, method, path, body=None):
        req = urllib.request.Request(self.base + path, method=method, data=json.dumps(body).encode() if body else None,
                                     headers={"Authorization": self.auth, "Fineract-Platform-TenantId": self.tenant,
                                              "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, context=CTX, timeout=120) as r:
                return r.status, json.loads(r.read() or b"null")
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read() or b"null")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--target", default="https://localhost:8444")
    p.add_argument("--database", default="fineract_default")
    p.add_argument("--product", type=int, default=77, help="an active loan product with cash-based accounting")
    p.add_argument("--savings", type=int, default=6, help="an active savings account")
    p.add_argument("--engine", choices=["postgres", "mariadb", "mysql"], default="postgres",
                   help="the database behind --target (mariadb and mysql: the source, see SOURCE_ENGINE)")
    p.add_argument("--tenant", default="default", help="the tenant identifier the API calls use")
    p.add_argument("--time-zone", help="the tenant's time zone for business dates (default: from the tenant store)")
    p.add_argument("--no-ddl", action="store_true", help="don't create a datatable (no schema change)")
    p.add_argument("--datatable", default="m_loan_YGBJQ",
                   help="a copied multi-row loan datatable with a varchar column itsAString (the seed's)")
    a = p.parse_args()
    api = Api(a.target, a.tenant)

    side = dbconn.target if a.engine == "postgres" else dbconn.source
    db = side(a.database)
    zone = a.time_zone or side(dbconn.TENANT_STORE).value(
        f"SELECT timezone_id FROM tenants WHERE identifier = '{a.tenant.replace(chr(39), chr(39) * 2)}';")
    if not zone:
        sys.exit(f"FAILED: tenant {a.tenant} is not in {dbconn.TENANT_STORE}; pass --time-zone.")
    rows = db.rows

    q = db.quote
    tables = TABLES + [a.datatable]
    def max_ids():
        found = rows(" UNION ALL ".join(f"SELECT COALESCE(MAX(id), 0) FROM {q(t)}" for t in tables))
        return {t: r[0] for t, r in zip(tables, found, strict=True)}
    before = max_ids()
    today = datetime.datetime.now(ZoneInfo(zone)).strftime("%d %B %Y")  # the tenant's business date
    failed = 0

    def step(name, method, path, body=None, expect_ok=True):
        nonlocal failed
        status, res = api.call(method, path, body)
        ok = status < 400
        if ok != expect_ok:
            failed += 1
        msg = "" if ok else " " + "; ".join(x.get("developerMessage", "") for x in (res or {}).get("errors", [])) \
            or (res or {}).get("developerMessage", "")
        tag = "OK  " if ok == expect_ok else "FAIL"
        rid = res.get("resourceId") if ok and isinstance(res, dict) else None
        print(f"{tag} {name}: HTTP {status}{f' id {rid}' if rid else ''}{msg[:200]}")
        return res if ok else None

    client = step("create a client", "POST", "clients", {
        "officeId": 1, "legalFormId": 1, "firstname": "After", "lastname": "Migration", "active": True,
        "activationDate": today, **FMT})
    if not client:
        sys.exit(1)
    cid = client["clientId"]
    step("rename the client (an update)", "PUT", f"clients/{cid}", {"firstname": "Renamed", "lastname": "Migration"})

    _, t = api.call("GET", f"loans/template?templateType=individual&clientId={cid}&productId={a.product}")
    loan = step("apply for a loan", "POST", "loans", {
        "clientId": cid, "productId": a.product, "loanType": "individual", "principal": t["principal"],
        "loanTermFrequency": t["termFrequency"], "loanTermFrequencyType": t["termPeriodFrequencyType"]["id"],
        "numberOfRepayments": t["numberOfRepayments"], "repaymentEvery": t["repaymentEvery"],
        "repaymentFrequencyType": t["repaymentFrequencyType"]["id"],
        "interestRatePerPeriod": t["interestRatePerPeriod"],
        "amortizationType": t["amortizationType"]["id"], "interestType": t["interestType"]["id"],
        "interestCalculationPeriodType": t["interestCalculationPeriodType"]["id"],
        "transactionProcessingStrategyCode": t["transactionProcessingStrategyCode"],
        "expectedDisbursementDate": today, "submittedOnDate": today, **FMT})
    if loan:
        lid = loan["loanId"]
        step("approve the loan", "POST", f"loans/{lid}?command=approve", {"approvedOnDate": today, **FMT})
        step("disburse the loan", "POST", f"loans/{lid}?command=disburse",
             {"actualDisbursementDate": today, "transactionAmount": t["principal"], "paymentTypeId": 1, **FMT})
        step("repay 100", "POST", f"loans/{lid}/transactions?command=repayment",
             {"transactionDate": today, "transactionAmount": 100, "paymentTypeId": 1, **FMT})
        # The dropdown takes a code value id: one the datatable offers, else the id this seed's code has (36).
        _, dt = api.call("GET", f"datatables/{a.datatable}")
        offered = [v["id"] for c in dt["columnHeaderData"] if c["columnName"].endswith("_cd_itsADropdown")
                   for v in (c.get("columnValues") or [])]
        step(f"add a row to the copied datatable {a.datatable}", "POST", f"datatables/{a.datatable}/{lid}", {
            "itsAString": "moved", "itsANumber": 7, "itsABoolean": True, "itsADate": today, "itsADecimal": 1.5,
            "itsAText": f"written on {a.engine}", "TST_TST_TST_cd_itsADropdown": offered[0] if offered else 36, **FMT})
        extra = step("add a second row", "POST", f"datatables/{a.datatable}/{lid}", {"itsAString": "temporary", **FMT})
        if extra:
            step("delete the second row (a delete)", "DELETE", f"datatables/{a.datatable}/{lid}/{extra['resourceId']}")
        # The dropdown column points at code "TST_TST_TST", stored as "tst_tst_tst": MariaDB matches it
        # because it compares text case-insensitively, PostgreSQL doesn't, so the dropdown offers no choices.
        _, dt = api.call("GET", f"datatables/{a.datatable}")
        choices = [c.get("columnValues") for c in dt["columnHeaderData"]
                   if c["columnName"].endswith("_cd_itsADropdown")]
        print(f"     dropdown choices offered: {len(choices[0])} (2 on MariaDB, none on PostgreSQL, see the README)")

    step("deposit 50 into savings account", "POST", f"savingsaccounts/{a.savings}/transactions?command=deposit",
         {"transactionDate": today, "transactionAmount": 50, "paymentTypeId": 1, **FMT})
    if a.no_ddl:
        pass
    elif api.call("GET", "datatables/dt_after_move")[0] == 200:
        print("     dt_after_move exists from an earlier run, reusing it")
    if a.no_ddl:
        pass
    elif api.call("GET", "datatables/dt_after_move")[0] == 200 or step(
            "create a new datatable dt_after_move", "POST", "datatables", {
            "datatableName": "dt_after_move", "apptableName": "m_client", "entitySubType": "Person",
            "multiRow": True,
            "columns": [{"name": "remark", "type": "String", "length": 50, "mandatory": False},
                        {"name": "amount", "type": "Decimal", "mandatory": False}]}):
        step("add a row to it", "POST", f"datatables/dt_after_move/{cid}",
             {"remark": "ok", "amount": 2.5, "locale": "en"})
        _, back = api.call("GET", f"datatables/dt_after_move/{cid}")
        print(f"     read back: {back}")
        # Remove it again (also tests deleting on PostgreSQL), so a later copy into this database starts clean.
        for (owner,) in rows("SELECT DISTINCT client_id FROM dt_after_move"):  # this run's and earlier runs'
            step(f"delete its rows for client {owner}", "DELETE", f"datatables/dt_after_move/{owner}")
        step("delete the new datatable", "DELETE", "datatables/dt_after_move")

    after = max_ids()
    print("new ids follow the copied ones:")
    for table in tables:
        grew = int(after[table]) > int(before[table])
        print(f"     {table:32} {before[table]:>6} -> {after[table]:<6} {'' if grew else '(no new row)'}")
    # Only the new entries: the copied ones are already checked against the source by compare.py
    # (the seeded source itself is 4.22 out of balance on a few EUR loan transactions, and so is the copy).
    debit, credit = rows(f"SELECT COALESCE(SUM(CASE WHEN type_enum = 2 THEN amount END), 0), "
                         f"COALESCE(SUM(CASE WHEN type_enum = 1 THEN amount END), 0) FROM acc_gl_journal_entry "
                         f"WHERE id > {before['acc_gl_journal_entry']}")[0]
    balanced = debit == credit
    failed += not balanced
    print(f"{'OK  ' if balanced else 'FAIL'} new journal entries balance: debits {debit} = credits {credit}")
    print("RESULT:", "the copy takes new work" if not failed else f"{failed} steps failed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
