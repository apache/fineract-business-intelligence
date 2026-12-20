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
"""Ask Fineract on MariaDB and Fineract on the PostgreSQL copy the same questions and diff the answers.

Calls the same read-only API endpoints on both instances (reference data, every client, group, loan
with its schedule and transactions, savings/deposit/share account, journal entries, datatable rows and
every seeded report) and compares the JSON. The ids come from the MariaDB source, so anything missing
on the copy shows up too. A list whose items are equal but in a different order is reported apart
(MariaDB and PostgreSQL return rows of a query without ORDER BY in different orders).

Usage: compare_api.py [--source https://localhost:8443] [--target https://localhost:8444] [--out out/api-compare]
Both instances should run with scheduled jobs off, so nothing changes while they are compared.
"""

import argparse
import base64
import json
import re
import ssl
import sys
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
import dbconn  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
API = "/fineract-provider/api/v1/"
CTX = ssl._create_unverified_context()  # Fineract's default self-signed certificate
REPORT_PARAMS = {
    "officeId": "1", "currencyId": "-1", "fundId": "-1", "loanOfficerId": "-1", "loanProductId": "-1",
    "loanPurposeId": "-1", "parType": "1", "obligDateType": "1", "savingsProductId": "-1", "clientId": "-1",
    "groupId": "-1", "loanId": "-1", "savingsId": "-1", "savingsTransactionId": "-1", "loanType": "-1",
    "subStatus": "100", "accountNo": "000000001", "centerId": "1", "GLAccountNO": "-1", "cycleX": "1",
    "cycleY": "10", "fromX": "1", "toY": "1000", "overdueX": "1", "overdueY": "1000", "transactionId": "1",
    "asOn": "2026-11-27", "startDate": "2020-01-01", "endDate": "2030-12-31",
}


def maria(e, sql):
    """Rows from the source database (e is its name)."""
    return dbconn.source(e).rows(sql)


def ids(e, sql):
    return [r[0] for r in maria(e, sql)]


def endpoints(e):
    """(group, path) pairs; the group is used for the summary."""
    eps = [("reference data", p) for p in [
        "offices", "staff?status=all", "users", "roles", "permissions", "codes", "configurations", "currencies",
        "charges", "funds", "paymenttypes", "loanproducts", "savingsproducts", "fixeddepositproducts",
        "recurringdepositproducts", "products/share", "glaccounts", "glclosures", "accountingrules",
        "financialactivityaccounts", "provisioningcriteria", "holidays?officeId=1", "workingdays", "datatables",
        "reports", "jobs", "hooks", "taxes/component", "taxes/group", "floatingrates", "delinquency/buckets",
        "delinquency/ranges", "collateral-management", "provisioningentries",
    ]]
    eps += [("reference data", f"codes/{i}/codevalues") for i in ids(e, "SELECT id FROM m_code ORDER BY id;")]
    eps += [("reference data", f"roles/{i}/permissions") for i in ids(e, "SELECT id FROM m_role ORDER BY id;")]
    eps += [("lists", p) for p in [
        "clients?limit=100000&orderBy=id&sortOrder=ASC", "groups?limit=100000&orderBy=id&sortOrder=ASC",
        "centers?limit=100000&orderBy=id&sortOrder=ASC", "loans?limit=100000&orderBy=id&sortOrder=ASC",
        "savingsaccounts?limit=100000&orderBy=id&sortOrder=ASC",
        "accounttransfers?limit=100000&orderBy=id&sortOrder=ASC",
        "journalentries?limit=100000&orderBy=id&sortOrder=ASC",
        "audits?paged=true&limit=100000&orderBy=id&sortOrder=ASC",
    ]]
    for i in ids(e, "SELECT id FROM m_client ORDER BY id;"):
        eps += [("clients", f"clients/{i}"), ("clients", f"clients/{i}/accounts")]
    eps += [("groups/centers", f"groups/{i}?associations=all") for i in
            ids(e, "SELECT id FROM m_group WHERE level_id = 2 ORDER BY id;")]
    eps += [("groups/centers", f"centers/{i}?associations=all") for i in
            ids(e, "SELECT id FROM m_group WHERE level_id = 1 ORDER BY id;")]
    eps += [("loans", f"loans/{i}?associations=all") for i in ids(e, "SELECT id FROM m_loan ORDER BY id;")]
    kinds = {"100": "savingsaccounts", "200": "fixeddepositaccounts", "300": "recurringdepositaccounts"}
    for i, kind in maria(e, "SELECT id, deposit_type_enum FROM m_savings_account ORDER BY id;"):
        eps.append(("savings/deposits", f"{kinds[kind]}/{i}?associations=all"))
    eps += [("shares", f"accounts/share/{i}") for i in ids(e, "SELECT id FROM m_share_account ORDER BY id;")]

    for table, app_table in maria(e, "SELECT registered_table_name, application_table_name FROM x_registered_table;"):
        fk = ids(e, f"SELECT column_name FROM information_schema.key_column_usage WHERE table_schema = DATABASE() "
                    f"AND table_name = '{table}' AND referenced_table_name = '{app_table}';")[0]
        eps += [("datatables", f"datatables/{urllib.parse.quote(table)}/{i}")
                for i in ids(e, f"SELECT DISTINCT `{fk}` FROM `{table}` ORDER BY 1;")]

    # Fineract only accepts the parameters registered for a report; a report with none registered gets
    # the ${...} placeholders of its SQL (except the ones Fineract fills in itself).
    registered = defaultdict(set)
    for name, var in maria(e, "SELECT r.report_name, p.parameter_variable FROM stretchy_report r "
                              "JOIN stretchy_report_parameter rp ON rp.report_id = r.id "
                              "JOIN stretchy_parameter p ON p.id = rp.parameter_id "
                              "WHERE p.parameter_variable IS NOT NULL;"):
        registered[name].add(var)
    # (the client escapes newlines and tabs inside values in batch mode, so each report is one line)
    sql = {r[0]: r[1] if len(r) > 1 else "" for r in maria(e, "SELECT report_name, report_sql FROM stretchy_report;")}
    automatic = {"currentUserHierarchy", "userId", "isSelfServiceUser"}
    for name in ids(e, "SELECT report_name FROM stretchy_report ORDER BY id;"):
        variables = registered[name] or set(re.findall(r"\$\{(\w+)\}", sql.get(name, ""))) - automatic
        params = "".join(f"&R_{v}={REPORT_PARAMS.get(v, '1')}" for v in sorted(variables))
        eps.append(("reports", f"runreports/{urllib.parse.quote(name)}?genericResultSet=true{params}"))
    return eps


def get(base, auth, path):
    req = urllib.request.Request(base + API + path, headers={
        "Authorization": auth, "Fineract-Platform-TenantId": "default", "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, context=CTX, timeout=120) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as err:
        body = err.read()
        try:
            body = json.loads(body)
        except ValueError:
            body = body.decode(errors="replace")[:500]
        return err.code, body


def canon(v):
    return json.dumps(v, sort_keys=True)


def diff(a, b, path="", out=None):
    """Differences between two JSON values as (path, kind, source, target); kind is 'order' or 'value'."""
    out = [] if out is None else out
    if isinstance(a, dict) and isinstance(b, dict):
        for k in sorted(set(a) | set(b)):
            if k not in b:
                out.append((f"{path}.{k}", "value", a[k], "<missing>"))
            elif k not in a:
                out.append((f"{path}.{k}", "value", "<missing>", b[k]))
            else:
                diff(a[k], b[k], f"{path}.{k}", out)
    elif isinstance(a, list) and isinstance(b, list):
        if canon(a) == canon(b):
            return out
        if len(a) == len(b) and sorted(map(canon, a)) == sorted(map(canon, b)):
            out.append((path + "[]", "order", len(a), len(b)))
        elif len(a) == len(b):
            for i, (x, y) in enumerate(zip(a, b, strict=False)):
                diff(x, y, f"{path}[{i}]", out)
        else:
            out.append((path + "[]", "value", f"{len(a)} items", f"{len(b)} items"))
    elif a != b and not (isinstance(a, (int, float)) and isinstance(b, (int, float)) and float(a) == float(b)):
        out.append((path, "value", a, b))
    return out


def plain(v):
    """Numbers compared by value (5000.0 and 5000.000000 are the same amount)."""
    if isinstance(v, (int, float)) or (isinstance(v, str) and re.fullmatch(r"-?\d+\.\d+", v)):
        return format(Decimal(str(v)).normalize(), "f")
    return v


def normalize(path, body):
    """Differences every PostgreSQL install of Fineract has, whatever the data: (rule, comparable body) or None."""
    if path.startswith("runreports/") and isinstance(body, dict) and "columnHeaders" in body:
        # PostgreSQL folds unquoted column aliases to lower case and names its own types (NUMERIC, TEXT,
        # BIGSERIAL); report SQL without ORDER BY returns rows in another order.
        return ("report: lower-case column names, database type names, row order", {
            "columns": [h["columnName"].lower() for h in body["columnHeaders"]],
            "rows": sorted(canon([plain(v) for v in r["row"]]) for r in body.get("data", []))})
    if path == "datatables" and isinstance(body, list):
        return ("datatable metadata: database type names and lengths", [
            {**t, "columnHeaderData": [{k: v for k, v in c.items() if k not in ("columnType", "columnLength")}
                                       for c in t.get("columnHeaderData", [])]} for t in body])
    return None


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--source", default="https://localhost:8443")
    p.add_argument("--database", default="fineract_default", help="the source database the ids are read from")
    p.add_argument("--target", default="https://localhost:8444")
    p.add_argument("--fresh", help="optional Fineract on a fresh PostgreSQL install of the same release: a call that "
                                   "fails on the copy is tried there, to tell copy problems from PostgreSQL ones")
    p.add_argument("--out", default="out/api-compare")
    p.add_argument("--user", default="mifos")
    p.add_argument("--password", default="password")
    a = p.parse_args()
    e = a.database
    auth = "Basic " + base64.b64encode(f"{a.user}:{a.password}".encode()).decode()
    eps = endpoints(e)

    def both(item):
        group, path = item
        return group, path, get(a.source, auth, path), get(a.target, auth, path)

    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(both, eps))

    stats = defaultdict(lambda: defaultdict(int))
    details = []
    for group, path, (s_status, s_body), (t_status, t_body) in results:
        st = stats[group]
        st["calls"] += 1
        if s_status != t_status:
            fresh = get(a.fresh, auth, path)[0] if a.fresh and t_status >= 400 else None
            st["fail on a fresh PostgreSQL install too" if fresh == t_status else "status differs"] += 1
            details.append({"path": path, "source_status": s_status, "target_status": t_status,
                            "fresh_postgresql_status": fresh,
                            "source": s_body if s_status >= 400 else "...",
                            "target": t_body if t_status >= 400 else "..."})
            continue
        if s_status >= 400:
            st["same error on both"] += 1
            details.append({"path": path, "both_status": s_status, "error": s_body})
            continue
        d = diff(s_body, t_body)
        kinds = {k for _, k, _, _ in d}
        rule = normalize(path, s_body) if "value" in kinds else None
        if not d:
            result = "same"
        elif kinds == {"order"}:
            result = "same, list order differs"
        elif rule and not diff(rule[1], normalize(path, t_body)[1]):
            result = f"same apart from {rule[0]}"
        else:
            result = "values differ"
        st[result] += 1
        if d:
            details.append({"path": path, "result": result, "differences": [
                {"at": at, "kind": k, "source": sv, "target": tv} for at, k, sv, tv in d[:50]]})

    out = ROOT / a.out
    out.mkdir(parents=True, exist_ok=True)
    (out / "details.json").write_text(json.dumps(details, indent=2, default=str) + "\n")
    print(f"{len(results)} API calls on each side")
    bad = 0
    for group, st in stats.items():
        bad += st["status differs"] + st["values differ"]
        rest = ", ".join(f"{v} {k}" for k, v in st.items() if k != "calls" and v)
        print(f"  {group:18} {st['calls']:5} calls: {rest}")
    for x in details:
        if x.get("result") == "values differ" or (
                "source_status" in x and x.get("fresh_postgresql_status") != x["target_status"]):
            print(f"  differs: {urllib.parse.unquote(x['path'].split('?')[0])}")
    print(f"details: {(out / 'details.json').relative_to(ROOT)}")
    print("RESULT:", "same answers" if not bad else f"{bad} calls answer differently")
    sys.exit(0 if not bad else 1)


if __name__ == "__main__":
    main()
