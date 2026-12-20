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
"""Run scheduled jobs on the copy and check they finish.

Fineract's jobs run on Spring Batch, whose ids come from the three sequences the copy set from
MariaDB's BATCH_*_SEQ tables. Runs a few jobs by hand (including Loan COB), waits for them, and checks
each finished successfully with new Spring Batch ids after the copied ones.

Usage: jobs_test.py --target <Fineract on a clone of the copy, with scheduled jobs on> --database <its database>
"""

import argparse
import base64
import json
import ssl
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / "scripts"))
import dbconn  # noqa: E402

CTX = ssl._create_unverified_context()
JOBS = ["LA_ARAG", "TBL_UDET", "LA_ECOB"]  # Update Loan Arrears Ageing, Update Trial Balance Details, Loan COB


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--target", default="https://localhost:8444")
    p.add_argument("--database", default="fineract_default")
    a = p.parse_args()
    base = a.target + "/fineract-provider/api/v1/"
    headers = {"Authorization": "Basic " + base64.b64encode(b"mifos:password").decode(),
               "Fineract-Platform-TenantId": "default", "Content-Type": "application/json"}

    def call(method, path):
        req = urllib.request.Request(base + path, method=method, headers=headers,
                                     data=b"{}" if method == "POST" else None)
        with urllib.request.urlopen(req, context=CTX, timeout=120) as r:
            return json.loads(r.read() or b"null")

    def last_run(job):
        history = call("GET", f"jobs/{job['jobId']}/runhistory?limit=1&orderBy=id&sortOrder=DESC")
        return (history.get("pageItems") or [{}])[0]

    def batch_ids():
        return dbconn.target(a.database).value(
            "SELECT (SELECT MAX(job_instance_id) FROM batch_job_instance), (SELECT MAX(job_execution_id) FROM "
            "batch_job_execution), (SELECT MAX(step_execution_id) FROM batch_step_execution);")

    before = batch_ids()
    jobs = {j["shortName"]: j for j in call("GET", "jobs")}
    started = {}
    for short in JOBS:
        job = jobs[short]
        last = last_run(job)
        call("POST", f"jobs/{job['jobId']}?command=executeJob")
        started[short] = (job, last.get("id"))

    failed = 0
    for _short, (job, previous) in started.items():
        for _ in range(60):
            run = last_run(job)
            if run.get("id") != previous and run.get("status") in ("success", "failed"):
                break
            time.sleep(2)
        ok = run.get("id") != previous and run.get("status") == "success"
        failed += not ok
        error = (run.get("jobRunErrorMessage") or "")[:200]
        print(f"{'OK  ' if ok else 'FAIL'} {job['displayName']}: {run.get('status')} {error}")
    after = batch_ids()
    grew = all(int(y) > int(x) for x, y in zip(before.split(), after.split(), strict=True))
    failed += not grew
    ids = f"{before.split()} -> {after.split()}"
    print(f"{'OK  ' if grew else 'FAIL'} Spring Batch ids (instance, execution, step) {ids}")
    print("RESULT:", "jobs run on the copy" if not failed else f"{failed} checks failed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
