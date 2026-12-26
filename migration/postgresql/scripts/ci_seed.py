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
"""Exercise the source API on a fresh migration stack."""

import json
import os
import sys
import time
import urllib.error
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from write_test import FMT, Api  # noqa: E402

port = 8447 if os.getenv("SOURCE_ENGINE") == "mysql" else 8443
api = Api(f"https://localhost:{port}", "default")


def post(path, **fields):
    formats = {"locale": "en"} if path == "savingsproducts" else FMT
    status, result = api.call("POST", path, {**formats, **fields})
    if not 200 <= status < 300:
        codes = [(error.get("parameterName"), error.get("userMessageGlobalisationCode"))
                 for error in result.get("errors", [])]
        sys.exit(f"POST {path} failed (HTTP {status}): {codes}")
    return result["resourceId"]


def main():
    deadline = time.monotonic() + 360
    while time.monotonic() < deadline:
        try:
            status, _ = api.call("GET", "offices")
            if status == 200:
                break
            last_error = f"HTTP {status}"
            if status in (401, 403):
                sys.exit(f"Fineract rejected the seed account ({last_error})")
        except (urllib.error.URLError, ConnectionError, TimeoutError, json.JSONDecodeError) as error:
            last_error = type(error).__name__
        time.sleep(3)
    else:
        sys.exit(f"Fineract did not become ready (last response: {last_error})")

    date = "15 January 2024"
    client = post("clients", officeId=1, legalFormId=1, firstname="Maria", lastname="García",
                  active=True, activationDate=date)
    product = post("savingsproducts", name="Migration savings", shortName="MIGS", currencyCode="USD",
                   digitsAfterDecimal=2, nominalAnnualInterestRate=2.5, interestCompoundingPeriodType=1,
                   interestPostingPeriodType=4, interestCalculationType=1, interestCalculationDaysInYearType=365,
                   accountingRule=1)
    account = post("savingsaccounts", clientId=client, productId=product, submittedOnDate=date)
    path = f"savingsaccounts/{account}"
    post(f"{path}?command=approve", approvedOnDate=date)
    post(f"{path}?command=activate", activatedOnDate=date)
    post(f"{path}/transactions?command=deposit", transactionDate=date, transactionAmount=123.45, paymentTypeId=1)
    status, result = api.call("GET", path)
    if status != 200 or result["summary"]["accountBalance"] != 123.45:
        sys.exit("Unexpected seeded savings balance")
    print(account)


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--deposit":
        post(f"savingsaccounts/{int(sys.argv[2])}/transactions?command=deposit",
             transactionDate="15 January 2024", transactionAmount=1, paymentTypeId=1)
    else:
        main()
