# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import subprocess
import sys
from dataclasses import asdict
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen
from uuid import uuid4

from loadtest.verification.diagnostics import amount, assess_source, diagnose
from loadtest.verification.reconcile import principal_breakdown, source_transactions, transaction_differences


def render(value: Any, context: dict) -> Any:
    if isinstance(value, dict):
        return {key: render(item, context) for key, item in value.items()}
    if isinstance(value, list):
        return [render(item, context) for item in value]
    if not isinstance(value, str):
        return value
    match = re.fullmatch(r"\$\{(\w+)\}", value)
    if match:
        return context[match[1]]
    return re.sub(r"\$\{(\w+)\}", lambda match: str(context[match[1]]), value)


def validate_checks(fixture: dict) -> None:
    if "final_assertions" in fixture:
        raise ValueError("Move final_assertions to explicit step checks")
    for step in fixture["steps"]:
        if step.get("method") not in {"GET", "POST"}:
            raise ValueError("Fixture steps require GET or POST")
        path = step.get("path", "")
        if not path.startswith("/") or path.startswith("//") or ".." in path.split("/"):
            raise ValueError("Fixture paths must stay within the API")
        if "expected" in step:
            amount(step["expected"]["principalOutstanding"])
            amount(step["expected"]["grossLoanPortfolio"])
        checks = step.get("checks", [])
        if not isinstance(checks, list):
            raise ValueError("Step checks must be a list")
        for check in checks:
            if not isinstance(check, dict):
                raise ValueError("Each check must be an object")
            if set(check) != {"path", "equals"} or not isinstance(check["path"], str):
                raise ValueError("Each check requires a GET path and equals fields")
            if not check["path"].startswith("/") or check["path"].startswith("//"):
                raise ValueError("Check paths must be relative API paths")
            if not isinstance(check["equals"], dict) or not check["equals"]:
                raise ValueError("Check equals must contain expected fields")
            if any(not isinstance(field, str) or not field or "" in field.split(".") for field in check["equals"]):
                raise ValueError("Check fields must be nonempty dot-separated paths")


def run_checks(client: Client, checks: list[dict], record: Any, stage: str) -> int:
    for check in checks:
        response = client.call("GET", check["path"])
        for field, expected in check["equals"].items():
            actual = response
            for part in field.split("."):
                if not isinstance(actual, dict) or part not in actual:
                    raise ValueError(f"{stage}: missing check field {field}")
                actual = actual[part]
            if actual != expected or isinstance(actual, bool) != isinstance(expected, bool):
                raise ValueError(f"{stage}: {field} expected {expected!r}, got {actual!r}")
        record({"stage": stage, "check_passed": check})
    return len(checks)


class Client:
    def __init__(self, base_url: str, tenant: str) -> None:
        self.base_url = base_url.rstrip("/")
        credentials = f"{os.environ['FINERACT_USERNAME']}:{os.environ['FINERACT_PASSWORD']}"
        self.headers = {
            "Authorization": "Basic " + base64.b64encode(credentials.encode()).decode(),
            "Fineract-Platform-TenantId": tenant,
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

    def call(self, method: str, path: str, body: dict | None = None) -> Any:
        request = Request(
            self.base_url + path,
            method=method,
            headers=self.headers,
            data=json.dumps(body).encode() if body is not None else None,
        )
        with urlopen(request, timeout=60) as response:
            return json.load(response, parse_float=Decimal)


def replay(
    fixture: dict,
    client: Client,
    context: dict,
    record: Any,
    checkpoint: list[str] | None,
    *,
    reconcile: bool = False,
) -> None:
    if reconcile and not checkpoint:
        raise ValueError("Transaction reconciliation requires a BI checkpoint")
    if fixture["schema_version"] != 1:
        raise ValueError("Unsupported fixture version")
    validate_checks(fixture)
    checks_passed = 0
    record(
        {
            "fixture": fixture["id"],
            "inputs": dict(context),
            "bi_checked": checkpoint is not None,
        }
    )
    for definition in fixture["steps"]:
        step = render(
            {key: value for key, value in definition.items() if key != "checks"},
            context,
        )
        response = client.call(step["method"], step["path"], step.get("body"))
        for name, field in step.get("capture", {}).items():
            context[name] = response[field]
        step["checks"] = render(definition.get("checks", []), context)
        event = {"stage": step["name"], "ids": dict(context), "rest": step}
        record(event)
        checks_passed += run_checks(client, step.get("checks", []), record, step["name"])
        if "expected" not in step:
            continue
        expected = step["expected"]
        loan_path = f"/loans/{context['loan_id']}"
        loan = client.call("GET", loan_path + ("?associations=transactions" if reconcile else ""))
        if loan["currency"]["code"] != expected["currency"]:
            record(
                {
                    "stage": step["name"],
                    "diagnosis": {
                        "outcome": "SOURCE_MISMATCH",
                        "layer": "source",
                        "detail": "Unexpected loan currency",
                    },
                }
            )
            raise ValueError("Unexpected loan currency")
        source_result = assess_source(
            expected["principalOutstanding"],
            loan["summary"].get("principalOutstanding"),
        )
        if source_result:
            record({"stage": step["name"], "diagnosis": asdict(source_result)})
            raise ValueError(source_result.detail)
        record(
            {
                "stage": step["name"],
                "api_principal": loan["summary"]["principalOutstanding"],
                "expected": expected,
            }
        )
        if reconcile:
            try:
                history = source_transactions(loan["transactions"], expected["currency"])
            except (KeyError, TypeError, ValueError) as error:
                record({"stage": step["name"], "reconciliation": {"outcome": "INCOMPLETE", "layer": "source_history"}})
                raise ValueError("Cannot reconcile source transaction history") from error
            breakdown = principal_breakdown(history)
            record({"stage": step["name"], "principal_breakdown": breakdown})
            if breakdown["outstanding"] != amount(loan["summary"]["principalOutstanding"]):
                record(
                    {"stage": step["name"], "reconciliation": {"outcome": "SOURCE_MISMATCH", "layer": "source_history"}}
                )
                raise ValueError("Source transaction principal differs from the API loan balance")
            event["reconcile"] = True
        if checkpoint:
            try:
                completed = subprocess.run(
                    checkpoint,
                    input=json.dumps(event),
                    text=True,
                    capture_output=True,
                    check=False,
                    timeout=900,
                )
            except (OSError, subprocess.TimeoutExpired) as error:
                record(
                    {
                        "stage": step["name"],
                        "diagnosis": {
                            "outcome": "INCOMPLETE",
                            "layer": "checkpoint",
                            "detail": type(error).__name__,
                        },
                    }
                )
                raise RuntimeError("BI checkpoint did not complete") from None
            if completed.returncode:
                record(
                    {
                        "stage": step["name"],
                        "diagnosis": {
                            "outcome": "INCOMPLETE",
                            "layer": "checkpoint",
                            "detail": f"checkpoint exited {completed.returncode}",
                        },
                    }
                )
                raise RuntimeError(f"BI checkpoint failed at {step['name']} (exit {completed.returncode})")
            try:
                values = json.loads(completed.stdout, parse_float=Decimal)
                if not isinstance(values, dict):
                    raise ValueError("checkpoint must return an object")
            except ValueError:
                record(
                    {
                        "stage": step["name"],
                        "diagnosis": {
                            "outcome": "INCOMPLETE",
                            "layer": "checkpoint",
                            "detail": "invalid checkpoint response",
                        },
                    }
                )
                raise

            result = diagnose(
                expected["grossLoanPortfolio"],
                loan["summary"]["principalOutstanding"],
                values,
                {
                    "source_id": context["source_id"],
                    "tenant_id": context["tenant_id"],
                    "product_id": context["product_id"],
                },
                context["business_date"],
                expected["currency"],
            )
            if result.outcome != "VERIFIED":
                record({"stage": step["name"], "diagnosis": asdict(result)})
                raise ValueError(f"{result.outcome}: {result.detail}")
            if reconcile:
                try:
                    differences = transaction_differences(history, values.pop("raw_transactions", None))
                except (TypeError, ValueError) as error:
                    record(
                        {
                            "stage": step["name"],
                            "reconciliation": {"outcome": "INCOMPLETE", "layer": "raw_transactions"},
                        }
                    )
                    raise ValueError("Cannot reconcile warehouse transaction history") from error
                matched = not any(differences.values())
                record(
                    {
                        "stage": step["name"],
                        "reconciliation": {
                            "outcome": "MATCH" if matched else "WAREHOUSE_MISMATCH",
                            "layer": "raw_transactions",
                            "transaction_count": len(history),
                            **differences,
                        },
                    }
                )
                if not matched:
                    raise ValueError("Warehouse transaction records differ from Fineract")
            record({"stage": step["name"], "diagnosis": asdict(result)})
            record({"stage": step["name"], "bi": values})
    record(
        {"complete": True, "bi_checked": checkpoint is not None, "checks_passed": checks_passed, "ids": dict(context)}
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay a disposable principal-only loan history.")
    parser.add_argument("--fixture", type=Path, default=Path(__file__).with_name("scenario.json"))
    parser.add_argument("--base-url", required=True)
    parser.add_argument("--tenant", required=True)
    parser.add_argument("--source-id", required=True)
    parser.add_argument(
        "--business-date",
        help="Explicit server business date when the business-date API is disabled",
    )
    parser.add_argument("--office-id", type=int, required=True)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--check-setup", action="store_true", help="Check configuration and credentials without replay")
    checkpoints = parser.add_mutually_exclusive_group()
    checkpoints.add_argument("--verify-bi", action="store_true", help="Use BI’s PostgreSQL checkpoint adapter")
    checkpoints.add_argument("--reconcile", action="store_true", help="Verify BI and reconcile transaction history")
    checkpoints.add_argument(
        "--checkpoint",
        type=Path,
        help="JSON file containing a BI checkpoint command argv array",
    )
    args = parser.parse_args()
    if not args.check_setup and args.output is None:
        parser.error("--output is required to replay a fixture")
    if args.office_id <= 0:
        parser.error("--office-id must be positive")
    url = urlsplit(args.base_url)
    if url.hostname not in {"localhost", "127.0.0.1", "::1"} or url.scheme not in {
        "http",
        "https",
    }:
        parser.error("Use a loopback URL for a disposable Fineract instance")
    if args.verify_bi or args.reconcile:
        from loadtest.verification.checkpoint import CheckpointConfig

        try:
            config = CheckpointConfig.from_env()
        except KeyError as error:
            parser.error(f"Missing checkpoint environment variable {error.args[0]}")
        except ValueError:
            parser.error("Set valid PostgreSQL checkpoint configuration before replaying a history")
    try:
        fixture = json.loads(args.fixture.read_text(encoding="utf-8"))
        if fixture["schema_version"] != 1:
            raise ValueError("Unsupported fixture version")
        validate_checks(fixture)
    except (OSError, AttributeError, KeyError, TypeError, ValueError) as error:
        parser.error(f"Invalid fixture: {error}")
    try:
        client = Client(args.base_url, args.tenant)
        dates = client.call("GET", "/businessdate")
    except KeyError as error:
        parser.error(f"Missing API environment variable {error.args[0]}")
    except HTTPError as error:
        parser.error(f"Fineract business-date request returned HTTP {error.code}. Check URL, credentials and tenant.")
    except (URLError, OSError):
        parser.error("Cannot reach the Fineract API. Check --base-url and the local instance.")
    active_date = next(
        (date(*row["date"]).isoformat() for row in dates if row["type"] == "BUSINESS_DATE"),
        None,
    )
    if args.business_date:
        try:
            date.fromisoformat(args.business_date)
        except ValueError:
            parser.error("--business-date must be a valid ISO date")
        if active_date and args.business_date != active_date:
            parser.error("Explicit date disagrees with the server business date")
    business_date = active_date or args.business_date
    if not business_date:
        parser.error("Business-date API is disabled; supply the server date with --business-date")
    context = {
        "business_date": business_date,
        "office_id": args.office_id,
        "source_id": args.source_id,
        "tenant_id": args.tenant,
        "run_id": uuid4().hex[:8],
    }
    command = json.loads(args.checkpoint.read_text(encoding="utf-8")) if args.checkpoint else None
    if command is not None and (
        not isinstance(command, list) or not command or not all(isinstance(item, str) for item in command)
    ):
        parser.error("Checkpoint must be a nonempty JSON array of command arguments")
    if args.verify_bi or args.reconcile:
        command = [sys.executable, "-m", "loadtest.verification.checkpoint"]
    if args.check_setup:
        if args.verify_bi or args.reconcile:
            from loadtest.verification.checkpoint import check_setup

            try:
                check_setup(config, args.source_id, args.office_id, reconcile=args.reconcile)
            except ValueError as error:
                parser.error(str(error))
        print(f"Setup checks passed for {fixture['id']} on {business_date}. No fixture steps were run.")
        return
    with args.output.open("x", encoding="utf-8") as stream:

        def record(event: dict) -> None:
            stream.write(json.dumps(event, default=str) + "\n")
            stream.flush()

        replay(fixture, client, context, record, command, reconcile=args.reconcile)
    print(f"Replay passed; evidence: {args.output}; BI checked: {command is not None}")


if __name__ == "__main__":
    main()
