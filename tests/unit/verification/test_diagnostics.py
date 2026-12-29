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

import json
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from loadtest.verification.diagnostics import diagnose
from loadtest.verification.replay import replay
from tests.unit.verification.test_replay import FIXTURE, FakeClient

SCOPE = {"source_id": "bank-a", "tenant_id": "default", "product_id": 7}
DAY = "2026-12-20"


def observation(**updates):
    return {
        "raw_principal": "1000",
        "snapshot_principal": "1000",
        "report_principal": "1000",
        "currency": "USD",
        "snapshot_date": DAY,
        "scope": SCOPE,
        **updates,
    }


@pytest.mark.parametrize(
    "source,updates,outcome",
    [
        ("1000", {}, "VERIFIED"),
        ("800", {}, "SOURCE_MISMATCH"),
        (
            "1000",
            {
                "raw_principal": "800",
                "ingestion": {"source_position": 2, "applied_position": 1},
            },
            "WAREHOUSE_LAG",
        ),
        (
            "1000",
            {
                "snapshot_principal": "800",
                "ingestion": {"source_position": 2, "applied_position": 1},
            },
            "WAREHOUSE_LAG",
        ),
        ("1000", {"raw_principal": "800"}, "WAREHOUSE_MISMATCH"),
        (
            "1000",
            {
                "raw_principal": "800",
                "ingestion": {"source_position": 2, "applied_position": 2},
            },
            "WAREHOUSE_MISMATCH",
        ),
        (
            "1000",
            {
                "raw_principal": "800",
                "ingestion": {"source_position": "2", "applied_position": 1},
            },
            "WAREHOUSE_MISMATCH",
        ),
        ("1000", {"report_principal": "800"}, "REPORT_MISMATCH"),
        (
            "1000",
            {"raw_principal": "800", "report_principal": "999"},
            "WAREHOUSE_MISMATCH",
        ),
        ("800", {"raw_principal": "999", "report_principal": "999"}, "SOURCE_MISMATCH"),
        (None, {}, "INCOMPLETE"),
        ("NaN", {}, "INCOMPLETE"),
        ("1000", {"snapshot_principal": None}, "INCOMPLETE"),
        ("1000", {"report_principal": "Infinity"}, "INCOMPLETE"),
        ("1000", {"scope": {"source_id": "bank-b", "product_id": 7}}, "INCOMPLETE"),
        ("1000", {"currency": "INR"}, "INCOMPLETE"),
        ("1000", {"snapshot_date": "2026-12-19"}, "INCOMPLETE"),
    ],
)
def test_diagnostic_boundaries(source, updates, outcome):
    assert diagnose("1000", source, observation(**updates), SCOPE, DAY, "USD").outcome == outcome


@pytest.mark.parametrize("case", ["source", "lag", "report", "command_error", "invalid_json"])
def test_runner_records_failure_and_does_not_mark_complete(case):
    records = []
    client = FakeClient(wrong_repayment=case == "source")
    context = {
        "run_id": "diag1",
        "business_date": DAY,
        "office_id": 1,
        "source_id": "bank-a",
        "tenant_id": "default",
    }

    def checkpoint(command, **kwargs):
        event = json.loads(kwargs["input"])
        expected = event["rest"]["expected"]["grossLoanPortfolio"]
        values = observation(
            raw_principal=expected,
            snapshot_principal=expected,
            report_principal=expected,
            scope={"source_id": "bank-a", "tenant_id": "default", "product_id": 42},
        )
        if case == "lag":
            values.update(
                raw_principal="800",
                ingestion={"source_position": 2, "applied_position": 1},
            )
        if case == "report":
            values["report_principal"] = "999"
        return SimpleNamespace(
            returncode=1 if case == "command_error" else 0,
            stderr="test command failure",
            stdout="not json" if case == "invalid_json" else json.dumps(values),
        )

    with (
        patch("loadtest.verification.replay.subprocess.run", side_effect=checkpoint),
        pytest.raises((ValueError, RuntimeError)),
    ):
        replay(FIXTURE, client, context, records.append, ["checkpoint"])
    expected = {
        "source": "SOURCE_MISMATCH",
        "lag": "WAREHOUSE_LAG",
        "report": "REPORT_MISMATCH",
        "command_error": "INCOMPLETE",
        "invalid_json": "INCOMPLETE",
    }[case]
    assert [r["diagnosis"]["outcome"] for r in records if "diagnosis" in r][-1] == expected
    assert not any(r.get("complete") for r in records)
    assert not any("command=undo" in path for _, path, _ in client.calls)
