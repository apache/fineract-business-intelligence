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

import copy
import json
from decimal import Decimal
from pathlib import Path

import pytest

from loadtest.verification.replay import replay, run_checks
from tests.unit.verification.test_replay import FIXTURE, FakeClient

WRITEOFF = json.loads(
    (Path(__file__).resolve().parents[3] / "loadtest/verification/scenario-writeoff.json").read_text()
)


def context():
    return {
        "run_id": "checks1",
        "business_date": "2026-12-21",
        "office_id": 1,
        "source_id": "test",
        "tenant_id": "default",
    }


@pytest.mark.parametrize(
    "fixture,balances,count",
    [
        (FIXTURE, [1000, 800, 1000], 2),
        (WRITEOFF, [1000, 800, 0], 3),
    ],
)
def test_both_histories_execute_their_own_checks(fixture, balances, count):
    records = []
    client = FakeClient()
    replay(fixture, client, context(), records.append, None)
    assert [r["api_principal"] for r in records if "api_principal" in r] == [Decimal(v) for v in balances]
    assert records[-1]["complete"]
    assert records[-1]["checks_passed"] == count
    assert "repayment_reversed" not in records[-1]
    assert client.reversed is (fixture is FIXTURE)
    assert any(r.get("check_passed", {}).get("equals", {}).get("manuallyReversed") is False for r in records)


def test_changing_fixture_assertion_changes_the_runner_result():
    fixture = copy.deepcopy(FIXTURE)
    fixture["steps"][-1]["checks"][0]["equals"]["manuallyReversed"] = False
    records = []
    with pytest.raises(ValueError, match="expected False, got True"):
        replay(fixture, FakeClient(), context(), records.append, None)
    assert not any(r.get("complete") for r in records)


@pytest.mark.parametrize(
    "checks",
    [
        {"path": "/loans/42", "equals": {"status.id": 601}},
        [{"path": "/loans/42", "unknown_operator": 601}],
        [{"path": "/loans/42", "equals": {}}],
        [{"path": "https://example.com", "equals": {"status.id": 601}}],
        [{"path": "/loans/42", "equals": {"status..id": 601}}],
    ],
)
def test_invalid_checks_fail_before_mutations(checks):
    fixture = copy.deepcopy(FIXTURE)
    fixture["steps"][-1]["checks"] = checks
    client = FakeClient()
    with pytest.raises(ValueError):
        replay(fixture, client, context(), lambda event: None, None)
    assert client.calls == []


def test_legacy_assertions_are_not_silently_ignored():
    fixture = copy.deepcopy(FIXTURE)
    fixture["final_assertions"] = {"repayment_reversed": True}
    client = FakeClient()
    with pytest.raises(ValueError, match="explicit step checks"):
        replay(fixture, client, context(), lambda event: None, None)
    assert client.calls == []


@pytest.mark.parametrize("equals", [{"missing": True}, {"manuallyReversed": 0}])
def test_missing_fields_and_boolean_numeric_confusion_fail(equals):
    with pytest.raises(ValueError):
        run_checks(
            FakeClient(),
            [{"path": "/loans/42/transactions/42", "equals": equals}],
            lambda event: None,
            "test",
        )
