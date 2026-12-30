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
import unittest
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from loadtest.verification.diagnostics import assess_source
from loadtest.verification.replay import render, replay

FIXTURE = json.loads((Path(__file__).resolve().parents[3] / "loadtest/verification/scenario.json").read_text())


class FakeClient:
    def __init__(self, wrong_repayment=False):
        self.amount = Decimal(0)
        self.calls = []
        self.reversed = False
        self.written_off = False
        self.wrong_repayment = wrong_repayment

    def call(self, method, path, body=None):
        self.calls.append((method, path, body))
        if method == "GET":
            if "/transactions/" in path:
                return {"manuallyReversed": self.reversed}
            return {
                "summary": {
                    "principalOutstanding": self.amount,
                    "principalWrittenOff": 800 if self.written_off else 0,
                },
                "status": {"id": 601 if self.written_off else 300},
                "currency": {"code": "USD"},
            }
        if "command=disburse" in path or "command=undo" in path:
            self.amount = Decimal(1000)
        if "command=undo" in path:
            self.reversed = True
        if "command=writeoff" in path:
            self.written_off = True
            self.amount = Decimal(0)
        if "command=repayment" in path:
            self.amount = Decimal(801 if self.wrong_repayment else 800)
        return {"resourceId": 42}


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.context = {
            "run_id": "fixture1",
            "business_date": "2026-12-20",
            "office_id": 1,
            "source_id": "test",
            "tenant_id": "default",
        }

    def test_complete_history_checks_all_balances_and_reversal(self):
        records = []
        replay(FIXTURE, FakeClient(), self.context, records.append, None)
        self.assertEqual(
            [r["api_principal"] for r in records if "api_principal" in r],
            [Decimal(1000), Decimal(800), Decimal(1000)],
        )
        self.assertEqual(records[-1]["checks_passed"], 2)
        self.assertFalse(records[0]["bi_checked"])

    def test_mismatch_stops_before_reversal(self):
        client = FakeClient(wrong_repayment=True)
        with self.assertRaisesRegex(ValueError, "expected 800.00"):
            replay(FIXTURE, client, self.context, lambda event: None, None)
        self.assertFalse(any("command=undo" in path for _, path, _ in client.calls))

    def test_placeholders_preserve_numeric_ids(self):
        self.assertEqual(render({"officeId": "${office_id}"}, self.context), {"officeId": 1})
        with self.assertRaises(KeyError):
            render("${unknown}", self.context)

    def test_missing_and_nonfinite_amounts_fail(self):
        for value in (None, "NaN", "Infinity", "799.999"):
            with self.subTest(value=value):
                self.assertIsNotNone(assess_source("800", value))

    def test_checkpoint_checks_scope_date_and_each_layer(self):
        def run(command, **kwargs):
            event = json.loads(kwargs["input"])
            amount = event["rest"]["expected"]["grossLoanPortfolio"]
            return SimpleNamespace(
                returncode=0,
                stdout=json.dumps(
                    {
                        "raw_principal": amount,
                        "snapshot_principal": amount,
                        "report_principal": amount,
                        "currency": "USD",
                        "snapshot_date": "2026-12-20",
                        "scope": {"source_id": "test", "tenant_id": "default", "product_id": 42},
                    }
                ),
            )

        with patch("loadtest.verification.replay.subprocess.run", side_effect=run) as hook:
            replay(FIXTURE, FakeClient(), self.context, lambda event: None, ["checkpoint"])
            self.assertEqual(hook.call_count, 3)
        for field, value in (
            ("snapshot_date", "2026-12-19"),
            ("report_principal", "999"),
            ("scope", {"source_id": "other", "product_id": 42}),
        ):

            def wrong(command, field=field, value=value, **kwargs):
                result = json.loads(run(command, **kwargs).stdout)
                result[field] = value
                return SimpleNamespace(returncode=0, stdout=json.dumps(result))

            with (
                self.subTest(field=field),
                patch("loadtest.verification.replay.subprocess.run", side_effect=wrong),
                self.assertRaises(ValueError),
            ):
                replay(
                    FIXTURE,
                    FakeClient(),
                    dict(self.context),
                    lambda event: None,
                    ["checkpoint"],
                )


if __name__ == "__main__":
    unittest.main()


def test_wrong_source_currency_stops_before_checkpoint():
    class WrongCurrency(FakeClient):
        def call(self, method, path, body=None):
            response = super().call(method, path, body)
            if "currency" in response:
                response["currency"]["code"] = "INR"
            return response

    records = []
    client = WrongCurrency()
    with patch("loadtest.verification.replay.subprocess.run") as checkpoint:
        with pytest.raises(ValueError, match="currency"):
            replay(
                FIXTURE,
                client,
                {
                    "run_id": "currency",
                    "business_date": "2026-12-27",
                    "office_id": 1,
                    "source_id": "test",
                    "tenant_id": "default",
                },
                records.append,
                ["checkpoint"],
            )
        checkpoint.assert_not_called()
    assert records[-1]["diagnosis"]["outcome"] == "SOURCE_MISMATCH"
    assert not any(r.get("complete") for r in records)


def test_missing_builtin_configuration_fails_before_api_calls(monkeypatch):
    from loadtest.verification import replay as runner

    monkeypatch.delenv("WAREHOUSE_DB_HOST", raising=False)
    monkeypatch.setattr(
        runner.sys,
        "argv",
        [
            "replay",
            "--base-url",
            "http://127.0.0.1:12345/api/v1",
            "--tenant",
            "default",
            "--source-id",
            "test",
            "--office-id",
            "1",
            "--output",
            "unused.jsonl",
            "--verify-bi",
        ],
    )
    with patch.object(runner, "Client") as client, pytest.raises(SystemExit) as error:
        runner.main()
    assert error.value.code == 2
    client.assert_not_called()


def test_setup_check_does_not_replay_or_create_a_journal(monkeypatch, tmp_path):
    from loadtest.verification import checkpoint
    from loadtest.verification import replay as runner

    output = tmp_path / "evidence.jsonl"
    monkeypatch.setattr(
        runner.sys,
        "argv",
        [
            "replay", "--base-url", "http://127.0.0.1:12345/api/v1",
            "--tenant", "default", "--source-id", "test", "--office-id", "1",
            "--output", str(output), "--reconcile", "--check-setup",
        ],
    )
    with (
        patch.object(runner, "Client") as client,
        patch.object(checkpoint.CheckpointConfig, "from_env") as config,
        patch.object(checkpoint, "check_setup") as setup,
        patch.object(runner, "replay") as replay_fixture,
    ):
        client.return_value.call.return_value = [{"type": "BUSINESS_DATE", "date": [2026, 12, 20]}]
        runner.main()

    client.return_value.call.assert_called_once_with("GET", "/businessdate")
    setup.assert_called_once_with(config.return_value, "test", 1, reconcile=True)
    replay_fixture.assert_not_called()
    assert not output.exists()


def test_reconciliation_stops_on_transaction_mismatch_with_matching_balances():
    class HistoryClient(FakeClient):
        def call(self, method, path, body=None):
            response = super().call(method, path, body)
            if "?associations=transactions" in path:
                response["transactions"] = [
                    {"id": 42, "type": {"id": 1}, "amount": 1000,
                     "manuallyReversed": False, "currency": {"code": "USD"}}
                ]
            return response

    response = {
        "raw_principal": "1000",
        "snapshot_principal": "1000",
        "report_principal": "1000",
        "currency": "USD",
        "snapshot_date": "2026-12-20",
        "scope": {"source_id": "test", "tenant_id": "default", "product_id": 42},
        "raw_transactions": [[42, 1, "1000", True]],
    }
    client = HistoryClient()
    records = []
    context = {"run_id": "fixture1", "business_date": "2026-12-20", "office_id": 1,
               "source_id": "test", "tenant_id": "default"}
    with (
        patch("loadtest.verification.replay.subprocess.run",
              return_value=SimpleNamespace(returncode=0, stdout=json.dumps(response))),
        pytest.raises(ValueError, match="Warehouse transaction records differ"),
    ):
        replay(FIXTURE, client, context, records.append, ["checkpoint"], reconcile=True)

    assert records[-1]["reconciliation"]["changed"] == [42]
    assert records[-1]["reconciliation"]["outcome"] == "WAREHOUSE_MISMATCH"
    assert not any("command=repayment" in path for _, path, _ in client.calls)
    assert not any(record.get("complete") or "diagnosis" in record for record in records)
