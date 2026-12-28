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

import io
import json
import subprocess
from dataclasses import replace
from unittest.mock import Mock

import pytest

from controlplane.db import PgConfig
from loadtest.verification import checkpoint


def event():
    return {
        "stage": "repayment",
        "ids": {
            "source_id": "test",
            "tenant_id": "default",
            "product_id": 42,
            "loan_id": 99,
            "business_date": "2026-12-27",
        },
        "rest": {"expected": {"currency": "USD"}},
    }


def config():
    db = PgConfig("provided-host", 15432, "test", "observer", "secret-not-for-evidence")
    return checkpoint.CheckpointConfig(db, replace(db, user="dashboard_reader"), "analyst")


class Cursor:
    def __init__(self, results):
        self.results = iter(results)
        self.executed = []

    def execute(self, sql, params=None):
        self.executed.append((sql, params))

    def fetchall(self):
        return next(self.results)

    def close(self):
        pass


class Connection:
    def __init__(self, cursor):
        self._cursor = cursor
        self.closed = False

    def cursor(self):
        return self._cursor

    def close(self):
        self.closed = True


def test_checkpoint_uses_read_only_scoped_queries_and_actual_dataset(monkeypatch):
    warehouse = Connection(Cursor([[("800",)], [("800",)]]))
    report = Connection(Cursor([[("800",)]]))
    connect = Mock(side_effect=[warehouse, report])
    monkeypatch.setattr(checkpoint, "connect", connect)
    data = event()
    data["ids"]["source_id"] = "source'quoted"
    result = checkpoint.observe(data, config())
    assert result["raw_principal"] == result["snapshot_principal"] == result["report_principal"] == "800"
    assert result["scope"] == {"source_id": "source'quoted", "tenant_id": "default", "product_id": 42}
    for conn in (warehouse, report):
        assert conn._cursor.executed[0] == ("SET TRANSACTION READ ONLY", None)
        assert conn.closed
        for sql, params in conn._cursor.executed[1:]:
            assert "source'quoted" not in sql
            assert params[:2] == ("source'quoted", "default")
            assert "tenant_id=%s" in sql and "currency_code=%s" in sql
    assert "meta.is_admin_user('analyst')" in report._cursor.executed[-1][0]
    assert "mart_portfolio_health" in report._cursor.executed[-1][0]
    assert connect.call_args_list[1].args[0].user == "dashboard_reader"


@pytest.mark.parametrize("rows", [[], [(800,), (800,)]])
def test_missing_or_duplicate_raw_rows_are_not_accepted(monkeypatch, rows):
    conn = Connection(Cursor([rows]))
    monkeypatch.setattr(checkpoint, "connect", Mock(return_value=conn))
    with pytest.raises(ValueError, match="exactly one"):
        checkpoint.observe(event(), config())
    assert conn.closed


@pytest.mark.parametrize(
    "error", [subprocess.CalledProcessError(1, ["refresh"]), subprocess.TimeoutExpired(["refresh"], 1)]
)
def test_failed_or_timed_out_refresh_never_reads_stale_values(monkeypatch, error):
    refresh = Mock(side_effect=error)
    connect = Mock()
    monkeypatch.setattr(checkpoint.subprocess, "run", refresh)
    monkeypatch.setattr(checkpoint, "connect", connect)
    with pytest.raises(type(error)):
        checkpoint.observe(event(), replace(config(), refresh=("python", "refresh.py")))
    connect.assert_not_called()
    assert refresh.call_args.args[0] == ["python", "refresh.py", "repayment"]
    assert json.loads(refresh.call_args.kwargs["input"])["ids"]["tenant_id"] == "default"
    assert "shell" not in refresh.call_args.kwargs


@pytest.mark.parametrize(
    "field,value", [("loan_id", True), ("product_id", 0), ("tenant_id", ""), ("business_date", "invalid")]
)
def test_invalid_scope_fails_before_side_effects(monkeypatch, field, value):
    connect = Mock()
    monkeypatch.setattr(checkpoint, "connect", connect)
    data = event()
    data["ids"][field] = value
    with pytest.raises(ValueError):
        checkpoint.observe(data, config())
    connect.assert_not_called()


def test_main_returns_incomplete_without_leaking_credentials(monkeypatch, capsys):
    monkeypatch.setattr(checkpoint.sys, "stdin", io.StringIO(json.dumps(event())))
    monkeypatch.setattr(checkpoint.CheckpointConfig, "from_env", Mock(return_value=config()))
    monkeypatch.setattr(checkpoint, "observe", Mock(side_effect=RuntimeError("private-password")))
    assert checkpoint.main() == 1
    output = capsys.readouterr()
    assert json.loads(output.out) == {"outcome": "INCOMPLETE", "layer": "checkpoint"}
    assert "private-password" not in output.out + output.err


def test_configuration_is_operator_supplied(monkeypatch):
    values = {
        "WAREHOUSE_DB_HOST": "configured-host",
        "WAREHOUSE_DB_PORT": "15432",
        "WAREHOUSE_DB_NAME": "configured-db",
        "WAREHOUSE_DB_USER": "observer",
        "WAREHOUSE_DB_PASSWORD": "test-only",
        "WAREHOUSE_DB_SSL_MODE": "verify-full",
        "BI_VERIFY_REPORT_USER": "report-reader",
        "BI_VERIFY_REPORT_PASSWORD": "test-reader-only",
        "BI_VERIFY_USERNAME": "dashboard-user",
        "BI_VERIFY_REFRESH_ARGV": '["python", "refresh.py"]',
    }
    for key, value in values.items():
        monkeypatch.setenv(key, value)
    actual = checkpoint.CheckpointConfig.from_env()
    assert actual.warehouse.host == actual.report.host == "configured-host"
    assert actual.report.user == "report-reader"
    assert actual.warehouse.ssl_mode == "verify-full"
    assert actual.refresh == ("python", "refresh.py")
    monkeypatch.setenv("BI_VERIFY_REFRESH_ARGV", '"not-an-argv-array"')
    with pytest.raises(ValueError, match="argv"):
        checkpoint.CheckpointConfig.from_env()
