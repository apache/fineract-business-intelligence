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

from unittest.mock import MagicMock

import pytest

from controlplane import tasks
from controlplane.alerts import AlertConfig


def _fake_conn(fetchone_rows: list[tuple] | None = None):
    conn = MagicMock()
    conn.autocommit = False
    cur = MagicMock()
    if fetchone_rows is not None:
        cur.fetchone.side_effect = fetchone_rows
    conn.cursor.return_value = cur
    return conn


def test_evaluate_and_dispatch_alerts_orchestration_and_connection_lifecycle(monkeypatch):
    conn = _fake_conn()
    calls: list[str] = []
    monkeypatch.setenv("FBI_ALERT_WEBHOOK_URL", "https://hooks.example.test/alert")
    monkeypatch.setattr(tasks, "_wh", lambda: conn)

    def fake_evaluate(c, cfg):
        assert c is conn
        assert cfg.webhook_url == "https://hooks.example.test/alert"
        calls.append("evaluate")
        return {"active_count": 1, "new_firing": 1, "suppressed_firing": 0, "resolved": 0, "outbox_events": 1}

    def fake_flush(c, cfg):
        assert c is conn
        calls.append("flush")
        return {"dispatched": 1, "failed": 0, "abandoned": 0, "reclaimed": 0, "status": "processed"}

    monkeypatch.setattr(tasks, "evaluate_alerts", fake_evaluate)
    monkeypatch.setattr(tasks, "flush_outbox", fake_flush)

    res = tasks.evaluate_and_dispatch_alerts()

    assert calls == ["evaluate", "flush"]
    assert res == {
        "evaluation": {"active_count": 1, "new_firing": 1, "suppressed_firing": 0, "resolved": 0, "outbox_events": 1},
        "outbox": {"dispatched": 1, "failed": 0, "abandoned": 0, "reclaimed": 0, "status": "processed"},
    }
    conn.close.assert_called_once()


def test_evaluate_and_dispatch_alerts_opt_in_disabled(monkeypatch):
    wh_mock = MagicMock()
    eval_mock = MagicMock()
    flush_mock = MagicMock()
    monkeypatch.delenv("FBI_ALERT_WEBHOOK_URL", raising=False)
    monkeypatch.setattr(tasks, "_wh", wh_mock)
    monkeypatch.setattr(tasks, "evaluate_alerts", eval_mock)
    monkeypatch.setattr(tasks, "flush_outbox", flush_mock)

    res = tasks.evaluate_and_dispatch_alerts()

    assert res == {
        "evaluation": {"status": "disabled"},
        "outbox": {"dispatched": 0, "failed": 0, "abandoned": 0, "reclaimed": 0, "status": "disabled"},
    }
    wh_mock.assert_not_called()
    eval_mock.assert_not_called()
    flush_mock.assert_not_called()


def test_evaluate_and_dispatch_alerts_invalid_config_fails_before_connecting(monkeypatch):
    wh_mock = MagicMock()
    monkeypatch.setenv("FBI_ALERT_WEBHOOK_HEADERS", "{not-json")
    monkeypatch.setattr(tasks, "_wh", wh_mock)

    with pytest.raises(ValueError, match="FBI_ALERT_WEBHOOK_HEADERS"):
        tasks.evaluate_and_dispatch_alerts()

    wh_mock.assert_not_called()


def test_evaluate_and_dispatch_alerts_closes_conn_on_errors(monkeypatch):
    conn = _fake_conn()
    flush_mock = MagicMock()
    monkeypatch.setenv("FBI_ALERT_WEBHOOK_URL", "https://hooks.example.test/alert")
    monkeypatch.setattr(tasks, "_wh", lambda: conn)
    monkeypatch.setattr(tasks, "evaluate_alerts", MagicMock(side_effect=RuntimeError("eval failed")))
    monkeypatch.setattr(tasks, "flush_outbox", flush_mock)

    with pytest.raises(RuntimeError, match="eval failed"):
        tasks.evaluate_and_dispatch_alerts()

    flush_mock.assert_not_called()
    conn.close.assert_called_once()

    conn2 = _fake_conn()
    monkeypatch.setattr(tasks, "_wh", lambda: conn2)
    monkeypatch.setattr(tasks, "evaluate_alerts", MagicMock(return_value={"active_count": 0}))
    monkeypatch.setattr(tasks, "flush_outbox", MagicMock(side_effect=RuntimeError("flush failed")))

    with pytest.raises(RuntimeError, match="flush failed"):
        tasks.evaluate_and_dispatch_alerts()

    conn2.close.assert_called_once()


def test_alert_config_empty_lease_env_autoscales_above_high_timeout(monkeypatch):
    monkeypatch.setenv("FBI_ALERT_WEBHOOK_TIMEOUT_SECONDS", "60")
    monkeypatch.setenv("FBI_ALERT_CLAIM_LEASE_SECONDS", "")

    cfg = AlertConfig.from_env()

    assert cfg.claim_lease_seconds == 4560


def test_maintenance_purges_alert_history_before_autocommit(monkeypatch):
    autocommit_at_commit: list[bool] = []
    conn = _fake_conn(
        [
            ({"purged_outbox_rows": 7, "purged_state_rows": 2},),
            (2,),
            (1,),
            (0,),
            (10,),
            (5,),
            ({"deleted_runs": 3},),
            (4,),
        ]
    )
    conn.commit.side_effect = lambda: autocommit_at_commit.append(conn.autocommit)
    monkeypatch.setenv("FBI_ALERT_RETENTION_DAYS", "14")
    monkeypatch.setattr(tasks, "_wh", lambda: conn)

    res = tasks.maintenance()

    assert autocommit_at_commit == [False]
    assert conn.autocommit is True
    assert conn.cursor.return_value.execute.call_args_list[0].args == ("SELECT meta.purge_alert_history(%s)", (14,))
    assert res["alert_history"] == {"purged_outbox_rows": 7, "purged_state_rows": 2}
    assert res["change_log_partitions_dropped"] == 1
    assert res["replay_ledger_rows"] == 4
    conn.close.assert_called_once()


def test_maintenance_closes_conn_when_alert_purge_fails(monkeypatch):
    conn = _fake_conn()
    monkeypatch.setattr(tasks, "_wh", lambda: conn)
    monkeypatch.setattr(tasks, "purge_alert_history", MagicMock(side_effect=RuntimeError("purge failed")))

    with pytest.raises(RuntimeError, match="purge failed"):
        tasks.maintenance()

    assert conn.autocommit is False
    conn.close.assert_called_once()
