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

import json
import logging
import urllib.error
import urllib.request
from datetime import UTC, datetime
from email.message import Message
from io import BytesIO
from unittest.mock import MagicMock, patch
from urllib.error import HTTPError, URLError

import pytest

from controlplane.alerts import (
    _WEBHOOK_OPENER,
    AlertConfig,
    _NoRedirectHandler,
    build_freshness_alerts,
    compute_backoff_seconds,
    detect_dead_letter_spikes,
    detect_failed_connectors,
    detect_freshness_breaches,
    detect_stuck_tombstones,
    evaluate_alerts,
    flush_outbox,
    purge_alert_history,
)
from tests.conftest import FakeConnection, FakeCursor


def test_alert_config_defaults_and_from_env(monkeypatch):
    cfg = AlertConfig.from_env()
    assert cfg.webhook_url == ""
    assert cfg.webhook_headers == {}
    assert cfg.freshness_slo_seconds == 900
    assert cfg.dead_letter_threshold == 10
    assert cfg.dead_letter_window_minutes == 15
    assert cfg.tombstone_max_hours == 24
    assert cfg.retention_days == 90
    assert cfg.max_attempts == 10
    assert cfg.claim_lease_seconds == 900
    assert cfg.group_threshold == 5
    assert cfg.group_sample_size == 5

    monkeypatch.setenv("FBI_ALERT_WEBHOOK_URL", "https://example.com/webhook")
    monkeypatch.setenv("FBI_ALERT_DEAD_LETTER_THRESHOLD", "5")
    monkeypatch.setenv("FBI_ALERT_WEBHOOK_HEADERS", '{"X-Auth": "secret"}')
    monkeypatch.setenv("FBI_ALERT_RETENTION_DAYS", "30")
    monkeypatch.setenv("FBI_ALERT_MAX_ATTEMPTS", "7")
    monkeypatch.setenv("FBI_ALERT_GROUP_THRESHOLD", "3")
    monkeypatch.setenv("FBI_ALERT_GROUP_SAMPLE_SIZE", "4")
    monkeypatch.setenv("FBI_ALERT_WEBHOOK_TIMEOUT_SECONDS", "30")
    cfg_custom = AlertConfig.from_env()
    assert cfg_custom.webhook_url == "https://example.com/webhook"
    assert cfg_custom.dead_letter_threshold == 5
    assert cfg_custom.webhook_headers == {"X-Auth": "secret"}
    assert cfg_custom.retention_days == 30
    assert cfg_custom.max_attempts == 7
    assert cfg_custom.group_threshold == 3
    assert cfg_custom.group_sample_size == 4
    # Auto-scaled lease comfortably exceeds 50 * 30s batch duration + margin when unset
    assert cfg_custom.claim_lease_seconds > 50 * 30


@pytest.mark.parametrize(
    ("env_vars", "match"),
    [
        ({"FBI_ALERT_WEBHOOK_HEADERS": "invalid-json{"}, "Invalid JSON"),
        ({"FBI_ALERT_WEBHOOK_HEADERS": '["not", "a", "dict"]'}, "must be a dictionary"),
        ({"FBI_ALERT_WEBHOOK_HEADERS": '{"X-Auth": 123}'}, "string keys and string values"),
    ],
)
def test_alert_config_invalid_env_headers(monkeypatch, env_vars, match):
    for key, val in env_vars.items():
        monkeypatch.setenv(key, val)
    with pytest.raises(ValueError, match=match):
        AlertConfig.from_env()


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"webhook_headers": {123: "secret"}}, "string keys and string values"),
        ({"webhook_timeout_seconds": 0}, "webhook_timeout_seconds"),
        ({"retention_days": -1}, "retention_days"),
        ({"max_attempts": 0}, "max_attempts"),
        ({"claim_lease_seconds": 5, "webhook_timeout_seconds": 10.0}, "must be at least 2"),
        ({"group_threshold": 0}, "group_threshold"),
        ({"group_sample_size": 0}, "group_sample_size"),
    ],
)
def test_alert_config_validation(kwargs, match):
    with pytest.raises(ValueError, match=match):
        AlertConfig(**kwargs)


def test_alert_config_lease_margin_validation():
    # Exactly at 2× boundary: should succeed
    AlertConfig(webhook_timeout_seconds=10.0, claim_lease_seconds=20)
    # Barely above 2×: should succeed
    AlertConfig(webhook_timeout_seconds=10.0, claim_lease_seconds=25)
    # Below 2×: must fail
    with pytest.raises(ValueError, match="must be at least 2"):
        AlertConfig(webhook_timeout_seconds=10.0, claim_lease_seconds=19)
    # At 1× boundary: must fail
    with pytest.raises(ValueError, match="must be at least 2"):
        AlertConfig(webhook_timeout_seconds=10.0, claim_lease_seconds=10)
    # Defaults must remain valid
    AlertConfig()


def test_flush_outbox_unsafe_lease_cannot_become_one():
    # If a config has usable window shorter than webhook_timeout_seconds (e.g. bypassing __post_init__),
    # flush_outbox must reject it and never silently force batch size 1.
    unsafe_cfg = object.__new__(AlertConfig)
    object.__setattr__(unsafe_cfg, "webhook_url", "https://hooks.example.com/alerts")
    object.__setattr__(unsafe_cfg, "webhook_timeout_seconds", 10.0)
    object.__setattr__(unsafe_cfg, "claim_lease_seconds", 12)
    object.__setattr__(unsafe_cfg, "webhook_headers", {})
    object.__setattr__(unsafe_cfg, "max_attempts", 5)

    cur = FakeCursor(fetchall_results=[[], []])
    conn = FakeConnection(cur)
    with pytest.raises(ValueError, match="too short relative to webhook_timeout_seconds"):
        flush_outbox(conn, unsafe_cfg, limit=1)


def test_compute_backoff_seconds_with_jitter():
    for attempt in range(8):
        base = 60 * (2 ** min(attempt, 6))
        low = min(int(base * 0.8), 3600)
        high = min(int(base * 1.2), 3600)
        samples = [compute_backoff_seconds(attempt) for _ in range(30)]
        assert all(low <= s <= high for s in samples)

    assert all(compute_backoff_seconds(10) <= 3600 for _ in range(10))


def test_build_freshness_alerts():
    breaches = [
        {
            "source_id": "branch-01",
            "table_name": "m_loan",
            "engine": "KAFKA",
            "age_seconds": 1500,
            "last_applied_at": "2026-11-23 00:00:00+00",
        }
    ]
    alerts = build_freshness_alerts(breaches, slo_seconds=900)
    assert len(alerts) == 1
    assert alerts[0].alert_key == "freshness:branch-01:m_loan"
    assert alerts[0].alert_type == "FRESHNESS"
    assert alerts[0].severity == "CRITICAL"
    assert alerts[0].details["source_id"] == "branch-01"
    assert alerts[0].details["table_name"] == "m_loan"
    assert alerts[0].details["age_seconds"] == 1500
    assert alerts[0].details["slo_seconds"] == 900


def test_detect_freshness_breaches_from_database():
    cur = FakeCursor(fetchall_results=[[("branch-02", "m_client", "PYTHON", "2026-11-23 01:00:00+00", 2000)]])
    conn = FakeConnection(cur)
    alerts = detect_freshness_breaches(conn, slo_seconds=900)
    assert len(alerts) == 1
    assert alerts[0].alert_key == "freshness:branch-02:m_client"
    assert alerts[0].details["source_id"] == "branch-02"


def test_detect_freshness_breaches_unbounded_and_no_false_resolution():
    stale_rows = [(f"branch-{i:04d}", f"table_{i}", "PYTHON", "2026-11-23 00:00:00+00", 2000) for i in range(550)]
    cur = FakeCursor(fetchall_results=[list(stale_rows)])
    conn = FakeConnection(cur)
    alerts = detect_freshness_breaches(conn, slo_seconds=900)
    assert len(alerts) == 550
    assert "LIMIT" not in cur.executed[0][0]

    existing_rows = [
        (f"freshness:branch-{i:04d}:table_{i}", "FRESHNESS", "FIRING", "CRITICAL", "{}")
        for i in range(550)
    ]
    cur2 = FakeCursor(fetchall_results=[list(stale_rows), [], [], [], existing_rows])
    conn2 = FakeConnection(cur2)
    summary = evaluate_alerts(conn2, AlertConfig())
    assert summary["active_count"] == 550
    assert summary["resolved"] == 0
    assert summary["suppressed_firing"] == 550
    assert summary["outbox_events"] == 0


def test_detect_dead_letter_spikes():
    cur = FakeCursor(fetchall_results=[[("m_loan", 25)]])
    conn = FakeConnection(cur)
    alerts = detect_dead_letter_spikes(conn, threshold=10, window_minutes=15)
    assert len(alerts) == 1
    assert alerts[0].alert_key == "dead_letter:m_loan"
    assert alerts[0].alert_type == "DEAD_LETTER"
    assert alerts[0].severity == "CRITICAL"
    assert alerts[0].details["dead_letter_count"] == 25
    assert cur.last_params == (15, 10)


def test_detect_failed_connectors_metadata_only():
    cur = FakeCursor(
        fetchall_results=[
            [
                (
                    "branch-01",
                    "fbi-cdc-branch-01",
                    "default",
                    "RUNNING",
                    "FAILED",
                    json.dumps(["FAILED"]),
                    "2026-11-23 01:00:00+00",
                )
            ]
        ]
    )
    conn = FakeConnection(cur)
    alerts = detect_failed_connectors(conn)
    assert len(alerts) == 1
    details = alerts[0].details
    assert details["source_id"] == "branch-01"
    assert details["connector_name"] == "fbi-cdc-branch-01"
    assert details["task_states"] == ["FAILED"]
    assert "last_error" not in details
    assert "trace" not in details


def test_detect_stuck_tombstones():
    cur = FakeCursor(fetchall_results=[[("src-dead", "t-001", "2026-11-21 00:00:00+00", 172800)]])
    conn = FakeConnection(cur)
    alerts = detect_stuck_tombstones(conn, max_hours=24)
    assert len(alerts) == 1
    assert alerts[0].alert_key == "tombstone:src-dead"
    assert alerts[0].severity == "WARNING"
    assert alerts[0].details["stuck_hours"] == 48.0


def test_detector_failure_aborts_transaction():
    class BrokenCursor(FakeCursor):
        def execute(self, sql: str, params=None, stream=None):
            if "meta.connector_state" in sql:
                raise RuntimeError("database connection lost")
            super().execute(sql, params, stream)

    cur = BrokenCursor(fetchall_results=[[], [("m_loan", 25)]])
    conn = FakeConnection(cur)
    with pytest.raises(RuntimeError, match="database connection lost"):
        evaluate_alerts(conn, AlertConfig())

    assert conn.rolled_back >= 1
    assert conn.committed == 0


def test_evaluate_alerts_first_firing_and_suppression_and_recovery():
    cur = FakeCursor(fetchall_results=[[], [("m_loan", 15)], [], [], []])
    conn = FakeConnection(cur)
    summary = evaluate_alerts(conn, AlertConfig())
    assert summary == {"active_count": 1, "new_firing": 1, "suppressed_firing": 0, "resolved": 0, "outbox_events": 1}
    assert conn.committed == 1

    outbox_calls = [params for sql, params in cur.executed if "INSERT INTO meta.alert_outbox" in sql]
    assert len(outbox_calls) == 1
    event_id, alert_key, alert_type, event_type, severity, payload_json = outbox_calls[0]
    assert alert_key == "dead_letter:m_loan"
    assert alert_type == "DEAD_LETTER"
    assert event_type == "ALERT_FIRING"
    assert severity == "CRITICAL"
    assert json.loads(payload_json)["event_id"] == event_id

    cur2 = FakeCursor(
        fetchall_results=[
            [],
            [("m_loan", 20)],
            [],
            [],
            [("dead_letter:m_loan", "DEAD_LETTER", "FIRING", "CRITICAL", json.dumps({"table_name": "m_loan"}))],
        ]
    )
    conn2 = FakeConnection(cur2)
    summary2 = evaluate_alerts(conn2, AlertConfig())
    assert summary2 == {"active_count": 1, "new_firing": 0, "suppressed_firing": 1, "resolved": 0, "outbox_events": 0}
    update_sqls = [sql for sql, _ in cur2.executed if "UPDATE meta.alert_state" in sql]
    assert len(update_sqls) == 1
    assert "first_fired_at" not in update_sqls[0]
    assert not any("INSERT INTO meta.alert_outbox" in sql for sql, _ in cur2.executed)

    cur3 = FakeCursor(
        fetchall_results=[
            [],
            [],
            [],
            [],
            [("freshness:branch-01:m_loan", "FRESHNESS", "FIRING", "CRITICAL", "{}")],
        ]
    )
    conn3 = FakeConnection(cur3)
    summary3 = evaluate_alerts(conn3, AlertConfig())
    assert summary3 == {"active_count": 0, "new_firing": 0, "suppressed_firing": 0, "resolved": 1, "outbox_events": 1}
    outbox_res = [params for sql, params in cur3.executed if "INSERT INTO meta.alert_outbox" in sql]
    assert outbox_res[0][3] == "ALERT_RESOLVED"


def test_evaluate_alerts_resolved_to_firing_resets_first_fired_at():
    cur = FakeCursor(
        fetchall_results=[
            [],
            [("m_loan", 20)],
            [],
            [],
            [("dead_letter:m_loan", "DEAD_LETTER", "RESOLVED", "CRITICAL", json.dumps({"table_name": "m_loan"}))],
        ]
    )
    conn = FakeConnection(cur)
    summary = evaluate_alerts(conn, AlertConfig())
    assert summary["new_firing"] == 1
    conflict_sqls = [sql for sql, _ in cur.executed if "ON CONFLICT (alert_key) DO UPDATE" in sql]
    assert len(conflict_sqls) == 1
    assert "first_fired_at = NOW()" in conflict_sqls[0]
    assert "resolved_at = NULL" in conflict_sqls[0]


def test_evaluate_alerts_groups_widespread_firing_and_recovery():
    stale_rows = [(f"b-{i:02d}", "m_loan", "KAFKA", "2026-11-23 00:00:00+00", 2000 - i) for i in range(4)]
    dl_rows = [("m_client", 20)]
    cur = FakeCursor(fetchall_results=[stale_rows, dl_rows, [], [], []])
    conn = FakeConnection(cur)
    cfg = AlertConfig(group_threshold=2, group_sample_size=2)

    summary = evaluate_alerts(conn, cfg)
    assert summary == {"active_count": 5, "new_firing": 5, "suppressed_firing": 0, "resolved": 0, "outbox_events": 2}

    state_inserts = [sql for sql, _ in cur.executed if "INSERT INTO meta.alert_state" in sql]
    assert len(state_inserts) == 5

    outbox_calls = [params for sql, params in cur.executed if "INSERT INTO meta.alert_outbox" in sql]
    assert len(outbox_calls) == 2

    grouped = next(c for c in outbox_calls if c[1] == "group:FRESHNESS")
    assert grouped[2] == "FRESHNESS"
    assert grouped[3] == "ALERT_FIRING"
    assert grouped[4] == "CRITICAL"
    grouped_payload = json.loads(grouped[5])
    assert grouped_payload["grouped"] is True
    assert grouped_payload["details"]["total_count"] == 4
    assert grouped_payload["details"]["sample_count"] == 2
    assert len(grouped_payload["details"]["sample"]) == 2
    assert grouped_payload["details"]["sample"][0] == {
        "alert_key": "freshness:b-00:m_loan",
        "source_id": "b-00",
        "table_name": "m_loan",
    }

    individual = next(c for c in outbox_calls if c[1] == "dead_letter:m_client")
    assert json.loads(individual[5]).get("grouped") is None

    # Continuous firing emits zero outbox notifications
    existing_firing = [
        (
            f"freshness:b-{i:02d}:m_loan",
            "FRESHNESS",
            "FIRING",
            "CRITICAL",
            json.dumps({"source_id": f"b-{i:02d}", "table_name": "m_loan"}),
        )
        for i in range(4)
    ]
    cur_suppressed = FakeCursor(fetchall_results=[stale_rows, [], [], [], existing_firing])
    summary_suppressed = evaluate_alerts(FakeConnection(cur_suppressed), cfg)
    assert summary_suppressed["outbox_events"] == 0

    # Widespread recovery groups similarly
    cur_resolve = FakeCursor(fetchall_results=[[], [], [], [], existing_firing])
    conn_resolve = FakeConnection(cur_resolve)
    summary_resolve = evaluate_alerts(conn_resolve, cfg)
    assert summary_resolve == {
        "active_count": 0,
        "new_firing": 0,
        "suppressed_firing": 0,
        "resolved": 4,
        "outbox_events": 1,
    }
    resolve_outbox = [params for sql, params in cur_resolve.executed if "INSERT INTO meta.alert_outbox" in sql]
    assert len(resolve_outbox) == 1
    assert resolve_outbox[0][1] == "group:FRESHNESS"
    assert resolve_outbox[0][3] == "ALERT_RESOLVED"
    resolve_payload = json.loads(resolve_outbox[0][5])
    assert resolve_payload["details"]["total_count"] == 4
    assert len(resolve_payload["details"]["sample"]) == 2


def test_evaluate_alerts_partial_recovery_below_and_above_threshold():
    """Partial recovery: some alerts resolve while others stay firing."""
    cfg = AlertConfig(group_threshold=3, group_sample_size=2)

    # Initial state: 6 FRESHNESS + 2 DEAD_LETTER all FIRING
    existing_states = [
        (f"freshness:b-{i:02d}:m_loan", "FRESHNESS", "FIRING", "CRITICAL",
         json.dumps({"source_id": f"b-{i:02d}", "table_name": "m_loan"}))
        for i in range(6)
    ] + [
        ("dead_letter:t1", "DEAD_LETTER", "FIRING", "CRITICAL", json.dumps({"table_name": "t1"})),
        ("dead_letter:t2", "DEAD_LETTER", "FIRING", "CRITICAL", json.dumps({"table_name": "t2"})),
    ]
    # On next eval: 4 FRESHNESS still active, 2 resolved; 1 DEAD_LETTER still active, 1 resolved
    still_stale = [
        (f"b-{i:02d}", "m_loan", "KAFKA", "2026-11-23 00:00:00+00", 2000) for i in range(4)
    ]
    still_dl = [("t1", 20)]

    cur = FakeCursor(fetchall_results=[still_stale, still_dl, [], [], existing_states])
    conn = FakeConnection(cur)
    summary = evaluate_alerts(conn, cfg)

    # 4 FRESHNESS still firing → grouped suppression (above threshold=3), 0 new outbox
    # 1 DEAD_LETTER still firing → individual suppression (below threshold=3), 0 new outbox
    # 2 FRESHNESS resolved → below threshold=3 → 2 individual recovery events
    # 1 DEAD_LETTER resolved → below threshold=3 → 1 individual recovery event
    assert summary["active_count"] == 5
    assert summary["new_firing"] == 0
    assert summary["suppressed_firing"] == 5
    assert summary["resolved"] == 3
    assert summary["outbox_events"] == 3

    resolve_outbox = [params for sql, params in cur.executed if "INSERT INTO meta.alert_outbox" in sql]
    assert len(resolve_outbox) == 3
    assert all(p[3] == "ALERT_RESOLVED" for p in resolve_outbox)
    resolved_keys = {p[1] for p in resolve_outbox}
    assert resolved_keys == {"freshness:b-04:m_loan", "freshness:b-05:m_loan", "dead_letter:t2"}

    # Run again with same state → 0 new outbox events (no duplicate recovery)
    cur2 = FakeCursor(fetchall_results=[
        still_stale, still_dl, [], [],
        [row for row in existing_states if row[0] in {
            "freshness:b-00:m_loan", "freshness:b-01:m_loan", "freshness:b-02:m_loan",
            "freshness:b-03:m_loan", "dead_letter:t1",
        }],
    ])
    summary2 = evaluate_alerts(FakeConnection(cur2), cfg)
    assert summary2["outbox_events"] == 0
    assert summary2["resolved"] == 0

    # Now resolve 2 more FRESHNESS: only 2 left firing (below threshold=3) → 2 individual recovery
    less_stale = [(f"b-{i:02d}", "m_loan", "KAFKA", "2026-11-23 00:00:00+00", 2000) for i in range(2)]
    still_firing_states = [
        (f"freshness:b-{i:02d}:m_loan", "FRESHNESS", "FIRING", "CRITICAL",
         json.dumps({"source_id": f"b-{i:02d}", "table_name": "m_loan"}))
        for i in range(4)
    ] + [
        ("dead_letter:t1", "DEAD_LETTER", "FIRING", "CRITICAL", json.dumps({"table_name": "t1"})),
    ]
    cur3 = FakeCursor(fetchall_results=[less_stale, still_dl, [], [], still_firing_states])
    summary3 = evaluate_alerts(FakeConnection(cur3), cfg)
    assert summary3["resolved"] == 2
    assert summary3["outbox_events"] == 2
    resolve3 = [params for sql, params in cur3.executed if "INSERT INTO meta.alert_outbox" in sql]
    assert all(p[3] == "ALERT_RESOLVED" for p in resolve3)
    assert {p[1] for p in resolve3} == {"freshness:b-02:m_loan", "freshness:b-03:m_loan"}


def _mock_http_response(status: int = 200):
    mock_resp = MagicMock()
    mock_resp.status = status
    mock_resp.__enter__.return_value = mock_resp
    mock_resp.__exit__.return_value = False
    return mock_resp


def test_flush_outbox_opt_in_disabled():
    cur = FakeCursor()
    conn = FakeConnection(cur)
    res = flush_outbox(conn, AlertConfig(webhook_url=""))
    assert res == {"dispatched": 0, "failed": 0, "abandoned": 0, "reclaimed": 0, "status": "disabled"}
    assert len(cur.executed) == 0


def test_flush_outbox_idle_commits_transaction():
    cur = FakeCursor(fetchall_results=[[], []])
    conn = FakeConnection(cur)
    config = AlertConfig(webhook_url="https://hooks.example.com/alerts")
    res = flush_outbox(conn, config)
    assert res == {"dispatched": 0, "failed": 0, "abandoned": 0, "reclaimed": 0, "status": "idle"}
    assert conn.committed == 1
    claim_sql = next(sql for sql, _ in cur.executed if "SET status = 'CLAIMED'" in sql)
    assert "FOR UPDATE SKIP LOCKED" in claim_sql
    assert "CASE severity WHEN 'CRITICAL' THEN 0 ELSE 1 END" in claim_sql
    assert "attempts ASC" in claim_sql


def test_flush_outbox_commits_claim_before_http_delivery():
    event_id = "550e8400-e29b-41d4-a716-446655440000"
    claimed_at = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    payload = {"event_id": event_id, "event_type": "ALERT_FIRING", "alert_key": "connector:b1"}
    cur = FakeCursor(fetchall_results=[[], [(event_id, json.dumps(payload), 0, claimed_at)]])
    conn = FakeConnection(cur)
    config = AlertConfig(webhook_url="https://hooks.example.com/alerts")

    committed_during_delivery = None

    def fake_open(*args, **kwargs):
        nonlocal committed_during_delivery
        committed_during_delivery = conn.committed
        return _mock_http_response(200)

    with patch.object(_WEBHOOK_OPENER, "open", side_effect=fake_open):
        res = flush_outbox(conn, config)

    assert committed_during_delivery == 1
    assert conn.committed == 2
    assert res == {"dispatched": 1, "failed": 0, "abandoned": 0, "reclaimed": 0, "status": "processed"}

    outcome_calls = [(sql, params) for sql, params in cur.executed if "SET status = 'SENT'" in sql]
    assert len(outcome_calls) == 1
    assert "AND status = 'CLAIMED'" in outcome_calls[0][0]
    assert "AND claimed_at = %s" in outcome_calls[0][0]
    assert outcome_calls[0][1] == (event_id, claimed_at)


def test_flush_outbox_clamps_batch_to_fit_lease(caplog):
    # 1. Lease supporting multiple events: timeout=10s, lease=60s
    # safety_margin = min(60, 15) = 15s -> usable = 45s -> max_safe_batch = 4
    config_multi = AlertConfig(
        webhook_url="https://hooks.example.com/alerts",
        webhook_timeout_seconds=10.0,
        claim_lease_seconds=60,
    )
    cur = FakeCursor(fetchall_results=[[], []])
    conn = FakeConnection(cur)

    # limit=3 <= max_safe_batch (4): no clamping, no warning
    with caplog.at_level(logging.WARNING):
        flush_outbox(conn, config_multi, limit=3)
    assert not any("Clamping flush_outbox batch limit" in r.message for r in caplog.records)
    claim_params = next(params for sql, params in cur.executed if "SET status = 'CLAIMED'" in sql)
    assert claim_params[0] == 3

    # limit=10 > max_safe_batch (4): clamps to 4 and emits warning
    cur2 = FakeCursor(fetchall_results=[[], []])
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        flush_outbox(FakeConnection(cur2), config_multi, limit=10)
    assert any("Clamping flush_outbox batch limit from 10 to 4" in r.message for r in caplog.records)
    claim_params2 = next(params for sql, params in cur2.executed if "SET status = 'CLAIMED'" in sql)
    assert claim_params2[0] == 4

    # 2. Lease supporting exactly 1 event: timeout=10s, lease=20s
    # safety_margin = 5s -> usable = 15s -> max_safe_batch = 1
    config_one = AlertConfig(
        webhook_url="https://hooks.example.com/alerts",
        webhook_timeout_seconds=10.0,
        claim_lease_seconds=20,
    )
    cur3 = FakeCursor(fetchall_results=[[], []])
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        flush_outbox(FakeConnection(cur3), config_one, limit=5)
    assert any("Clamping flush_outbox batch limit from 5 to 1" in r.message for r in caplog.records)
    claim_params3 = next(params for sql, params in cur3.executed if "SET status = 'CLAIMED'" in sql)
    assert claim_params3[0] == 1


def test_flush_outbox_transient_retry_uses_realistic_urlerror_and_abandons_at_max():
    event_id = "660e8400-e29b-41d4-a716-446655440000"
    claimed_at = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    payload = {"event_id": event_id, "event_type": "ALERT_FIRING", "alert_key": "connector:b2"}

    # Below max_attempts: stays PENDING with backoff
    cur = FakeCursor(fetchall_results=[[], [(event_id, json.dumps(payload), 0, claimed_at)]])
    conn = FakeConnection(cur)
    config = AlertConfig(webhook_url="https://hooks.example.com/alerts", max_attempts=3)
    with patch.object(_WEBHOOK_OPENER, "open", side_effect=URLError(ConnectionRefusedError("Connection refused"))):
        res = flush_outbox(conn, config)

    assert res == {"dispatched": 0, "failed": 1, "abandoned": 0, "reclaimed": 0, "status": "processed"}
    assert conn.committed == 2
    retry_calls = [
        params
        for sql, params in cur.executed
        if "SET status = 'PENDING'" in sql and "next_attempt_at = NOW() + make_interval" in sql
    ]
    assert len(retry_calls) == 1
    backoff_secs, err_str, eid, fence_ts = retry_calls[0]
    assert 48 <= backoff_secs <= 72
    assert err_str == "URLError: ConnectionRefusedError"
    assert eid == event_id
    assert fence_ts == claimed_at

    # Reaching max_attempts (attempts=2 -> attempts+1 == 3): transitions to ABANDONED
    cur_max = FakeCursor(fetchall_results=[[], [(event_id, json.dumps(payload), 2, claimed_at)]])
    conn_max = FakeConnection(cur_max)
    http_503 = HTTPError("https://hooks.example.com/alerts", 503, "Unavailable", Message(), BytesIO())
    with patch.object(_WEBHOOK_OPENER, "open", side_effect=http_503):
        res_max = flush_outbox(conn_max, config)

    assert res_max == {"dispatched": 0, "failed": 1, "abandoned": 1, "reclaimed": 0, "status": "processed"}
    abandon_calls = [
        (sql, params)
        for sql, params in cur_max.executed
        if "SET status = 'ABANDONED'" in sql and "FROM expired" not in sql
    ]
    assert len(abandon_calls) == 1
    assert abandon_calls[0][1] == ("HTTPError: 503", event_id, claimed_at)


@pytest.mark.parametrize("code", [301, 302, 307, 400, 404, 410])
def test_flush_outbox_permanent_and_redirect_errors_abandon_immediately(code):
    event_id = "660e8400-e29b-41d4-a716-446655440001"
    claimed_at = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    payload = {"event_id": event_id, "event_type": "ALERT_FIRING", "alert_key": "connector:b2"}
    cur = FakeCursor(fetchall_results=[[], [(event_id, json.dumps(payload), 0, claimed_at)]])
    conn = FakeConnection(cur)
    config = AlertConfig(webhook_url="https://hooks.example.com/alerts", max_attempts=10)

    err = HTTPError("https://hooks.example.com/alerts", code, "Err", Message(), BytesIO())
    with patch.object(_WEBHOOK_OPENER, "open", side_effect=err):
        res = flush_outbox(conn, config)

    assert res == {"dispatched": 0, "failed": 1, "abandoned": 1, "reclaimed": 0, "status": "processed"}
    abandon_calls = [
        params for sql, params in cur.executed if "SET status = 'ABANDONED'" in sql and "FROM expired" not in sql
    ]
    assert abandon_calls == [(f"HTTPError: {code}", event_id, claimed_at)]


@pytest.mark.parametrize("code", [408, 429])
def test_flush_outbox_408_and_429_are_transient(code):
    event_id = "660e8400-e29b-41d4-a716-446655440002"
    claimed_at = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    payload = {"event_id": event_id, "event_type": "ALERT_FIRING", "alert_key": "connector:b2"}
    cur = FakeCursor(fetchall_results=[[], [(event_id, json.dumps(payload), 0, claimed_at)]])
    conn = FakeConnection(cur)
    config = AlertConfig(webhook_url="https://hooks.example.com/alerts", max_attempts=5)

    err = HTTPError("https://hooks.example.com/alerts", code, "Retryable", Message(), BytesIO())
    with patch.object(_WEBHOOK_OPENER, "open", side_effect=err):
        res = flush_outbox(conn, config)

    assert res == {"dispatched": 0, "failed": 1, "abandoned": 0, "reclaimed": 0, "status": "processed"}
    assert any("SET status = 'PENDING'" in sql for sql, _ in cur.executed)


def test_webhook_opener_disables_automatic_redirects():
    handler = next(h for h in _WEBHOOK_OPENER.handlers if isinstance(h, _NoRedirectHandler))
    req = MagicMock()
    req.full_url = "https://hooks.example.com/alerts"
    assert handler.redirect_request(req, None, 302, "Found", Message(), "https://attacker.example/steal") is None


def test_webhook_opener_rejects_redirect_without_forwarding_auth():
    """Real HTTP test: opener raises HTTPError on 302 and never follows to the target."""
    import http.server
    import threading

    target_received: list[dict] = []

    class TargetHandler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            target_received.append(dict(self.headers))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *a):
            pass

    class RedirectHandler(http.server.BaseHTTPRequestHandler):
        target_port: int = 0

        def do_POST(self):
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{RedirectHandler.target_port}/")
            self.end_headers()

        def log_message(self, *a):
            pass

    target_server = http.server.HTTPServer(("127.0.0.1", 0), TargetHandler)
    RedirectHandler.target_port = target_server.server_address[1]
    redirect_server = http.server.HTTPServer(("127.0.0.1", 0), RedirectHandler)

    target_thread = threading.Thread(target=target_server.serve_forever)
    redirect_thread = threading.Thread(target=redirect_server.serve_forever)
    target_thread.start()
    redirect_thread.start()

    try:
        redirect_port = redirect_server.server_address[1]
        url = f"http://127.0.0.1:{redirect_port}/"
        data = b'{"event_id": "test-redirect"}'
        req = urllib.request.Request(
            url, data=data, headers={"Authorization": "Bearer secret", "Content-Type": "application/json"},
            method="POST",
        )

        with pytest.raises(urllib.error.HTTPError) as exc_info:
            _WEBHOOK_OPENER.open(req, timeout=5)
        assert exc_info.value.code == 302
        assert target_received == [], "redirect target must never receive the request"
    finally:
        redirect_server.shutdown()
        target_server.shutdown()
        redirect_thread.join(timeout=5)
        target_thread.join(timeout=5)


def test_flush_outbox_prioritizes_critical_fresh_alerts_ahead_of_stale_backlog():
    critical_id = "110e8400-e29b-41d4-a716-446655440000"
    claimed_at = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    payload = {"event_id": critical_id, "event_type": "ALERT_FIRING", "alert_key": "freshness:b1:m_loan"}
    cur = FakeCursor(fetchall_results=[[], [(critical_id, json.dumps(payload), 0, claimed_at)]])
    conn = FakeConnection(cur)
    config = AlertConfig(webhook_url="https://hooks.example.com/alerts")

    with patch.object(_WEBHOOK_OPENER, "open", return_value=_mock_http_response(200)):
        res = flush_outbox(conn, config, limit=1)

    assert res["dispatched"] == 1
    claim_sql = next(sql for sql, _ in cur.executed if "SET status = 'CLAIMED'" in sql)
    critical_idx = claim_sql.index("CASE severity WHEN 'CRITICAL' THEN 0 ELSE 1 END")
    attempts_idx = claim_sql.index("attempts ASC")
    created_idx = claim_sql.index("created_at ASC")
    assert critical_idx < attempts_idx < created_idx


def test_flush_outbox_expired_lease_recovery_and_abandonment():
    e1 = "880e8400-e29b-41d4-a716-446655440000"
    claimed_at = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    payload = {"event_id": e1, "event_type": "ALERT_FIRING", "alert_key": "connector:b4"}

    # Reclaimed -> PENDING -> claimed & dispatched
    cur = FakeCursor(fetchall_results=[[(e1, "PENDING")], [(e1, json.dumps(payload), 1, claimed_at)]])
    conn = FakeConnection(cur)
    config = AlertConfig(webhook_url="https://hooks.example.com/alerts", max_attempts=5, claim_lease_seconds=300)
    with patch.object(_WEBHOOK_OPENER, "open", return_value=_mock_http_response(200)):
        res = flush_outbox(conn, config)

    assert res == {"dispatched": 1, "failed": 0, "abandoned": 0, "reclaimed": 1, "status": "processed"}

    # Reclaimed at attempt cap -> ABANDONED immediately with no HTTP batch
    cur_cap = FakeCursor(fetchall_results=[[(e1, "ABANDONED")], []])
    conn_cap = FakeConnection(cur_cap)
    with patch.object(_WEBHOOK_OPENER, "open") as mock_open:
        res_cap = flush_outbox(conn_cap, config)
    mock_open.assert_not_called()
    assert res_cap == {"dispatched": 0, "failed": 0, "abandoned": 1, "reclaimed": 1, "status": "idle"}
    assert conn_cap.committed == 1


def test_flush_outbox_stale_worker_fence_ignored_on_zero_rowcount():
    event_id = "990e8400-e29b-41d4-a716-446655440000"
    claimed_at = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    payload = {"event_id": event_id, "event_type": "ALERT_FIRING", "alert_key": "connector:b5"}

    class StaleFenceCursor(FakeCursor):
        def execute(self, sql: str, params=None, stream=None):
            super().execute(sql, params, stream)
            self.rowcount = 0 if "SET status = 'SENT'" in sql else 1

    cur = StaleFenceCursor(fetchall_results=[[], [(event_id, json.dumps(payload), 0, claimed_at)]])
    conn = FakeConnection(cur)
    config = AlertConfig(webhook_url="https://hooks.example.com/alerts")
    with patch.object(_WEBHOOK_OPENER, "open", return_value=_mock_http_response(200)):
        res = flush_outbox(conn, config)

    assert res == {"dispatched": 0, "failed": 0, "abandoned": 0, "reclaimed": 0, "status": "processed"}
    assert conn.committed == 2


def test_flush_outbox_outcome_db_error_keeps_claim_committed_and_rolls_back_tx2():
    event_id = "770e8400-e29b-41d4-a716-446655440000"
    claimed_at = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    payload = {"event_id": event_id, "event_type": "ALERT_FIRING", "alert_key": "connector:b3"}

    class FailingOutcomeCursor(FakeCursor):
        def execute(self, sql: str, params=None, stream=None):
            if "SET status = 'SENT'" in sql:
                raise RuntimeError("disk failure")
            super().execute(sql, params, stream)

    cur = FailingOutcomeCursor(fetchall_results=[[], [(event_id, json.dumps(payload), 0, claimed_at)]])
    conn = FakeConnection(cur)
    config = AlertConfig(webhook_url="https://hooks.example.com/alerts")

    with patch.object(_WEBHOOK_OPENER, "open", return_value=_mock_http_response(200)), pytest.raises(
        RuntimeError, match="disk failure"
    ):
        flush_outbox(conn, config)

    assert conn.committed == 1
    assert conn.rolled_back >= 1


def test_purge_alert_history_retention_precedence(monkeypatch):
    cur = FakeCursor(fetchone_results=[
        ('{"purged_outbox_rows": 5, "purged_state_rows": 2}',),
        ('{"purged_outbox_rows": 3, "purged_state_rows": 1}',),
        ('{"purged_outbox_rows": 2, "purged_state_rows": 0}',),
    ])
    conn = FakeConnection(cur)

    # Positional argument still works
    res1 = purge_alert_history(conn, 60)
    assert res1 == {"purged_outbox_rows": 5, "purged_state_rows": 2}
    assert cur.last_sql == "SELECT meta.purge_alert_history(%s)"
    assert cur.last_params == (60,)

    # AlertConfig.retention_days used when retention_days is omitted
    cfg = AlertConfig(retention_days=30)
    res2 = purge_alert_history(conn, config=cfg)
    assert res2 == {"purged_outbox_rows": 3, "purged_state_rows": 1}
    assert cur.last_params == (30,)

    # FBI_ALERT_RETENTION_DAYS honored when both args are omitted
    monkeypatch.setenv("FBI_ALERT_RETENTION_DAYS", "14")
    res3 = purge_alert_history(conn)
    assert res3 == {"purged_outbox_rows": 2, "purged_state_rows": 0}
    assert cur.last_params == (14,)
    assert conn.committed == 3
