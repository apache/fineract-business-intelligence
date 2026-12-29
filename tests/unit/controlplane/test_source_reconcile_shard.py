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

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from controlplane import tasks
from controlplane.ownership import Engine
from controlplane.reconcile import ReconciliationResult
from controlplane.registry import SourceRecord

TABLES = ("m_client", "m_loan")


@pytest.fixture
def shard(monkeypatch):
    """Three registered sources with a fake source connection each; tests choose what goes wrong."""
    sources = [SourceRecord(s, s, db_host=s, db_name="x", db_user="x", secret_ref="env:X") for s in ("a", "b", "c")]
    env = SimpleNamespace(
        warehouse=MagicMock(), connections={s.source_id: MagicMock() for s in sources}, broken={}, mismatched=set(),
        recorded=[],
    )

    def step(*key):
        if key in env.broken:
            raise env.broken[key]

    def fake_resolve(ref, source_id):
        step("secret", source_id)
        return "pw"

    def fake_connect(cfg):
        step("connect", cfg.host)
        return env.connections[cfg.host]

    def fake_compare(src, wh, source_id, schema, table, bucket_size):
        step("compare", source_id, table.table_name)
        bad = (source_id, table.table_name) in env.mismatched
        return ReconciliationResult(source_id, table.table_name, "source_vs_warehouse", 5, mismatched_rows=int(bad))

    def fake_record(conn, result, status):
        env.recorded.append((result.source_id, result.table_name, status))
        return len(env.recorded)

    owned = [
        SimpleNamespace(source_id=s.source_id, table_name=t, engine=Engine.PYTHON) for s in sources for t in TABLES
    ]
    monkeypatch.setattr(tasks, "_wh", lambda: env.warehouse)
    monkeypatch.setattr(tasks, "load_contract", lambda: SimpleNamespace(
        tables=[SimpleNamespace(table_name=t) for t in TABLES]))
    monkeypatch.setattr(tasks, "SourceRegistry", lambda conn: MagicMock(list=lambda **kw: sources))
    monkeypatch.setattr(tasks, "OwnershipRepository", lambda conn: MagicMock(list=lambda: owned))
    monkeypatch.setattr(tasks.secrets, "resolve", fake_resolve)
    monkeypatch.setattr(tasks, "connect", fake_connect)
    monkeypatch.setattr(tasks.data_reconcile, "source_vs_warehouse", fake_compare)
    monkeypatch.setattr(tasks.data_reconcile, "record_run", fake_record)
    return env


def _passed(*source_ids):
    return [(s, t, "PASSED") for s in source_ids for t in TABLES]


def test_all_sources_are_checked(shard):
    assert tasks.source_reconcile_shard(0, 1) == {"checked": 6}
    assert shard.recorded == _passed("a", "b", "c")
    assert all(c.close.called for c in shard.connections.values())
    shard.warehouse.close.assert_called_once()


@pytest.mark.parametrize("step", ["connect", "secret"])
def test_unreachable_source_does_not_stop_the_others(shard, step):
    shard.broken[(step, "a")] = OSError("host is down")
    with pytest.raises(RuntimeError, match=r"^1 source\(s\) could not be checked: .*'a'.*host is down"):
        tasks.source_reconcile_shard(0, 1)
    assert shard.recorded == _passed("b", "c")
    shard.warehouse.close.assert_called_once()


def test_source_lost_midway_keeps_its_results_and_the_first_error(shard):
    shard.broken[("compare", "b", "m_loan")] = OSError("network error")
    shard.connections["b"].close.side_effect = OSError("connection is closed")
    with pytest.raises(RuntimeError, match="'b'.*network error"):
        tasks.source_reconcile_shard(0, 1)
    assert shard.recorded == [*_passed("a"), ("b", "m_client", "PASSED"), *_passed("c")]
    shard.warehouse.rollback.assert_called_once()


def test_mismatches_and_unreachable_sources_are_both_reported(shard):
    shard.broken[("connect", "a")] = OSError("host is down")
    shard.mismatched.add(("b", "m_loan"))
    with pytest.raises(RuntimeError) as exc:
        tasks.source_reconcile_shard(0, 1)
    assert "1 table(s) failed source reconciliation" in str(exc.value)
    assert "1 source(s) could not be checked" in str(exc.value)
    assert ("b", "m_loan", "FAILED") in shard.recorded


def test_task_timeout_still_stops_the_run(shard):
    # Airflow raises its task timeout as a BaseException.
    shard.broken[("compare", "a", "m_client")] = KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt):
        tasks.source_reconcile_shard(0, 1)
    assert shard.recorded == []
    shard.connections["a"].close.assert_called_once()
    shard.warehouse.close.assert_called_once()
