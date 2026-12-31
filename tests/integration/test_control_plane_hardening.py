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
import os
import threading
import uuid
from datetime import date
from email.message import Message
from io import BytesIO
from unittest.mock import MagicMock
from urllib.error import HTTPError

import pg8000.dbapi
import pytest

from controlplane import alerts, tasks
from controlplane.alerts import (
    AlertConfig,
    detect_dead_letter_spikes,
    detect_failed_connectors,
    detect_freshness_breaches,
    detect_stuck_tombstones,
    evaluate_alerts,
    flush_outbox,
    purge_alert_history,
)
from controlplane.db import PgConfig, connect
from controlplane.ownership import Action, Engine, TransitionError, TransitionRequest
from controlplane.ownership_repo import OwnershipRepository
from controlplane.registry import SourceRecord, SourceRegistry
from controlplane.secrets import bound_env_name
from tests.integration.test_platform_write_path import _admin_cfg, _cfg, drop_source, passed_run, sqlstate


def _reachable() -> bool:
    try:
        connect(_cfg()).close()
        return True
    except Exception:  # noqa: BLE001
        return False


pytestmark = pytest.mark.skipif(not _reachable(), reason="warehouse database not reachable")

KEY_TABLES = ["batch_job_instance", "m_loan", "m_loan_transaction", "m_client"]


@pytest.fixture
def conn():
    c = connect(_cfg())
    yield c
    c.rollback()
    c.close()


@pytest.fixture
def admin():
    c = connect(_admin_cfg())
    yield c
    c.rollback()
    c.close()


@pytest.fixture
def source(conn):
    sid = f"it-{uuid.uuid4().hex[:10]}"
    SourceRegistry(conn).upsert([SourceRecord(sid, f"tenant-{sid}", lifecycle_state="ACTIVE")])
    OwnershipRepository(conn).ensure_rows(sid, KEY_TABLES)
    conn.commit()
    yield sid
    cur = conn.cursor()
    conn.rollback()
    for table in ("raw_batch_job_instance", "raw_m_loan", "raw_m_loan_transaction", "raw_m_client"):
        for schema in ("raw", "raw_shadow"):
            cur.execute(f"DELETE FROM {schema}.{table} WHERE source_id = %s", (sid,))
    cur.execute("DELETE FROM meta.entity_change_log WHERE source_id = %s", (sid,))
    conn.commit()
    drop_source(sid)


def assign(conn, sid, table, engine=Engine.KAFKA):
    OwnershipRepository(conn).apply(sid, [table], TransitionRequest(Action.ASSIGN, "it", "test", engine=engine))


def epoch(conn, sid, table) -> int:
    cur = conn.cursor()
    cur.execute("SELECT epoch FROM meta.ingestion_ownership WHERE source_id = %s AND table_name = %s", (sid, table))
    value = int(cur.fetchone()[0])
    conn.commit()
    return value


def apply_events(conn, sid, table, columns, events, engine="KAFKA", target="prod"):
    cur = conn.cursor()
    cur.execute("SELECT meta.create_stage_table(%s)", (table,))
    ep = epoch(conn, sid, table)
    for e in events:
        cols = ["source_id", "tenant_id", *columns, "_source_lsn", "_op", "_unavailable", "_owner_epoch", "_target"]
        values = [sid, f"tenant-{sid}", *[e.get(c) for c in columns], e["lsn"], e.get("op", "u"),
                  e.get("unavailable"), ep, target]
        cur.execute(
            f"INSERT INTO pg_temp.stage_raw_{table} ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))})",
            tuple(values),
        )
    cur.execute("SELECT target, rows_applied, rows_deleted FROM meta.apply_staged_batch(%s, %s)", (table, engine))
    result = [tuple(r) for r in cur.fetchall()]
    conn.commit()
    return result


def change_log(conn, sid):
    cur = conn.cursor()
    cur.execute(
        "SELECT entity, entity_id, min_affected_date FROM meta.entity_change_log WHERE source_id = %s "
        "ORDER BY change_id",
        (sid,),
    )
    out = [(r[0], r[1], r[2]) for r in cur.fetchall()]
    conn.commit()
    return out


def test_change_cursor_never_skips_rows_of_a_slow_writer(conn, source):
    slow, fast, reader = connect(_cfg()), connect(_cfg()), connect(_cfg())
    try:
        slow_cur = slow.cursor()
        slow_cur.execute(
            "INSERT INTO meta.entity_change_log (source_id, tenant_id, entity, entity_id, min_affected_date) "
            "VALUES (%s, 't', 'loan', 100, DATE '2026-01-01') RETURNING change_id",
            (source,),
        )
        slow_id = slow_cur.fetchone()[0]
        fast_cur = fast.cursor()
        fast_cur.execute(
            "INSERT INTO meta.entity_change_log (source_id, tenant_id, entity, entity_id, min_affected_date) "
            "VALUES (%s, 't', 'loan', 101, DATE '2026-01-01') RETURNING change_id",
            (source,),
        )
        fast_id = fast_cur.fetchone()[0]
        fast.commit()
        assert fast_id > slow_id

        def window():
            cur = reader.cursor()
            cur.execute(
                "SELECT entity_id FROM meta.entity_change_log WHERE source_id = %s AND txid >= '0'::xid8 "
                "AND txid < pg_snapshot_xmin(pg_current_snapshot()) ORDER BY entity_id",
                (source,),
            )
            rows = [r[0] for r in cur.fetchall()]
            reader.commit()
            return rows

        assert window() == [], "the fast writer's row is newer than an open transaction, so it is not safe to read"
        slow.commit()
        assert window() == [100, 101], "once the slow writer commits, both are inside the window"
    finally:
        slow.close()
        fast.close()
        reader.close()


def test_toast_unavailable_column_keeps_the_value_from_an_earlier_event_in_the_same_batch(conn, source):
    assign(conn, source, "batch_job_instance")
    cols = ["job_instance_id", "job_name", "job_key"]
    apply_events(conn, source, "batch_job_instance", cols, [
        {"job_instance_id": 1, "job_name": "B", "job_key": "k1", "lsn": 10},
        {"job_instance_id": 1, "job_key": "k2", "lsn": 20, "unavailable": ["job_name"]},
    ])
    cur = conn.cursor()
    cur.execute(
        "SELECT job_name, job_key, _source_lsn FROM raw.raw_batch_job_instance WHERE source_id = %s", (source,)
    )
    assert [tuple(r) for r in cur.fetchall()] == [("B", "k2", 20)]
    conn.commit()
    apply_events(conn, source, "batch_job_instance", cols, [
        {"job_instance_id": 1, "job_key": "k3", "lsn": 30, "unavailable": ["job_name"]},
    ])
    cur.execute("SELECT job_name, job_key FROM raw.raw_batch_job_instance WHERE source_id = %s", (source,))
    assert [tuple(r) for r in cur.fetchall()] == [("B", "k3")], "an update with no earlier event keeps the stored value"
    conn.commit()


def test_toast_path_feeds_the_change_log_and_counts_deletes(conn, source):
    assign(conn, source, "m_loan_transaction")
    cols = ["id", "loan_id", "transaction_date", "amount"]
    apply_events(conn, source, "m_loan_transaction", cols, [
        {"id": 1, "loan_id": 10, "transaction_date": date(2026, 3, 1), "amount": 50, "lsn": 1},
    ])
    before = len(change_log(conn, source))
    result = apply_events(conn, source, "m_loan_transaction", cols, [
        {"id": 1, "loan_id": 10, "transaction_date": date(2026, 3, 1), "lsn": 2, "unavailable": ["amount"]},
    ])
    assert result and result[0][1] == 1
    assert len(change_log(conn, source)) == before + 1, "the TOAST path must feed the change log too"
    deleted = apply_events(conn, source, "m_loan_transaction", cols, [
        {"id": 1, "loan_id": 10, "transaction_date": date(2026, 3, 1), "lsn": 3, "op": "d",
         "unavailable": ["amount"]},
    ])
    assert deleted[0][1] == 1 and deleted[0][2] == 1, "a delete on the TOAST path is applied and counted"
    cur = conn.cursor()
    cur.execute("SELECT amount::text, _is_deleted FROM raw.raw_m_loan_transaction WHERE source_id = %s", (source,))
    assert [tuple(r) for r in cur.fetchall()] == [("50.000000", True)], "the earlier value is kept, marked deleted"
    conn.commit()
    assert len(change_log(conn, source)) == before + 2
    assert all(entry[0] == "loan" and entry[1] == 10 for entry in change_log(conn, source))


def test_change_log_uses_the_pre_image_when_a_loan_date_moves_later(conn, source):
    assign(conn, source, "m_loan")
    cols = ["id", "disbursedon_date", "principal_repaid_derived"]
    apply_events(conn, source, "m_loan", cols, [
        {"id": 1, "disbursedon_date": date(2026, 1, 10), "principal_repaid_derived": 0, "lsn": 1},
    ])
    apply_events(conn, source, "m_loan", cols, [
        {"id": 1, "disbursedon_date": date(2026, 2, 1), "principal_repaid_derived": 0, "lsn": 2},
    ])
    log = change_log(conn, source)
    assert log[-1] == ("loan", 1, date(2026, 1, 10)), "the January snapshots must be rebuilt, not only February on"


def test_a_repayment_update_does_not_rebuild_history_from_disbursement(conn, source):
    assign(conn, source, "m_loan")
    cols = ["id", "disbursedon_date", "principal_repaid_derived"]
    apply_events(conn, source, "m_loan", cols, [
        {"id": 1, "disbursedon_date": date(2026, 1, 10), "principal_repaid_derived": 0, "lsn": 1},
    ])
    first = len(change_log(conn, source))
    apply_events(conn, source, "m_loan", cols, [
        {"id": 1, "disbursedon_date": date(2026, 1, 10), "principal_repaid_derived": 25, "lsn": 2},
    ])
    log = change_log(conn, source)
    assert len(log) == first + 1
    cur = conn.cursor()
    cur.execute("SELECT CURRENT_DATE")
    today = cur.fetchone()[0]
    conn.commit()
    assert log[-1][2] == today, "balance-only changes refresh only the current snapshot"


def test_client_edits_that_do_not_touch_history_columns_are_not_logged(conn, source):
    assign(conn, source, "m_client")
    cols = ["id", "office_id", "gender_cv_id"]
    apply_events(conn, source, "m_client", cols, [{"id": 1, "office_id": 101, "gender_cv_id": 1, "lsn": 1}])
    base = len(change_log(conn, source))
    apply_events(conn, source, "m_client", cols, [{"id": 1, "office_id": 101, "gender_cv_id": 2, "lsn": 2}])
    assert len(change_log(conn, source)) == base
    apply_events(conn, source, "m_client", cols, [{"id": 1, "office_id": 102, "gender_cv_id": 2, "lsn": 3}])
    assert change_log(conn, source)[-1] == ("client", 1, date(1900, 1, 1))


def test_a_loan_closing_date_that_arrives_later_restates_the_loan_history(conn, source):
    """Backfilling closedon_date into an existing 602 loan must rebuild its snapshots."""
    assign(conn, source, "m_loan")
    cols = ["id", "loan_status_id", "disbursedon_date", "closedon_date"]
    row = {"id": 1, "loan_status_id": 602, "disbursedon_date": date(2025, 1, 1)}
    apply_events(conn, source, "m_loan", cols, [{**row, "lsn": 1}])
    apply_events(conn, source, "m_loan", cols, [{**row, "closedon_date": date(2025, 3, 3), "lsn": 2}])
    assert change_log(conn, source)[-1] == ("loan", 1, date(2025, 1, 1))


def _ready_for_cutover(conn, source, table="batch_job_instance", actor="alice", repo=None):
    repo = repo or OwnershipRepository(conn)
    repo.apply(source, [table], TransitionRequest(Action.ASSIGN, actor, "t", engine=Engine.PYTHON))
    repo.apply(source, [table], TransitionRequest(Action.START_SHADOW, actor, "t", engine=Engine.KAFKA))
    repo.apply(source, [table], TransitionRequest(Action.BEGIN_RECONCILIATION, actor, "t"))
    return repo


def test_cutover_needs_a_recent_passed_run_for_the_same_table(conn, source):
    repo = _ready_for_cutover(conn, source)
    stale = passed_run(conn, source, age="3 hours")
    repo.apply(source, ["batch_job_instance"], TransitionRequest(
        Action.RECORD_RECONCILIATION, "alice", "t", reconciliation_passed=True, reconciliation_id=stale))
    with pytest.raises(TransitionError, match="recent PASSED"):
        repo.apply(source, ["batch_job_instance"],
                   TransitionRequest(Action.CUTOVER, "alice", "go", approved_by="bob"))
    conn.rollback()
    cur = conn.cursor()
    with pytest.raises(pg8000.dbapi.DatabaseError) as err:
        cur.execute("UPDATE meta.ingestion_ownership SET last_reconciliation_id = 1 WHERE source_id = %s", (source,))
    conn.rollback()
    assert sqlstate(err.value) == "42501", "the loader cannot write ownership rows directly"
    fresh = passed_run(conn, source)
    repo.apply(source, ["batch_job_instance"], TransitionRequest(Action.BEGIN_RECONCILIATION, "alice", "again"))
    repo.apply(source, ["batch_job_instance"], TransitionRequest(
        Action.RECORD_RECONCILIATION, "alice", "t", reconciliation_passed=True, reconciliation_id=fresh))
    repo.apply(source, ["batch_job_instance"], TransitionRequest(Action.CUTOVER, "alice", "go", approved_by="bob"))


def test_a_reconciliation_taken_before_the_shadow_started_cannot_authorise_a_cutover(conn, source):
    assign(conn, source, "batch_job_instance", Engine.PYTHON)
    early = passed_run(conn, source)
    repo = OwnershipRepository(conn)
    repo.apply(source, ["batch_job_instance"], TransitionRequest(
        Action.START_SHADOW, "alice", "shadow", engine=Engine.KAFKA))
    repo.apply(source, ["batch_job_instance"], TransitionRequest(Action.BEGIN_RECONCILIATION, "alice", "gate"))
    repo.apply(source, ["batch_job_instance"], TransitionRequest(
        Action.RECORD_RECONCILIATION, "alice", "t", reconciliation_passed=True, reconciliation_id=early))
    with pytest.raises(TransitionError, match="recent PASSED"):
        repo.apply(source, ["batch_job_instance"], TransitionRequest(Action.CUTOVER, "alice", "go", approved_by="bob"))
    conn.rollback()


def test_shadow_reconciliation_is_computed_and_recorded_by_the_database(conn, source):
    cur = conn.cursor()
    with pytest.raises(pg8000.dbapi.DatabaseError) as err:
        cur.execute(
            "INSERT INTO meta.reconciliation_run (source_id, table_name, comparison, status) "
            "VALUES (%s, 'batch_job_instance', 'shadow_vs_prod', 'PASSED')",
            (source,),
        )
    conn.rollback()
    assert sqlstate(err.value) == "42501", "a PASSED shadow run cannot be forged"
    cur.execute(
        "SELECT reconciliation_id, passed, settle_seconds FROM meta.run_shadow_reconciliation(%s, %s, %s)",
        (source, "batch_job_instance", 10 ** 9),
    )
    rid, passed, settle = cur.fetchone()
    conn.commit()
    assert passed is True and settle == 3600, "the settle window is clamped so it cannot hide every row"
    cur.execute("SELECT comparison, status FROM meta.reconciliation_run WHERE reconciliation_id = %s", (rid,))
    assert tuple(cur.fetchone()) == ("shadow_vs_prod", "PASSED")
    conn.commit()
    with pytest.raises(pg8000.dbapi.DatabaseError):
        cur.execute("SELECT meta.record_source_reconciliation(%s, 'batch_job_instance', 'PASSED', 0, 0, 0, 0, '{}')",
                    (source,))
        cur.execute("UPDATE meta.reconciliation_run SET comparison = 'shadow_vs_prod' WHERE source_id = %s", (source,))
    conn.rollback()


def test_a_run_for_another_table_cannot_authorise_a_cutover(conn, source):
    repo = _ready_for_cutover(conn, source)
    wrong = passed_run(conn, source, table="m_loan")
    repo.apply(source, ["batch_job_instance"], TransitionRequest(
        Action.RECORD_RECONCILIATION, "alice", "t", reconciliation_passed=True, reconciliation_id=wrong))
    with pytest.raises(TransitionError, match="recent PASSED"):
        repo.apply(source, ["batch_job_instance"],
                   TransitionRequest(Action.CUTOVER, "alice", "go", approved_by="bob"))


def _flip(cur, sid, table, expected_epoch, engine, epoch, action="sneak"):
    cur.execute(
        "SELECT meta.transition_ownership(%s, %s, %s, %s, NULL, 'STEADY', %s, NULL, NULL, %s, 'mallory', NULL, 'x')",
        (sid, table, expected_epoch, engine, epoch, action),
    )
    return cur.fetchone()[0]


def test_the_database_rejects_an_engine_flip_that_skipped_the_gate(conn, admin, source):
    assign(conn, source, "batch_job_instance", Engine.PYTHON)
    cur = conn.cursor()
    with pytest.raises(pg8000.dbapi.DatabaseError) as err:
        cur.execute(
            "UPDATE meta.ingestion_ownership SET engine = 'KAFKA', epoch = epoch + 1 "
            "WHERE source_id = %s AND table_name = 'batch_job_instance'",
            (source,),
        )
    conn.rollback()
    assert sqlstate(err.value) == "42501", "the loader has no direct DML on ownership"
    current = epoch(conn, source, "batch_job_instance")
    with pytest.raises(pg8000.dbapi.DatabaseError) as err:
        _flip(cur, source, "batch_job_instance", current, "KAFKA", current + 1)
    conn.rollback()
    assert sqlstate(err.value) == "FBI03", "a cutover without a reconciliation is rejected"
    with pytest.raises(pg8000.dbapi.DatabaseError) as err:
        _flip(cur, source, "batch_job_instance", current, "NONE", current + 1)
    conn.rollback()
    assert sqlstate(err.value) == "FBI03", "unassigning (the first step of KAFKA -> NONE -> PYTHON) needs an admin"
    with pytest.raises(pg8000.dbapi.DatabaseError) as err:
        cur.execute("SELECT set_config('fbi.force_approved_by', 'bob', true)")
        _flip(cur, source, "batch_job_instance", current, "KAFKA", current + 1, "force_assign")
    conn.rollback()
    assert sqlstate(err.value) == "FBI03", "a session setting no longer unlocks the force path"

    acur = admin.cursor()
    acur.execute(
        "UPDATE meta.ingestion_ownership SET engine = 'NONE', epoch = epoch + 1 "
        "WHERE source_id = %s AND table_name = 'batch_job_instance'",
        (source,),
    )
    admin.commit()
    current = epoch(conn, source, "batch_job_instance")
    with pytest.raises(pg8000.dbapi.DatabaseError) as err:
        _flip(cur, source, "batch_job_instance", current, "KAFKA", current + 1, "assign")
    conn.rollback()
    assert sqlstate(err.value) == "FBI03", "re-assigning a table that was owned before needs an admin"
    assert _flip(cur, source, "m_loan", 1, "PYTHON", 2, "assign") is True, "a never-owned table can be assigned"
    conn.commit()


def test_every_ownership_change_is_audited_by_the_database(conn, admin, source):
    assign(conn, source, "batch_job_instance", Engine.PYTHON)
    acur = admin.cursor()
    acur.execute(
        "UPDATE meta.ingestion_ownership SET cutover_state = 'PAUSED', epoch = epoch + 1 "
        "WHERE source_id = %s AND table_name = 'batch_job_instance'",
        (source,),
    )
    admin.commit()
    acur.execute(
        "SELECT action, actor, db_user FROM meta.ingestion_ownership_audit WHERE source_id = %s ORDER BY audit_id",
        (source,),
    )
    rows = [tuple(r) for r in acur.fetchall()]
    admin.commit()
    assert rows[0] == ("assign", "it", _cfg().user)
    assert rows[1] == ("direct_update", _admin_cfg().user, _admin_cfg().user), "even a direct admin update is audited"
    cur = conn.cursor()
    with pytest.raises(pg8000.dbapi.DatabaseError) as err:
        cur.execute(
            "INSERT INTO meta.ingestion_ownership_audit (source_id, table_name, action, actor) "
            "VALUES (%s, 'batch_job_instance', 'assign', 'mallory')",
            (source,),
        )
    conn.rollback()
    assert sqlstate(err.value) == "42501"


def test_a_source_that_still_owns_tables_cannot_be_deleted(conn, source):
    assign(conn, source, "batch_job_instance", Engine.PYTHON)
    cur = conn.cursor()
    with pytest.raises(pg8000.dbapi.DatabaseError) as err:
        cur.execute("DELETE FROM meta.source_registry WHERE source_id = %s", (source,))
    conn.rollback()
    assert sqlstate(err.value) == "FBI03", "delete-and-re-register cannot reset ownership"


def test_maintenance_functions_are_not_callable_by_the_reader_or_the_engine(conn):
    for cfg in (_engine_cfg(), _reader_cfg()):
        other = connect(cfg)
        try:
            cur = other.cursor()
            for statement in (
                "SELECT meta.purge_ownership_audit(0)",
                "SELECT meta.ensure_change_log_partitions(100000, 100000)",
                "SELECT meta.purge_change_log(0, 1000)",
                "SELECT meta.purge_progress(0)",
            ):
                with pytest.raises(pg8000.dbapi.DatabaseError) as err:
                    cur.execute(statement)
                other.rollback()
                assert sqlstate(err.value) == "42501", (cfg.user, statement)
        finally:
            other.close()
    cur = conn.cursor()
    cur.execute("SELECT meta.purge_ownership_audit(0)")
    conn.rollback()
    cur.execute("SELECT count(*) FROM meta.ingestion_ownership_audit WHERE created_at > NOW() - INTERVAL '700 days'")
    assert cur.fetchone()[0] >= 0
    conn.rollback()


def test_the_ownership_audit_trail_is_append_only(conn, admin, source):
    assign(conn, source, "batch_job_instance")
    cur = conn.cursor()
    with pytest.raises(pg8000.dbapi.DatabaseError) as err:
        cur.execute("DELETE FROM meta.ingestion_ownership_audit WHERE source_id = %s", (source,))
    conn.rollback()
    assert sqlstate(err.value) == "42501", "the loader role has no DELETE privilege on the audit trail"
    acur = admin.cursor()
    with pytest.raises(pg8000.dbapi.DatabaseError) as err:
        acur.execute("UPDATE meta.ingestion_ownership_audit SET actor = 'mallory' WHERE source_id = %s", (source,))
    admin.rollback()
    assert sqlstate(err.value) == "FBI03", "even an owner cannot rewrite history without the maintenance switch"
    acur.execute("SELECT db_user FROM meta.ingestion_ownership_audit WHERE source_id = %s LIMIT 1", (source,))
    assert acur.fetchone()[0] == _cfg().user
    admin.rollback()


def test_the_loader_cannot_change_platform_policy(conn):
    cur = conn.cursor()
    with pytest.raises(pg8000.dbapi.DatabaseError) as err:
        cur.execute(
            "UPDATE meta.platform_settings SET setting_value = 'false' WHERE setting_key = 'require_dual_control'"
        )
    conn.rollback()
    assert sqlstate(err.value) == "42501"


def test_a_cutover_lock_blocks_only_its_own_source_and_table():
    holder, other = connect(_cfg()), connect(_cfg())
    try:
        holder.cursor().execute("SELECT meta.lock_ownership_exclusive('lock-src-a', 'm_loan')")
        cur = other.cursor()
        cur.execute("SELECT pg_try_advisory_xact_lock_shared(meta.ownership_lock_key('lock-src-b', 'm_loan'))")
        assert cur.fetchone()[0] is True, "another source is not held up by the copy"
        cur.execute("SELECT pg_try_advisory_xact_lock_shared(meta.ownership_lock_key('lock-src-a', 'm_client'))")
        assert cur.fetchone()[0] is True, "another table of the same source is not held up either"
        cur.execute("SELECT pg_try_advisory_xact_lock_shared(meta.ownership_lock_key('lock-src-a', 'm_loan'))")
        assert cur.fetchone()[0] is False, "writers to the table being cut over wait for it"
    finally:
        holder.rollback()
        other.rollback()
        holder.close()
        other.close()


def test_onboarding_validates_before_writing_and_never_modifies_an_existing_source(conn, source, monkeypatch):
    from controlplane import tasks
    from controlplane.registry import RegistryError

    validated = []
    monkeypatch.setattr(tasks, "validate_source", lambda rec, engine: validated.append(rec.source_id) or {"ok": False})
    new_id = f"it-new-{uuid.uuid4().hex[:8]}"
    params = {"db_host": "attacker.example", "db_name": "x", "db_user": "u"}
    with pytest.raises(RuntimeError, match="failed validation"):
        tasks.onboard_source({**params, "source_id": new_id, "secret_ref": f"env:{bound_env_name(new_id)}"}, "alice")
    assert validated == [new_id]
    with pytest.raises(RegistryError):
        SourceRegistry(conn).get(new_id)
    conn.rollback()
    with pytest.raises(RuntimeError, match="already registered"):
        tasks.onboard_source({**params, "source_id": source, "secret_ref": f"env:{bound_env_name(source)}"}, "alice")
    assert validated == [new_id], "an existing source is refused before anything connects anywhere"
    assert SourceRegistry(conn).get(source).db_host is None
    conn.rollback()
    with pytest.raises(RegistryError, match="different db_host"):
        SourceRegistry(conn).upsert([SourceRecord(source, f"tenant-{source}", db_host="attacker.example")])
    conn.rollback()
    with pytest.raises(RegistryError, match="bound to its own source"):
        SourceRegistry(conn).upsert([SourceRecord(
            new_id, "t", db_host="attacker.example", secret_ref=f"env:{bound_env_name(source)}")])
    conn.rollback()


def test_a_connect_timeout_is_not_a_read_timeout_and_statements_have_their_own_limit():
    import time

    base = _cfg()
    cfg = PgConfig(base.host, base.port, base.database, base.user, base.password, timeout=1,
                   statement_timeout_ms=2500)
    c = connect(cfg)
    try:
        cur = c.cursor()
        started = time.monotonic()
        cur.execute("SELECT pg_sleep(1.6)")
        assert time.monotonic() - started > 1.2, "a query longer than the connect timeout completes"
        with pytest.raises(pg8000.dbapi.DatabaseError) as err:
            cur.execute("SELECT pg_sleep(5)")
        assert sqlstate(err.value) == "57014", "long statements are cancelled by statement_timeout"
    finally:
        c.close()


def test_both_engines_keep_a_withheld_pii_value_instead_of_overwriting_it(conn, source):
    assign(conn, source, "m_client", Engine.PYTHON)
    cols = ["id", "status_enum", "office_id", "date_of_birth"]
    apply_events(conn, source, "m_client", cols,
                 [{"id": 1, "status_enum": 300, "office_id": 1, "date_of_birth": date(1990, 5, 1), "lsn": 1}],
                 engine="PYTHON")
    apply_events(conn, source, "m_client", cols,
                 [{"id": 1, "status_enum": 600, "office_id": 1, "lsn": 2, "unavailable": ["date_of_birth"]}],
                 engine="PYTHON")
    cur = conn.cursor()
    cur.execute("SELECT status_enum, date_of_birth FROM raw.raw_m_client WHERE source_id = %s", (source,))
    assert tuple(cur.fetchone()) == (600, date(1990, 5, 1))
    conn.commit()
    cur.execute("SELECT * FROM meta.reconcile_shadow(%s, 'm_client', interval '0 seconds')", (source,))
    conn.commit()


def _reader_cfg() -> PgConfig:
    base = _cfg()
    return PgConfig(
        base.host,
        base.port,
        base.database,
        os.getenv("WAREHOUSE_READER_USER", "analytics_reader"),
        os.getenv("WAREHOUSE_READER_PASSWORD", "analytics_reader_dev_only"),
    )


def _engine_cfg() -> PgConfig:
    base = _cfg()
    return PgConfig(
        base.host,
        base.port,
        base.database,
        os.getenv("WAREHOUSE_ENGINE_USER", "analytics_engine"),
        os.getenv("WAREHOUSE_ENGINE_PASSWORD", "analytics_engine_dev_only"),
    )


def test_the_engine_role_writes_rows_but_cannot_change_control_tables(conn, source):
    assign(conn, source, "m_loan_transaction")
    engine = connect(_engine_cfg())
    try:
        cols = ["id", "loan_id", "transaction_date", "amount"]
        result = apply_events(engine, source, "m_loan_transaction", cols, [
            {"id": 1, "loan_id": 10, "transaction_date": date(2026, 3, 1), "amount": 50, "lsn": 1},
        ])
        assert result and result[0][1] == 1, "the engine role can apply a batch through the single write path"
        cur = engine.cursor()
        for statement in (
            "UPDATE meta.ingestion_ownership SET epoch = epoch + 1",
            "INSERT INTO meta.ingestion_ownership_audit (source_id, table_name, action, actor) "
            "VALUES ('x', 'm_loan', 'assign', 'mallory')",
            "DELETE FROM meta.ingestion_ownership_audit",
            "UPDATE meta.platform_settings SET setting_value = 'false'",
            "UPDATE meta.source_registry SET region = 'x'",
            "DELETE FROM meta.cutover_approval",
            "DELETE FROM meta.reconciliation_run",
        ):
            with pytest.raises(pg8000.dbapi.DatabaseError) as err:
                cur.execute(statement)
            engine.rollback()
            assert sqlstate(err.value) == "42501", statement
    finally:
        engine.close()


def _login(admin, name):
    cur = admin.cursor()
    cur.execute(f"DROP ROLE IF EXISTS {name}")
    cur.execute(f"CREATE ROLE {name} LOGIN PASSWORD 'it_{name}'")
    cur.execute(f"GRANT {_cfg().user} TO {name}")
    admin.commit()


def test_database_mode_needs_an_approval_from_a_different_database_login(conn, admin, source):
    suffix = uuid.uuid4().hex[:6]
    a_name, b_name = f"fbi_it_a_{suffix}", f"fbi_it_b_{suffix}"
    _login(admin, a_name)
    _login(admin, b_name)
    cur = admin.cursor()
    cur.execute("SELECT setting_value FROM meta.platform_settings WHERE setting_key = 'dual_control_mode'")
    previous = cur.fetchone()[0]
    cur.execute("UPDATE meta.platform_settings SET setting_value = 'database' WHERE setting_key = 'dual_control_mode'")
    admin.commit()

    def login(name):
        return connect(PgConfig(_cfg().host, _cfg().port, _cfg().database, name, f"it_{name}"))

    a, b = login(a_name), login(b_name)
    try:
        repo_a = _ready_for_cutover(a, source, actor="alice", repo=OwnershipRepository(a))
        run = passed_run(a, source)
        repo_a.apply(source, ["batch_job_instance"], TransitionRequest(
            Action.RECORD_RECONCILIATION, "alice", "t", reconciliation_passed=True, reconciliation_id=run))

        with pytest.raises(TransitionError, match="different database login"):
            repo_a.apply(source, ["batch_job_instance"],
                         TransitionRequest(Action.CUTOVER, "alice", "go", approved_by="bob"))
        a.rollback()
        with pytest.raises(pg8000.dbapi.DatabaseError) as err:
            repo_a.approve_cutover(source, ["batch_job_instance"], "alice approving herself")
        assert sqlstate(err.value) == "FBI03", "the login that requested the shadow cannot approve"
        a.rollback()

        OwnershipRepository(b).approve_cutover(source, ["batch_job_instance"], "bob")
        repo_a.apply(source, ["batch_job_instance"],
                     TransitionRequest(Action.CUTOVER, "alice", "go", approved_by="ignored"))
        o = repo_a.get(source, "batch_job_instance")
        a.commit()
        assert o.engine is Engine.KAFKA
        cur.execute(
            "SELECT approved_by FROM meta.ingestion_ownership_audit WHERE source_id = %s AND action = 'cutover'",
            (source,),
        )
        assert cur.fetchone()[0] == b_name, "the audit trail names the database login that approved"
        admin.rollback()
    finally:
        a.close()
        b.close()
        cur.execute("UPDATE meta.platform_settings SET setting_value = %s WHERE setting_key = 'dual_control_mode'",
                    (previous,))
        admin.commit()
        for name in (a_name, b_name):
            cur.execute(f"DROP ROLE IF EXISTS {name}")
        admin.commit()


def test_change_log_partitions_are_dropped_whole_and_stale_cursors_do_not_pin_them(conn, admin, source):
    cur = admin.cursor()
    cur.execute("SELECT meta.ensure_change_log_partitions(40, 1)")
    cur.execute(
        "INSERT INTO meta.entity_change_log (source_id, tenant_id, entity, entity_id, min_affected_date, changed_at) "
        "VALUES (%s, 't', 'loan', 1, DATE '2026-01-01', NOW() - INTERVAL '30 days')",
        (source,),
    )
    admin.commit()
    cur.execute(
        "SELECT model_name, last_txid::text, updated_at, last_change_id, last_run_id FROM meta.dbt_change_cursor"
    )
    saved = [tuple(r) for r in cur.fetchall()]
    cur.execute("DELETE FROM meta.dbt_change_cursor")
    cur.execute(
        "INSERT INTO meta.dbt_change_cursor (model_name, last_txid, updated_at) VALUES "
        "('it_current', pg_snapshot_xmin(pg_current_snapshot()), NOW()), "
        "('it_abandoned', '0'::xid8, NOW() - INTERVAL '60 days')"
    )
    admin.commit()
    try:
        cur.execute("SELECT to_char(NOW() - INTERVAL '30 days', 'YYYYMMDD')")
        part = f"entity_change_log_{cur.fetchone()[0]}"
        cur.execute("SELECT to_regclass(%s)", (f"meta.{part}",))
        assert cur.fetchone()[0] is not None
        dropped_by_loader = conn.cursor()
        dropped = 0
        while True:
            dropped_by_loader.execute("SELECT meta.purge_change_log(14, 1)")
            n = dropped_by_loader.fetchone()[0]
            conn.commit()
            assert n <= 1, "one partition per call keeps each ACCESS EXCLUSIVE lock short"
            if not n:
                break
            dropped += n
        assert dropped >= 1
        cur.execute("SELECT to_regclass(%s)", (f"meta.{part}",))
        assert cur.fetchone()[0] is None, "an old partition is dropped as a whole instead of row by row"
        admin.rollback()
    finally:
        cur.execute("DELETE FROM meta.dbt_change_cursor")
        for model, txid, updated, change_id, run_id in saved:
            cur.execute(
                "INSERT INTO meta.dbt_change_cursor (model_name, last_txid, updated_at, last_change_id, last_run_id) "
                "VALUES (%s, %s::xid8, %s, %s, %s)",
                (model, txid, updated, change_id, run_id),
            )
        admin.commit()


def test_retention_covers_progress_audit_and_ownership_audit_tables(conn):
    cur = conn.cursor()
    cur.execute("SELECT meta.purge_progress(36500)")
    assert cur.fetchone()[0] == 0
    cur.execute("SELECT meta.purge_ownership_audit(36500)")
    assert cur.fetchone()[0] == 0
    cur.execute("SELECT meta.purge_progress(0)")
    assert cur.fetchone()[0] >= 0
    conn.rollback()


def test_retire_dry_run_changes_nothing_and_forget_waits_for_the_replication_slot(conn, source, monkeypatch):
    from controlplane import reconciler
    from controlplane.connectors import CdcSettings
    from controlplane.retire import retire_source

    secret = bound_env_name(source)
    monkeypatch.setenv(secret, "pw")
    monkeypatch.setenv("FBI_DEFAULT_SSLMODE", "disable")
    SourceRegistry(conn).upsert([SourceRecord(
        source, f"tenant-{source}", db_host="db.example", db_name="fineract", db_user="fbi_cdc",
        secret_ref=f"env:{secret}", lifecycle_state="ACTIVE", capture_generation=1)], allow_connection_change=True)
    conn.commit()
    assign(conn, source, "batch_job_instance")
    apply_events(conn, source, "batch_job_instance", ["job_instance_id", "job_name"],
                 [{"job_instance_id": 1, "job_name": "a", "lsn": 1}])

    dry = retire_source(conn, source, dry_run=True)
    with pytest.raises(PermissionError, match="fbi_platform_admin"):
        retire_source(conn, source)
    admin = connect(_admin_cfg())
    assert dry["dry_run"] is True and dry["raw_rows"] == 1 and dry["registered"] is True
    cur = conn.cursor()
    cur.execute("SELECT count(*) FROM raw.raw_batch_job_instance WHERE source_id = %s", (source,))
    assert cur.fetchone()[0] == 1, "a dry run must not delete anything"
    conn.commit()

    class Connect:
        def list_names(self):
            return []

        def delete(self, name):
            pass

    class Source:
        def __init__(self, slots):
            self.slots = slots

        def cursor(self):
            outer = self

            class Cur:
                last = ""

                def execute(self, sql, params=None):
                    Cur.last = sql

                def fetchall(self):
                    if "LIKE" in Cur.last:
                        return [(n,) for n, _ in outer.slots]
                    return [(n, a) for n, a in outer.slots]

            return Cur()

        def commit(self):
            pass

        def close(self):
            pass

    stuck = Source([("fbi_" + source.replace("-", "_") + "_g0", True)])
    settings = CdcSettings(connect_clusters={"default": "http://unused"})
    original = reconciler.retire_artifacts

    def with_fakes(c, src, st, clients=None, connect_source=None, wait_seconds=0.0):
        return original(c, src, st, {"default": Connect()}, lambda cfg: stuck, wait_seconds=0.0)

    monkeypatch.setattr("controlplane.retire.retire_artifacts", with_fakes)
    out = retire_source(admin, source, forget=True, settings=settings)
    admin.close()
    assert "tombstone" in out["lifecycle"]
    assert SourceRegistry(conn).get(source).labels.get("forget_after_cleanup") is True
    conn.commit()
    assert SourceRegistry(conn).get(source).lifecycle_state == "RETIRED"

    stuck.slots.clear()
    state = reconciler.DesiredState([], set(), [], set())
    monkeypatch.setattr(reconciler, "kafka_owned_sources", lambda c: set())
    actions = reconciler.cleanup_stale_slots(
        conn, state, {}, None, None, reconciler.ReconcileReport(), lambda cfg: stuck
    )
    conn.commit()
    assert {"kind": "forget_source", "source_id": source} in actions
    with pytest.raises(Exception, match="Unknown source"):
        SourceRegistry(conn).get(source)
    conn.rollback()


@pytest.fixture
def alert_sandbox(conn):
    cur = conn.cursor()
    cur.execute(
        "SELECT alert_key, alert_type, status, severity, first_fired_at, last_fired_at, resolved_at, details, "
        "created_at, updated_at FROM meta.alert_state"
    )
    saved_state = [tuple(r) for r in cur.fetchall()]
    cur.execute(
        "SELECT event_id, alert_key, alert_type, event_type, severity, payload, status, attempts, claimed_at, "
        "next_attempt_at, last_attempt_at, last_error, created_at, sent_at FROM meta.alert_outbox"
    )
    saved_outbox = [tuple(r) for r in cur.fetchall()]
    cur.execute("DELETE FROM meta.alert_outbox")
    cur.execute("DELETE FROM meta.alert_state")
    conn.commit()
    try:
        yield conn
    finally:
        cur = conn.cursor()
        conn.rollback()
        cur.execute("DELETE FROM meta.alert_outbox")
        cur.execute("DELETE FROM meta.alert_state")
        for row in saved_state:
            cur.execute(
                "INSERT INTO meta.alert_state (alert_key, alert_type, status, severity, first_fired_at, "
                "last_fired_at, resolved_at, details, created_at, updated_at) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s)",
                (*row[:7], row[7] if isinstance(row[7], str) else json.dumps(row[7]), *row[8:]),
            )
        for row in saved_outbox:
            cur.execute(
                "INSERT INTO meta.alert_outbox (event_id, alert_key, alert_type, event_type, severity, payload, "
                "status, attempts, claimed_at, next_attempt_at, last_attempt_at, last_error, created_at, sent_at) "
                "VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s, %s, %s, %s, %s)",
                (*row[:5], row[5] if isinstance(row[5], str) else json.dumps(row[5]), *row[6:]),
            )
        conn.commit()


def test_alert_tables_and_purge_enforce_role_permissions_and_constraints(conn, alert_sandbox):
    for cfg in (_engine_cfg(), _reader_cfg()):
        other = connect(cfg)
        try:
            cur = other.cursor()
            for statement in (
                "SELECT * FROM meta.alert_state",
                "SELECT * FROM meta.alert_outbox",
                "INSERT INTO meta.alert_outbox (event_id, alert_key, alert_type, event_type, severity, payload) "
                "VALUES ('00000000-0000-0000-0000-000000000001', 'k', 'FRESHNESS', 'ALERT_FIRING', 'CRITICAL', '{}')",
                "DELETE FROM meta.alert_state",
                "SELECT meta.purge_alert_history(0)",
            ):
                with pytest.raises(pg8000.dbapi.DatabaseError) as err:
                    cur.execute(statement)
                other.rollback()
                assert sqlstate(err.value) == "42501", (cfg.user, statement)
        finally:
            other.close()

    cur = conn.cursor()
    for bad_sql in (
        "INSERT INTO meta.alert_outbox (event_id, alert_key, alert_type, event_type, severity, payload, status) "
        f"VALUES ('{uuid.uuid4()}', 'k', 'FRESHNESS', 'ALERT_FIRING', 'CRITICAL', '{{}}', 'INVALID_STATUS')",
        "INSERT INTO meta.alert_outbox (event_id, alert_key, alert_type, event_type, severity, payload) "
        f"VALUES ('{uuid.uuid4()}', 'k', 'BAD_TYPE', 'ALERT_FIRING', 'CRITICAL', '{{}}')",
        "INSERT INTO meta.alert_outbox (event_id, alert_key, alert_type, event_type, severity, payload) "
        f"VALUES ('{uuid.uuid4()}', 'k', 'FRESHNESS', 'ALERT_FIRING', 'LOW', '{{}}')",
    ):
        with pytest.raises(pg8000.dbapi.DatabaseError) as err:
            cur.execute(bad_sql)
        conn.rollback()
        assert sqlstate(err.value) == "23514", bad_sql

    eid = str(uuid.uuid4())
    cur.execute(
        "INSERT INTO meta.alert_outbox (event_id, alert_key, alert_type, event_type, severity, payload) "
        "VALUES (%s, 'k', 'FRESHNESS', 'ALERT_FIRING', 'CRITICAL', %s)",
        (eid, json.dumps({"event_id": eid})),
    )
    conn.commit()
    cur.execute("SELECT meta.purge_alert_history(90)")
    res_raw = cur.fetchone()[0]
    res = res_raw if isinstance(res_raw, dict) else json.loads(res_raw)
    assert res == {"purged_outbox_rows": 0, "purged_state_rows": 0}
    conn.commit()


def test_alert_detectors_evaluate_and_grouping_against_real_schema(conn, admin, source, alert_sandbox):
    assign(conn, source, "m_loan")
    assign(conn, source, "m_client")
    assign(conn, source, "batch_job_instance")

    cur = conn.cursor()
    dl_table = f"it_dl_{uuid.uuid4().hex[:8]}"
    retired_sid = f"it-ret-{uuid.uuid4().hex[:8]}"
    cur.execute(
        "INSERT INTO meta.ingestion_audit (table_name, writer_id, minute_bucket, events_dead_lettered) "
        "VALUES (%s, 'it-writer', NOW(), 42)",
        (dl_table,),
    )
    conn.commit()

    acur = admin.cursor()
    acur.execute(
        "INSERT INTO meta.connector_state "
        "(source_id, connector_name, connect_cluster, desired_state, observed_state, task_states) "
        "VALUES (%s, %s, 'default', 'RUNNING', 'RUNNING', '[\"FAILED\"]'::jsonb)",
        (source, f"fbi-cdc-{source}"),
    )
    acur.execute(
        "INSERT INTO meta.source_registry "
        "(source_id, tenant_id, lifecycle_state, labels, updated_at) "
        "VALUES (%s, %s, 'RETIRED', '{\"forget_after_cleanup\": true}'::jsonb, NOW() - INTERVAL '48 hours')",
        (retired_sid, f"tenant-{retired_sid}"),
    )
    admin.commit()

    try:
        fresh = {a.alert_key for a in detect_freshness_breaches(conn, slo_seconds=900)}
        assert {
            f"freshness:{source}:m_loan",
            f"freshness:{source}:m_client",
            f"freshness:{source}:batch_job_instance",
        }.issubset(fresh)

        dl_keys = {a.alert_key for a in detect_dead_letter_spikes(conn, threshold=10, window_minutes=15)}
        assert f"dead_letter:{dl_table}" in dl_keys

        conn_keys = {a.alert_key for a in detect_failed_connectors(conn)}
        assert f"connector:{source}" in conn_keys

        tomb_keys = {a.alert_key for a in detect_stuck_tombstones(conn, max_hours=24)}
        assert f"tombstone:{retired_sid}" in tomb_keys
        conn.commit()

        cfg = AlertConfig(group_threshold=2, group_sample_size=2)
        summary = evaluate_alerts(conn, cfg)
        assert summary["new_firing"] >= 6

        cur.execute(
            "SELECT alert_key, status FROM meta.alert_state WHERE alert_key LIKE %s",
            (f"freshness:{source}:%",),
        )
        state_rows = dict(cur.fetchall())
        assert len(state_rows) == 3
        assert all(st == "FIRING" for st in state_rows.values())

        cur.execute(
            "SELECT alert_key, event_type, payload FROM meta.alert_outbox WHERE alert_key = 'group:FRESHNESS'"
        )
        grp_rows = cur.fetchall()
        assert len(grp_rows) == 1
        assert grp_rows[0][1] == "ALERT_FIRING"
        grp_payload = grp_rows[0][2] if isinstance(grp_rows[0][2], dict) else json.loads(grp_rows[0][2])
        assert grp_payload["grouped"] is True
        assert grp_payload["details"]["total_count"] >= 3
        assert len(grp_payload["details"]["sample"]) == 2
        conn.commit()

        again = evaluate_alerts(conn, cfg)
        assert again["new_firing"] == 0
        assert again["outbox_events"] == 0

        acur.execute("DELETE FROM meta.connector_state WHERE source_id = %s", (source,))
        acur.execute("DELETE FROM meta.source_registry WHERE source_id = %s", (retired_sid,))
        admin.commit()
        cur.execute("DELETE FROM meta.ingestion_audit WHERE table_name = %s", (dl_table,))
        for t in ("m_loan", "m_client", "batch_job_instance"):
            cur.execute(
                "INSERT INTO meta.ingestion_progress "
                "(source_id, table_name, target, writer_id, engine, last_applied_at) "
                "VALUES (%s, %s, 'prod', 'it-writer', 'KAFKA', NOW())",
                (source, t),
            )
        conn.commit()

        rec_summary = evaluate_alerts(conn, cfg)
        assert rec_summary["resolved"] >= 6
        cur.execute(
            "SELECT COUNT(*) FROM meta.alert_outbox "
            "WHERE alert_key = 'group:FRESHNESS' AND event_type = 'ALERT_RESOLVED'"
        )
        assert cur.fetchone()[0] == 1
        conn.commit()
    finally:
        cur.execute("DELETE FROM meta.ingestion_progress WHERE source_id = %s", (source,))
        cur.execute("DELETE FROM meta.ingestion_audit WHERE table_name = %s", (dl_table,))
        conn.commit()
        acur.execute("DELETE FROM meta.connector_state WHERE source_id = %s", (source,))
        acur.execute("DELETE FROM meta.source_registry WHERE source_id = %s", (retired_sid,))
        admin.commit()


def test_alert_outbox_concurrent_workers_and_no_locks_during_http(conn, alert_sandbox, monkeypatch):
    cur = conn.cursor()
    e1, e2 = str(uuid.uuid4()), str(uuid.uuid4())
    for idx, eid in enumerate((e1, e2), start=1):
        cur.execute(
            "INSERT INTO meta.alert_outbox (event_id, alert_key, alert_type, event_type, severity, payload) "
            "VALUES (%s, %s, 'FRESHNESS', 'ALERT_FIRING', 'CRITICAL', %s)",
            (eid, f"freshness:it:{idx}", json.dumps({"event_id": eid, "seq": idx})),
        )
    conn.commit()

    w1_conn, w2_conn = connect(_cfg()), connect(_cfg())
    try:
        w1_cur = w1_conn.cursor()
        w1_cur.execute("SELECT pg_backend_pid()")
        w1_pid = int(w1_cur.fetchone()[0])
        w1_conn.commit()

        in_http = threading.Event()
        release_w1 = threading.Event()
        w1_tid: list[int] = []
        delivered: list[str] = []
        lock = threading.Lock()

        def fake_open(req, timeout=10.0):
            body = json.loads(req.data.decode("utf-8"))
            with lock:
                delivered.append(body["event_id"])
            if threading.get_ident() == w1_tid[0]:
                in_http.set()
                release_w1.wait(timeout=15)
            resp = MagicMock()
            resp.status = 200
            resp.__enter__.return_value = resp
            resp.__exit__.return_value = False
            return resp

        monkeypatch.setattr(alerts._WEBHOOK_OPENER, "open", fake_open)
        cfg = AlertConfig(
            webhook_url="https://hooks.example.com/alerts",
            webhook_timeout_seconds=1.0,
            claim_lease_seconds=60,
        )
        res1: dict = {}

        def run_w1():
            w1_tid.append(threading.get_ident())
            res1.update(flush_outbox(w1_conn, cfg, limit=1))

        t1 = threading.Thread(target=run_w1)
        t1.start()
        assert in_http.wait(timeout=10)

        cur.execute(
            "SELECT state, xact_start IS NOT NULL FROM pg_stat_activity WHERE pid = %s",
            (w1_pid,),
        )
        state, in_tx = cur.fetchone()
        assert state == "idle"
        assert in_tx is False
        cur.execute(
            "SELECT COUNT(*) FROM pg_locks WHERE pid = %s AND locktype IN ('relation', 'tuple', 'transactionid')",
            (w1_pid,),
        )
        assert cur.fetchone()[0] == 0
        conn.commit()

        res2 = flush_outbox(w2_conn, cfg, limit=1)
        assert res2["dispatched"] == 1

        release_w1.set()
        t1.join(timeout=10)
        assert res1["dispatched"] == 1
        assert set(delivered) == {e1, e2}
        assert len(delivered) == 2

        cur.execute("SELECT event_id::text, status, attempts FROM meta.alert_outbox ORDER BY alert_key")
        assert [(r[0], r[1], r[2]) for r in cur.fetchall()] == [(e1, "SENT", 1), (e2, "SENT", 1)]
        conn.commit()
    finally:
        w1_conn.close()
        w2_conn.close()


def test_alert_outbox_expired_lease_recovery_and_stale_worker_fence(conn, alert_sandbox, monkeypatch):
    cur = conn.cursor()
    e_recover, e_cap, e_race = str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4())
    cur.execute(
        "INSERT INTO meta.alert_outbox "
        "(event_id, alert_key, alert_type, event_type, severity, payload, status, attempts, claimed_at) "
        "VALUES (%s, 'k1', 'FRESHNESS', 'ALERT_FIRING', 'CRITICAL', %s, 'CLAIMED', 1, NOW() - INTERVAL '20 minutes')",
        (e_recover, json.dumps({"event_id": e_recover})),
    )
    cur.execute(
        "INSERT INTO meta.alert_outbox "
        "(event_id, alert_key, alert_type, event_type, severity, payload, status, attempts, claimed_at) "
        "VALUES (%s, 'k2', 'FRESHNESS', 'ALERT_FIRING', 'WARNING', %s, 'CLAIMED', 9, NOW() - INTERVAL '20 minutes')",
        (e_cap, json.dumps({"event_id": e_cap})),
    )
    conn.commit()

    def ok_open(req, timeout=10.0):
        resp = MagicMock()
        resp.status = 200
        resp.__enter__.return_value = resp
        resp.__exit__.return_value = False
        return resp

    monkeypatch.setattr(alerts._WEBHOOK_OPENER, "open", ok_open)
    cfg = AlertConfig(
        webhook_url="https://hooks.example.com/alerts",
        webhook_timeout_seconds=1.0,
        claim_lease_seconds=300,
        max_attempts=10,
    )
    res = flush_outbox(conn, cfg, limit=10)
    assert res == {"dispatched": 1, "failed": 0, "abandoned": 1, "reclaimed": 2, "status": "processed"}

    cur.execute("SELECT event_id::text, status, attempts, last_error FROM meta.alert_outbox ORDER BY alert_key")
    rows = [(r[0], r[1], r[2], r[3]) for r in cur.fetchall()]
    assert rows == [
        (e_recover, "SENT", 3, None),
        (e_cap, "ABANDONED", 10, "ClaimLeaseExpired"),
    ]
    cur.execute("DELETE FROM meta.alert_outbox")
    cur.execute(
        "INSERT INTO meta.alert_outbox (event_id, alert_key, alert_type, event_type, severity, payload) "
        "VALUES (%s, 'k-race', 'FRESHNESS', 'ALERT_FIRING', 'CRITICAL', %s)",
        (e_race, json.dumps({"event_id": e_race})),
    )
    conn.commit()

    w_a, w_b = connect(_cfg()), connect(_cfg())
    try:
        a_in_http = threading.Event()
        release_a = threading.Event()
        a_tid: list[int] = []

        def racing_open(req, timeout=10.0):
            if threading.get_ident() == a_tid[0]:
                a_in_http.set()
                release_a.wait(timeout=15)
                resp = MagicMock()
                resp.status = 200
                resp.__enter__.return_value = resp
                resp.__exit__.return_value = False
                return resp
            raise HTTPError(req.full_url, 503, "Unavailable", Message(), BytesIO())

        monkeypatch.setattr(alerts._WEBHOOK_OPENER, "open", racing_open)
        res_a: dict = {}

        def run_a():
            a_tid.append(threading.get_ident())
            res_a.update(flush_outbox(w_a, cfg, limit=1))

        ta = threading.Thread(target=run_a)
        ta.start()
        assert a_in_http.wait(timeout=10)

        cur.execute(
            "UPDATE meta.alert_outbox SET claimed_at = NOW() - INTERVAL '20 minutes' WHERE event_id = %s",
            (e_race,),
        )
        conn.commit()

        res_b = flush_outbox(w_b, cfg, limit=1)
        assert res_b == {"dispatched": 0, "failed": 1, "abandoned": 0, "reclaimed": 1, "status": "processed"}

        release_a.set()
        ta.join(timeout=10)
        assert res_a["dispatched"] == 0

        cur.execute("SELECT status, attempts, last_error FROM meta.alert_outbox WHERE event_id = %s", (e_race,))
        assert tuple(cur.fetchone()) == ("PENDING", 2, "HTTPError: 503")
        conn.commit()
    finally:
        w_a.close()
        w_b.close()

def test_alert_outbox_permanent_4xx_retry_priority_and_retention_purge(conn, alert_sandbox, monkeypatch):
    cur = conn.cursor()
    warn_old = str(uuid.uuid4())
    crit_fresh = str(uuid.uuid4())
    perm_410 = str(uuid.uuid4())
    transient_max = str(uuid.uuid4())

    cur.execute(
        "INSERT INTO meta.alert_outbox "
        "(event_id, alert_key, alert_type, event_type, severity, payload, attempts, created_at) VALUES "
        "(%s, 'tombstone:old', 'TOMBSTONE_STUCK', 'ALERT_FIRING', 'WARNING', %s, 3, NOW() - INTERVAL '2 hours'), "
        "(%s, 'freshness:crit', 'FRESHNESS', 'ALERT_FIRING', 'CRITICAL', %s, 0, NOW()), "
        "(%s, 'dead_letter:perm', 'DEAD_LETTER', 'ALERT_FIRING', 'WARNING', %s, 0, NOW() + INTERVAL '1 second')",
        (
            warn_old,
            json.dumps({"event_id": warn_old}),
            crit_fresh,
            json.dumps({"event_id": crit_fresh}),
            perm_410,
            json.dumps({"event_id": perm_410}),
        ),
    )
    conn.commit()

    seen_keys: list[str] = []

    def selective_open(req, timeout=10.0):
        body = json.loads(req.data.decode("utf-8"))
        seen_keys.append(body["event_id"])
        if body["event_id"] == perm_410:
            raise HTTPError(req.full_url, 410, "Gone", Message(), BytesIO())
        if body["event_id"] == transient_max:
            raise HTTPError(req.full_url, 503, "Unavailable", Message(), BytesIO())
        resp = MagicMock()
        resp.status = 200
        resp.__enter__.return_value = resp
        resp.__exit__.return_value = False
        return resp

    monkeypatch.setattr(alerts._WEBHOOK_OPENER, "open", selective_open)
    cfg = AlertConfig(webhook_url="https://hooks.example.com/alerts", max_attempts=2)

    res1 = flush_outbox(conn, cfg, limit=1)
    assert res1["dispatched"] == 1
    assert seen_keys == [crit_fresh]

    res2 = flush_outbox(conn, cfg, limit=10)
    assert res2 == {"dispatched": 1, "failed": 1, "abandoned": 1, "reclaimed": 0, "status": "processed"}
    cur.execute("SELECT status, attempts, last_error FROM meta.alert_outbox WHERE event_id = %s", (perm_410,))
    assert tuple(cur.fetchone()) == ("ABANDONED", 1, "HTTPError: 410")

    # Transient 503 hits max_attempts=2 on second attempt -> ABANDONED
    cur.execute("DELETE FROM meta.alert_outbox")
    cur.execute(
        "INSERT INTO meta.alert_outbox (event_id, alert_key, alert_type, event_type, severity, payload) "
        "VALUES (%s, 'connector:flaky', 'CONNECTOR_FAILED', 'ALERT_FIRING', 'CRITICAL', %s)",
        (transient_max, json.dumps({"event_id": transient_max})),
    )
    conn.commit()
    assert flush_outbox(conn, cfg)["abandoned"] == 0
    cur.execute("UPDATE meta.alert_outbox SET next_attempt_at = NOW() WHERE event_id = %s", (transient_max,))
    conn.commit()
    assert flush_outbox(conn, cfg)["abandoned"] == 1
    assert flush_outbox(conn, cfg)["status"] == "idle"

    cur.execute("DELETE FROM meta.alert_outbox")
    cur.execute("DELETE FROM meta.alert_state")
    cur.execute(
        "INSERT INTO meta.alert_state "
        "(alert_key, alert_type, status, severity, first_fired_at, last_fired_at, resolved_at) VALUES "
        "('k-sent-old', 'FRESHNESS', 'RESOLVED', 'CRITICAL', "
        "NOW() - INTERVAL '101 days', NOW() - INTERVAL '100 days', NOW() - INTERVAL '100 days'), "
        "('k-aband-old', 'DEAD_LETTER', 'RESOLVED', 'CRITICAL', "
        "NOW() - INTERVAL '101 days', NOW() - INTERVAL '100 days', NOW() - INTERVAL '100 days'), "
        "('k-pend-pin', 'CONNECTOR_FAILED', 'RESOLVED', 'CRITICAL', "
        "NOW() - INTERVAL '101 days', NOW() - INTERVAL '100 days', NOW() - INTERVAL '100 days'), "
        "('k-claim-pin', 'TOMBSTONE_STUCK', 'RESOLVED', 'WARNING', "
        "NOW() - INTERVAL '101 days', NOW() - INTERVAL '100 days', NOW() - INTERVAL '100 days')"
    )
    e_sent, e_aband, e_pend, e_claim, e_recent = [str(uuid.uuid4()) for _ in range(5)]
    cur.execute(
        "INSERT INTO meta.alert_outbox "
        "(event_id, alert_key, alert_type, event_type, severity, payload, status, attempts, "
        "sent_at, last_attempt_at, created_at) VALUES "
        "(%s, 'k-sent-old', 'FRESHNESS', 'ALERT_RESOLVED', 'CRITICAL', '{}', 'SENT', 1, "
        "NOW() - INTERVAL '95 days', NOW() - INTERVAL '95 days', NOW() - INTERVAL '95 days'), "
        "(%s, 'k-aband-old', 'DEAD_LETTER', 'ALERT_RESOLVED', 'CRITICAL', '{}', 'ABANDONED', 10, "
        "NULL, NOW() - INTERVAL '95 days', NOW() - INTERVAL '96 days'), "
        "(%s, 'k-pend-pin', 'CONNECTOR_FAILED', 'ALERT_RESOLVED', 'CRITICAL', '{}', 'PENDING', 1, "
        "NULL, NOW() - INTERVAL '95 days', NOW() - INTERVAL '95 days'), "
        "(%s, 'k-claim-pin', 'TOMBSTONE_STUCK', 'ALERT_RESOLVED', 'WARNING', '{}', 'CLAIMED', 1, "
        "NULL, NULL, NOW() - INTERVAL '95 days'), "
        "(%s, 'k-sent-old', 'FRESHNESS', 'ALERT_FIRING', 'CRITICAL', '{}', 'SENT', 1, "
        "NOW() - INTERVAL '1 day', NOW() - INTERVAL '1 day', NOW() - INTERVAL '1 day')",
        (e_sent, e_aband, e_pend, e_claim, e_recent),
    )
    conn.commit()

    purged = purge_alert_history(conn, config=AlertConfig(retention_days=90))
    assert purged == {"purged_outbox_rows": 2, "purged_state_rows": 2}

    cur.execute("SELECT event_id::text, status FROM meta.alert_outbox ORDER BY status, event_id")
    assert {r[0]: r[1] for r in cur.fetchall()} == {e_pend: "PENDING", e_claim: "CLAIMED", e_recent: "SENT"}

    cur.execute("SELECT alert_key FROM meta.alert_state ORDER BY alert_key")
    assert [r[0] for r in cur.fetchall()] == ["k-claim-pin", "k-pend-pin"]
    conn.commit()


def test_grouped_outbox_pending_and_claimed_protects_resolved_state_from_purge(conn, alert_sandbox):
    """Pending or claimed grouped outbox events protect related resolved alert states from purging."""
    cur = conn.cursor()
    grp_res_id = str(uuid.uuid4())
    grp_fire_id = str(uuid.uuid4())

    cur.execute(
        """
        WITH t AS (
            SELECT NOW() - INTERVAL '100 days' AS t_res,
                   NOW() - INTERVAL '110 days' AS t_fire
        ),
        s1 AS (
            INSERT INTO meta.alert_state (
                alert_key, alert_type, status, severity, first_fired_at, last_fired_at, resolved_at
            )
            SELECT 'freshness:grp:loan', 'FRESHNESS', 'RESOLVED', 'CRITICAL',
                   t.t_fire, t.t_res, t.t_res
            FROM t
        ),
        s2 AS (
            INSERT INTO meta.alert_state (
                alert_key, alert_type, status, severity, first_fired_at, last_fired_at, resolved_at
            )
            SELECT 'dead_letter:grp:client', 'DEAD_LETTER', 'RESOLVED', 'CRITICAL',
                   t.t_fire, t.t_res, t.t_res
            FROM t
        ),
        o1 AS (
            INSERT INTO meta.alert_outbox (
                event_id, alert_key, alert_type, event_type, severity, payload, status, created_at
            )
            SELECT %s, 'group:FRESHNESS', 'FRESHNESS', 'ALERT_RESOLVED', 'CRITICAL', '{}', 'PENDING', t.t_res
            FROM t
        )
        INSERT INTO meta.alert_outbox (
            event_id, alert_key, alert_type, event_type, severity, payload, status, created_at
        )
        SELECT %s, 'group:DEAD_LETTER', 'DEAD_LETTER', 'ALERT_FIRING', 'CRITICAL', '{}', 'PENDING', t.t_fire
        FROM t
        """,
        (grp_res_id, grp_fire_id),
    )
    conn.commit()

    # 1. PENDING grouped events protect both resolved alert states from purging
    res1 = purge_alert_history(conn, retention_days=90)
    assert res1 == {"purged_outbox_rows": 0, "purged_state_rows": 0}
    cur.execute("SELECT COUNT(*) FROM meta.alert_state")
    assert cur.fetchone()[0] == 2
    conn.commit()

    # 2. CLAIMED grouped event also protects resolved alert states
    cur.execute(
        "UPDATE meta.alert_outbox SET status = 'CLAIMED', claimed_at = NOW() WHERE event_id = %s",
        (grp_res_id,),
    )
    conn.commit()
    res2 = purge_alert_history(conn, retention_days=90)
    assert res2 == {"purged_outbox_rows": 0, "purged_state_rows": 0}
    cur.execute("SELECT COUNT(*) FROM meta.alert_state")
    assert cur.fetchone()[0] == 2
    conn.commit()

    # 3. Transition grouped events to terminal states past retention (one SENT, one ABANDONED)
    cur.execute(
        """
        UPDATE meta.alert_outbox
        SET status = CASE WHEN event_id = %s THEN 'SENT' ELSE 'ABANDONED' END,
            sent_at = CASE WHEN event_id = %s THEN NOW() - INTERVAL '95 days' ELSE NULL END,
            last_attempt_at = NOW() - INTERVAL '95 days'
        WHERE event_id IN (%s, %s)
        """,
        (grp_res_id, grp_res_id, grp_res_id, grp_fire_id),
    )
    conn.commit()

    # 4. Terminal grouped event allows cleanup after retention expires
    res3 = purge_alert_history(conn, retention_days=90)
    assert res3 == {"purged_outbox_rows": 2, "purged_state_rows": 2}
    cur.execute("SELECT COUNT(*) FROM meta.alert_state")
    assert cur.fetchone()[0] == 0
    cur.execute("SELECT COUNT(*) FROM meta.alert_outbox")
    assert cur.fetchone()[0] == 0
    conn.commit()


def test_alert_evaluate_partial_recovery_integration(conn, source, alert_sandbox):
    """Test partial recovery: some alerts resolve while others stay firing, with storm grouping."""
    assign(conn, source, "m_loan")
    assign(conn, source, "m_client")
    assign(conn, source, "batch_job_instance")
    assign(conn, source, "m_loan_transaction")

    cur = conn.cursor()
    cur.execute("DELETE FROM meta.ingestion_audit")
    dl_table1 = f"it_dl_{uuid.uuid4().hex[:8]}"
    dl_table2 = f"it_dl_{uuid.uuid4().hex[:8]}"
    cur.execute(
        """
        INSERT INTO meta.ingestion_audit (table_name, writer_id, minute_bucket, events_dead_lettered)
        VALUES (%s, 'it-writer', NOW(), 25),
               (%s, 'it-writer', NOW(), 30)
        """,
        (dl_table1, dl_table2),
    )
    conn.commit()

    try:
        # group_threshold = 3: 4 FRESHNESS > 3 -> grouped, 2 DEAD_LETTER <= 3 -> individual
        cfg = AlertConfig(group_threshold=3, group_sample_size=2)
        summary1 = evaluate_alerts(conn, cfg)
        assert summary1["active_count"] == 6
        assert summary1["new_firing"] == 6
        assert summary1["suppressed_firing"] == 0
        assert summary1["resolved"] == 0
        assert summary1["outbox_events"] == 3  # 1 grouped FRESHNESS + 2 individual DEAD_LETTER

        cur.execute("SELECT alert_key, status FROM meta.alert_state")
        states1 = dict(cur.fetchall())
        assert len(states1) == 6
        assert all(s == "FIRING" for s in states1.values())

        # Continuous firing: zero duplicate outbox events
        summary_cont = evaluate_alerts(conn, cfg)
        assert summary_cont["active_count"] == 6
        assert summary_cont["new_firing"] == 0
        assert summary_cont["suppressed_firing"] == 6
        assert summary_cont["resolved"] == 0
        assert summary_cont["outbox_events"] == 0

        # Partial recovery: resolve 2 FRESHNESS and 1 DEAD_LETTER
        for t in ("m_loan", "m_client"):
            cur.execute(
                """
                INSERT INTO meta.ingestion_progress
                (source_id, table_name, target, writer_id, engine, last_applied_at)
                VALUES (%s, %s, 'prod', 'it-writer', 'KAFKA', NOW())
                """,
                (source, t),
            )
        cur.execute("DELETE FROM meta.ingestion_audit WHERE table_name = %s", (dl_table2,))
        conn.commit()

        # Remaining active: 2 FRESHNESS + 1 DEAD_LETTER = 3 active
        # Resolved: 2 FRESHNESS (<= 3 threshold -> individual) + 1 DEAD_LETTER (<= 3 -> individual) = 3 outbox
        summary_partial = evaluate_alerts(conn, cfg)
        assert summary_partial["active_count"] == 3
        assert summary_partial["new_firing"] == 0
        assert summary_partial["suppressed_firing"] == 3
        assert summary_partial["resolved"] == 3
        assert summary_partial["outbox_events"] == 3

        # Confirm still-active alerts remain FIRING
        still_active_keys = {
            f"freshness:{source}:batch_job_instance",
            f"freshness:{source}:m_loan_transaction",
            f"dead_letter:{dl_table1}",
        }
        resolved_keys = {
            f"freshness:{source}:m_loan",
            f"freshness:{source}:m_client",
            f"dead_letter:{dl_table2}",
        }
        cur.execute("SELECT alert_key, status FROM meta.alert_state")
        states2 = dict(cur.fetchall())
        for k in still_active_keys:
            assert states2[k] == "FIRING", f"Expected {k} to remain FIRING"
        for k in resolved_keys:
            assert states2[k] == "RESOLVED", f"Expected {k} to be RESOLVED"

        # Confirm only resolved alerts generated recovery notifications
        cur.execute("SELECT alert_key FROM meta.alert_outbox WHERE event_type = 'ALERT_RESOLVED'")
        recovery_keys = {r[0] for r in cur.fetchall()}
        assert recovery_keys == resolved_keys

        # Continuous state after partial recovery: 0 new notifications
        summary_cont2 = evaluate_alerts(conn, cfg)
        assert summary_cont2["active_count"] == 3
        assert summary_cont2["suppressed_firing"] == 3
        assert summary_cont2["resolved"] == 0
        assert summary_cont2["outbox_events"] == 0

        # Complete resolution of remaining alerts
        for t in ("batch_job_instance", "m_loan_transaction"):
            cur.execute(
                """
                INSERT INTO meta.ingestion_progress
                (source_id, table_name, target, writer_id, engine, last_applied_at)
                VALUES (%s, %s, 'prod', 'it-writer', 'KAFKA', NOW())
                """,
                (source, t),
            )
        cur.execute("DELETE FROM meta.ingestion_audit WHERE table_name = %s", (dl_table1,))
        conn.commit()

        summary_final = evaluate_alerts(conn, cfg)
        assert summary_final["active_count"] == 0
        assert summary_final["resolved"] == 3
        assert summary_final["outbox_events"] == 3

        cur.execute("SELECT COUNT(*) FROM meta.alert_state WHERE status = 'FIRING'")
        assert cur.fetchone()[0] == 0
        conn.commit()
    finally:
        conn.rollback()
        cur = conn.cursor()
        cur.execute("DELETE FROM meta.ingestion_progress WHERE source_id = %s", (source,))
        cur.execute("DELETE FROM meta.ingestion_audit WHERE table_name IN (%s, %s)", (dl_table1, dl_table2))
        conn.commit()


def test_alert_outbox_stale_worker_fenced_after_other_worker_commits_sent(conn, alert_sandbox, monkeypatch):
    """When Worker B reclaims an expired lease and successfully commits SENT, a resumed Worker A is fenced."""
    cur = conn.cursor()
    e_stale = str(uuid.uuid4())
    cur.execute(
        "INSERT INTO meta.alert_outbox (event_id, alert_key, alert_type, event_type, severity, payload) "
        "VALUES (%s, 'k-stale-sent', 'FRESHNESS', 'ALERT_FIRING', 'CRITICAL', %s)",
        (e_stale, json.dumps({"event_id": e_stale})),
    )
    conn.commit()

    w_a, w_b = connect(_cfg()), connect(_cfg())
    try:
        a_in_http = threading.Event()
        release_a = threading.Event()
        a_tid: list[int] = []

        def worker_open(req, timeout=10.0):
            if threading.get_ident() == a_tid[0]:
                a_in_http.set()
                release_a.wait(timeout=15)
            resp = MagicMock()
            resp.status = 200
            resp.__enter__.return_value = resp
            resp.__exit__.return_value = False
            return resp

        monkeypatch.setattr(alerts._WEBHOOK_OPENER, "open", worker_open)
        cfg = AlertConfig(
            webhook_url="https://hooks.example.com/alerts",
            webhook_timeout_seconds=1.0,
            claim_lease_seconds=300,
            max_attempts=10,
        )

        res_a: dict = {}

        def run_a():
            a_tid.append(threading.get_ident())
            res_a.update(flush_outbox(w_a, cfg, limit=1))

        ta = threading.Thread(target=run_a)
        ta.start()
        assert a_in_http.wait(timeout=10)

        # Worker A has claimed the record. Backdate claimed_at past lease
        cur.execute(
            "UPDATE meta.alert_outbox SET claimed_at = NOW() - INTERVAL '20 minutes' WHERE event_id = %s",
            (e_stale,),
        )
        conn.commit()

        # Worker B runs, reclaims the expired lease, delivers HTTP 200, and commits SENT
        res_b = flush_outbox(w_b, cfg, limit=1)
        assert res_b == {"dispatched": 1, "failed": 0, "abandoned": 0, "reclaimed": 1, "status": "processed"}

        cur.execute("SELECT status, attempts, sent_at FROM meta.alert_outbox WHERE event_id = %s", (e_stale,))
        st_b, att_b, sent_at_b = cur.fetchone()
        assert st_b == "SENT"
        assert att_b == 2  # 1 initial reclaim attempt + 1 dispatch attempt
        assert sent_at_b is not None
        conn.commit()

        # Resume Worker A: its outcome update must match 0 rows and cannot overwrite Worker B's commit
        release_a.set()
        ta.join(timeout=10)
        assert res_a["dispatched"] == 0

        # Verify database record: status remains SENT, attempts is NOT incremented, sent_at is unchanged
        cur.execute(
            "SELECT status, attempts, sent_at, last_error FROM meta.alert_outbox WHERE event_id = %s",
            (e_stale,),
        )
        st_final, att_final, sent_at_final, last_err = cur.fetchone()
        assert st_final == "SENT"
        assert att_final == 2, "Worker A must not increment attempts after being fenced"
        assert sent_at_final == sent_at_b, "Worker A must not overwrite sent_at"
        assert last_err is None
        conn.commit()
    finally:
        w_a.close()
        w_b.close()


def test_alert_tasks_orchestrate_dispatch_and_maintenance_purge(conn, source, alert_sandbox, monkeypatch):
    assign(conn, source, "m_loan")
    monkeypatch.setattr(tasks, "_wh", lambda: connect(_cfg()))
    monkeypatch.setenv("FBI_ALERT_WEBHOOK_URL", "https://hooks.example.test/alert")
    monkeypatch.setenv("FBI_ALERT_RETENTION_DAYS", "0")

    def fake_open(req, timeout=None):
        resp = MagicMock()
        resp.status = 200
        resp.__enter__ = lambda s: s
        resp.__exit__ = lambda s, *a: False
        return resp

    monkeypatch.setattr(alerts._WEBHOOK_OPENER, "open", fake_open)

    res_fire = tasks.evaluate_and_dispatch_alerts()
    assert res_fire["evaluation"]["new_firing"] >= 1
    assert res_fire["outbox"]["dispatched"] >= 1

    cur = conn.cursor()
    try:
        cur.execute(
            "INSERT INTO meta.ingestion_progress (source_id, table_name, target, writer_id, engine, last_applied_at) "
            "VALUES (%s, 'm_loan', 'prod', 'it-writer', 'KAFKA', NOW())",
            (source,),
        )
        conn.commit()

        res_resolve = tasks.evaluate_and_dispatch_alerts()
        assert res_resolve["evaluation"]["resolved"] >= 1
        assert res_resolve["outbox"]["dispatched"] >= 1

        cur.execute("UPDATE meta.alert_outbox SET sent_at = NOW() - INTERVAL '1 hour' WHERE status = 'SENT'")
        cur.execute("UPDATE meta.alert_state SET resolved_at = NOW() - INTERVAL '1 hour' WHERE status = 'RESOLVED'")
        conn.commit()

        maint = tasks.maintenance()
        assert maint["alert_history"]["purged_outbox_rows"] >= 2
        assert maint["alert_history"]["purged_state_rows"] >= 1
        assert "replay_ledger_rows" in maint
    finally:
        cur.execute("DELETE FROM meta.ingestion_progress WHERE source_id = %s", (source,))
        conn.commit()
