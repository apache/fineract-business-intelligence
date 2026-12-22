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

import os
import uuid
from datetime import UTC, datetime, timedelta

import pg8000.dbapi
import pytest

from controlplane.db import PgConfig, connect
from tests.integration.test_platform_write_path import _admin_cfg, drop_source, sqlstate


def _monitor_cfg() -> PgConfig:
    return PgConfig(
        host=os.getenv("WAREHOUSE_DB_HOST", "localhost"),
        port=int(os.getenv("WAREHOUSE_DB_PORT", "5434")),
        database=os.getenv("WAREHOUSE_DB_NAME", "analytics"),
        user=os.getenv("WAREHOUSE_MONITOR_USER", "analytics_monitor"),
        password=os.getenv("WAREHOUSE_MONITOR_PASSWORD", "analytics_monitor_dev_only"),
    )


def _available() -> bool:
    try:
        conn = connect(_admin_cfg())
        conn.close()
        return True
    except Exception:  # noqa: BLE001
        return False


pytestmark = pytest.mark.skipif(not _available(), reason="warehouse database not reachable")


@pytest.fixture
def isolated_sources():
    created: list[str] = []
    admin = connect(_admin_cfg())

    def _create(engine_by_table: dict[str, str]) -> str:
        sid = f"test-ph-{uuid.uuid4().hex[:10]}"
        cur = admin.cursor()
        try:
            cur.execute(
                "INSERT INTO meta.source_registry (source_id, tenant_id, display_name, lifecycle_state) "
                "VALUES (%s, %s, %s, 'ACTIVE')",
                (sid, f"tenant-{sid}", f"Pipeline Health Test {sid}"),
            )
            for table_name, engine in engine_by_table.items():
                cur.execute(
                    "INSERT INTO meta.ingestion_ownership (source_id, table_name, engine, cutover_state, updated_by) "
                    "VALUES (%s, %s, %s, 'STEADY', 'test-suite')",
                    (sid, table_name, engine),
                )
            admin.commit()
        except BaseException:
            admin.rollback()
            raise
        created.append(sid)
        return sid

    try:
        yield admin, _create
    finally:
        admin.rollback()
        for sid in created:
            cur = admin.cursor()
            try:
                cur.execute("DELETE FROM meta.ingestion_progress WHERE source_id = %s", (sid,))
                admin.commit()
            except BaseException:
                admin.rollback()
                raise
            drop_source(sid)
        admin.close()


def _freshness_for_source(conn, source_id: str) -> dict[tuple[str, str | None], dict]:
    cur = conn.cursor()
    cur.execute(
        "SELECT source_id, table_name, target, engine, rows_applied, "
        "last_source_ts, last_applied_at, seconds_since_last_apply "
        "FROM meta.pipeline_table_freshness() WHERE source_id = %s",
        (source_id,),
    )
    result: dict[tuple[str, str | None], dict] = {}
    for row in cur.fetchall():
        key = (row[1], row[2])
        assert key not in result, f"Duplicate freshness row for {key}"
        result[key] = {
            "source_id": row[0],
            "table_name": row[1],
            "target": row[2],
            "engine": row[3],
            "rows_applied": row[4],
            "last_source_ts": row[5],
            "last_applied_at": row[6],
            "seconds_since_last_apply": row[7],
        }
    return result


def test_freshness_includes_healthy_progress_and_missing_progress(isolated_sources):
    admin, create_source = isolated_sources
    sid = create_source({"m_loan": "PYTHON", "m_client": "KAFKA"})
    now = datetime.now(UTC)

    cur = admin.cursor()
    cur.execute(
        "INSERT INTO meta.ingestion_progress "
        "(source_id, table_name, target, writer_id, engine, rows_applied, last_source_ts, last_applied_at) "
        "VALUES (%s, 'm_loan', 'prod', 'w-1', 'PYTHON', 42, %s, %s)",
        (sid, now - timedelta(seconds=30), now - timedelta(seconds=5)),
    )
    admin.commit()

    by_key = _freshness_for_source(admin, sid)

    assert ("m_loan", "prod") in by_key
    loan = by_key[("m_loan", "prod")]
    assert loan["engine"] == "PYTHON"
    assert loan["rows_applied"] == 42
    assert loan["last_source_ts"] is not None
    assert loan["last_applied_at"] is not None
    assert loan["seconds_since_last_apply"] is not None and loan["seconds_since_last_apply"] >= 0

    assert ("m_client", None) in by_key
    client = by_key[("m_client", None)]
    assert client["engine"] == "KAFKA"
    assert client["rows_applied"] is None
    assert client["last_source_ts"] is None
    assert client["last_applied_at"] is None
    assert client["seconds_since_last_apply"] is None


def test_freshness_retains_table_after_purge_progress(isolated_sources):
    admin, create_source = isolated_sources
    assert not admin.autocommit
    sid = create_source({"m_loan": "PYTHON"})

    cur = admin.cursor()
    cur.execute("SELECT meta.setting('progress_retention_days', '7')::INTEGER")
    retention_days = cur.fetchone()[0]
    stale_ts = datetime.now(UTC) - timedelta(days=retention_days + 3)

    try:
        cur.execute(
            "INSERT INTO meta.ingestion_progress "
            "(source_id, table_name, target, writer_id, engine, rows_applied, last_source_ts, last_applied_at) "
            "VALUES (%s, 'm_loan', 'prod', 'w-stale', 'PYTHON', 100, %s, %s)",
            (sid, stale_ts, stale_ts),
        )
        cur.execute("SELECT COUNT(*) FROM meta.ingestion_progress WHERE source_id = %s", (sid,))
        assert cur.fetchone()[0] == 1

        cur.execute("SELECT meta.purge_progress()")

        cur.execute("SELECT COUNT(*) FROM meta.ingestion_progress WHERE source_id = %s", (sid,))
        assert cur.fetchone()[0] == 0

        cur.execute(
            "SELECT engine FROM meta.ingestion_ownership WHERE source_id = %s AND table_name = 'm_loan'",
            (sid,),
        )
        assert cur.fetchone()[0] == "PYTHON"

        by_key = _freshness_for_source(admin, sid)
        assert list(by_key.keys()) == [("m_loan", None)]
        row = by_key[("m_loan", None)]
        assert row["engine"] == "PYTHON"
        assert row["rows_applied"] is None
        assert row["last_source_ts"] is None
        assert row["last_applied_at"] is None
        assert row["seconds_since_last_apply"] is None
    finally:
        admin.rollback()


def test_freshness_excludes_engine_none(isolated_sources):
    admin, create_source = isolated_sources
    sid = create_source({"m_loan": "NONE", "m_client": "PYTHON"})

    cur = admin.cursor()
    cur.execute(
        "INSERT INTO meta.ingestion_progress "
        "(source_id, table_name, target, writer_id, engine, rows_applied, last_applied_at) "
        "VALUES (%s, 'm_loan', 'prod', 'w-old', 'PYTHON', 5, NOW())",
        (sid,),
    )
    admin.commit()

    by_key = _freshness_for_source(admin, sid)
    assert ("m_loan", "prod") not in by_key
    assert ("m_loan", None) not in by_key
    assert ("m_client", None) in by_key


def test_freshness_join_isolates_overlapping_tables_across_sources(isolated_sources):
    admin, create_source = isolated_sources
    sid_a = create_source({"m_loan": "PYTHON"})
    sid_b = create_source({"m_loan": "KAFKA"})

    cur = admin.cursor()
    cur.execute(
        "INSERT INTO meta.ingestion_progress "
        "(source_id, table_name, target, writer_id, engine, rows_applied, last_applied_at) "
        "VALUES (%s, 'm_loan', 'prod', 'w-a', 'PYTHON', 77, NOW())",
        (sid_a,),
    )
    admin.commit()

    a_rows = _freshness_for_source(admin, sid_a)
    b_rows = _freshness_for_source(admin, sid_b)

    assert list(a_rows.keys()) == [("m_loan", "prod")]
    assert a_rows[("m_loan", "prod")]["rows_applied"] == 77
    assert list(b_rows.keys()) == [("m_loan", None)]
    assert b_rows[("m_loan", None)]["engine"] == "KAFKA"
    assert b_rows[("m_loan", None)]["rows_applied"] is None


def test_monitor_role_executes_freshness_function_without_direct_table_select(isolated_sources):
    _, create_source = isolated_sources
    sid = create_source({"m_loan": "PYTHON"})

    monitor = connect(_monitor_cfg())
    try:
        rows = _freshness_for_source(monitor, sid)
        assert ("m_loan", None) in rows

        cur = monitor.cursor()
        with pytest.raises(pg8000.dbapi.DatabaseError) as exc_ownership:
            cur.execute("SELECT * FROM meta.ingestion_ownership")
        assert sqlstate(exc_ownership.value) == "42501"
        monitor.rollback()

        with pytest.raises(pg8000.dbapi.DatabaseError) as exc_view:
            cur.execute("SELECT * FROM meta.v_table_freshness")
        assert sqlstate(exc_view.value) == "42501"
    finally:
        monitor.close()


def test_freshness_descending_sort_orders_null_first_and_stalest_before_limit(isolated_sources):
    admin, create_source = isolated_sources
    assert not admin.autocommit
    sid = create_source({
        "m_loan": "PYTHON",
        "m_client": "PYTHON",
        "m_office": "PYTHON",
    })
    now = datetime.now(UTC)
    stale_source_ts = now - timedelta(seconds=1200)
    stale_applied_at = now - timedelta(seconds=1000)
    fresh_source_ts = now - timedelta(seconds=20)
    fresh_applied_at = now - timedelta(seconds=10)

    cur = admin.cursor()
    try:
        # m_loan: stale (1000s ago), m_client: fresh (10s ago), m_office: NULL progress
        cur.execute(
            "INSERT INTO meta.ingestion_progress "
            "(source_id, table_name, target, writer_id, engine, rows_applied, last_source_ts, last_applied_at) "
            "VALUES "
            "(%s, 'm_loan', 'prod', 'w-1', 'PYTHON', 10, %s, %s), "
            "(%s, 'm_client', 'prod', 'w-1', 'PYTHON', 20, %s, %s)",
            (
                sid, stale_source_ts, stale_applied_at,
                sid, fresh_source_ts, fresh_applied_at,
            ),
        )

        cur.execute(
            "SELECT table_name, last_source_ts, seconds_since_last_apply "
            "FROM meta.pipeline_table_freshness() "
            "WHERE source_id = %s "
            "ORDER BY seconds_since_last_apply DESC "
            "LIMIT 2",
            (sid,),
        )
        rows = cur.fetchall()
        assert len(rows) == 2
        assert rows[0][0] == "m_office" and rows[0][1] is None and rows[0][2] is None
        assert rows[1][0] == "m_loan" and rows[1][1] == stale_source_ts and rows[1][2] >= 1000
    finally:
        admin.rollback()
