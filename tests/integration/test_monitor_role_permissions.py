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

import pg8000.dbapi
import pytest

from controlplane.db import PgConfig, connect
from tests.integration.test_platform_write_path import _admin_cfg, sqlstate

REPORTING_FUNCTIONS = [
    "meta.pipeline_table_freshness()",
    "meta.pipeline_engine_ownership()",
    "meta.pipeline_dead_lettered_hourly()",
    "meta.pipeline_rows_applied_minute()",
]

DENIED_OBJECTS = [
    "meta.ingestion_progress",
    "meta.ingestion_ownership",
    "meta.v_table_freshness",
    "meta.ingestion_audit",
    "analytics.mart_delinquency_par",
]


def _monitor_cfg() -> PgConfig:
    user = os.getenv("WAREHOUSE_MONITOR_USER") or (
        "" if os.getenv("CI") == "true" else "analytics_monitor"
    )
    password = os.getenv("WAREHOUSE_MONITOR_PASSWORD") or (
        "" if os.getenv("CI") == "true" else "analytics_monitor_dev_only"
    )
    return PgConfig(
        host=os.getenv("WAREHOUSE_DB_HOST", "localhost"),
        port=int(os.getenv("WAREHOUSE_DB_PORT", "5434")),
        database=os.getenv("WAREHOUSE_DB_NAME", "analytics"),
        user=user,
        password=password,
    )


def _reader_cfg() -> PgConfig:
    return PgConfig(
        host=os.getenv("WAREHOUSE_DB_HOST", "localhost"),
        port=int(os.getenv("WAREHOUSE_DB_PORT", "5434")),
        database=os.getenv("WAREHOUSE_DB_NAME", "analytics"),
        user=os.getenv("WAREHOUSE_READER_USER", "analytics_reader"),
        password=os.getenv("WAREHOUSE_READER_PASSWORD", "analytics_reader_dev_only"),
    )


def _warehouse_reachable() -> bool:
    try:
        connect(_admin_cfg()).close()
        return True
    except Exception:  # noqa: BLE001
        return False


pytestmark = pytest.mark.skipif(
    os.getenv("CI") != "true" and not _warehouse_reachable(),
    reason="warehouse database not reachable",
)


@pytest.fixture
def admin_conn():
    conn = connect(_admin_cfg())
    try:
        yield conn
    finally:
        conn.rollback()
        conn.close()


@pytest.fixture
def monitor_conn():
    cfg = _monitor_cfg()
    assert cfg.user, "WAREHOUSE_MONITOR_USER must be set"
    assert cfg.password, "WAREHOUSE_MONITOR_PASSWORD must be set"
    conn = connect(cfg)
    try:
        yield conn
    finally:
        conn.rollback()
        conn.close()


@pytest.fixture
def reader_conn():
    conn = connect(_reader_cfg())
    try:
        yield conn
    finally:
        conn.rollback()
        conn.close()


@pytest.mark.parametrize("func_sig", REPORTING_FUNCTIONS)
def test_monitor_role_can_execute_reporting_function(monitor_conn, func_sig: str):
    cur = monitor_conn.cursor()
    cur.execute(f"SELECT COUNT(*) FROM {func_sig}")
    row = cur.fetchone()
    assert row is not None and row[0] >= 0


@pytest.mark.parametrize("relation", DENIED_OBJECTS)
def test_monitor_role_denied_direct_select(admin_conn, monitor_conn, relation: str):
    admin_cur = admin_conn.cursor()
    admin_cur.execute("SELECT to_regclass(%s) IS NOT NULL", (relation,))
    assert admin_cur.fetchone()[0] is True, f"Expected relation {relation} to exist before asserting denial"

    mon_cur = monitor_conn.cursor()
    try:
        with pytest.raises(pg8000.dbapi.DatabaseError) as exc_info:
            mon_cur.execute(f"SELECT 1 FROM {relation} LIMIT 1")
        assert sqlstate(exc_info.value) == "42501", (
            f"Expected SQLSTATE 42501 for {relation}, got {sqlstate(exc_info.value)}: {exc_info.value}"
        )
    finally:
        monitor_conn.rollback()


def test_monitor_role_has_no_role_memberships_or_analytics_usage(admin_conn):
    monitor_user = _monitor_cfg().user
    cur = admin_conn.cursor()
    cur.execute(
        "SELECT COUNT(*) FROM pg_auth_members m JOIN pg_roles u ON u.oid = m.member WHERE u.rolname = %s",
        (monitor_user,),
    )
    assert cur.fetchone()[0] == 0

    cur.execute("SELECT has_schema_privilege(%s, 'analytics', 'USAGE')", (monitor_user,))
    assert cur.fetchone()[0] is False


@pytest.mark.parametrize("func_sig", REPORTING_FUNCTIONS)
def test_reader_role_denied_reporting_function(reader_conn, func_sig: str):
    cur = reader_conn.cursor()
    try:
        with pytest.raises(pg8000.dbapi.DatabaseError) as exc_info:
            cur.execute(f"SELECT COUNT(*) FROM {func_sig}")
        assert sqlstate(exc_info.value) == "42501", (
            f"Expected SQLSTATE 42501 for reader on {func_sig}, got {sqlstate(exc_info.value)}: {exc_info.value}"
        )
    finally:
        reader_conn.rollback()


@pytest.mark.parametrize("func_sig", REPORTING_FUNCTIONS)
def test_public_cannot_execute_reporting_function(admin_conn, func_sig: str):
    cur = admin_conn.cursor()
    cur.execute("SELECT to_regprocedure(%s) IS NOT NULL", (func_sig,))
    assert cur.fetchone()[0] is True, f"Expected function {func_sig} to exist"

    cur.execute(
        "SELECT EXISTS ("
        "  SELECT 1 FROM pg_proc p "
        "  WHERE p.oid = to_regprocedure(%s) "
        "    AND ("
        "      p.proacl IS NULL "
        "      OR EXISTS ("
        "        SELECT 1 FROM aclexplode(p.proacl) a "
        "        WHERE a.grantee = 0 AND a.privilege_type = 'EXECUTE'"
        "      )"
        "    )"
        ")",
        (func_sig,),
    )
    assert cur.fetchone()[0] is False
