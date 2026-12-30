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
from uuid import uuid4

import pytest

from controlplane.db import PgConfig, connect
from loadtest.verification.checkpoint import CheckpointConfig, observe
from loadtest.verification.diagnostics import diagnose
from loadtest.verification.reconcile import source_transactions, transaction_differences


@pytest.fixture
def warehouse():
    if "BI_VERIFY_TEST_DB_NAME" not in os.environ:
        pytest.skip("Set BI_VERIFY_TEST_DB_* for a disposable PostgreSQL database")
    name = os.environ["BI_VERIFY_TEST_DB_NAME"]
    if not name.startswith("fbi_verify_"):
        pytest.fail("Verification integration tests require a disposable fbi_verify_ database")
    cfg = PgConfig(
        host=os.environ["BI_VERIFY_TEST_DB_HOST"],
        port=int(os.environ["BI_VERIFY_TEST_DB_PORT"]),
        database=name,
        user=os.environ["BI_VERIFY_TEST_DB_USER"],
        password=os.environ["BI_VERIFY_TEST_DB_PASSWORD"],
    )
    conn = connect(cfg, autocommit=True)
    cursor = conn.cursor()
    for statement in [
        "CREATE SCHEMA IF NOT EXISTS raw",
        "CREATE SCHEMA IF NOT EXISTS analytics",
        "CREATE SCHEMA IF NOT EXISTS meta",
        "CREATE TABLE IF NOT EXISTS raw.raw_m_loan (source_id text, tenant_id text, id bigint, product_id bigint, "
        "currency_code text, principal_outstanding_derived numeric, _is_deleted boolean)",
        "CREATE TABLE IF NOT EXISTS raw.raw_m_loan_transaction (source_id text, tenant_id text, loan_id bigint, "
        "id bigint, transaction_type_enum int, amount numeric, is_reversed boolean, _is_deleted boolean)",
        "CREATE TABLE IF NOT EXISTS analytics.fact_loan_snapshot (source_id text, tenant_id text, loan_id bigint, "
        "product_id bigint, currency_code text, snapshot_date date, principal_outstanding numeric)",
        "CREATE TABLE IF NOT EXISTS analytics.mart_portfolio_health (source_id text, tenant_id text, "
        "product_id bigint, office_id bigint, currency_code text, snapshot_date date, gross_loan_portfolio numeric)",
        "CREATE TABLE IF NOT EXISTS analytics.dim_loan_product_currency (source_id text, tenant_id text, "
        "product_id bigint, currency_code text, currency_decimal_places int)",
        "CREATE OR REPLACE FUNCTION meta.is_admin_user(text) RETURNS boolean LANGUAGE sql AS $$ SELECT $1='admin' $$",
        "CREATE OR REPLACE FUNCTION meta.user_scope(text) RETURNS TABLE(source_id text, office_id bigint) "
        "LANGUAGE sql AS $$ SELECT NULL::text, NULL::bigint WHERE false $$",
    ]:
        cursor.execute(statement)
    sid = "verification-" + uuid4().hex
    try:
        yield cfg, cursor, sid
    finally:
        for table in (
            "raw.raw_m_loan",
            "raw.raw_m_loan_transaction",
            "analytics.fact_loan_snapshot",
            "analytics.mart_portfolio_health",
        ):
            cursor.execute("DELETE FROM " + table + " WHERE source_id=%s", (sid,))
        cursor.close()
        conn.close()


def populate(cursor, sid, raw="800", fact="800", report="800"):
    for tenant, currency, value in [("default", "USD", raw), ("other", "USD", "999"), ("default", "INR", "80000")]:
        cursor.execute("INSERT INTO raw.raw_m_loan VALUES (%s,%s,99,42,%s,%s,false)", (sid, tenant, currency, value))
        cursor.execute(
            "INSERT INTO analytics.fact_loan_snapshot VALUES (%s,%s,99,42,%s,'2026-12-27',%s)",
            (sid, tenant, currency, fact if tenant == "default" and currency == "USD" else value),
        )
        cursor.execute(
            "INSERT INTO analytics.mart_portfolio_health VALUES (%s,%s,42,1,%s,'2026-12-27',%s)",
            (sid, tenant, currency, report if tenant == "default" and currency == "USD" else value),
        )


def payload(sid):
    return {
        "stage": "repayment",
        "ids": {
            "source_id": sid,
            "tenant_id": "default",
            "loan_id": 99,
            "product_id": 42,
            "business_date": "2026-12-27",
        },
        "rest": {"expected": {"currency": "USD"}},
    }


@pytest.mark.parametrize(
    "raw,fact,report,outcome",
    [
        ("800", "800", "800", "VERIFIED"),
        ("799", "800", "800", "WAREHOUSE_MISMATCH"),
        ("800", "799", "800", "WAREHOUSE_MISMATCH"),
        ("800", "800", "799", "REPORT_MISMATCH"),
    ],
)
def test_live_database_scoping_and_failure_layers(warehouse, raw, fact, report, outcome):
    cfg, cursor, sid = warehouse
    populate(cursor, sid, raw, fact, report)
    result = observe(payload(sid), CheckpointConfig(cfg, cfg, "admin"))
    assert result["raw_principal"] == raw
    diagnostic = diagnose(
        "800", "800", result, {"source_id": sid, "tenant_id": "default", "product_id": 42}, "2026-12-27", "USD"
    )
    assert diagnostic.outcome == outcome


def test_live_report_uses_dashboard_access_rules(warehouse):
    cfg, cursor, sid = warehouse
    populate(cursor, sid)
    result = observe(payload(sid), CheckpointConfig(cfg, cfg, "no-access"))
    assert result["report_principal"] is None


def test_live_snapshot_does_not_fall_back_to_another_date(warehouse):
    cfg, cursor, sid = warehouse
    populate(cursor, sid)
    data = payload(sid)
    data["ids"]["business_date"] = "2026-12-26"
    with pytest.raises(ValueError, match="exactly one"):
        observe(data, CheckpointConfig(cfg, cfg, "admin"))


def test_reopened_checkpoints_follow_balances_without_writing_rows(warehouse):
    cfg, cursor, sid = warehouse
    populate(cursor, sid, "1000", "1000", "1000")
    config = CheckpointConfig(cfg, cfg, "admin")
    for principal in ("1000", "800", "1000"):
        for table, column in (
            ("raw.raw_m_loan", "principal_outstanding_derived"),
            ("analytics.fact_loan_snapshot", "principal_outstanding"),
            ("analytics.mart_portfolio_health", "gross_loan_portfolio"),
        ):
            cursor.execute(
                "UPDATE " + table + " SET " + column + "=%s WHERE source_id=%s "
                "AND tenant_id='default' AND currency_code='USD'",
                (principal, sid),
            )
        first = observe(payload(sid), config)
        assert first == observe(payload(sid), config)
        assert first["raw_principal"] == first["snapshot_principal"] == first["report_principal"] == principal
    for table in ("raw.raw_m_loan", "analytics.fact_loan_snapshot", "analytics.mart_portfolio_health"):
        cursor.execute("SELECT count(*) FROM " + table + " WHERE source_id=%s", (sid,))
        assert cursor.fetchone()[0] == 3


def test_checkpoint_process_works_without_container_commands(warehouse, tmp_path):
    import json
    import subprocess
    import sys
    from pathlib import Path

    cfg, cursor, sid = warehouse
    populate(cursor, sid)
    env = dict(os.environ)
    env.update(
        WAREHOUSE_DB_HOST=cfg.host,
        WAREHOUSE_DB_PORT=str(cfg.port),
        WAREHOUSE_DB_NAME=cfg.database,
        WAREHOUSE_DB_USER=cfg.user,
        WAREHOUSE_DB_PASSWORD=cfg.password,
        WAREHOUSE_DB_SSL_MODE="disable",
        BI_VERIFY_REPORT_USER=cfg.user,
        BI_VERIFY_REPORT_PASSWORD=cfg.password,
        BI_VERIFY_USERNAME="admin",
        BI_VERIFY_REFRESH_ARGV="[]",
        PYTHONPATH=str(Path(__file__).resolve().parents[2]),
    )
    completed = subprocess.run(
        [sys.executable, "-m", "loadtest.verification.checkpoint"],
        input=json.dumps(payload(sid)),
        text=True,
        capture_output=True,
        timeout=30,
        cwd=tmp_path,
        env=env,
        check=True,
    )
    result = json.loads(completed.stdout)
    assert result["raw_principal"] == result["snapshot_principal"] == result["report_principal"] == "800"
    assert result["scope"] == {"source_id": sid, "tenant_id": "default", "product_id": 42}


def test_matching_balances_do_not_hide_a_stale_reversal_flag(warehouse):
    cfg, cursor, sid = warehouse
    populate(cursor, sid, "1000", "1000", "1000")
    cursor.execute(
        "INSERT INTO raw.raw_m_loan_transaction VALUES "
        "(%s, 'default', 99, 10, 1, 1000, false, false), "
        "(%s, 'default', 99, 11, 2, 200, false, false), "
        "(%s, 'default', 99, 12, 2, 300, false, true), "
        "(%s, 'other', 99, 13, 2, 400, true, false), "
        "(%s, 'default', 100, 14, 2, 500, false, false)",
        (sid, sid, sid, sid, sid),
    )
    history = source_transactions([
        {"id": 10, "type": {"id": 1}, "amount": 1000, "manuallyReversed": False, "currency": {"code": "USD"}},
        {"id": 11, "type": {"id": 2}, "amount": 200, "principalPortion": 200,
         "manuallyReversed": True, "currency": {"code": "USD"}},
    ], "USD")
    event = {**payload(sid), "reconcile": True}
    config = CheckpointConfig(cfg, cfg, "admin")
    result = observe(event, config)
    assert result["raw_principal"] == result["snapshot_principal"] == result["report_principal"] == "1000"
    assert transaction_differences(history, result["raw_transactions"]) == {
        "missing": [], "extra": [], "changed": [11], "duplicates": [],
    }

    cursor.execute(
        "UPDATE raw.raw_m_loan_transaction SET is_reversed=true WHERE source_id=%s AND id=11",
        (sid,),
    )
    result = observe(event, config)
    assert not any(transaction_differences(history, result["raw_transactions"]).values())
