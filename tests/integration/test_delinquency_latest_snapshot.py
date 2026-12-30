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

from datetime import date
from decimal import Decimal

import pytest

from .test_rls_isolation import _connect, _render


@pytest.fixture
def snapshot_connection():
    conn = _connect()
    try:
        conn.run("BEGIN")
        conn.run(
            "CREATE TEMP TABLE latest_par_fixture (source_id text, snapshot_date date, "
            "office_id bigint, par_30_amount numeric, total_portfolio_amount numeric, tenant_id text, "
            "product_id bigint, currency_code text) ON COMMIT DROP"
        )
        conn.run(
            "INSERT INTO latest_par_fixture "
            "(source_id, snapshot_date, office_id, par_30_amount, total_portfolio_amount) VALUES "
            "('bank-a', '2026-12-18', 1, 1000, 1000), "
            "('bank-a', '2026-12-19', 1, 0, 400), "
            "('bank-a', '2026-12-19', 2, 0, 200), "
            "('bank-b', '2026-12-16', 1, 200, 800), "
            "('bank-b', '2026-12-17', 1, 100, 500)"
        )
        conn.run(
            "CREATE TEMP TABLE par_precision_fixture (source_id text, tenant_id text, product_id bigint, "
            "currency_code text, currency_decimal_places integer) ON COMMIT DROP"
        )
        yield conn
    finally:
        try:
            conn.run("ROLLBACK")
        finally:
            conn.close()


def _query(conn, dataset: str = "delinquency_par_secure_latest.sql", username: str = "admin") -> list[tuple]:
    query = _render(dataset, username)
    assert "analytics.mart_delinquency_par" in query
    query = query.replace("analytics.mart_delinquency_par", "pg_temp.latest_par_fixture")
    query = query.replace("analytics.dim_loan_product_currency", "pg_temp.par_precision_fixture")
    rows = conn.run(
        "SELECT source_id, snapshot_date, office_id, par_30_amount, total_portfolio_amount FROM (" + query + ") q"
    )
    return sorted(tuple(row) for row in rows)


def test_newest_zero_par_snapshot_keeps_current_balance_and_offices(snapshot_connection):
    rows = [row for row in _query(snapshot_connection) if row[0] == "bank-a"]

    assert rows == [
        ("bank-a", date(2026, 12, 19), 1, Decimal(0), Decimal(400)),
        ("bank-a", date(2026, 12, 19), 2, Decimal(0), Decimal(200)),
    ]


@pytest.mark.parametrize("history", ["positive", "always_zero", "reaches_zero"])
def test_each_source_uses_its_own_latest_date(snapshot_connection, history):
    if history == "always_zero":
        snapshot_connection.run("UPDATE latest_par_fixture SET par_30_amount = 0 WHERE source_id = 'bank-b'")
    elif history == "reaches_zero":
        snapshot_connection.run(
            "UPDATE latest_par_fixture SET par_30_amount = 0 "
            "WHERE source_id = 'bank-b' AND snapshot_date = '2026-12-17'"
        )

    assert _query(snapshot_connection) == [
        ("bank-a", date(2026, 12, 19), 1, Decimal(0), Decimal(400)),
        ("bank-a", date(2026, 12, 19), 2, Decimal(0), Decimal(200)),
        ("bank-b", date(2026, 12, 17), 1, Decimal(100 if history == "positive" else 0), Decimal(500)),
    ]


def test_history_preserves_older_positive_par_snapshots(snapshot_connection):
    assert _query(snapshot_connection, "delinquency_par_secure_all_dates.sql") == [
        ("bank-a", date(2026, 12, 18), 1, Decimal(1000), Decimal(1000)),
        ("bank-a", date(2026, 12, 19), 1, Decimal(0), Decimal(400)),
        ("bank-a", date(2026, 12, 19), 2, Decimal(0), Decimal(200)),
        ("bank-b", date(2026, 12, 16), 1, Decimal(200), Decimal(800)),
        ("bank-b", date(2026, 12, 17), 1, Decimal(100), Decimal(500)),
    ]


def test_latest_snapshot_keeps_empty_username_closed(snapshot_connection):
    assert _query(snapshot_connection, username="") == []
