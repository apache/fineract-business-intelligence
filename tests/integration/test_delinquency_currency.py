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

import sys
from decimal import Decimal
from pathlib import Path

import pytest

from .test_rls_isolation import _connect, _render

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "docker" / "superset"))

from asset_specs import currency_amount_metric

DATASETS = ["delinquency_par_secure_latest.sql", "delinquency_par_secure_all_dates.sql"]


@pytest.fixture
def currency_connection():
    conn = _connect()
    try:
        conn.run("BEGIN")
        conn.run(
            "CREATE TEMP TABLE par_currency_fixture (source_id text, tenant_id text, product_id bigint, "
            "currency_code text, snapshot_date date, office_id bigint, bucket_key bigint, "
            "total_portfolio_amount numeric, par_30_amount numeric, npa_amount numeric) ON COMMIT DROP"
        )
        conn.run(
            "INSERT INTO par_currency_fixture VALUES "
            "('default', 'default', 1, 'USD', '2026-12-20', 101, -1, 1000.1256789, 500, 100.1256789), "
            "('other-bank', 'other', 1, 'INR', '2026-12-19', 101, -1, 80000.1234567, 8000, 8000.1234567), "
            "('default', 'default', 1, 'USD', '2026-12-19', 101, -1, 1200, 600, 200)"
        )
        conn.run(
            "CREATE TEMP TABLE par_precision_fixture (source_id text, tenant_id text, product_id bigint, "
            "currency_code text, currency_decimal_places integer) ON COMMIT DROP"
        )
        conn.run(
            "INSERT INTO par_precision_fixture VALUES "
            "('default', 'default', 1, 'USD', 2), ('other-bank', 'other', 1, 'INR', 3), "
            "('default', 'wrong-tenant', 1, 'USD', 0), ('other-bank', 'other', 1, 'USD', 0), "
            "('default', 'default', 9, 'USD', 0)"
        )
        yield conn
    finally:
        try:
            conn.run("ROLLBACK")
        finally:
            conn.close()


def dataset_sql(dataset: str, username: str | None = "admin") -> str:
    return (
        _render(dataset, username)
        .replace("analytics.mart_delinquency_par", "pg_temp.par_currency_fixture")
        .replace("analytics.dim_loan_product_currency", "pg_temp.par_precision_fixture")
    )


@pytest.mark.parametrize("dataset", DATASETS)
def test_precision_join_does_not_duplicate_or_cross_source_tenant_product_currency(currency_connection, dataset):
    rows = currency_connection.run(
        "SELECT source_id, snapshot_date, currency_decimal_places FROM (" + dataset_sql(dataset) + ") q"
    )
    assert len(rows) == (2 if "latest" in dataset else 3)
    assert all(precision == (2 if source == "default" else 3) for source, _, precision in rows)


@pytest.mark.parametrize("currency, expected", [("USD", Decimal("100.13")), ("INR", Decimal("8000.123"))])
def test_amount_rounds_after_aggregation_with_selected_currency(currency_connection, currency, expected):
    expression = currency_amount_metric("NPA", "SUM(npa_amount)")["sqlExpression"]
    rows = currency_connection.run(
        "SELECT " + expression + " FROM (" + dataset_sql(DATASETS[0]) + ") q WHERE currency_code = :currency",
        currency=currency,
    )
    assert rows == [[expected]]


@pytest.mark.parametrize("precision", [None, 3])
def test_missing_or_conflicting_precision_preserves_unrounded_sum(currency_connection, precision):
    currency_connection.run(
        "INSERT INTO par_currency_fixture VALUES "
        "('other-bank', 'other', 2, 'USD', '2026-12-19', 101, -1, 2.1234567, 0, 2.1234567)"
    )
    currency_connection.run(
        "INSERT INTO par_precision_fixture VALUES ('other-bank', 'other', 2, 'USD', :precision)",
        precision=precision,
    )
    expression = currency_amount_metric("NPA", "SUM(npa_amount)")["sqlExpression"]
    assert currency_connection.run(
        "SELECT " + expression + " FROM (" + dataset_sql(DATASETS[0]) + ") q WHERE currency_code = 'USD'"
    ) == [[Decimal("102.2491356")]]


@pytest.mark.parametrize("dataset", DATASETS)
@pytest.mark.parametrize("username", ["north_manager", "", None])
def test_currency_options_keep_branch_scope_and_empty_identity_closed(currency_connection, dataset, username):
    rows = currency_connection.run("SELECT DISTINCT currency_code FROM (" + dataset_sql(dataset, username) + ") q")
    assert rows == ([["USD"]] if username == "north_manager" else [])


def test_latest_zero_par_keeps_selected_currency_current_balance(currency_connection):
    currency_connection.run(
        "UPDATE par_currency_fixture SET par_30_amount = 0, npa_amount = 0, total_portfolio_amount = 800 "
        "WHERE source_id = 'default' AND snapshot_date = '2026-12-20'"
    )
    assert currency_connection.run(
        "SELECT SUM(total_portfolio_amount), SUM(par_30_amount), SUM(npa_amount) FROM ("
        + dataset_sql(DATASETS[0]) + ") q WHERE currency_code = 'USD'"
    ) == [[Decimal(800), Decimal(0), Decimal(0)]]


def test_rounding_happens_after_summing_rows(currency_connection):
    currency_connection.run(
        "INSERT INTO par_precision_fixture VALUES ('default', 'default', 2, 'USD', 2)"
    )
    currency_connection.run(
        "INSERT INTO par_currency_fixture VALUES "
        "('default', 'default', 2, 'USD', '2026-12-20', 102, -1, 0.0049, 0, 0.0049), "
        "('default', 'default', 2, 'USD', '2026-12-20', 103, -1, 0.0049, 0, 0.0049)"
    )
    expression = currency_amount_metric("NPA", "SUM(npa_amount)")["sqlExpression"]
    assert currency_connection.run(
        "SELECT " + expression + " FROM (" + dataset_sql(DATASETS[0]) + ") q WHERE currency_code = 'USD'"
    ) == [[Decimal("100.14")]]


def test_missing_precision_keeps_the_row_and_raw_amount(currency_connection):
    currency_connection.run("DELETE FROM par_precision_fixture")
    expression = currency_amount_metric("NPA", "SUM(npa_amount)")["sqlExpression"]
    assert currency_connection.run(
        "SELECT " + expression + " FROM (" + dataset_sql(DATASETS[0]) + ") q WHERE currency_code = 'USD'"
    ) == [[Decimal("100.1256789")]]
