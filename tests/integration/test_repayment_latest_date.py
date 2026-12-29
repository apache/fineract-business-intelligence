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

import pytest

from .test_rls_isolation import _connect, _render


@pytest.fixture
def repayment_connection():
    conn = _connect()
    try:
        conn.run("BEGIN")
        conn.run(
            "CREATE TEMP TABLE latest_repayment_fixture (source_id text, reporting_date date, office_id bigint, "
            "repayment_transaction_count bigint, total_installments_due bigint, recovery_repayment_amount numeric, "
            "tenant_id text, product_id bigint, currency_code text) ON COMMIT DROP"
        )
        conn.run(
            "INSERT INTO latest_repayment_fixture (source_id, reporting_date, office_id, "
            "repayment_transaction_count, total_installments_due, recovery_repayment_amount) VALUES "
            "('bank-a', '2026-12-07', 1, 3, 2, 0), "
            "('bank-a', '2026-12-11', 1, 0, 0, 7600), "
            "('bank-a', '2999-12-31', 1, 1, 1, 0), "
            "('bank-b', '2026-12-08', 1, 0, 1, 0), "
            "('bank-c', '2026-12-09', 1, 1, 0, 500), "
            "('bank-c', '2026-12-09', 2, 0, 0, 200)"
        )
        conn.run(
            "CREATE TEMP TABLE repayment_precision_fixture (source_id text, tenant_id text, product_id bigint, "
            "currency_code text, currency_decimal_places integer) ON COMMIT DROP"
        )
        yield conn
    finally:
        try:
            conn.run("ROLLBACK")
        finally:
            conn.close()


def _rows(conn, source_id: str) -> list[tuple]:
    query = _render("repayment_behavior_secure_latest.sql", "admin")
    assert "analytics.mart_repayment_behavior" in query
    query = query.replace("analytics.mart_repayment_behavior", "pg_temp.latest_repayment_fixture")
    query = query.replace("analytics.dim_loan_product_currency", "pg_temp.repayment_precision_fixture")
    return sorted((row[1], row[2]) for row in conn.run(query) if row[0] == source_id)


def test_recovery_only_day_does_not_become_the_latest_date(repayment_connection):
    assert _rows(repayment_connection, "bank-a") == [(date(2026, 12, 7), 1)]


def test_day_with_only_due_installments_can_be_latest(repayment_connection):
    assert _rows(repayment_connection, "bank-b") == [(date(2026, 12, 8), 1)]


def test_recovery_rows_on_the_latest_date_are_kept(repayment_connection):
    assert _rows(repayment_connection, "bank-c") == [(date(2026, 12, 9), 1), (date(2026, 12, 9), 2)]
