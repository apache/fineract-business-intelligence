# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import re
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from .test_rls_isolation import _connect

REPO_ROOT = Path(__file__).resolve().parents[2]
STAGING_YML = REPO_ROOT / "dbt" / "models" / "staging" / "_staging.yml"
INT_DELINQUENCY_SQL = REPO_ROOT / "dbt" / "models" / "intermediate" / "int_loan_delinquency_status.sql"


def _accepted_transaction_types() -> list[int]:
    data = yaml.safe_load(STAGING_YML.read_text(encoding="utf-8"))
    for model in data["models"]:
        if model["name"] == "stg_m_loan_transaction":
            for col in model["columns"]:
                if col["name"] == "transaction_type_enum":
                    for test in col["tests"]:
                        if isinstance(test, dict) and "accepted_values" in test:
                            return list(test["accepted_values"]["values"])
    raise AssertionError("accepted_values test not found on stg_m_loan_transaction.transaction_type_enum")


def _compile_int_delinquency_sql() -> str:
    sql = INT_DELINQUENCY_SQL.read_text(encoding="utf-8")
    sql = re.sub(r"\{\{\s*config\([\s\S]*?\)\s*\}\}", "", sql)
    replacements = {
        "int_snapshot_scope": "pg_temp.fix_scope",
        "stg_m_loan": "pg_temp.fix_loan",
        "stg_m_client": "pg_temp.fix_client",
        "stg_m_loan_transaction": "pg_temp.fix_txn",
        "stg_m_loan_repayment_schedule": "pg_temp.fix_sched",
        "stg_m_delinquency": "pg_temp.fix_delinq",
    }
    for ref_name, table_name in replacements.items():
        sql = re.sub(rf"\{{\{{\s*ref\(['\"]{ref_name}['\"]\)\s*\}}\}}", table_name, sql)
    return sql


@pytest.fixture
def loan_fixture_conn():
    conn = _connect()
    try:
        conn.run("BEGIN")
        conn.run(
            "CREATE TEMP TABLE fix_scope ("
            "source_id text, tenant_id text, loan_id bigint, from_date date"
            ") ON COMMIT DROP"
        )
        conn.run(
            "CREATE TEMP TABLE fix_loan (source_id text, tenant_id text, loan_id bigint, client_id bigint, "
            "product_id bigint, currency_code text, loan_status_id integer, disbursedon_date date, "
            "maturedon_date date, principal_disbursed_derived numeric, total_expected_repayment_derived numeric, "
            "is_npa boolean) ON COMMIT DROP"
        )
        conn.run(
            "CREATE TEMP TABLE fix_client (source_id text, tenant_id text, client_id bigint, "
            "client_hash text, office_id bigint) ON COMMIT DROP"
        )
        conn.run(
            "CREATE TEMP TABLE fix_txn (source_id text, tenant_id text, loan_id bigint, "
            "loan_transaction_id bigint, transaction_type_enum integer, transaction_date date, "
            "amount numeric, principal_portion_derived numeric, interest_portion_derived numeric, "
            "fee_charges_portion_derived numeric, penalty_charges_portion_derived numeric, "
            "overpayment_portion_derived numeric, outstanding_loan_balance_derived numeric, "
            "is_reversed boolean) ON COMMIT DROP"
        )
        conn.run(
            "CREATE TEMP TABLE fix_sched (source_id text, tenant_id text, loan_id bigint, "
            "duedate date, obligations_met_on_date date) ON COMMIT DROP"
        )
        conn.run(
            "CREATE TEMP TABLE fix_delinq (source_id text, tenant_id text, loan_id bigint, "
            "delinquency_event_id bigint, bucket_id bigint, bucket_name text, "
            "delinquency_range_classification text, min_age_days integer, max_age_days integer, "
            "addedon_date date, liftedon_date date) ON COMMIT DROP"
        )

        today = date.today()
        conn.run("INSERT INTO pg_temp.fix_scope VALUES ('src-181', 't-181', 1, :d)", d=today)
        conn.run(
            "INSERT INTO pg_temp.fix_loan VALUES "
            "('src-181', 't-181', 1, 10, 1, 'USD', 300, :d, :d, 1000, 1100, false)",
            d=today,
        )
        conn.run("INSERT INTO pg_temp.fix_client VALUES ('src-181', 't-181', 10, 'hash-10', 1)")
        conn.run("INSERT INTO pg_temp.fix_sched VALUES ('src-181', 't-181', 1, :d, null)", d=today)
        yield conn, today
    finally:
        try:
            conn.run("ROLLBACK")
        finally:
            conn.close()


def _insert_txn(
    conn,
    txn_id: int,
    txn_type: int,
    txn_date: date,
    amount: int,
    prin: int = 0,
    intr: int = 0,
    fee: int = 0,
    pen: int = 0,
    bal: int = 1000,
    is_reversed: bool = False,
) -> None:
    conn.run(
        "INSERT INTO pg_temp.fix_txn VALUES "
        "('src-181', 't-181', 1, :tid, :ttype, :tdate, :amt, :p, :i, :f, :pen, 0, :bal, :rev)",
        tid=txn_id,
        ttype=txn_type,
        tdate=txn_date,
        amt=amount,
        p=prin,
        i=intr,
        f=fee,
        pen=pen,
        bal=bal,
        rev=is_reversed,
    )


def _run_outstanding(conn) -> tuple[Decimal, Decimal]:
    rows = conn.run(_compile_int_delinquency_sql())
    assert len(rows) == 1
    return rows[0][15], rows[0][16]


def test_staging_accepts_valid_fineract_types_and_rejects_invalid_codes():
    accepted = _accepted_transaction_types()
    assert 0 not in accepted
    assert 11 not in accepted
    for code in [*range(1, 11), *range(12, 53)]:
        assert code in accepted


def test_disbursement_with_principal_portion_and_accruals_excluded(loan_fixture_conn):
    conn, today = loan_fixture_conn
    _insert_txn(conn, 101, 1, today, 1000, prin=1000, bal=1000)
    _insert_txn(conn, 102, 10, today, 100, intr=100, bal=1000)
    _insert_txn(conn, 103, 32, today, 50, intr=50, bal=1000)
    _insert_txn(conn, 104, 34, today, 25, intr=25, bal=1000)
    prin_out, tot_out = _run_outstanding(conn)
    assert prin_out == Decimal("1000")
    assert tot_out == Decimal("1100")


def test_partial_repayment_fee_penalty_and_reversed_repayment(loan_fixture_conn):
    conn, today = loan_fixture_conn
    conn.run("UPDATE pg_temp.fix_loan SET total_expected_repayment_derived = 1150 WHERE loan_id = 1")
    _insert_txn(conn, 201, 1, today, 1000, prin=1000, bal=1000)
    _insert_txn(conn, 202, 2, today, 250, prin=200, intr=30, fee=15, pen=5, bal=800)
    _insert_txn(conn, 203, 2, today, 100, prin=100, intr=0, bal=700, is_reversed=True)
    prin_out, tot_out = _run_outstanding(conn)
    assert prin_out == Decimal("800")
    assert tot_out == Decimal("900")


def test_waivers_repayment_at_disbursement_and_charge_off(loan_fixture_conn):
    conn, today = loan_fixture_conn
    conn.run("UPDATE pg_temp.fix_loan SET total_expected_repayment_derived = 1200 WHERE loan_id = 1")
    _insert_txn(conn, 301, 1, today, 1000, prin=1000, bal=1000)
    _insert_txn(conn, 302, 5, today, 50, fee=50, bal=1000)
    _insert_txn(conn, 303, 4, today, 40, intr=40, bal=1000)
    _insert_txn(conn, 304, 9, today, 30, fee=30, bal=1000)
    _insert_txn(conn, 305, 27, today, 200, prin=200, bal=1000)
    prin_out, tot_out = _run_outstanding(conn)
    assert prin_out == Decimal("1000")
    assert tot_out == Decimal("1080")


def test_defensive_partial_writeoff_and_recovery_repayment_do_not_double_reduce(loan_fixture_conn):
    """Defensive SQL classification test (synthetic same-day recovery) ensuring type 8 is excluded."""
    conn, today = loan_fixture_conn
    yesterday = today - timedelta(days=1)
    conn.run("UPDATE pg_temp.fix_scope SET from_date = :d WHERE loan_id = 1", d=yesterday)
    conn.run("UPDATE pg_temp.fix_loan SET disbursedon_date = :d WHERE loan_id = 1", d=yesterday)
    _insert_txn(conn, 401, 1, yesterday, 1000, prin=1000, bal=1000)
    _insert_txn(conn, 402, 6, yesterday, 900, prin=900, bal=0)
    _insert_txn(conn, 403, 8, yesterday, 200, prin=200, bal=0)
    rows = conn.run(_compile_int_delinquency_sql())
    assert len(rows) == 1
    assert rows[0][2] == yesterday
    assert rows[0][15] == Decimal("0")
    assert rows[0][16] == Decimal("200")


def test_full_writeoff_clears_outstanding_and_recovery_repayment_keeps_zero(loan_fixture_conn):
    """Realistic Fineract lifecycle: full write-off clears 1100 obligation and caps snapshots."""
    conn, today = loan_fixture_conn
    yesterday = today - timedelta(days=1)
    conn.run("UPDATE pg_temp.fix_scope SET from_date = :d WHERE loan_id = 1", d=yesterday)
    conn.run("UPDATE pg_temp.fix_loan SET loan_status_id = 601, disbursedon_date = :d WHERE loan_id = 1", d=yesterday)
    _insert_txn(conn, 411, 1, yesterday, 1000, prin=1000, bal=1000)
    _insert_txn(conn, 412, 6, yesterday, 1100, prin=1000, intr=100, bal=0)
    _insert_txn(conn, 413, 8, today, 200, prin=200, bal=0)
    rows = conn.run(_compile_int_delinquency_sql())
    assert len(rows) == 1
    assert rows[0][2] == yesterday
    assert rows[0][15] == Decimal("0")
    assert rows[0][16] == Decimal("0")


@pytest.mark.parametrize(
    ("txn_type", "prin", "intr", "fee", "expected_prin", "expected_tot"),
    [
        (28, 200, 0, 0, Decimal("800"), Decimal("900")),
        (23, 0, 50, 0, Decimal("1000"), Decimal("1050")),
        (31, 0, 60, 0, Decimal("1000"), Decimal("1040")),
        (17, 0, 0, 25, Decimal("1000"), Decimal("1075")),
        (21, 100, 20, 0, Decimal("900"), Decimal("980")),
        (22, 100, 0, 0, Decimal("900"), Decimal("1000")),
        (24, 0, 0, 20, Decimal("1000"), Decimal("1080")),
        (26, 0, 0, 15, Decimal("1000"), Decimal("1085")),
    ],
)
def test_extended_repayment_and_credit_types_on_same_date(
    loan_fixture_conn, txn_type, prin, intr, fee, expected_prin, expected_tot
):
    conn, today = loan_fixture_conn
    _insert_txn(conn, 501, 1, today, 1000, prin=1000, bal=1000)
    _insert_txn(conn, 502, txn_type, today, prin + intr + fee, prin=prin, intr=intr, fee=fee, bal=expected_prin)
    prin_out, tot_out = _run_outstanding(conn)
    assert prin_out == expected_prin
    assert tot_out == expected_tot
