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
import re
from pathlib import Path

import pytest

from controlplane.reconcile import (
    ReconciliationResult,
    source_row_expression,
    source_vs_warehouse,
    warehouse_row_expression,
)

ROOT = Path(__file__).resolve().parents[3]
IDENT = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
TYPES = re.compile(r"^(bigint|integer|smallint|text|date|timestamptz|boolean|numeric\(\d{1,2},\d{1,2}\))$")


def test_contract_is_valid_for_the_warehouse_provisioner(contract):
    assert contract.version >= 2
    names = set()
    for t in contract.tables:
        assert IDENT.match(t.table_name) and IDENT.match(t.raw_table) and IDENT.match(t.primary_key)
        assert t.table_name not in names
        names.add(t.table_name)
        assert t.primary_key in t.column_names
        assert len(set(t.column_names)) == len(t.column_names)
        for c in t.columns:
            assert IDENT.match(c.name), c.name
            assert TYPES.match(c.type), (t.table_name, c.name, c.type)
        if t.python_cursor:
            assert t.python_cursor in t.column_names
        assert 1 <= t.kafka_partitions <= 1024
        for idx in t.indexes:
            assert set(idx) <= set(t.column_names)


def test_every_contract_table_has_a_python_compat_view(contract):
    script = (ROOT / "scripts" / "bootstrap_source.sh").read_text(encoding="utf-8")
    for t in contract.tables:
        assert f"${{SOURCE_DB_SCHEMA}}.{t.table_name} AS" in script, f"missing compat view for {t.table_name}"


def test_every_contract_table_is_a_dbt_source(contract):
    sources = (ROOT / "dbt" / "models" / "sources.yml").read_text(encoding="utf-8")
    for t in contract.tables:
        assert f"- name: {t.raw_table}" in sources, t.raw_table


def test_a_change_of_loan_closing_date_is_tracked_as_history():
    """A rescheduled loan's history ends on closedon_date, so a new value must restate it."""
    tables = json.loads((ROOT / "contracts" / "fineract_tables.json").read_text(encoding="utf-8"))["tables"]
    loan = next(t for t in tables if t["table_name"] == "m_loan")
    assert "closedon_date" in [c["name"] for c in loan["columns"]]
    assert "closedon_date" in loan["change_tracking"]["history_columns"]


@pytest.mark.parametrize("script", ["bootstrap_source.sh", "bootstrap_fineract_source.sh"])
def test_loan_compat_view_selects_every_contract_column(contract, script):
    text = (ROOT / "scripts" / script).read_text(encoding="utf-8")
    body = re.search(r"\.m_loan AS\s+SELECT(.*?)FROM public\.m_loan;", text, re.DOTALL).group(1)
    selected = [c.strip() for c in body.split(",")]
    loan = contract.table("m_loan")
    assert set(selected) == set(loan.column_names)
    # CREATE OR REPLACE VIEW can only append, so a column added later must stay last.
    assert selected[-1] == "closedon_date"


def test_pii_columns_are_flagged(contract):
    assert contract.table("m_client").column("date_of_birth").pii


def test_row_expressions_cast_both_sides_to_contract_types(contract):
    t = contract.table("batch_job_execution")
    src = source_row_expression(t, {"job_execution_id", "status", "create_time", "last_updated"})
    assert 'CAST("create_time" AS timestamptz)' in src
    assert "CAST(NULL AS bigint)" in src, "missing source columns compare as NULL"
    wh = warehouse_row_expression(t)
    assert 'CAST("created_on_utc" AS timestamptz)' in wh
    office = contract.table("m_office")
    assert "created_on_utc" not in warehouse_row_expression(office), "synthetic columns are excluded"


@pytest.mark.parametrize("mismatch,left,right,limit,passed", [
    (0, 0, 0, 0, True), (1, 0, 0, 0, False), (0, 2, 1, 3, True), (0, 2, 2, 3, False)])
def test_reconciliation_pass_threshold(mismatch, left, right, limit, passed):
    r = ReconciliationResult("s", "t", "shadow_vs_prod", 100, mismatch, left, right)
    assert r.passed(limit) is passed


def test_keys_only_reconciliation_detects_different_keys_with_equal_bucket_counts(contract):
    """Equal bucket counts must not hide a stale warehouse primary key."""

    class FakeConnection:
        def __init__(self, responses):
            self.responses = list(responses)

        def cursor(self):
            return self

        def execute(self, sql, params=None):
            pass

        def fetchall(self):
            return self.responses.pop(0)

        def commit(self):
            pass

    table = contract.table("m_office")
    source = FakeConnection([
        [(0, 2, 23)],          # aggregate: 2 rows, sum of key hashes
        [(101, 11), (102, 12)],
    ])
    warehouse = FakeConnection([
        [(0, 2, 24)],          # same count, different key fingerprint
        [(101, 11), (103, 13)],
    ])

    result = source_vs_warehouse(
        source,
        warehouse,
        source_id="source-1",
        source_schema="public",
        contract=table,
        keys_only=True,
    )

    assert result.details["missing_in_source_keys"] == [103]
