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

import ast
import re
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

SUPERSET_DIR = Path(__file__).resolve().parent.parent.parent.parent / "docker" / "superset"
BOOTSTRAP_SOURCE = (SUPERSET_DIR / "bootstrap_superset_assets.py").read_text(encoding="utf-8")

if str(SUPERSET_DIR) not in sys.path:
    sys.path.insert(0, str(SUPERSET_DIR))


def _chart_block(chart_name: str) -> str:
    pattern = re.compile(
        r'ensure_chart\("' + re.escape(chart_name) + r'".*?\}, owner\)',
        re.DOTALL,
    )
    match = pattern.search(BOOTSTRAP_SOURCE)
    assert match is not None, f"chart {chart_name!r} not found in bootstrap_superset_assets.py"
    return match.group(0)


def test_collection_efficiency_kpi_multiplies_ratio_by_one_hundred():
    block = _chart_block("Collection Efficiency KPI")

    assert "({eff_expr})*100" in block


def test_collection_efficiency_kpi_uses_two_decimal_number_format():
    block = _chart_block("Collection Efficiency KPI")

    assert '"number_format": ",.2f"' in block


def test_par_kpis_have_non_empty_subheaders():
    for chart_name in ("PAR 30 KPI", "PAR 60 KPI", "PAR 90 KPI", "NPA Exposure KPI"):
        block = _chart_block(chart_name)
        match = re.search(r'"subheader":\s*"([^"]*)"', block)

        assert match is not None
        assert match.group(1).strip() != ""


def test_repayment_kpis_have_non_empty_subheaders():
    for chart_name in (
        "Collection Efficiency KPI",
        "Collected Amount KPI",
        "Repayment Transactions KPI",
        "Repaying Borrowers KPI",
    ):
        block = _chart_block(chart_name)
        match = re.search(r'"subheader":\s*"([^"]*)"', block)

        assert match is not None
        assert match.group(1).strip() != ""


def test_repaying_borrowers_kpi_counts_only_clients_with_a_repayment():
    block = _chart_block("Repaying Borrowers KPI")

    expected = "COUNT(DISTINCT CASE WHEN repayment_transaction_count > 0 THEN client_hash END)"
    assert f'payers_expr = "{expected}"' in BOOTSTRAP_SOURCE
    assert block.count("payers_expr") == 2


def test_par_kpis_filter_to_all_portfolio_rollup():
    for chart_name in ("PAR 30 KPI", "PAR 60 KPI", "PAR 90 KPI", "NPA Exposure KPI"):
        block = _chart_block(chart_name)

        assert '"adhoc_filters": [ap]' in block


def test_active_borrower_charts_count_distinct_client_hash_on_loan_grain_datasets():
    for chart_name, dataset in (
        ("Active Borrowers", "borrower_lat_ds"),
        ("Active Borrowers & Loans Trend", "borrower_all_ds"),
    ):
        block = _chart_block(chart_name)

        assert f'"big_number_total", {dataset}' in block or f'"line", {dataset}' in block
        assert "COUNT(DISTINCT client_hash)" in block
        assert "SUM(active_borrower_count)" not in block


def test_borrower_datasets_do_not_expose_client_id():
    dataset_dir = SUPERSET_DIR.parent.parent / "superset" / "datasets"
    for dataset_file in ("portfolio_borrowers_secure_all_dates.sql", "portfolio_borrowers_secure_latest.sql"):
        sql = (dataset_dir / dataset_file).read_text(encoding="utf-8")

        assert "client_id" not in sql
        assert "select *" not in sql.lower()


@pytest.fixture
def bootstrapped_dashboards():
    import asset_specs

    datasets = []
    dashboards = []
    charts = []

    def dataset(*args):
        result = SimpleNamespace(id=len(datasets) + 1, name=args[1])
        datasets.append(result)
        return result

    def chart(name, viz, datasource, params, owner):
        result = SimpleNamespace(id=len(charts) + 1, name=name, datasource=datasource, params=params)
        charts.append(result)
        return result

    def dashboard(filename, owner, dashboard_charts, layout, **kwargs):
        dashboards.append(SimpleNamespace(filename=filename, charts=dashboard_charts, **kwargs))

    namespace = {
        **vars(asset_specs),
        "ensure_dataset": dataset,
        "ensure_chart": chart,
        "ensure_dashboard": dashboard,
        "DATASET_DIR": SUPERSET_DIR.parent.parent / "superset" / "datasets",
    }
    functions = [
        node for node in ast.parse(BOOTSTRAP_SOURCE).body
        if isinstance(node, ast.FunctionDef)
        and node.name in {"create_delinquency_assets", "create_portfolio_assets"}
    ]
    exec(compile(ast.Module(body=functions, type_ignores=[]), str(SUPERSET_DIR), "exec"), namespace)
    namespace["create_delinquency_assets"](None, None)
    namespace["create_portfolio_assets"](None, None)
    return dashboards


def test_currency_filter_covers_all_charts_on_each_dashboard(bootstrapped_dashboards):
    ids = set()
    for dashboard in bootstrapped_dashboards:
        currency = dashboard.native_filter
        assert currency["id"] not in ids
        ids.add(currency["id"])
        assert set(currency["chartsInScope"]) == {chart.id for chart in dashboard.charts}
        assert {chart.datasource.name.endswith("all_dates") for chart in dashboard.charts} == {True, False}
        assert currency["requiredFirst"] is True
        assert currency["controlValues"]["multiSelect"] is False


def test_delinquency_amounts_have_currency_neutral_formats_and_precision(bootstrapped_dashboards):
    dashboard = next(item for item in bootstrapped_dashboards if item.filename == "delinquency_par_dashboard.json")
    for chart in dashboard.charts:
        assert "$" not in str(chart.params)
        for metric in chart.params.get("metrics", []):
            if metric["label"] in {"NPA Amount", "PAR 30-59", "PAR 60-89", "PAR 90+", "Outstanding Principal"}:
                assert "currency_decimal_places" in metric["sqlExpression"]
                assert "COALESCE(ROUND(" in metric["sqlExpression"]
    npa = next(chart for chart in dashboard.charts if chart.name == "NPA Exposure KPI")
    assert npa.params["y_axis_format"] == ",.15~g"
    table = next(chart for chart in dashboard.charts if chart.name == "PAR Summary Table")
    assert "currency_code" in table.params["groupby"]
    assert table.params["column_config"]["Outstanding Principal"]["d3NumberFormat"] == ",.15~g"


@pytest.mark.parametrize(("chart_name", "columns"), [
    ("At-Risk Outstanding Trend", ["par_30_59_amount", "par_60_89_amount", "par_90_plus_amount"]),
    ("Portfolio Composition Trend", [
        "current_amount", "watch_list_amount", "par_30_59_amount", "par_60_89_amount", "par_90_plus_amount",
    ]),
])
def test_stacked_trends_count_every_loan_once(bootstrapped_dashboards, chart_name, columns):
    chart = next(c for d in bootstrapped_dashboards for c in d.charts if c.name == chart_name)

    assert chart.params["stacked_style"] == "stack"
    assert chart.datasource.name == "delinquency_par_secure_all_dates"
    assert [f["sqlExpression"] for f in chart.params["adhoc_filters"]] == ["bucket_key = -1"]
    assert [re.search(r"SUM\((\w+)\)", m["sqlExpression"])[1] for m in chart.params["metrics"]] == columns
