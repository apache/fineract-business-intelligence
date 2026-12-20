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
import json
import re
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent.parent
SUPERSET_DIR = REPO_ROOT / "docker" / "superset"
DATASET_DIR = REPO_ROOT / "superset" / "datasets"
DASHBOARD_DIR = REPO_ROOT / "superset" / "dashboards"

BOOTSTRAP_SOURCE = (SUPERSET_DIR / "bootstrap_superset_assets.py").read_text(encoding="utf-8")
CONFIG_SOURCE = (SUPERSET_DIR / "superset_config.py").read_text(encoding="utf-8")

if str(SUPERSET_DIR) not in sys.path:
    sys.path.insert(0, str(SUPERSET_DIR))

from asset_specs import (  # noqa: E402
    PIPELINE_DEAD_LETTERED_COLUMNS,
    PIPELINE_FRESHNESS_COLUMNS,
    PIPELINE_OWNERSHIP_COLUMNS,
    PIPELINE_ROWS_APPLIED_COLUMNS,
    build_layout,
)


def _ensure_chart_calls() -> dict[str, ast.Call]:
    tree = ast.parse(BOOTSTRAP_SOURCE)
    calls: dict[str, ast.Call] = {}
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "ensure_chart"
            and node.args
            and isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)
        ):
            calls[node.args[0].value] = node
    return calls


def _chart_block(chart_name: str) -> str:
    calls = _ensure_chart_calls()
    assert chart_name in calls, f"chart {chart_name!r} not found in bootstrap_superset_assets.py"
    segment = ast.get_source_segment(BOOTSTRAP_SOURCE, calls[chart_name])
    assert segment is not None
    return segment


def test_pipeline_health_dashboard_spec_exists_and_is_valid():
    spec = json.loads((DASHBOARD_DIR / "pipeline_health_dashboard.json").read_text(encoding="utf-8"))

    assert spec["dashboard_title"] == "Pipeline Health Dashboard"
    assert spec["slug"] == "pipeline-health-dashboard"
    assert spec["description"].strip() != ""


@pytest.mark.parametrize(
    ("filename", "expected_fn"),
    [
        ("pipeline_health_table_freshness.sql", "meta.pipeline_table_freshness()"),
        ("pipeline_health_engine_ownership.sql", "meta.pipeline_engine_ownership()"),
        ("pipeline_health_dead_lettered_hourly.sql", "meta.pipeline_dead_lettered_hourly()"),
        ("pipeline_health_rows_applied_minute.sql", "meta.pipeline_rows_applied_minute()"),
    ],
)
def test_pipeline_health_dataset_sql_uses_reporting_function(filename: str, expected_fn: str):
    sql = (DATASET_DIR / filename).read_text(encoding="utf-8")

    assert expected_fn in sql
    assert "meta.v_table_freshness" not in sql
    assert "meta.ingestion_ownership" not in sql
    assert "meta.ingestion_audit" not in sql


@pytest.mark.parametrize(
    ("columns", "required"),
    [
        (PIPELINE_FRESHNESS_COLUMNS, {"source_id", "table_name", "target", "seconds_since_last_apply"}),
        (PIPELINE_OWNERSHIP_COLUMNS, {"source_id", "table_name", "engine", "shadow_engine", "cutover_state"}),
        (PIPELINE_DEAD_LETTERED_COLUMNS, {"hour_bucket", "events_dead_lettered"}),
        (PIPELINE_ROWS_APPLIED_COLUMNS, {"minute_bucket", "rows_applied"}),
    ],
)
def test_pipeline_health_column_specs_are_complete_and_unique(columns: list[dict], required: set[str]):
    names = [col["name"] for col in columns]

    assert len(names) == len(set(names))
    assert required.issubset(set(names))


def test_table_freshness_chart_keeps_target_and_freshness_columns():
    call = _ensure_chart_calls()["Table Freshness"]
    params_dict = call.args[3]
    assert isinstance(params_dict, ast.Dict)
    params = {
        ast.literal_eval(k): v
        for k, v in zip(params_dict.keys, params_dict.values, strict=True)
        if k is not None
    }
    assert ast.literal_eval(params["all_columns"]) == [
        "source_id",
        "table_name",
        "target",
        "engine",
        "seconds_since_last_apply",
        "rows_applied",
        "last_source_ts",
        "last_applied_at",
    ]
    assert ast.literal_eval(params["row_limit"]) == 5000

    block = _chart_block("Table Freshness")
    assert '"table"' in block
    assert '"order_by_cols"' in block
    assert 'json.dumps(["seconds_since_last_apply", False])' in block


def test_engine_ownership_chart_shows_source_table_and_engine():
    block = _chart_block("Engine Ownership by Source & Table")

    assert '"table"' in block
    assert '"source_id"' in block
    assert '"table_name"' in block
    assert '"engine"' in block


def test_dead_lettered_chart_uses_hourly_grain_and_sum():
    call = _ensure_chart_calls()["Dead-lettered Events per Hour"]
    assert ast.literal_eval(call.args[1]) == "bar"

    block = _chart_block("Dead-lettered Events per Hour")
    assert '"hour_bucket"' in block
    assert '"PT1H"' in block
    assert '"time_range": "168 hours ago : now"' in block
    assert '"row_limit": 5000' in block
    assert '"y_axis_format": "SMART_NUMBER"' in block
    assert '"show_brush": False' in block
    assert "SUM(events_dead_lettered)" in block


def test_rows_applied_chart_uses_minute_grain_and_sum():
    call = _ensure_chart_calls()["Rows Applied per Minute"]
    assert ast.literal_eval(call.args[1]) == "line"

    block = _chart_block("Rows Applied per Minute")
    assert '"minute_bucket"' in block
    assert '"PT1M"' in block
    assert '"time_range": "24 hours ago : now"' in block
    assert '"row_limit": 5000' in block
    assert "SUM(rows_applied)" in block


def test_pipeline_health_dashboard_rbac_and_monitor_connection_are_configured():
    assert '"DASHBOARD_RBAC": True' in CONFIG_SOURCE
    assert "expose_in_sqllab=False" in BOOTSTRAP_SOURCE
    assert "roles=[admin_role]" in BOOTSTRAP_SOURCE
    assert "create_pipeline_health_assets(" in BOOTSTRAP_SOURCE


def test_pipeline_health_layout_includes_all_four_charts():
    class FakeChart:
        def __init__(self, chart_id: int, slice_name: str) -> None:
            self.id = chart_id
            self.slice_name = slice_name

    chart_names = [
        "Table Freshness",
        "Engine Ownership by Source & Table",
        "Dead-lettered Events per Hour",
        "Rows Applied per Minute",
    ]
    lookup = {name: FakeChart(idx + 1, name) for idx, name in enumerate(chart_names)}
    row_specs = [
        {"id": "ROW-PH-TABLES", "charts": chart_names[:2], "default_width": 6, "default_height": 42},
        {"id": "ROW-PH-AUDIT", "charts": chart_names[2:], "default_width": 6, "default_height": 42},
    ]

    position = json.loads(build_layout(row_specs, lookup))

    for idx in range(1, 5):
        assert f"CHART-explore-{idx}" in position


def test_pipeline_table_freshness_sql_drives_from_ingestion_ownership():
    access_control_sql = (REPO_ROOT / "warehouse" / "schema" / "access_control.sql").read_text(encoding="utf-8")
    match = re.search(
        r"CREATE OR REPLACE FUNCTION meta\.pipeline_table_freshness\(\).*?\$\$;",
        access_control_sql,
        re.DOTALL,
    )
    assert match is not None
    fn_sql = match.group(0)

    assert "SECURITY DEFINER" in fn_sql
    assert "SET search_path = meta, pg_temp" in fn_sql
    assert "FROM meta.ingestion_ownership AS o" in fn_sql
    assert "LEFT JOIN meta.v_table_freshness AS f" in fn_sql
    assert "f.source_id = o.source_id" in fn_sql
    assert "f.table_name = o.table_name" in fn_sql
    assert "WHERE o.engine <> 'NONE'" in fn_sql
    assert "COALESCE(f.engine, o.engine) AS engine" in fn_sql


@pytest.mark.parametrize("chart_name", ["Dead-lettered Events per Hour", "Rows Applied per Minute"])
def test_audit_charts_document_kafka_only_scope_in_description(chart_name: str):
    call = _ensure_chart_calls()[chart_name]
    desc_kw = next((kw for kw in call.keywords if kw.arg == "description"), None)
    assert desc_kw is not None, f"{chart_name!r} must pass description= to ensure_chart()"

    desc = ast.literal_eval(desc_kw.value)
    assert "Kafka" in desc
    assert "Python" in desc
    assert "empty" in desc.lower()


def test_ensure_chart_persists_description_on_create_and_update():
    tree = ast.parse(BOOTSTRAP_SOURCE)
    fn = next(
        n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "ensure_chart"
    )
    fn_src = ast.get_source_segment(BOOTSTRAP_SOURCE, fn)
    assert fn_src is not None
    assert "description: str | None = None" in fn_src
    assert "description=description" in fn_src
    assert "chart.description = description" in fn_src


def test_docs_explain_kafka_only_audit_charts():
    docs = (REPO_ROOT / "docs" / "cdc-ingestion.md").read_text(encoding="utf-8")
    assert "Kafka-only scope of audit charts" in docs
    assert "meta.ingestion_audit" in docs
    assert "Python-only deployments" in docs
    assert "168 hours ago : now" in docs
    assert "24 hours ago : now" in docs
    assert "last_source_ts" in docs
    assert "seconds_since_last_apply" in docs
    assert "NULLS FIRST" in docs


def _load_ensure_chart_with_fakes():
    class FakeSlice:
        def __init__(self, **kwargs) -> None:
            for k, v in kwargs.items():
                setattr(self, k, v)

    store: dict[str, FakeSlice] = {}

    class FakeQuery:
        def filter_by(self, **kwargs):
            self._name = kwargs["slice_name"]
            return self

        def one_or_none(self):
            return store.get(self._name)

    class FakeSession:
        def __init__(self) -> None:
            self.commits = 0

        def query(self, model):
            assert model is FakeSlice
            return FakeQuery()

        def add(self, obj: FakeSlice) -> None:
            store[obj.slice_name] = obj

        def commit(self) -> None:
            self.commits += 1

    class FakeDb:
        session = FakeSession()

    class FakeDatasource:
        id = 7

    tree = ast.parse(BOOTSTRAP_SOURCE)
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "ensure_chart")
    mod = ast.Module(body=[fn], type_ignores=[])
    ns = {"db": FakeDb(), "Slice": FakeSlice, "SqlaTable": FakeDatasource, "json": json}
    exec(compile(mod, str(SUPERSET_DIR / "bootstrap_superset_assets.py"), "exec"), ns)
    return ns["ensure_chart"], store, FakeDatasource(), ns["db"].session


def test_ensure_chart_behaviour_create_update_preserve_and_idempotency():
    ensure_chart, store, ds, session = _load_ensure_chart_with_fakes()

    # 1. Create a chart with a description
    c1 = ensure_chart(
        "Dead-lettered Events per Hour", "line", ds, {"row_limit": 5000}, "admin", description="Kafka only"
    )
    assert len(store) == 1
    assert c1.description == "Kafka only"
    assert session.commits == 1

    # 2. Repeated call with description=None preserves existing description without duplicates
    c2 = ensure_chart("Dead-lettered Events per Hour", "line", ds, {"row_limit": 5000}, "admin")
    assert c2 is c1
    assert len(store) == 1
    assert c2.description == "Kafka only"

    # 3. Updating with an explicit description and viz_type updates both without duplicates
    c3 = ensure_chart(
        "Dead-lettered Events per Hour",
        "bar",
        ds,
        {"row_limit": 5000},
        "admin",
        description="Updated Kafka description",
    )
    assert c3 is c1
    assert len(store) == 1
    assert c3.viz_type == "bar"
    assert json.loads(c3.params)["viz_type"] == "bar"
    assert c3.description == "Updated Kafka description"
