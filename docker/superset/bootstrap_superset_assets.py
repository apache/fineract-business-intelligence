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
import os
from pathlib import Path

from asset_specs import (
    CURRENCY_AMOUNT_FORMAT,
    DELINQUENCY_COLUMNS,
    DELINQUENCY_METRICS,
    PIPELINE_DEAD_LETTERED_COLUMNS,
    PIPELINE_FRESHNESS_COLUMNS,
    PIPELINE_OWNERSHIP_COLUMNS,
    PIPELINE_ROWS_APPLIED_COLUMNS,
    PORTFOLIO_BORROWER_COLUMNS,
    PORTFOLIO_COLUMNS,
    REPAYMENT_COLUMNS,
    adhoc_metric,
    build_layout,
    currency_amount_metric,
    dashboard_currency_filter,
    sql_filter,
)
from sqlalchemy import text
from superset.app import create_app

ROOT = Path("/workspace")
DATASET_DIR = ROOT / "superset" / "datasets"
DASHBOARD_DIR = ROOT / "superset" / "dashboards"

app = create_app()
app.app_context().push()

from superset.connectors.sqla.models import SqlaTable, SqlMetric, TableColumn  # noqa: E402
from superset.extensions import db  # noqa: E402
from superset.models.core import Database  # noqa: E402
from superset.models.dashboard import Dashboard  # noqa: E402
from superset.models.slice import Slice  # noqa: E402

from superset import security_manager  # noqa: E402


def mart_exists(database: Database, table_name: str) -> bool:
    with database.get_sqla_engine() as engine, engine.connect() as connection:
        result = connection.execute(
            text(
                "SELECT EXISTS ("
                "  SELECT 1 FROM information_schema.tables"
                "  WHERE table_schema = 'analytics' AND table_name = :t"
                ")"
            ),
            {"t": table_name},
        ).scalar()
    return bool(result)


def ensure_database(sqlalchemy_uri: str) -> Database:
    database = (
        db.session.query(Database)
        .filter_by(database_name="Analytics Warehouse")
        .one_or_none()
    )
    if database is None:
        database = Database(
            database_name="Analytics Warehouse",
            sqlalchemy_uri=sqlalchemy_uri,
            expose_in_sqllab=True,
            allow_run_async=False,
            allow_ctas=False,
            allow_cvas=False,
        )
        db.session.add(database)
    else:
        database.sqlalchemy_uri = sqlalchemy_uri
        database.expose_in_sqllab = True

    db.session.commit()
    return database


def ensure_monitor_database(sqlalchemy_uri: str) -> Database:
    database = (
        db.session.query(Database)
        .filter_by(database_name="Pipeline Health Warehouse")
        .one_or_none()
    )
    if database is None:
        database = Database(
            database_name="Pipeline Health Warehouse",
            sqlalchemy_uri=sqlalchemy_uri,
            expose_in_sqllab=False,
            allow_run_async=False,
            allow_ctas=False,
            allow_cvas=False,
            allow_dml=False,
        )
        db.session.add(database)
    else:
        database.sqlalchemy_uri = sqlalchemy_uri
        database.expose_in_sqllab = False
        database.allow_run_async = False
        database.allow_ctas = False
        database.allow_cvas = False
        database.allow_dml = False

    db.session.commit()
    return database


def ensure_dataset(
    database: Database,
    dataset_name: str,
    sql_text: str,
    owner,
    main_dttm_col: str,
    columns: list[dict],
    metrics: list[dict] | None = None,
) -> SqlaTable:
    dataset = (
        db.session.query(SqlaTable)
        .filter_by(database_id=database.id, table_name=dataset_name)
        .one_or_none()
    )

    if dataset is None:
        dataset = SqlaTable(
            table_name=dataset_name,
            sql=sql_text,
            schema=None,
            database=database,
            main_dttm_col=main_dttm_col,
            owners=[owner],
        )
        db.session.add(dataset)
        db.session.commit()
    else:
        dataset.sql = sql_text
        dataset.main_dttm_col = main_dttm_col
        dataset.owners = [owner]
        db.session.commit()

    db.session.query(TableColumn).filter_by(table_id=dataset.id).delete()
    db.session.query(SqlMetric).filter_by(table_id=dataset.id).delete()
    db.session.commit()

    for col in columns:
        db.session.add(
            TableColumn(
                table=dataset,
                column_name=str(col["name"]),
                type=str(col["type"]),
                is_dttm=bool(col.get("is_dttm", False)),
                expression=None,
                verbose_name=str(col["name"]),
            )
        )

    for metric in metrics or []:
        db.session.add(
            SqlMetric(
                table=dataset,
                metric_name=metric["metric_name"],
                expression=metric["expression"],
            )
        )

    db.session.commit()
    return dataset


def ensure_chart(
    chart_name: str,
    viz_type: str,
    datasource: SqlaTable,
    params: dict,
    owner,
    description: str | None = None,
) -> Slice:
    full_params = {
        "datasource": f"{datasource.id}__table",
        "viz_type": viz_type,
        **params,
    }
    chart = db.session.query(Slice).filter_by(slice_name=chart_name).one_or_none()
    if chart is None:
        chart = Slice(
            slice_name=chart_name,
            viz_type=viz_type,
            datasource_type="table",
            datasource_id=datasource.id,
            params=json.dumps(full_params),
            owners=[owner],
            description=description,
            cache_timeout=None,
        )
        db.session.add(chart)
    else:
        chart.viz_type = viz_type
        chart.datasource_type = "table"
        chart.datasource_id = datasource.id
        chart.params = json.dumps(full_params)
        chart.query_context = ""
        chart.owners = [owner]
        if description is not None:
            chart.description = description

    db.session.commit()
    return chart


def ensure_dashboard(
    meta_filename: str,
    owner,
    charts: list[Slice],
    row_specs: list[dict],
    roles: list | None = None,
    *,
    native_filter: dict | None = None,
) -> Dashboard:
    meta = json.loads((DASHBOARD_DIR / meta_filename).read_text(encoding="utf-8"))
    dashboard = (
        db.session.query(Dashboard)
        .filter_by(dashboard_title=meta["dashboard_title"])
        .one_or_none()
    )

    if dashboard is None:
        dashboard = Dashboard(
            dashboard_title=meta["dashboard_title"],
            slug=meta["slug"],
            published=True,
            owners=[owner],
            css="",
            json_metadata=json.dumps({"timed_refresh_immune_slices": [], "expanded_slices": {}}),
            position_json="{}",
        )
        db.session.add(dashboard)
        db.session.commit()

    chart_lookup = {chart.slice_name: chart for chart in charts}
    dashboard.owners = [owner]
    dashboard.published = True
    dashboard.position_json = build_layout(row_specs, chart_lookup)
    dashboard.slices = charts
    if roles is not None:
        dashboard.roles = list(roles)
    if native_filter is not None:
        metadata = json.loads(dashboard.json_metadata or "{}")
        filters = metadata.get("native_filter_configuration") or []
        metadata["native_filter_configuration"] = [
            item for item in filters if item["id"] != native_filter["id"]
        ] + [native_filter]
        dashboard.json_metadata = json.dumps(metadata)
    db.session.commit()
    return dashboard


def cleanup_empty_default_dashboards() -> None:
    dashboards = (
        db.session.query(Dashboard)
        .filter_by(dashboard_title="[ untitled dashboard ]")
        .all()
    )
    for dashboard in dashboards:
        if not dashboard.slices:
            db.session.delete(dashboard)
    db.session.commit()


def create_delinquency_assets(owner, database: Database) -> None:
    ap = sql_filter("bucket_key = -1")
    np = sql_filter("bucket_key != -1")

    all_ds = ensure_dataset(
        database, "delinquency_par_secure_all_dates",
        (DATASET_DIR / "delinquency_par_secure_all_dates.sql").read_text(encoding="utf-8"),
        owner, "snapshot_date", DELINQUENCY_COLUMNS, DELINQUENCY_METRICS,
    )
    lat_ds = ensure_dataset(
        database, "delinquency_par_secure_latest",
        (DATASET_DIR / "delinquency_par_secure_latest.sql").read_text(encoding="utf-8"),
        owner, "snapshot_date", DELINQUENCY_COLUMNS, DELINQUENCY_METRICS,
    )

    charts = [
        ensure_chart("PAR 30 KPI", "big_number_total", lat_ds, {
            "metric": adhoc_metric("PAR 30 %", "(SUM(par_30_amount)*100)/NULLIF(SUM(total_portfolio_amount),0)"),
            "metrics": [adhoc_metric("PAR 30 %", "(SUM(par_30_amount)*100)/NULLIF(SUM(total_portfolio_amount),0)")],
            "adhoc_filters": [ap],
            "number_format": ",.2f%",
            "subheader": "% of portfolio overdue > 30 days",
        }, owner),
        ensure_chart("PAR 60 KPI", "big_number_total", lat_ds, {
            "metric": adhoc_metric("PAR 60 %", "(SUM(par_60_amount)*100)/NULLIF(SUM(total_portfolio_amount),0)"),
            "metrics": [adhoc_metric("PAR 60 %", "(SUM(par_60_amount)*100)/NULLIF(SUM(total_portfolio_amount),0)")],
            "adhoc_filters": [ap],
            "number_format": ",.2f%",
            "subheader": "% of portfolio overdue > 60 days",
        }, owner),
        ensure_chart("PAR 90 KPI", "big_number_total", lat_ds, {
            "metric": adhoc_metric("PAR 90 %", "(SUM(par_90_amount)*100)/NULLIF(SUM(total_portfolio_amount),0)"),
            "metrics": [adhoc_metric("PAR 90 %", "(SUM(par_90_amount)*100)/NULLIF(SUM(total_portfolio_amount),0)")],
            "adhoc_filters": [ap],
            "number_format": ",.2f%",
            "subheader": "% of portfolio overdue > 90 days",
        }, owner),
        ensure_chart("NPA Exposure KPI", "big_number_total", lat_ds, {
            "metric": currency_amount_metric("NPA Amount", "SUM(npa_amount)"),
            "metrics": [currency_amount_metric("NPA Amount", "SUM(npa_amount)")],
            "adhoc_filters": [ap],
            "number_format": CURRENCY_AMOUNT_FORMAT,
            "y_axis_format": CURRENCY_AMOUNT_FORMAT,
            "subheader": "Outstanding principal in non-performing loans",
        }, owner),
        ensure_chart("PAR Trend Line", "line", all_ds, {
            "granularity_sqla": "snapshot_date",
            "time_grain_sqla": "P1D",
            "metrics": [
                adhoc_metric("PAR 30", "SUM(par_30_amount)/NULLIF(SUM(total_portfolio_amount),0)"),
                adhoc_metric("PAR 60", "SUM(par_60_amount)/NULLIF(SUM(total_portfolio_amount),0)"),
                adhoc_metric("PAR 90", "SUM(par_90_amount)/NULLIF(SUM(total_portfolio_amount),0)"),
            ],
            "adhoc_filters": [ap],
            "row_limit": 5000,
            "y_axis_format": ".1%",
            "x_axis_format": "%b %Y",
            "zoomable": False,
            "show_brush": "no",
            "bottom_margin": 60,
        }, owner),
        ensure_chart("At-Risk Outstanding Trend", "area", all_ds, {
            "granularity_sqla": "snapshot_date",
            "time_grain_sqla": "P1D",
            "metrics": [
                currency_amount_metric("PAR 30-59", "SUM(par_30_59_amount)"),
                currency_amount_metric("PAR 60-89", "SUM(par_60_89_amount)"),
                currency_amount_metric("PAR 90+", "SUM(par_90_plus_amount)"),
            ],
            "adhoc_filters": [ap],
            "row_limit": 5000,
            "y_axis_format": CURRENCY_AMOUNT_FORMAT,
            "stacked_style": "stack",
            "x_axis_format": "%b %Y",
            "zoomable": False,
            "bottom_margin": 60,
        }, owner),
        ensure_chart("Outstanding Principal by Delinquency Band", "dist_bar", lat_ds, {
            "groupby": ["standard_par_band"],
            "metrics": [currency_amount_metric("Outstanding Principal", "SUM(bucket_outstanding_amount)")],
            "adhoc_filters": [np],
            "y_axis_format": CURRENCY_AMOUNT_FORMAT,
            "bar_stacked": False,
            "show_bar_value": True,
            "rich_tooltip": True,
            "order_bars": True,
            "bottom_margin": 80,
            "left_margin": 80,
        }, owner),
        ensure_chart("Loan Count by Delinquency Band", "dist_bar", lat_ds, {
            "groupby": ["standard_par_band"],
            "metrics": [adhoc_metric("Loan Count", "SUM(bucket_loan_count)")],
            "adhoc_filters": [np],
            "y_axis_format": ",d",
            "bar_stacked": False,
            "show_bar_value": True,
            "rich_tooltip": True,
            "order_bars": True,
            "bottom_margin": 80,
            "left_margin": 80,
        }, owner),
        ensure_chart("PAR by Branch", "dist_bar", lat_ds, {
            "groupby": ["office_name"],
            "metrics": [
                adhoc_metric("Watch-list", "SUM(watch_list_amount)/NULLIF(SUM(total_portfolio_amount),0)"),
                adhoc_metric("PAR 30", "SUM(par_30_amount)/NULLIF(SUM(total_portfolio_amount),0)"),
                adhoc_metric("PAR 60", "SUM(par_60_amount)/NULLIF(SUM(total_portfolio_amount),0)"),
                adhoc_metric("PAR 90", "SUM(par_90_amount)/NULLIF(SUM(total_portfolio_amount),0)"),
            ],
            "adhoc_filters": [ap],
            "y_axis_format": ".1%",
            "bottom_margin": 100,
            "left_margin": 80,
            "color_scheme": "googleCategory10c",
        }, owner),
        ensure_chart("PAR by Product", "dist_bar", lat_ds, {
            "groupby": ["product_name"],
            "metrics": [
                adhoc_metric("Watch-list", "SUM(watch_list_amount)/NULLIF(SUM(total_portfolio_amount),0)"),
                adhoc_metric("PAR 30", "SUM(par_30_amount)/NULLIF(SUM(total_portfolio_amount),0)"),
                adhoc_metric("PAR 60", "SUM(par_60_amount)/NULLIF(SUM(total_portfolio_amount),0)"),
                adhoc_metric("PAR 90", "SUM(par_90_amount)/NULLIF(SUM(total_portfolio_amount),0)"),
            ],
            "color_scheme": "googleCategory10c",
            "adhoc_filters": [ap],
            "y_axis_format": ".1%",
            "bottom_margin": 150,
            "left_margin": 80,
        }, owner),
        ensure_chart("PAR Summary Table", "table", lat_ds, {
            "groupby": ["office_name", "product_name", "currency_code"],
            "metrics": [
                currency_amount_metric("Outstanding Principal", "SUM(total_portfolio_amount)"),
                adhoc_metric("PAR 30 %",    "(SUM(par_30_amount)*100)/NULLIF(SUM(total_portfolio_amount),0)"),
                adhoc_metric("PAR 60 %",    "(SUM(par_60_amount)*100)/NULLIF(SUM(total_portfolio_amount),0)"),
                adhoc_metric("PAR 90 %",    "(SUM(par_90_amount)*100)/NULLIF(SUM(total_portfolio_amount),0)"),
                adhoc_metric("NPA Loans (#)", "SUM(npa_loan_count)"),
                adhoc_metric("NPA Ratio %",  "(SUM(npa_amount)*100)/NULLIF(SUM(total_portfolio_amount),0)"),
            ],
            "adhoc_filters": [ap],
            "column_config": {
                "Outstanding Principal": {
                    "d3NumberFormat": CURRENCY_AMOUNT_FORMAT, "d3SmallNumberFormat": CURRENCY_AMOUNT_FORMAT,
                },
            },
            "table_timestamp_format": "%Y-%m-%d",
        }, owner),
    ]

    ensure_dashboard("delinquency_par_dashboard.json", owner, charts, [
        {"id": "ROW-KPIS",   "charts": ["PAR 30 KPI", "PAR 60 KPI", "PAR 90 KPI", "NPA Exposure KPI"],
         "default_width": 3, "default_height": 20},
        {"id": "ROW-TREND",  "charts": ["PAR Trend Line", "At-Risk Outstanding Trend"],
         "default_width": 6, "default_height": 42},
        {"id": "ROW-DIST",   "charts": ["Outstanding Principal by Delinquency Band", "Loan Count by Delinquency Band"],
         "default_width": 6, "default_height": 36},
        {"id": "ROW-BRANCH", "charts": ["PAR by Branch", "PAR by Product"],
         "default_width": 6, "default_height": 42},
        {"id": "ROW-TABLE",  "charts": ["PAR Summary Table"],
         "default_width": 12, "default_height": 36},
    ], native_filter=dashboard_currency_filter(
        lat_ds.id, [chart.id for chart in charts],
        dashboard_slug="delinquency-par", dashboard_name="Delinquency and PAR",
    ))
    print("[assets] Delinquency & PAR dashboard created.")


def create_portfolio_assets(owner, database: Database) -> None:
    all_ds = ensure_dataset(
        database, "portfolio_health_secure_all_dates",
        (DATASET_DIR / "portfolio_health_secure_all_dates.sql").read_text(encoding="utf-8"),
        owner, "snapshot_date", PORTFOLIO_COLUMNS,
    )
    lat_ds = ensure_dataset(
        database, "portfolio_health_secure_latest",
        (DATASET_DIR / "portfolio_health_secure_latest.sql").read_text(encoding="utf-8"),
        owner, "snapshot_date", PORTFOLIO_COLUMNS,
    )
    par_all_ds = ensure_dataset(
        database, "delinquency_par_secure_all_dates",
        (DATASET_DIR / "delinquency_par_secure_all_dates.sql").read_text(encoding="utf-8"),
        owner, "snapshot_date", DELINQUENCY_COLUMNS, DELINQUENCY_METRICS,
    )
    borrower_all_ds = ensure_dataset(
        database, "portfolio_borrowers_secure_all_dates",
        (DATASET_DIR / "portfolio_borrowers_secure_all_dates.sql").read_text(encoding="utf-8"),
        owner, "snapshot_date", PORTFOLIO_BORROWER_COLUMNS,
    )
    borrower_lat_ds = ensure_dataset(
        database, "portfolio_borrowers_secure_latest",
        (DATASET_DIR / "portfolio_borrowers_secure_latest.sql").read_text(encoding="utf-8"),
        owner, "snapshot_date", PORTFOLIO_BORROWER_COLUMNS,
    )

    npa_ratio_expr = "(SUM(npa_outstanding_amount)*100)/NULLIF(SUM(gross_loan_portfolio),0)"
    gross_portfolio = currency_amount_metric("GLP", "SUM(gross_loan_portfolio)")
    average_loan_size = currency_amount_metric(
        "Avg Loan Size", "SUM(gross_loan_portfolio)/NULLIF(SUM(active_loan_count),0)"
    )
    performing = currency_amount_metric("Performing", "SUM(performing_outstanding_amount)")
    at_risk = currency_amount_metric("At Risk", "SUM(par_outstanding_amount)")
    nonperforming = currency_amount_metric("NPA", "SUM(npa_outstanding_amount)")

    charts = [
        ensure_chart("Gross Loan Portfolio", "big_number_total", lat_ds, {
            "metric": gross_portfolio,
            "metrics": [gross_portfolio],
            "y_axis_format": CURRENCY_AMOUNT_FORMAT,
            "subheader": "No currency rounding when decimal precision is unknown.",
        }, owner),
        ensure_chart("Active Loans", "big_number_total", lat_ds, {
            "metric": adhoc_metric("Loans", "SUM(active_loan_count)"),
            "metrics": [adhoc_metric("Loans", "SUM(active_loan_count)")],
            "number_format": ",d",
            "subheader": "Active loan accounts",
        }, owner),
        ensure_chart("Active Borrowers", "big_number_total", borrower_lat_ds, {
            "metric": adhoc_metric("Borrowers", "COUNT(DISTINCT client_hash)"),
            "metrics": [adhoc_metric("Borrowers", "COUNT(DISTINCT client_hash)")],
            "number_format": ",d",
            "subheader": "Unique active borrowers",
        }, owner),
        ensure_chart("NPA Ratio", "big_number_total", lat_ds, {
            "metric": adhoc_metric("NPA Ratio %", npa_ratio_expr),
            "metrics": [adhoc_metric("NPA Ratio %", npa_ratio_expr)],
            "number_format": ",.2f%",
            "subheader": "Non-performing loans as % of total outstanding principal",
        }, owner),
        ensure_chart("Average Loan Size", "big_number_total", lat_ds, {
            "metric": average_loan_size,
            "metrics": [average_loan_size],
            "y_axis_format": CURRENCY_AMOUNT_FORMAT,
            "subheader": "Average outstanding principal per active loan",
        }, owner),
        ensure_chart("Portfolio Composition Trend", "area", par_all_ds, {
            "granularity_sqla": "snapshot_date",
            "time_grain_sqla": "P1D",
            "metrics": [
                currency_amount_metric("Performing", "SUM(current_amount)"),
                currency_amount_metric("Watch-list", "SUM(watch_list_amount)"),
                currency_amount_metric("PAR 30-59", "SUM(par_30_59_amount)"),
                currency_amount_metric("PAR 60-89", "SUM(par_60_89_amount)"),
                currency_amount_metric("PAR 90+", "SUM(par_90_plus_amount)"),
            ],
            "adhoc_filters": [sql_filter("bucket_key = -1")],
            "row_limit": 5000,
            "y_axis_format": CURRENCY_AMOUNT_FORMAT,
            "x_axis_format": "%b %Y",
            "stacked_style": "stack",
            "zoomable": False,
            "bottom_margin": 60,
        }, owner),
        ensure_chart("Portfolio Quality Trend", "line", all_ds, {
            "granularity_sqla": "snapshot_date",
            "time_grain_sqla": "P1D",
            "metrics": [gross_portfolio, performing, at_risk],
            "row_limit": 5000,
            "y_axis_format": CURRENCY_AMOUNT_FORMAT,
            "x_axis_format": "%b %Y",
            "zoomable": False,
            "show_brush": "no",
            "bottom_margin": 60,
        }, owner),
        ensure_chart("Active Borrowers & Loans Trend", "line", borrower_all_ds, {
            "granularity_sqla": "snapshot_date",
            "time_grain_sqla": "P1D",
            "metrics": [
                adhoc_metric("Borrowers", "COUNT(DISTINCT client_hash)"),
                adhoc_metric("Loans",     "COUNT(DISTINCT (source_id, tenant_id, loan_id))"),
            ],
            "row_limit": 5000,
            "y_axis_format": ",d",
            "x_axis_format": "%b %Y",
            "zoomable": False,
            "show_brush": "no",
            "bottom_margin": 60,
        }, owner),
        ensure_chart("Disbursement vs Collection Trend", "line", all_ds, {
            "granularity_sqla": "snapshot_date",
            "time_grain_sqla": "P1D",
            "metrics": [
                currency_amount_metric("Disbursed", "SUM(disbursed_amount_on_date)"),
                currency_amount_metric("Collected", "SUM(collected_amount_on_date)"),
            ],
            "row_limit": 5000,
            "y_axis_format": CURRENCY_AMOUNT_FORMAT,
            "x_axis_format": "%b %Y",
            "zoomable": False,
            "show_brush": "no",
            "bottom_margin": 60,
        }, owner),
        ensure_chart("Net Portfolio Flow", "bar", all_ds, {
            "granularity_sqla": "snapshot_date",
            "time_grain_sqla": "P1D",
            "metrics": [
                currency_amount_metric("Net Flow", "SUM(disbursed_amount_on_date) - SUM(collected_amount_on_date)"),
            ],
            "row_limit": 5000,
            "y_axis_format": CURRENCY_AMOUNT_FORMAT,
            "x_axis_format": "%b %Y",
            "show_brush": False,
            "bottom_margin": 60,
        }, owner),
        ensure_chart("Portfolio by Branch", "dist_bar", lat_ds, {
            "groupby": ["office_name"],
            "metrics": [gross_portfolio, at_risk, nonperforming],
            "y_axis_format": CURRENCY_AMOUNT_FORMAT,
            "bottom_margin": 100,
            "left_margin": 80,
        }, owner),
        ensure_chart("Portfolio by Product", "dist_bar", lat_ds, {
            "groupby": ["product_name"],
            "metrics": [gross_portfolio, at_risk, nonperforming],
            "y_axis_format": CURRENCY_AMOUNT_FORMAT,
            "bottom_margin": 150,
            "left_margin": 80,
        }, owner),
        ensure_chart("Portfolio Concentration by Branch", "pie", lat_ds, {
            "groupby": ["office_name"],
            "metric": gross_portfolio,
            "metrics": [gross_portfolio],
            "number_format": CURRENCY_AMOUNT_FORMAT,
        }, owner),
        ensure_chart("Portfolio Health Summary Table", "table", lat_ds, {
            "groupby": ["office_name", "product_name"],
            "metrics": [
                currency_amount_metric("Outstanding Principal", "SUM(gross_loan_portfolio)"),
                adhoc_metric("Active Loans (#)",          "SUM(active_loan_count)"),
                adhoc_metric("Active Borrowers (#)",      "SUM(active_borrower_count)"),
                average_loan_size,
                adhoc_metric("NPA Loans (#)", "SUM(npa_loan_count)"),
                adhoc_metric(
                    "NPA Ratio %",
                    "(SUM(npa_outstanding_amount)*100)/NULLIF(SUM(gross_loan_portfolio),0)",
                ),
            ],
            "column_config": {
                label: {"d3NumberFormat": CURRENCY_AMOUNT_FORMAT, "d3SmallNumberFormat": CURRENCY_AMOUNT_FORMAT}
                for label in ("Outstanding Principal", "Avg Loan Size")
            },
            "table_timestamp_format": "%Y-%m-%d",
        }, owner),
    ]

    ensure_dashboard("portfolio_health_dashboard.json", owner, charts, [
        {"id": "ROW-PH-KPIS",
         "charts": [
             "Gross Loan Portfolio", "Active Loans", "Active Borrowers", "NPA Ratio", "Average Loan Size"
         ],
         "default_width": 2, "default_height": 20,
         "chart_sizes": {"Gross Loan Portfolio": {"width": 4, "height": 20}}},
        {"id": "ROW-PH-COMPOSITION", "charts": ["Portfolio Composition Trend", "Portfolio Quality Trend"],
         "default_width": 6, "default_height": 42},
        {"id": "ROW-PH-FLOW",      "charts": ["Disbursement vs Collection Trend", "Net Portfolio Flow"],
         "default_width": 6, "default_height": 42},
        {"id": "ROW-PH-GROWTH",    "charts": ["Active Borrowers & Loans Trend", "Portfolio Concentration by Branch"],
         "default_width": 6, "default_height": 42},
        {"id": "ROW-PH-BREAKDOWN", "charts": ["Portfolio by Branch", "Portfolio by Product"],
         "default_width": 6, "default_height": 42},
        {"id": "ROW-PH-TABLE",     "charts": ["Portfolio Health Summary Table"],
         "default_width": 12, "default_height": 40},
    ], native_filter=dashboard_currency_filter(
        lat_ds.id, [chart.id for chart in charts],
        dashboard_slug="portfolio-health", dashboard_name="Portfolio Health",
    ))
    print("[assets] Portfolio Health dashboard created.")


def create_repayment_assets(owner, database: Database) -> None:
    payers_expr = "COUNT(DISTINCT CASE WHEN repayment_transaction_count > 0 THEN client_hash END)"
    eff_expr = "SUM(actual_collected_amount)/NULLIF(SUM(contractually_due_amount),0)"

    all_ds = ensure_dataset(
        database, "repayment_behavior_secure_all_dates",
        (DATASET_DIR / "repayment_behavior_secure_all_dates.sql").read_text(encoding="utf-8"),
        owner, "reporting_date", REPAYMENT_COLUMNS,
    )
    lat_ds = ensure_dataset(
        database, "repayment_behavior_secure_latest",
        (DATASET_DIR / "repayment_behavior_secure_latest.sql").read_text(encoding="utf-8"),
        owner, "reporting_date", REPAYMENT_COLUMNS,
    )

    charts = [
        ensure_chart("Collection Efficiency KPI", "big_number_total", lat_ds, {
            "metric": adhoc_metric("Efficiency %", f"({eff_expr})*100"),
            "metrics": [adhoc_metric("Efficiency %", f"({eff_expr})*100")],
            "number_format": ",.2f",
            "subheader": "% of due amount collected (principal + interest + fees + penalties)",
        }, owner),
        ensure_chart("Collected Amount KPI", "big_number_total", lat_ds, {
            "metric": adhoc_metric("Collected", "SUM(actual_collected_amount)"),
            "metrics": [adhoc_metric("Collected", "SUM(actual_collected_amount)")],
            "number_format": "$,.0f",
            "subheader": "Total cash collected (principal + interest + fees + penalties)",
        }, owner),
        ensure_chart("Repayment Transactions KPI", "big_number_total", lat_ds, {
            "metric": adhoc_metric("Txns", "SUM(repayment_transaction_count)"),
            "metrics": [adhoc_metric("Txns", "SUM(repayment_transaction_count)")],
            "number_format": ",d",
            "subheader": "Total payment events (one borrower can have multiple)",
        }, owner),
        ensure_chart("Repaying Borrowers KPI", "big_number_total", lat_ds, {
            "metric": adhoc_metric("Borrowers", payers_expr),
            "metrics": [adhoc_metric("Borrowers", payers_expr)],
            "number_format": ",d",
            "subheader": "Unique clients who made a payment (not loan count)",
        }, owner),
        ensure_chart("Repayment Collection Trend", "line", all_ds, {
            "granularity_sqla": "reporting_date",
            "time_grain_sqla": "P1D",
            "metrics": [
                adhoc_metric("Collected", "SUM(actual_collected_amount)"),
                adhoc_metric("Due",       "SUM(contractually_due_amount)"),
            ],
            "row_limit": 5000,
            "y_axis_format": "$,.0f",
            "zoomable": False,
            "show_brush": "no",
            "bottom_margin": 60,
        }, owner),
        ensure_chart("Collection Efficiency Trend", "line", all_ds, {
            "granularity_sqla": "reporting_date",
            "time_grain_sqla": "P1D",
            "metrics": [adhoc_metric("Efficiency %", f"({eff_expr})*100")],
            "row_limit": 5000,
            "y_axis_format": ",.1f",
            "zoomable": False,
            "show_brush": "no",
            "bottom_margin": 60,
        }, owner),
        ensure_chart("Repayment Component Breakdown", "area", all_ds, {
            "granularity_sqla": "reporting_date",
            "time_grain_sqla": "P1D",
            "metrics": [
                adhoc_metric("Principal", "SUM(principal_collected)"),
                adhoc_metric("Interest",  "SUM(interest_collected)"),
                adhoc_metric("Fees",      "SUM(fee_collected)"),
                adhoc_metric("Penalties", "SUM(penalty_collected)"),
            ],
            "row_limit": 5000,
            "y_axis_format": "$,.0f",
            "stacked_style": "stack",
            "zoomable": False,
            "bottom_margin": 60,
        }, owner),
        ensure_chart("Collection Mix", "pie", lat_ds, {
            "groupby": ["office_name"],
            "metric": adhoc_metric("Collected", "SUM(actual_collected_amount)"),
            "metrics": [adhoc_metric("Collected", "SUM(actual_collected_amount)")],
            "number_format": "$,.0f",
        }, owner),
        ensure_chart("Collected Amount by Branch", "dist_bar", lat_ds, {
            "groupby": ["office_name"],
            "metrics": [
                adhoc_metric("Collected", "SUM(actual_collected_amount)"),
                adhoc_metric("Due",       "SUM(contractually_due_amount)"),
            ],
            "y_axis_format": "$,.0f",
            "bottom_margin": 100,
            "left_margin": 80,
        }, owner),
        ensure_chart("Collected Amount by Product", "dist_bar", lat_ds, {
            "groupby": ["product_name"],
            "metrics": [
                adhoc_metric("Collected", "SUM(actual_collected_amount)"),
                adhoc_metric("Due",       "SUM(contractually_due_amount)"),
            ],
            "y_axis_format": "$,.0f",
            "bottom_margin": 150,
            "left_margin": 80,
        }, owner),
        ensure_chart("Payment Discipline Trend", "bar", all_ds, {
            "granularity_sqla": "reporting_date",
            "time_grain_sqla": "P1D",
            "metrics": [
                adhoc_metric("Early",   "SUM(early_payment_count)"),
                adhoc_metric("On Time", "SUM(on_time_payment_count)"),
                adhoc_metric("Late",    "SUM(late_payment_count)"),
            ],
            "row_limit": 5000,
            "y_axis_format": ",d",
            "x_axis_format": "%b %Y",
            "bottom_margin": 60,
        }, owner),
        ensure_chart("Waiver & Late Payment Trend", "line", all_ds, {
            "granularity_sqla": "reporting_date",
            "time_grain_sqla": "P1D",
            "metrics": [
                adhoc_metric("Waived",     "SUM(waived_amount)"),
                adhoc_metric("Paid Late",  "SUM(paid_late_amount)"),
                adhoc_metric("Paid Early", "SUM(paid_in_advance_amount)"),
            ],
            "row_limit": 5000,
            "y_axis_format": "$,.0f",
            "x_axis_format": "%b %Y",
            "zoomable": False,
            "show_brush": "no",
            "bottom_margin": 60,
        }, owner),
        ensure_chart("Collection Efficiency by Branch", "dist_bar", lat_ds, {
            "groupby": ["office_name"],
            "metrics": [
                adhoc_metric("Efficiency %", f"({eff_expr})*100"),
            ],
            "y_axis_format": ".1f",
            "bottom_margin": 100,
            "left_margin": 80,
            "color_scheme": "googleCategory10c",
        }, owner),
        ensure_chart("Collection Efficiency by Product", "dist_bar", lat_ds, {
            "groupby": ["product_name"],
            "metrics": [
                adhoc_metric("Efficiency %", f"({eff_expr})*100"),
            ],
            "y_axis_format": ".1f",
            "bottom_margin": 150,
            "left_margin": 80,
            "color_scheme": "googleCategory10c",
        }, owner),



        ensure_chart("Repayment Summary Table", "table", lat_ds, {
            "groupby": ["office_name", "product_name"],
            "metrics": [
                adhoc_metric("Collected ($)",       "SUM(actual_collected_amount)"),
                adhoc_metric("Due ($)",              "SUM(contractually_due_amount)"),
                adhoc_metric("Efficiency %",         f"ROUND(({eff_expr})*100, 2)"),
                adhoc_metric("Principal ($)",        "SUM(principal_collected)"),
                adhoc_metric("Interest ($)",         "SUM(interest_collected)"),
                adhoc_metric("Waived ($)",           "SUM(waived_amount)"),
                adhoc_metric("Penalty Charged ($)",  "SUM(overdue_penalty_charged)"),
                adhoc_metric("Restructured (#)",     "SUM(restructured_installment_count)"),
                adhoc_metric("Late Count (#)",       "SUM(late_payment_count)"),
                adhoc_metric("On-Time Count (#)",    "SUM(on_time_payment_count)"),
                adhoc_metric("Recovery ($)",         "SUM(recovery_repayment_amount)"),
                adhoc_metric("Txns (#)",             "SUM(repayment_transaction_count)"),
            ],
            "table_timestamp_format": "%Y-%m-%d",
        }, owner),
    ]

    ensure_dashboard("repayment_behavior_dashboard.json", owner, charts, [
        {"id": "ROW-RP-KPIS",
         "charts": [
             "Collection Efficiency KPI", "Collected Amount KPI",
             "Repayment Transactions KPI", "Repaying Borrowers KPI"
         ],
         "default_width": 3, "default_height": 20},
        {"id": "ROW-RP-TRENDS1",    "charts": ["Repayment Collection Trend", "Collection Efficiency Trend"],
         "default_width": 6, "default_height": 42},
        {"id": "ROW-RP-TRENDS2",    "charts": ["Repayment Component Breakdown", "Collection Mix"],
         "default_width": 6, "default_height": 42},
        {"id": "ROW-RP-BREAKDOWN",  "charts": ["Collected Amount by Branch", "Collected Amount by Product"],
         "default_width": 6, "default_height": 42},
        {"id": "ROW-RP-DISCIPLINE", "charts": ["Payment Discipline Trend", "Waiver & Late Payment Trend"],
         "default_width": 6, "default_height": 42},
        {"id": "ROW-RP-EFFBRANCH",  "charts": ["Collection Efficiency by Branch", "Collection Efficiency by Product"],
         "default_width": 6, "default_height": 42},


        {"id": "ROW-RP-TABLE",      "charts": ["Repayment Summary Table"],
         "default_width": 12, "default_height": 40},
    ])
    print("[assets] Repayment Behavior dashboard created.")


def create_pipeline_health_assets(owner, database: Database, admin_role) -> None:
    freshness_ds = ensure_dataset(
        database, "pipeline_health_table_freshness",
        (DATASET_DIR / "pipeline_health_table_freshness.sql").read_text(encoding="utf-8"),
        owner, "last_applied_at", PIPELINE_FRESHNESS_COLUMNS,
    )
    ownership_ds = ensure_dataset(
        database, "pipeline_health_engine_ownership",
        (DATASET_DIR / "pipeline_health_engine_ownership.sql").read_text(encoding="utf-8"),
        owner, "updated_at", PIPELINE_OWNERSHIP_COLUMNS,
    )
    dlt_ds = ensure_dataset(
        database, "pipeline_health_dead_lettered_hourly",
        (DATASET_DIR / "pipeline_health_dead_lettered_hourly.sql").read_text(encoding="utf-8"),
        owner, "hour_bucket", PIPELINE_DEAD_LETTERED_COLUMNS,
    )
    rows_ds = ensure_dataset(
        database, "pipeline_health_rows_applied_minute",
        (DATASET_DIR / "pipeline_health_rows_applied_minute.sql").read_text(encoding="utf-8"),
        owner, "minute_bucket", PIPELINE_ROWS_APPLIED_COLUMNS,
    )

    charts = [
        ensure_chart("Table Freshness", "table", freshness_ds, {
            "query_mode": "raw",
            "all_columns": [
                "source_id",
                "table_name",
                "target",
                "engine",
                "seconds_since_last_apply",
                "rows_applied",
                "last_source_ts",
                "last_applied_at",
            ],
            "order_by_cols": [json.dumps(["seconds_since_last_apply", False])],
            "row_limit": 5000,
            "table_timestamp_format": "%Y-%m-%d %H:%M:%S",
        }, owner),
        ensure_chart("Engine Ownership by Source & Table", "table", ownership_ds, {
            "query_mode": "raw",
            "all_columns": [
                "source_id",
                "table_name",
                "engine",
                "shadow_engine",
                "cutover_state",
                "updated_at",
            ],
            "row_limit": 5000,
            "table_timestamp_format": "%Y-%m-%d %H:%M:%S",
        }, owner),
        ensure_chart(
            "Dead-lettered Events per Hour",
            "bar",
            dlt_ds,
            {
                "granularity_sqla": "hour_bucket",
                "time_grain_sqla": "PT1H",
                "time_range": "168 hours ago : now",
                "metrics": [
                    adhoc_metric("Dead-lettered Events", "SUM(events_dead_lettered)"),
                ],
                "row_limit": 5000,
                "y_axis_format": "SMART_NUMBER",
                "x_axis_format": "%Y-%m-%d %H:%M",
                "show_brush": False,
                "bottom_margin": 60,
            },
            owner,
            description=(
                "Shows dead-lettered events per hour reported by the Kafka sink (ProgressReporter). "
                "Python extractor activity is not included in meta.ingestion_audit, so an empty chart "
                "is expected in Python-only deployments."
            ),
        ),
        ensure_chart(
            "Rows Applied per Minute",
            "line",
            rows_ds,
            {
                "granularity_sqla": "minute_bucket",
                "time_grain_sqla": "PT1M",
                "time_range": "24 hours ago : now",
                "metrics": [
                    adhoc_metric("Rows Applied", "SUM(rows_applied)"),
                ],
                "row_limit": 5000,
                "y_axis_format": ",d",
                "x_axis_format": "%Y-%m-%d %H:%M",
                "zoomable": False,
                "show_brush": "no",
                "bottom_margin": 60,
            },
            owner,
            description=(
                "Shows rows applied per minute reported by the Kafka sink (ProgressReporter). "
                "Python extractor activity is not included in meta.ingestion_audit, so an empty chart "
                "is expected in Python-only deployments."
            ),
        ),
    ]

    ensure_dashboard(
        "pipeline_health_dashboard.json",
        owner,
        charts,
        [
            {"id": "ROW-PH-TABLES",
             "charts": ["Table Freshness", "Engine Ownership by Source & Table"],
             "default_width": 6, "default_height": 42},
            {"id": "ROW-PH-AUDIT",
             "charts": ["Dead-lettered Events per Hour", "Rows Applied per Minute"],
             "default_width": 6, "default_height": 42},
        ],
        roles=[admin_role],
    )
    print("[assets] Pipeline Health dashboard created.")


def main() -> None:
    with app.app_context():
        admin_user = security_manager.find_user(
            username=os.environ.get("SUPERSET_ADMIN_USERNAME", "admin")
        )
        if admin_user is None:
            raise RuntimeError("Superset admin user not found. Run 'superset init' first.")

        admin_role = security_manager.find_role("Admin")
        if admin_role is None:
            raise RuntimeError("Superset Admin role not found. Run 'superset init' first.")

        database = ensure_database(os.environ["SUPERSET_WAREHOUSE_URI"])
        monitor_database = ensure_monitor_database(os.environ["SUPERSET_WAREHOUSE_MONITOR_URI"])

        create_delinquency_assets(admin_user, database)
        create_pipeline_health_assets(admin_user, monitor_database, admin_role)

        if mart_exists(database, "mart_portfolio_health") and mart_exists(database, "dim_loan_product_currency"):
            create_portfolio_assets(admin_user, database)
        else:
            print("[assets] Skipping Portfolio Health dashboard — portfolio data or currency precision unavailable.")

        if mart_exists(database, "mart_repayment_behavior"):
            create_repayment_assets(admin_user, database)
        else:
            print("[assets] Skipping Repayment Behavior dashboard — mart_repayment_behavior not yet available.")

        cleanup_empty_default_dashboards()
        print("[assets] Bootstrap complete.")


if __name__ == "__main__":
    main()
