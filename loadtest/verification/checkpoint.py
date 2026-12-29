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
import subprocess
import sys
from contextlib import closing
from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path
from typing import Any

from jinja2 import Environment, StrictUndefined

from controlplane.db import PgConfig, connect


@dataclass(frozen=True)
class Scope:
    source_id: str
    tenant_id: str
    product_id: int
    loan_id: int
    snapshot_date: str
    currency: str

    @classmethod
    def from_event(cls, event: dict) -> Scope:
        ids = event["ids"]
        scope = cls(
            ids["source_id"],
            ids["tenant_id"],
            ids["product_id"],
            ids["loan_id"],
            ids["business_date"],
            event["rest"]["expected"]["currency"],
        )
        if any(not isinstance(value, str) or not value for value in (scope.source_id, scope.tenant_id, scope.currency)):
            raise ValueError("Scope identifiers and currency must be nonempty strings")
        if any(type(value) is not int or value <= 0 for value in (scope.product_id, scope.loan_id)):
            raise ValueError("Product and loan identifiers must be positive integers")
        date.fromisoformat(scope.snapshot_date)
        return scope

    def identity(self) -> dict:
        return {"source_id": self.source_id, "tenant_id": self.tenant_id, "product_id": self.product_id}


@dataclass(frozen=True)
class CheckpointConfig:
    warehouse: PgConfig
    report: PgConfig
    username: str
    refresh: tuple[str, ...] = ()
    refresh_timeout: float = 600

    @classmethod
    def from_env(cls) -> CheckpointConfig:
        warehouse = PgConfig(
            host=os.environ["WAREHOUSE_DB_HOST"],
            port=int(os.environ["WAREHOUSE_DB_PORT"]),
            database=os.environ["WAREHOUSE_DB_NAME"],
            user=os.environ["WAREHOUSE_DB_USER"],
            password=os.environ["WAREHOUSE_DB_PASSWORD"],
            ssl_mode=os.environ["WAREHOUSE_DB_SSL_MODE"],
            application_name="fbi-report-verification",
            timeout=30,
            statement_timeout_ms=30000,
        )
        report = replace(
            warehouse, user=os.environ["BI_VERIFY_REPORT_USER"], password=os.environ["BI_VERIFY_REPORT_PASSWORD"]
        )
        username = os.environ["BI_VERIFY_USERNAME"]
        if not username.strip():
            raise ValueError("A dashboard username is required")
        refresh = json.loads(os.environ.get("BI_VERIFY_REFRESH_ARGV", "[]"))
        if not isinstance(refresh, list) or any(not isinstance(arg, str) or not arg for arg in refresh):
            raise ValueError("Refresh command must be a JSON argv array")
        return cls(warehouse, report, username, tuple(refresh))


def _one(cursor: Any, sql: str, params: tuple) -> Any:
    cursor.execute(sql, params)
    rows = cursor.fetchall()
    if len(rows) != 1:
        raise ValueError("Expected exactly one scoped row")
    return rows[0][0]


def _report_sql(username: str) -> str:
    template = Path(__file__).resolve().parents[2] / "superset/datasets/portfolio_health_secure_latest.sql"
    return (
        Environment(undefined=StrictUndefined)
        .from_string(template.read_text(encoding="utf-8"))
        .render(
            current_username=lambda: username,
        )
        .strip()
        .rstrip(";")
    )


def check_setup(config: CheckpointConfig, source_id: str, office_id: int, *, reconcile: bool) -> None:
    try:
        with closing(connect(config.warehouse)) as warehouse, closing(warehouse.cursor()) as cursor:
            cursor.execute("SET TRANSACTION READ ONLY")
            cursor.execute("SELECT principal_outstanding_derived FROM raw.raw_m_loan LIMIT 0")
            cursor.execute("SELECT principal_outstanding FROM analytics.fact_loan_snapshot LIMIT 0")
            if reconcile:
                cursor.execute(
                    "SELECT id, transaction_type_enum, amount, is_reversed FROM raw.raw_m_loan_transaction LIMIT 0"
                )
    except Exception as error:
        raise ValueError("Check warehouse credentials and read access to raw and dbt tables") from error
    try:
        with closing(connect(config.report)) as report, closing(report.cursor()) as cursor:
            cursor.execute("SET TRANSACTION READ ONLY")
            cursor.execute(
                "SELECT meta.is_admin_user(%s) OR EXISTS ("
                "SELECT 1 FROM meta.user_scope(%s) s WHERE s.source_id=%s "
                "AND (s.office_id IS NULL OR s.office_id=%s))",
                (config.username, config.username, source_id, office_id),
            )
            allowed = cursor.fetchone()[0]
            cursor.execute("SELECT gross_loan_portfolio FROM (" + _report_sql(config.username) + ") AS report LIMIT 0")
    except Exception as error:
        raise ValueError("Check report credentials and access to the Portfolio Health dataset") from error
    if not allowed:
        raise ValueError("BI_VERIFY_USERNAME cannot read the requested source and office")


def observe(event: dict, config: CheckpointConfig) -> dict:
    scope = Scope.from_event(event)
    if config.refresh:
        subprocess.run(
            [*config.refresh, event["stage"]],
            input=json.dumps(event),
            text=True,
            check=True,
            capture_output=True,
            timeout=config.refresh_timeout,
        )
    sql = _report_sql(config.username)
    transactions = {}
    with closing(connect(config.warehouse)) as warehouse, closing(warehouse.cursor()) as cursor:
        cursor.execute("SET TRANSACTION READ ONLY")
        raw = _one(
            cursor,
            "SELECT principal_outstanding_derived FROM raw.raw_m_loan "
            "WHERE source_id=%s AND tenant_id=%s AND id=%s AND product_id=%s "
            "AND currency_code=%s AND NOT _is_deleted",
            (scope.source_id, scope.tenant_id, scope.loan_id, scope.product_id, scope.currency),
        )
        snapshot = _one(
            cursor,
            "SELECT principal_outstanding FROM analytics.fact_loan_snapshot "
            "WHERE source_id=%s AND tenant_id=%s AND loan_id=%s AND product_id=%s "
            "AND currency_code=%s AND snapshot_date=%s",
            (scope.source_id, scope.tenant_id, scope.loan_id, scope.product_id, scope.currency, scope.snapshot_date),
        )
        if event.get("reconcile"):
            cursor.execute(
                "SELECT id, transaction_type_enum, amount, is_reversed FROM raw.raw_m_loan_transaction "
                "WHERE source_id=%s AND tenant_id=%s AND loan_id=%s AND NOT _is_deleted ORDER BY id",
                (scope.source_id, scope.tenant_id, scope.loan_id),
            )
            transactions["raw_transactions"] = [
                [transaction_id, type_id, str(value), reversed_entry]
                for transaction_id, type_id, value, reversed_entry in cursor.fetchall()
            ]
    with closing(connect(config.report)) as report, closing(report.cursor()) as cursor:
        cursor.execute("SET TRANSACTION READ ONLY")
        principal = _one(
            cursor,
            "SELECT sum(gross_loan_portfolio) FROM (" + sql + ") AS report "
            "WHERE source_id=%s AND tenant_id=%s AND product_id=%s "
            "AND currency_code=%s AND snapshot_date=%s",
            (scope.source_id, scope.tenant_id, scope.product_id, scope.currency, scope.snapshot_date),
        )
    return {
        "raw_principal": None if raw is None else str(raw),
        "snapshot_principal": None if snapshot is None else str(snapshot),
        "report_principal": None if principal is None else str(principal),
        "currency": scope.currency,
        "snapshot_date": scope.snapshot_date,
        "scope": scope.identity(),
        **transactions,
    }


def main() -> int:
    try:
        result = observe(json.load(sys.stdin), CheckpointConfig.from_env())
    except Exception:
        sys.stdout.write(json.dumps({"outcome": "INCOMPLETE", "layer": "checkpoint"}) + "\n")
        return 1
    sys.stdout.write(json.dumps(result) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
