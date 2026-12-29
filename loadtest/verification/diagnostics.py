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

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any


@dataclass(frozen=True)
class Diagnosis:
    outcome: str
    layer: str
    detail: str


def amount(value: Any) -> Decimal:
    if value is None or isinstance(value, bool):
        raise ValueError("missing or invalid amount")
    try:
        parsed = Decimal(str(value))
    except InvalidOperation as error:
        raise ValueError("invalid amount") from error
    if not parsed.is_finite():
        raise ValueError("nonfinite amount")
    return parsed


def assess_source(expected: str, observed: Any) -> Diagnosis | None:
    try:
        target, actual = amount(expected), amount(observed)
    except ValueError as error:
        return Diagnosis("INCOMPLETE", "source", str(error))
    if actual != target:
        return Diagnosis("SOURCE_MISMATCH", "source", f"expected {expected}, got {observed}")
    return None


def diagnose(expected: str, source: Any, values: dict, scope: dict, day: str, currency: str) -> Diagnosis:
    failure = assess_source(expected, source)
    if failure:
        return failure
    if values.get("scope") != scope or values.get("currency") != currency or values.get("snapshot_date") != day:
        return Diagnosis(
            "INCOMPLETE",
            "scope",
            "checkpoint scope, currency or date does not match the fixture",
        )
    target = amount(expected)
    for field in ("raw_principal", "snapshot_principal", "report_principal"):
        try:
            actual = amount(values.get(field))
        except ValueError as error:
            return Diagnosis("INCOMPLETE", field, str(error))
        if actual == target:
            continue
        if field == "report_principal":
            return Diagnosis("REPORT_MISMATCH", field, f"expected {expected}, got {values[field]}")
        positions = values.get("ingestion", {})
        if not isinstance(positions, dict):
            positions = {}
        source_position, applied_position = (
            positions.get("source_position"),
            positions.get("applied_position"),
        )
        pending = (
            type(source_position) is int and type(applied_position) is int and 0 <= applied_position < source_position
        )
        if pending:
            return Diagnosis(
                "WAREHOUSE_LAG",
                field,
                f"source position {source_position} exceeds applied {applied_position}",
            )
        return Diagnosis(
            "WAREHOUSE_MISMATCH",
            field,
            "amount differs; no confirmed pending-ingestion evidence",
        )
    return Diagnosis("VERIFIED", "report", "source, raw, snapshot and report agree with the fixture")
