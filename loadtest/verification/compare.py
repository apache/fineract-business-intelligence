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

import argparse
import json
from dataclasses import dataclass, field
from pathlib import Path

from .diagnostics import amount


@dataclass
class Checkpoint:
    currency: str
    expected: str
    api_principal: str | None = None
    breakdown: dict = field(default_factory=dict)
    outcome: str = "INCOMPLETE"
    layer: str = "checkpoint"
    transactions_matched: bool = False
    bi_observed: bool = False


@dataclass
class Journal:
    fixture: str
    business_date: str
    checkpoints: dict[str, Checkpoint] = field(default_factory=dict)
    verified: bool = False


def read_journal(path: Path) -> Journal:
    with path.open(encoding="utf-8") as stream:
        rows = (json.loads(line) for line in stream)
        first = next(rows, {})
        journal = Journal(first["fixture"], first["inputs"]["business_date"])
        completed = False
        for row in rows:
            if completed:
                raise ValueError("Unexpected records after completion")
            if row.get("complete") is True:
                if row.get("bi_checked") is not True:
                    raise ValueError("Expected BI verification evidence")
                completed = True
                continue
            stage = row.get("stage")
            expected = row.get("rest", {}).get("expected")
            if expected is not None:
                if stage in journal.checkpoints:
                    raise ValueError(f"Duplicate checkpoint {stage}")
                journal.checkpoints[stage] = Checkpoint(expected["currency"], expected["principalOutstanding"])
            checkpoint = journal.checkpoints.get(stage)
            if checkpoint is None:
                continue
            if "api_principal" in row:
                checkpoint.api_principal = row["api_principal"]
            if "principal_breakdown" in row:
                checkpoint.breakdown = row["principal_breakdown"]
            if "bi" in row:
                checkpoint.bi_observed = True
            if row.get("reconciliation", {}).get("outcome") == "MATCH":
                checkpoint.transactions_matched = True
            result = row.get("diagnosis") or row.get("reconciliation")
            if result:
                checkpoint.outcome, checkpoint.layer = result["outcome"], result["layer"]
        if not journal.checkpoints:
            raise ValueError("No balance checkpoints recorded")
        journal.verified = completed and all(
            checkpoint.outcome == "VERIFIED"
            and checkpoint.api_principal is not None
            and checkpoint.breakdown
            and checkpoint.transactions_matched
            and checkpoint.bi_observed
            for checkpoint in journal.checkpoints.values()
        )
        return journal


def compare(before: Journal, after: Journal) -> list[str]:
    if (before.fixture, before.business_date) != (after.fixture, after.business_date):
        raise ValueError("Both journals must use the same fixture and business date")
    if after.verified and not before.checkpoints.keys() <= after.checkpoints.keys():
        raise ValueError("Completed candidate is missing baseline checkpoints")
    output = ["Run | Stage | Currency | API principal | Reconstructed principal | Written off | Check"]
    for stage in dict.fromkeys([*before.checkpoints, *after.checkpoints]):
        left, right = before.checkpoints.get(stage), after.checkpoints.get(stage)
        if left and right and (left.currency, amount(left.expected)) != (right.currency, amount(right.expected)):
            raise ValueError(f"Incompatible currency or expected principal at {stage}")
        for label, checkpoint in (("Before", left), ("After", right)):
            if checkpoint is None:
                output.append(f"{label} | {stage} | — | — | — | — | NOT RUN")
                continue
            status = checkpoint.outcome
            if status != "VERIFIED":
                status += f" ({checkpoint.layer})"
            breakdown = checkpoint.breakdown
            output.append(
                f"{label} | {stage} | {checkpoint.currency} | {checkpoint.api_principal or '—'} | "
                f"{breakdown.get('outstanding', '—')} | {breakdown.get('written_off', '—')} | {status}"
            )
    output.append("Candidate fully verified" if after.verified else "Candidate incomplete or mismatched")
    return output


def main() -> int:
    parser = argparse.ArgumentParser(description="Compare two local Reconcile JSONL journals.")
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    args = parser.parse_args()
    try:
        before, after = read_journal(args.before), read_journal(args.after)
        output = compare(before, after)
    except (OSError, KeyError, TypeError, AttributeError, ValueError) as error:
        parser.error(str(error))
    print("\n".join(output))
    return 0 if after.verified else 1


if __name__ == "__main__":
    raise SystemExit(main())
