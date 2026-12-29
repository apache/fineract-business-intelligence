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
from decimal import Decimal

from .diagnostics import amount

DISBURSEMENT = 1
REPAYMENT = 2
WRITE_OFF = 6


@dataclass(frozen=True)
class Transaction:
    id: int
    type_id: int
    amount: Decimal
    reversed: bool


def _transaction(transaction_id: int, type_id: int, value: object, reversed_entry: bool) -> Transaction:
    if type(transaction_id) is not int or transaction_id <= 0:
        raise ValueError("Expected a positive transaction ID")
    if type(type_id) is not int or type(reversed_entry) is not bool:
        raise ValueError(f"Invalid type or reversal flag on transaction {transaction_id}")
    principal = amount(value)
    if principal < 0:
        raise ValueError(f"Negative transaction amount on transaction {transaction_id}")
    return Transaction(transaction_id, type_id, principal, reversed_entry)


def source_transactions(rows: list[dict], currency: str) -> dict[int, Transaction]:
    if not isinstance(rows, list) or not rows:
        raise ValueError("Fineract returned no transaction history")
    transactions = {}
    for row in rows:
        transaction = _transaction(row["id"], row["type"]["id"], row["amount"], row["manuallyReversed"])
        if row["currency"]["code"] != currency:
            raise ValueError(f"Unexpected transaction currency on transaction {transaction.id}")
        if transaction.type_id not in (DISBURSEMENT, REPAYMENT, WRITE_OFF):
            raise ValueError(f"Unsupported transaction type {transaction.type_id} on transaction {transaction.id}")
        if transaction.type_id != DISBURSEMENT and amount(row.get("principalPortion")) != transaction.amount:
            raise ValueError(f"Transaction {transaction.id} includes a non-principal portion")
        if transaction.id in transactions:
            raise ValueError(f"Duplicate source transaction {transaction.id}")
        transactions[transaction.id] = transaction
    return transactions


def principal_breakdown(transactions: dict[int, Transaction]) -> dict[str, Decimal]:
    totals = {"disbursed": Decimal(0), "repaid": Decimal(0), "written_off": Decimal(0)}
    for transaction in transactions.values():
        if transaction.reversed:
            continue
        if transaction.type_id == DISBURSEMENT:
            totals["disbursed"] += transaction.amount
        elif transaction.type_id == REPAYMENT:
            totals["repaid"] += transaction.amount
        else:
            totals["written_off"] += transaction.amount
    totals["outstanding"] = totals["disbursed"] - totals["repaid"] - totals["written_off"]
    return totals


def transaction_differences(source: dict[int, Transaction], raw_rows: list[list]) -> dict[str, list[int]]:
    if not isinstance(raw_rows, list):
        raise ValueError("Missing warehouse transaction evidence")
    warehouse = {}
    duplicates = set()
    for row in raw_rows:
        transaction = _transaction(*row)
        if transaction.id in warehouse:
            duplicates.add(transaction.id)
        warehouse[transaction.id] = transaction
    return {
        "missing": sorted(source.keys() - warehouse.keys()),
        "extra": sorted(warehouse.keys() - source.keys()),
        "changed": sorted(key for key in source.keys() & warehouse.keys() if source[key] != warehouse[key]),
        "duplicates": sorted(duplicates),
    }
