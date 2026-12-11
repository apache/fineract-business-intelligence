#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.
"""Take a reconciliation snapshot of a Fineract database.

Runs the same checks on MariaDB, MySQL or PostgreSQL (through the database's own
command-line client, see dbconn.py) and writes tab-separated files that can be
compared between the source and the copy:

  row_counts.tsv      exact row count of every table
  decimal_sums.tsv    sum of every DECIMAL/NUMERIC column of every table
  date_sums.tsv       count and sum (microseconds, in UTC) of every date and timestamp column
  time_sums.tsv       count and sum (microseconds) of every TIME column
  content_sums.tsv    count and checksum of every other column (integers, booleans, text, uuid, json, binary):
                      each value is hashed together with the row's id
  trial_balance.tsv   journal entry count and amount per GL account and side
  loans.tsv           outstanding balances of every loan
  savings.tsv         balance of every savings account
  foreign_keys.tsv    rows whose parent row is missing, per foreign key (check_foreign_keys.py)
  schema_version.tsv  the Fineract release that built the database (same_release.py)

A sum alone doesn't see values swapped between rows (two loans' amounts or dates), so in tables with an integer id
column the decimal and date/time files also hold a sum weighted by the id (SUM(id * value)), and content_sums.tsv
hashes each value with its id. Tables without an integer id (link tables such as m_appuser_role or
m_role_permission) get the plain sums, and content_sums.tsv also holds a "(whole row)" line for them: a checksum of
every row's values taken together, so a role given to the wrong user shows up there.

With --tenant-tables (the tenant store database) it also writes tenants.tsv,
tenant_connections.tsv (pool settings only, no host, user or password) and oidc.tsv.

Usage:
  snapshot.py --server source --database fineract_default --out out/before   (MariaDB or MySQL)
  snapshot.py --server target --database fineract_default --out out/after    (PostgreSQL)
"""

import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.dont_write_bytecode = True  # no __pycache__ next to the scripts
sys.path.insert(0, str(ROOT / "scripts"))
import dbconn  # noqa: E402
from check_foreign_keys import keys_for, orphans  # noqa: E402
from same_release import schema_version  # noqa: E402


class Db:
    """dbconn.Db with what the snapshot needs: UTC sessions, NULL kept apart from empty text, quoting."""

    def __init__(self, server, database):
        self.conn = dbconn.Db(server, database)
        self.engine = self.conn.engine  # "mariadb" for MariaDB and MySQL (same SQL), or "postgres"

    def quote(self, name):
        return self.conn.quote(name)

    def text(self, expr):
        return f"CAST({expr} AS CHAR)" if self.engine == "mariadb" else f"CAST({expr} AS TEXT)"

    def label(self, expr):
        """A text value written as is, with NULL kept apart from the text 'NULL': 'v:<value>' or 'null'."""
        if self.engine == "mariadb":
            return f"COALESCE(CONCAT('v:', CAST({expr} AS CHAR)), 'null')"
        return f"COALESCE('v:' || CAST({expr} AS TEXT), 'null')"

    def query(self, sql):
        """Run SQL in a UTC session, return rows as lists of strings (NULL becomes 'null')."""
        sql = ("SET time_zone = '+00:00';\n" if self.engine == "mariadb" else "SET TIME ZONE 'UTC';\n") + sql
        out = self.conn.run(sql, extra=["-P", "null=NULL"] if self.engine == "postgres" else [])
        return [["null" if v == "NULL" else v for v in line.split("\t")] for line in out.splitlines() if line != ""]

    def tables(self):
        schema = "DATABASE()" if self.engine == "mariadb" else "'public'"
        return [r[0] for r in self.query(
            f"SELECT table_name FROM information_schema.tables "
            f"WHERE table_schema = {schema} AND table_type = 'BASE TABLE' ORDER BY table_name;")]

    def int_id_tables(self, schema):
        """Tables with an integer column named id: their sums are also weighted by the id."""
        kinds = ", ".join(f"'{t}'" for t in sorted(INTEGER[self.engine]))
        return {r[0] for r in self.query(
            f"SELECT table_name FROM information_schema.columns WHERE table_schema = {schema} "
            f"AND lower(column_name) = 'id' AND data_type IN ({kinds});")}

    def weighted(self, table, value, keyed):
        """SUM(id * value) as exact text in tables with an integer id ('-' elsewhere), to catch swapped values."""
        if table not in keyed:
            return "'-'"
        if self.engine == "mariadb":
            return self.text(f"SUM(CAST(`id` AS DECIMAL(20,0)) * {value})")
        return self.text(f'SUM("id"::numeric * {value})')

    def micros(self, expr):
        """A date or timestamp as microseconds since 1970-01-01, read in UTC (the session runs in UTC)."""
        if self.engine == "mariadb":
            return f"TIMESTAMPDIFF(MICROSECOND, '1970-01-01', {expr})"
        return f"(EXTRACT(EPOCH FROM ({expr}::timestamp - TIMESTAMP '1970-01-01')) * 1000000)::numeric(30,0)"

    def time_micros(self, expr):
        """A TIME value as microseconds since midnight."""
        if self.engine == "mariadb":
            return (f"(HOUR({expr}) * 3600000000 + MINUTE({expr}) * 60000000 "
                    f"+ SECOND({expr}) * 1000000 + MICROSECOND({expr}))")
        return f"(EXTRACT(EPOCH FROM {expr}) * 1000000)::numeric(30,0)"

    def decimal_columns(self):
        schema = "DATABASE()" if self.engine == "mariadb" else "'public'"
        kind = "'decimal'" if self.engine == "mariadb" else "'numeric'"
        return self.query(
            f"SELECT table_name, column_name FROM information_schema.columns "
            f"WHERE table_schema = {schema} AND data_type = {kind} ORDER BY table_name, column_name;")


def write_tsv(path, header, rows):
    with open(path, "w", encoding="utf-8") as f:
        f.write("\t".join(header) + "\n")
        for row in rows:
            f.write("\t".join(row) + "\n")


def union_all(db, parts, chunk=200):
    rows = []
    for i in range(0, len(parts), chunk):
        rows += db.query("\nUNION ALL\n".join(parts[i:i + chunk]) + ";")
    return rows


# Column types per engine for content_sums.tsv. Decimal, date/time and TIME columns have their own files.
INTEGER = {"mariadb": {"tinyint", "smallint", "mediumint", "int", "bigint"},
           "postgres": {"smallint", "integer", "bigint", "oid"}}
BOOLEAN = {"mariadb": {"bit"}, "postgres": {"boolean"}}
TEXT = {"mariadb": {"char", "varchar", "tinytext", "text", "mediumtext", "longtext", "uuid", "json", "enum", "set"},
        "postgres": {"character", "character varying", "text", "uuid", "json", "jsonb"}}
BINARY = {"mariadb": {"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"}, "postgres": {"bytea"}}
DECIMAL = {"mariadb": {"decimal"}, "postgres": {"numeric"}}
DATETIME = {"mariadb": {"date", "datetime", "timestamp"},
            "postgres": {"date", "timestamp without time zone", "timestamp with time zone"}}
TIME = {"mariadb": {"time"}, "postgres": {"time without time zone"}}
ROW = "(whole row)"


def row_value(db, c, dt):
    """A column's value as text that is the same on both engines, for the whole-row checksum (None: unknown type)."""
    m, q = db.engine == "mariadb", db.quote(c)
    if db.engine == "postgres" and dt == "oid":  # a large object on PostgreSQL, a BLOB on MariaDB
        return f"md5(lo_get({q}))"
    if dt in INTEGER[db.engine]:
        return db.text(q)
    if dt in BOOLEAN[db.engine]:
        return db.text(f"{q} + 0") if m else f"{q}::int::text"
    if dt in DECIMAL[db.engine]:  # without trailing zeros, so a different scale on the two sides doesn't matter
        v = db.text(q)
        if m:
            return f"CASE WHEN {v} LIKE '%.%' THEN TRIM(TRAILING '.' FROM TRIM(TRAILING '0' FROM {v})) ELSE {v} END"
        return f"CASE WHEN position('.' in {v}) > 0 THEN rtrim(rtrim({v}, '0'), '.') ELSE {v} END"
    if dt in DATETIME[db.engine]:
        return db.text(db.micros(q))
    if dt in TIME[db.engine]:
        return db.text(db.time_micros(q))
    if dt in BINARY[db.engine]:
        return f"MD5({q})" if m else f"md5({q})"
    if dt in TEXT[db.engine]:
        return db.text(q)
    return None


def row_checksum(db, columns):
    """Sum of the first 32 bits of MD5 of each row's values: every value as '<length>:<text>', NULL as 'n', in
    column-name order (the engines may order columns differently). Raises ValueError naming a column whose type
    it doesn't know."""
    values = []
    for c, dt in sorted(columns, key=lambda col: col[0].lower()):
        v = row_value(db, c, dt)
        if v is None:
            raise ValueError(f"column {c} has type {dt}")
        if db.engine == "mariadb":
            values.append(f"COALESCE(CONCAT(CHAR_LENGTH({v}), ':', {v}), 'n')")
        else:
            values.append(f"COALESCE(length({v})::text || ':' || {v}, 'n')")
    row = f"CONCAT_WS(',', {', '.join(values)})" if db.engine == "mariadb" else f"concat_ws(',', {', '.join(values)})"
    if db.engine == "mariadb":
        return f"SUM(CAST(CONV(LEFT(MD5({row}), 8), 16, 10) AS UNSIGNED))"
    return f"SUM(('x' || left(md5({row}), 8))::bit(32)::bigint)"


def content_sums(db, schema, tables, keyed_by_int):
    """Count and checksum of every integer, boolean, text, uuid, json and binary column, one scan per table.

    The sum of the first 32 bits of MD5(id | value) over the rows, the same bytes on both engines, so a changed value
    or a value moved to another row shows up (a swapped foreign key too). Booleans are hashed as 0 or 1, binary
    values as their own MD5. Tables without an id column: integers and booleans are summed, text and binary values
    hashed without the id. Tables without an integer id also get a ROW line: COUNT(*) and row_checksum().
    """
    m = db.engine == "mariadb"
    cols = db.query(f"SELECT table_name, column_name, data_type FROM information_schema.columns "
                    f"WHERE table_schema = {schema} ORDER BY table_name, ordinal_position;")
    by_table = {}
    for t, c, dt in cols:
        if t in tables:  # not views
            by_table.setdefault(t, []).append((c, dt))

    def check(c, dt, keyed):
        q = db.quote(c)
        if dt in INTEGER[db.engine]:
            if not keyed:
                return f"SUM({q})" if m else f"SUM({q}::bigint)"
            v = f"CAST({q} AS CHAR)" if m else f"{q}::text"
        elif dt in BOOLEAN[db.engine]:
            if not keyed:
                return f"SUM({q} + 0)" if m else f"SUM({q}::int)"
            v = f"CAST({q} + 0 AS CHAR)" if m else f"{q}::int::text"
        elif dt in BINARY[db.engine]:
            v = f"MD5({q})" if m else f"md5({q})"
        elif dt in TEXT[db.engine]:
            v = f"CAST({q} AS CHAR)" if m else f"{q}::text"
        else:
            return None
        if m:
            v = f"CONCAT(`id`, '|', {v})" if keyed else v
            return f"SUM(CAST(CONV(LEFT(MD5({v}), 8), 16, 10) AS UNSIGNED))"
        v = f"\"id\"::text || '|' || {v}" if keyed else v
        return f"SUM(('x' || left(md5({v}), 8))::bit(32)::bigint)"

    statements, layout = [], []
    for t, columns in by_table.items():
        keyed = any(c.lower() == "id" for c, _ in columns)
        parts, names = [], []
        for c, dt in columns:
            expr = check(c, dt, keyed)
            if expr:
                parts += [db.text(f"COUNT({db.quote(c)})"), db.text(expr)]
                names.append(c.lower())
        if t not in keyed_by_int:
            try:
                expr = row_checksum(db, columns)
            except ValueError as e:
                sys.exit(f"content_sums: table {t}: {e}, which the whole-row checksum doesn't know")
            parts += [db.text("COUNT(*)"), db.text(expr)]
            names.append(ROW)
        if names:
            statements.append(f"SELECT {', '.join(parts)} FROM {db.quote(t)};")
            layout.append((t.lower(), names))

    rows = []
    for i in range(0, len(statements), 50):
        result = db.query("\n".join(statements[i:i + 50]))
        if len(result) != len(statements[i:i + 50]):
            sys.exit("content_sums: unexpected number of result rows")
        for (t, names), values in zip(layout[i:i + 50], result, strict=True):
            for j, c in enumerate(names):
                rows.append([t, c, values[2 * j], values[2 * j + 1]])
    rows.sort()
    return rows


def write_tenant_store(db, out):
    """The tenant store settings that matter after a move (no host, user or password: those differ on purpose)."""
    # Text the files hold as is goes through label(), so a NULL and the text 'NULL' don't look the same.
    tenants = db.query("SELECT " + ", ".join(db.label(c) for c in ["identifier", "name", "timezone_id"]) + ", "
                       + db.text("country_id") + ", " + db.text("joined_date") + " FROM tenants ORDER BY identifier;")
    write_tsv(out / "tenants.tsv", ["identifier", "name", "timezone_id", "country_id", "joined_date"], tenants)
    pool = ["auto_update", "pool_initial_size", "pool_validation_interval", "pool_remove_abandoned",
            "pool_remove_abandoned_timeout", "pool_log_abandoned", "pool_abandon_when_percentage_full",
            "pool_test_on_borrow", "pool_max_active", "pool_min_idle", "pool_max_idle", "pool_suspect_timeout",
            "pool_time_between_eviction_runs_millis", "pool_min_evictable_idle_time_millis"]
    conns = db.query("SELECT " + db.label("t.identifier") + ", " + ", ".join(db.text(f"c.{p}") for p in pool)
                     + " FROM tenants t JOIN tenant_server_connections c ON c.id = t.oltp_id ORDER BY t.identifier;")
    write_tsv(out / "tenant_connections.tsv", ["identifier"] + pool, conns)
    oidc = db.query("SELECT tenant_id, " + ", ".join(db.label(c) for c in ["provider_type", "issuer_uri", "client_id"])
                    + ", " + db.text("enabled") + " FROM m_tenant_oidc_config ORDER BY tenant_id;")
    write_tsv(out / "oidc.tsv", ["tenant_id", "provider_type", "issuer_uri", "client_id", "enabled"], oidc)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--server", choices=["source", "target"], required=True,
                   help="source: the MariaDB/MySQL server, target: the PostgreSQL server (settings in .env)")
    p.add_argument("--database", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--keys-from", choices=["source", "target"],
                   help="foreign_keys.tsv: check the other server's foreign keys (see check_foreign_keys.py)")
    p.add_argument("--tenant-tables", action="store_true",
                   help="the tenant store database: its settings instead of the balances")
    a = p.parse_args()

    db = Db(a.server, a.database)

    out = ROOT / a.out
    out.mkdir(parents=True, exist_ok=True)
    started = time.time()

    tables = db.tables()
    counts = union_all(db, [f"SELECT '{t.lower()}', {db.text('COUNT(*)')} FROM {db.quote(t)}" for t in tables])
    counts.sort()
    write_tsv(out / "row_counts.tsv", ["table", "rows"], counts)

    schema = "DATABASE()" if db.engine == "mariadb" else "'public'"
    keyed = db.int_id_tables(schema)
    columns = db.decimal_columns()
    sums = union_all(db, [f"SELECT '{t.lower()}', '{c.lower()}', {db.text(f'SUM({db.quote(c)})')}, "
                          f"{db.weighted(t, db.quote(c), keyed)} FROM {db.quote(t)}" for t, c in columns])
    sums.sort()
    write_tsv(out / "decimal_sums.tsv", ["table", "column", "sum", "sum_weighted_by_id"], sums)

    # Dates and times: count and sum of microseconds since 1970-01-01 per column, read in UTC,
    # so a shifted time zone or a truncated fraction shows up. Scales to large tables.
    kinds = "('" + "', '".join(sorted(DATETIME[db.engine])) + "')"

    def micros(c):
        return db.micros(db.quote(c))
    date_cols = db.query(f"SELECT table_name, column_name FROM information_schema.columns "
                         f"WHERE table_schema = {schema} AND data_type IN {kinds} ORDER BY table_name, column_name;")
    dates = union_all(db, [f"SELECT '{t.lower()}', '{c.lower()}', {db.text(f'COUNT({db.quote(c)})')}, "
                           f"{db.text(f'SUM({micros(c)})')}, {db.weighted(t, micros(c), keyed)} FROM {db.quote(t)}"
                           for t, c in date_cols])
    dates.sort()
    write_tsv(out / "date_sums.tsv", ["table", "column", "non_null", "sum_micros_since_1970_utc",
                                      "sum_weighted_by_id"], dates)

    # TIME columns (time of day, no date): count and sum of microseconds since midnight.
    time_kind = "('" + "', '".join(sorted(TIME[db.engine])) + "')"

    def tmicros(c):
        return db.time_micros(db.quote(c))
    time_cols = db.query(f"SELECT table_name, column_name FROM information_schema.columns "
                         f"WHERE table_schema = {schema} AND data_type IN {time_kind} "
                         f"ORDER BY table_name, column_name;")
    times = union_all(db, [f"SELECT '{t.lower()}', '{c.lower()}', {db.text(f'COUNT({db.quote(c)})')}, "
                           f"{db.text(f'SUM({tmicros(c)})')}, {db.weighted(t, tmicros(c), keyed)} FROM {db.quote(t)}"
                           for t, c in time_cols])
    times.sort()
    write_tsv(out / "time_sums.tsv", ["table", "column", "non_null", "sum_micros_since_midnight",
                                      "sum_weighted_by_id"], times)

    content = content_sums(db, schema, set(tables), keyed)
    write_tsv(out / "content_sums.tsv", ["table", "column", "non_null", "checksum"], content)

    fks = orphans(db.conn, keys_for(db.conn, a.server, a.database, a.keys_from))
    write_tsv(out / "foreign_keys.tsv", ["constraint", "table", "columns", "parent_table", "rows_without_parent"], fks)
    write_tsv(out / "schema_version.tsv", ["changelog_folder", "latest_file"], schema_version(db.conn))

    summary = {
        "engine": "postgres" if a.server == "target" else dbconn.SOURCE_ENGINE, "database": a.database,
        "tables": len(tables), "rows": sum(int(r[1]) for r in counts),
        "decimal_columns": len(columns), "date_columns": len(date_cols), "time_columns": len(time_cols),
        "content_columns": len(content), "foreign_keys": len(fks),
    }

    if a.tenant_tables:
        write_tenant_store(db, out)
    else:
        tb = db.query(f"SELECT {db.text('account_id')}, {db.text('type_enum')}, {db.text('COUNT(*)')}, "
                      f"{db.text('SUM(amount)')} FROM acc_gl_journal_entry "
                      f"GROUP BY account_id, type_enum ORDER BY account_id, type_enum;")
        write_tsv(out / "trial_balance.tsv", ["gl_account_id", "type_enum(1=credit,2=debit)", "entries", "amount"], tb)

        loans = db.query("SELECT " + ", ".join(db.text(c) for c in [
            "id", "loan_status_id", "principal_outstanding_derived", "interest_outstanding_derived",
            "fee_charges_outstanding_derived", "penalty_charges_outstanding_derived",
            "total_outstanding_derived"]) + " FROM m_loan ORDER BY id;")
        write_tsv(out / "loans.tsv", ["id", "status", "principal_out", "interest_out", "fees_out",
                                      "penalties_out", "total_out"], loans)

        savings = db.query("SELECT " + ", ".join(db.text(c) for c in [
            "id", "status_enum", "account_balance_derived"]) + " FROM m_savings_account ORDER BY id;")
        write_tsv(out / "savings.tsv", ["id", "status", "balance"], savings)
        summary.update({"journal_entry_groups": len(tb), "loans": len(loans), "savings_accounts": len(savings)})

    summary["seconds"] = round(time.time() - started, 1)
    (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
