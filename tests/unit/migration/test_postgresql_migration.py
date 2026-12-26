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
"""Unit tests for migration/postgresql/scripts: job generators, reconciliation, checks. No database needed."""

from __future__ import annotations

import json
import shutil
import stat
import subprocess
import sys
from pathlib import Path

import pytest

MIGRATION = Path(__file__).resolve().parents[3] / "migration" / "postgresql"
SCRIPTS = MIGRATION / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import check_foreign_keys  # noqa: E402
import dbconn  # noqa: E402
import gen_seatunnel_job  # noqa: E402
import same_release  # noqa: E402
import snapshot  # noqa: E402

PASSWORDS = {"SOURCE_PASSWORD": 'so"ur\\ce$pw{x}', "TARGET_PASSWORD": "ta'rg\"et\\$x{y}#%41&a=b"}


@pytest.fixture(autouse=True)
def settings(monkeypatch):
    """Fixed settings, whatever a local .env says."""
    for name, value in {**PASSWORDS, "SOURCE_USER": "root", "TARGET_USER": "postgres", "SOURCE_HOST": "db1",
                        "SOURCE_PORT": "3306", "TARGET_HOST": "db2", "TARGET_PORT": "5432",
                        "SOURCE_JDBC_PARAMS": "-", "TARGET_JDBC_PARAMS": "-"}.items():
        monkeypatch.setenv(name, value)


class FakeDb:
    """Answers the generator's catalog queries from a small table list: table -> [(column, type)]."""

    def __init__(self, engine: str, tables: dict[str, list[tuple[str, str]]], empty: set[str] = frozenset()):
        self.engine, self.tables, self.empty = engine, tables, empty

    def rows(self, sql: str, raw: bool = False) -> list[list[str]]:
        if "information_schema.views" in sql or "data_type = 'oid'" in sql:
            return []
        if "EXISTS(SELECT 1" in sql:
            return [[t, "0" if t in self.empty else "1"] for t in self.tables]
        if "column_name, data_type" in sql:
            return [[t, c, dt] for t, cols in self.tables.items() for c, dt in cols]
        if "information_schema.tables" in sql:
            return [[t] for t in self.tables]
        raise AssertionError(f"unexpected SQL: {sql}")


TABLES = {
    "m_command": [("id", "bigint"), ("command_id", "uuid"), ("created_at", "datetime")],
    "m_trial_balance": [("office_id", "bigint"), ("created_date", "date"), ("closing_balance", "decimal")],
    "c_external_service_properties": [("name", "varchar"), ("value", "varchar")],
}


def generate(monkeypatch, tmp_path, *args, empty=frozenset()):
    monkeypatch.setattr(dbconn, "source", lambda database: FakeDb("mariadb", TABLES, set(empty)))
    monkeypatch.setattr(dbconn, "target", lambda database, app=False: FakeDb("postgres", TABLES))
    out = tmp_path / "job.conf"
    monkeypatch.setattr(sys, "argv", ["gen_seatunnel_job.py", "--out", str(out), "--out-dir", str(tmp_path), *args])
    gen_seatunnel_job.main()
    return out


def setting_values(conf: str, key: str) -> list[str]:
    """The values of `key = "..."` lines, read as the JSON strings they are written as."""
    prefix = f"{key} = "
    return [json.loads(line.strip()[len(prefix):]) for line in conf.splitlines() if line.strip().startswith(prefix)]


def test_passwords_with_quotes_backslashes_and_dollars_stay_as_they_are(monkeypatch, tmp_path):
    conf = generate(monkeypatch, tmp_path).read_text()
    assert setting_values(conf, "password") == [PASSWORDS["SOURCE_PASSWORD"], PASSWORDS["TARGET_PASSWORD"]]
    assert setting_values(conf, "username") == ["root", "postgres"]


def test_password_with_a_seatunnel_placeholder_is_refused(monkeypatch, tmp_path):
    # SeaTunnel replaces ${table_name} in every sink setting, the password too: it would fail to log in.
    monkeypatch.setenv("TARGET_PASSWORD", "pw${table_name}")
    with pytest.raises(SystemExit, match="TARGET_PASSWORD contains"):
        generate(monkeypatch, tmp_path)


def test_job_file_is_readable_by_its_owner_only(monkeypatch, tmp_path):
    out = generate(monkeypatch, tmp_path)
    assert stat.S_IMODE(out.stat().st_mode) == 0o600


def test_uuid_columns_are_read_as_text(monkeypatch, tmp_path):
    conf = generate(monkeypatch, tmp_path).read_text()
    assert "CAST(`command_id` AS CHAR(36)) AS `command_id`" in conf


def test_follow_up_upserts_and_appends_in_separate_jobs(monkeypatch, tmp_path):
    where = tmp_path / "where.json"
    where.write_text(json.dumps({
        "m_command": {"where": "`id` > 10", "upsert": True},
        "m_trial_balance": {"where": "`created_date` >= '2026-12-01'", "upsert": False},
        "c_external_service_properties": {"where": None, "upsert": False},
    }))
    upsert = generate(monkeypatch, tmp_path, "--where", str(where), "--mode", "upsert").read_text()
    assert "enable_upsert = true" in upsert
    assert "m_command" in upsert and "m_trial_balance" not in upsert and "c_external_service" not in upsert

    append = generate(monkeypatch, tmp_path, "--where", str(where), "--mode", "append").read_text()
    assert "enable_upsert = false" in append
    assert "m_command" not in append and "m_trial_balance" in append and "c_external_service_properties" in append
    assert "WHERE `created_date` >= '2026-12-01'" in append


def test_no_job_file_when_every_table_is_empty(monkeypatch, tmp_path):
    (tmp_path / "job.conf").write_text("an old job")
    out = generate(monkeypatch, tmp_path, empty=set(TABLES))
    assert not out.exists()


def test_cdc_replica_ids_are_one_block_per_tenant_and_kept(tmp_path):
    shutil.copy(SCRIPTS / "lib.sh", tmp_path / "lib.sh")
    script = """set -euo pipefail
. ./lib.sh
echo "$(DB=fineract_default; OUT=out; cdc_server_ids)"
echo "$(OUT=out/t2; mkdir -p $OUT; cdc_server_ids)"
echo "$(OUT=out/t3; mkdir -p $OUT; cdc_server_ids)"
echo "$(OUT=out/t2; cdc_server_ids)"
echo "$(CDC_SERVER_IDS=7000-7004; cdc_server_ids)"
"""
    r = subprocess.run(["bash", "-c", script], cwd=tmp_path, capture_output=True, text=True, check=True)
    assert r.stdout.split() == ["5400-5404", "5405-5409", "5410-5414", "5405-5409", "7000-7004"]


class FakeSnapshotDb:
    """What snapshot.content_sums needs, recording the statements it runs."""

    def __init__(self, engine, columns):
        self.engine, self.columns, self.statements = engine, columns, []
        self.conn = type("Conn", (), {"quote": None})()

    def quote(self, name):
        return f"`{name}`" if self.engine == "mariadb" else f'"{name}"'

    def text(self, expr):
        return f"CAST({expr} AS CHAR)" if self.engine == "mariadb" else f"CAST({expr} AS TEXT)"

    micros = snapshot.Db.micros
    time_micros = snapshot.Db.time_micros

    def query(self, sql):
        if "information_schema.columns" in sql:
            return self.columns
        self.statements += [s for s in sql.split("\n") if s]
        return [["1"] * 20 for s in sql.split("\n") if s]


@pytest.mark.parametrize("engine, expected", [
    ("mariadb", "MD5(CONCAT(`id`, '|', CAST(`client_id` AS CHAR)))"),
    ("postgres", "md5(\"id\"::text || '|' || \"client_id\"::text)"),
])
def test_integer_columns_are_hashed_with_the_row_id(engine, expected):
    db = FakeSnapshotDb(engine, [["m_loan", "id", "bigint"], ["m_loan", "client_id", "bigint"]])
    snapshot.content_sums(db, "'public'", {"m_loan"}, {"m_loan"})
    assert any(expected in s for s in db.statements), db.statements


def test_boolean_columns_are_hashed_as_0_or_1():
    db = FakeSnapshotDb("postgres", [["m_loan", "id", "bigint"], ["m_loan", "is_npa", "boolean"]])
    snapshot.content_sums(db, "'public'", {"m_loan"}, {"m_loan"})
    assert any("\"is_npa\"::int::text" in s for s in db.statements)


def test_tables_without_id_keep_the_plain_sum():
    db = FakeSnapshotDb("mariadb", [["m_trial_balance", "office_id", "bigint"]])
    snapshot.content_sums(db, "DATABASE()", {"m_trial_balance"}, set())
    assert any("SUM(`office_id`)" in s for s in db.statements)


@pytest.mark.parametrize("engine", ["mariadb", "postgres"])
def test_tables_without_an_integer_id_get_a_whole_row_checksum(engine):
    db = FakeSnapshotDb(engine, [["m_appuser_role", "role_id", "bigint"], ["m_appuser_role", "appuser_id", "bigint"],
                                 ["m_loan", "id", "bigint"], ["m_loan", "client_id", "bigint"]])
    rows = snapshot.content_sums(db, "'public'", {"m_appuser_role", "m_loan"}, {"m_loan"})
    assert [r[:2] for r in rows if r[1] == snapshot.ROW] == [["m_appuser_role", snapshot.ROW]]
    link = next(s for s in db.statements if "m_appuser_role" in s)
    # Both values of a row in one hash, in column-name order whatever order the engine lists them in.
    assert link.index("appuser_id") < link.rindex("role_id")
    assert ("CONCAT_WS(" if engine == "mariadb" else "concat_ws(") in link


@pytest.mark.parametrize("engine, column_type, expected", [
    ("mariadb", "decimal", "TRIM(TRAILING '0' FROM CAST(`v` AS CHAR))"),
    ("postgres", "numeric", "rtrim(rtrim(CAST(\"v\" AS TEXT), '0'), '.')"),
    ("mariadb", "datetime", "TIMESTAMPDIFF(MICROSECOND, '1970-01-01', `v`)"),
    ("postgres", "timestamp with time zone", "EXTRACT(EPOCH FROM (\"v\"::timestamp"),
    ("mariadb", "tinyint", "CAST(`v` AS CHAR)"),
    ("postgres", "boolean", "\"v\"::int::text"),
    ("mariadb", "blob", "MD5(`v`)"),
    ("postgres", "oid", "md5(lo_get(\"v\"))"),
])
def test_whole_row_values_have_the_same_text_on_both_engines(engine, column_type, expected):
    assert expected in snapshot.row_value(FakeSnapshotDb(engine, []), "v", column_type)


def test_whole_row_checksum_refuses_an_unknown_column_type_by_name():
    db = FakeSnapshotDb("postgres", [["t", "v", "double precision"]])
    with pytest.raises(SystemExit, match="table t: column v has type double precision"):
        snapshot.content_sums(db, "'public'", {"t"}, set())


def test_snapshot_label_keeps_null_apart_from_the_text_null():
    db = snapshot.Db("source", "fineract_tenants")
    assert db.label("name") == "COALESCE(CONCAT('v:', CAST(name AS CHAR)), 'null')"
    db = snapshot.Db("target", "fineract_tenants")
    assert db.label("name") == "COALESCE('v:' || CAST(name AS TEXT), 'null')"


def test_orphan_count_skips_keys_with_a_null_and_matches_every_column():
    sql = check_foreign_keys.orphan_count_sql(lambda n: f'"{n}"', "m_loan", "m_client", "client_id,office_id",
                                              "id,office_id")
    assert sql == ('SELECT COUNT(*) FROM "m_loan" c WHERE c."client_id" IS NOT NULL AND c."office_id" IS NOT NULL '
                   'AND NOT EXISTS (SELECT 1 FROM "m_client" p WHERE p."id" = c."client_id" '
                   'AND p."office_id" = c."office_id");')


class FakeSourceTables:
    """A MariaDB source whose table names keep their case."""
    engine = "mariadb"

    def rows(self, sql):
        assert sql == check_foreign_keys.SOURCE_TABLES
        return [["BATCH_JOB_EXECUTION"], ["BATCH_JOB_INSTANCE"], ["m_loan"], ["m_client"]]


def test_target_keys_are_checked_on_the_source_under_its_own_table_names():
    keys = [["fk_job", "batch_job_execution", "batch_job_instance", "job_instance_id", "job_instance_id"],
            ["fk_client", "m_loan", "m_client", "client_id", "id"],
            ["fk_new", "m_loan", "m_only_on_postgresql", "x_id", "id"]]
    assert check_foreign_keys.on_source(FakeSourceTables(), keys) == [
        ["fk_job", "BATCH_JOB_EXECUTION", "BATCH_JOB_INSTANCE", "job_instance_id", "job_instance_id"],
        ["fk_client", "m_loan", "m_client", "client_id", "id"],
        ["fk_new", "m_loan", "m_only_on_postgresql", "x_id", "id", "parent_missing"]]


def test_keys_of_a_table_the_source_does_not_have_are_left_out():
    keys = [["fk_pg", "m_only_on_postgresql", "m_client", "client_id", "id"]]
    assert check_foreign_keys.on_source(FakeSourceTables(), keys) == []


def test_every_row_with_a_key_misses_its_parent_when_the_parent_table_is_not_on_the_source():
    sql = check_foreign_keys.orphan_count_sql(lambda n: f"`{n}`", "m_loan", "m_only_on_postgresql", "x_id", "id",
                                              parent_missing=True)
    assert sql == "SELECT COUNT(*) FROM `m_loan` c WHERE c.`x_id` IS NOT NULL;"


class FakeCountingDb:
    """Answers each COUNT(*) with 2, and keeps the SQL."""
    quote = staticmethod(lambda n: f"`{n}`")

    def run(self, sql):
        self.sql = sql
        return "\n".join("2" for _ in sql.splitlines())


def test_orphans_reports_a_missing_parent_table_under_its_postgresql_name():
    db = FakeCountingDb()
    rows = check_foreign_keys.orphans(db, [["fk_new", "m_loan", "m_only_on_postgresql", "x_id", "id",
                                            "parent_missing"]])
    assert rows == [["fk_new", "m_loan", "x_id", "m_only_on_postgresql", "2"]]
    assert "NOT EXISTS" not in db.sql


@pytest.mark.parametrize("script", ["check_foreign_keys.py", "snapshot.py"])
def test_only_postgresql_keys_can_be_checked_on_the_other_server(script):
    r = subprocess.run([sys.executable, "-I", str(SCRIPTS / script), "--server", "target", "--database", "x",
                        "--out", "x", "--keys-from", "source"], capture_output=True, text=True)
    assert r.returncode == 2 and "invalid choice: 'source'" in r.stderr


def source_foreign_keys(tmp_path, env="", check="sys.exit(0)"):
    """Run lib.sh's source_foreign_keys with a stand-in check_foreign_keys.py."""
    shutil.copy(SCRIPTS / "lib.sh", tmp_path / "lib.sh")
    (tmp_path / "scripts").mkdir(exist_ok=True)
    (tmp_path / "scripts" / "check_foreign_keys.py").write_text(f"import sys\n{check}\n")
    script = f"set -euo pipefail\n. ./lib.sh\nDB=fineract_default; OUT=.; {env} source_foreign_keys\necho passed\n"
    return subprocess.run(["bash", "-c", script], cwd=tmp_path, capture_output=True, text=True)


def test_preflight_stops_on_orphans_listed_by_the_check(tmp_path):
    r = source_foreign_keys(tmp_path, check="print('FAILED: 1 rows of m_loan (client_id) have no row in m_client "
                                             "(foreign key fk_client)'); sys.exit(1)")
    assert r.returncode == 1 and "1 rows of m_loan (client_id)" in r.stderr and "README" in r.stderr


def test_preflight_stops_when_the_check_itself_fails(tmp_path):
    r = source_foreign_keys(tmp_path, check="sys.exit('cannot connect to the source')")
    assert r.returncode == 1 and "didn't run" in r.stderr and "cannot connect" in r.stderr


def test_preflight_reads_the_before_snapshot_instead_of_scanning(tmp_path):
    header = "constraint\ttable\tcolumns\tparent_table\trows_without_parent\n"
    (tmp_path / "clean.tsv").write_text(header + "fk_client\tm_loan\tclient_id\tm_client\t0\n")
    (tmp_path / "bad.tsv").write_text(header + "fk_client\tm_loan\tclient_id\tm_client\t3\n")
    scan = "sys.exit('scanned again')"
    ok = source_foreign_keys(tmp_path, "SOURCE_FOREIGN_KEYS_TSV=clean.tsv", scan)
    assert ok.returncode == 0 and ok.stdout.strip() == "passed"
    assert (tmp_path / "source-foreign-keys.txt").read_text() == (
        "1 foreign keys checked, 0 with rows that miss their parent\n")
    bad = source_foreign_keys(tmp_path, "SOURCE_FOREIGN_KEYS_TSV=bad.tsv", scan)
    assert bad.returncode == 1 and "3 rows of m_loan (client_id) have no row in m_client" in bad.stderr
    assert (tmp_path / "source-foreign-keys.txt").read_text() == (
        "FAILED: 3 rows of m_loan (client_id) have no row in m_client (foreign key fk_client)\n"
        "1 foreign keys checked, 1 with rows that miss their parent\n")


class FakeChangelogDb:
    engine, server, database = "postgres", "target", "fineract_default"

    def __init__(self, files):
        self.files = files

    def quote(self, name):
        return f'"{name}"'

    def rows(self, sql):
        if "information_schema.tables" in sql:
            return [["databasechangelog"]]
        return [[f] for f in self.files]


def test_release_skips_only_the_postgresql_trigram_changelog():
    db = FakeChangelogDb(["db/changelog/tenant/parts/0300_shared.xml",
                          "classpath:/db/changelog/tenant/parts/0301_add_client_text_search_trigram_indexes.xml"])
    assert same_release.schema_version(db) == [["tenant/parts", "0300_shared.xml"]]
    db.files.append("db/changelog/tenant/parts/0301_a_different_change.xml")
    assert same_release.schema_version(db) == [["tenant/parts", "0301_a_different_change.xml"]]


def test_release_is_the_latest_changelog_per_folder():
    db = FakeChangelogDb(["db/changelog/tenant/parts/0042_a.xml", "classpath:/db/changelog/tenant/parts/0269_b.xml",
                          "db/changelog/tenant/module/loan/parts/1035_c.xml",
                          "db/changelog/tenant/module/loan/parts/1001_d.xml"])
    assert same_release.schema_version(db) == [["tenant/module/loan/parts", "1035_c.xml"],
                                               ["tenant/parts", "0269_b.xml"]]


# --- compare.py on hand-made snapshots -----------------------------------------------------------------------------

def write_snapshot(folder: Path, **files: list[list[str]]):
    headers = {"row_counts": ["table", "rows"], "content_sums": ["table", "column", "non_null", "checksum"],
               "tenants": ["identifier", "name", "timezone_id", "country_id", "joined_date"],
               "foreign_keys": ["constraint", "table", "columns", "parent_table", "rows_without_parent"],
               "schema_version": ["changelog_folder", "latest_file"]}
    folder.mkdir(parents=True, exist_ok=True)
    for name, rows in files.items():
        (folder / f"{name}.tsv").write_text("\n".join("\t".join(r) for r in [headers[name], *rows]) + "\n")


def compare(src: Path, dst: Path) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, "-I", str(SCRIPTS / "compare.py"), str(src), str(dst)],
                          capture_output=True, text=True)


GOOD = {"row_counts": [["m_loan", "2"]], "content_sums": [["m_loan", "client_id", "2", "123456"]],
        "foreign_keys": [["fk_loan_client", "m_loan", "client_id", "m_client", "0"]],
        "schema_version": [["tenant/parts", "0269_b.xml"]]}


def test_compare_passes_on_identical_snapshots(tmp_path):
    write_snapshot(tmp_path / "a", **GOOD)
    write_snapshot(tmp_path / "b", **GOOD)
    r = compare(tmp_path / "a", tmp_path / "b")
    assert r.returncode == 0, r.stdout


@pytest.mark.parametrize("change, message", [
    ({"content_sums": [["m_loan", "client_id", "2", "654321"]]}, "every other column"),
    ({"foreign_keys": [["fk_loan_client", "m_loan", "client_id", "m_client", "3"]]}, "foreign keys on the target"),
    ({"schema_version": [["tenant/parts", "0296_c.xml"]]}, "same Fineract release"),
    ({"row_counts": [["m_loan", "1"]]}, "row counts"),
])
def test_compare_fails_on_each_kind_of_difference(tmp_path, change, message):
    write_snapshot(tmp_path / "a", **GOOD)
    write_snapshot(tmp_path / "b", **{**GOOD, **change})
    r = compare(tmp_path / "a", tmp_path / "b")
    assert r.returncode == 1
    assert any(line.startswith("FAIL") and message in line for line in r.stdout.splitlines()), r.stdout


def test_compare_tells_null_from_the_text_null(tmp_path):
    write_snapshot(tmp_path / "a", tenants=[["v:default", "null", "v:UTC", "1", "2020-01-01"]])
    write_snapshot(tmp_path / "b", tenants=[["v:default", "v:NULL", "v:UTC", "1", "2020-01-01"]])
    assert compare(tmp_path / "a", tmp_path / "b").returncode == 1
