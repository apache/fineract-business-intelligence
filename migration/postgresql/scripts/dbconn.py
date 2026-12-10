#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.
"""Connections to the source (MariaDB or MySQL) and the target (PostgreSQL), shared by every Python script.

The settings come from the environment, else from .env next to the scripts folder (see .env.example):

  SOURCE_ENGINE                 mariadb (default) or mysql
  SOURCE_HOST, SOURCE_PORT      the source server (default 127.0.0.1:3306)
  SOURCE_USER, SOURCE_PASSWORD  an account that can read every Fineract database (and, for CDC and the
                                rollback, create accounts and databases)
  SOURCE_CLIENT                 the command-line client (default: mariadb, or mysql for SOURCE_ENGINE=mysql)
  TARGET_HOST, TARGET_PORT      the PostgreSQL server (default 127.0.0.1:5432)
  TARGET_USER, TARGET_PASSWORD  a superuser (or rds_superuser): the copy loads with session_replication_role=replica
  TARGET_APP_USER, TARGET_APP_PASSWORD   the account Fineract uses on PostgreSQL (owns the user datatables)
  TARGET_CLIENT                 the command-line client (default: psql)
  TENANT_STORE                  the tenant store database, the same name on both sides (default fineract_tenants)

A client setting is a command, so it can also run a client from a container image instead of an installed one,
for example SOURCE_CLIENT="docker run --rm -i --network host -e MYSQL_PWD mariadb:12.2 mariadb". The password
is passed in MYSQL_PWD or PGPASSWORD, never on the command line.
"""

import json
import os
import re
import shlex
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _dotenv() -> dict[str, str]:
    vals = {}
    path = ROOT / ".env"
    if path.exists():
        for line in path.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, _, value = line.partition("=")
                value = value.strip()
                if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
                    value = value[1:-1]
                vals[key.strip()] = value
    return vals


_FILE = _dotenv()


def setting(name: str, default: str | None = None) -> str:
    """A setting from the environment (the shell scripts export .env), else from .env, else the default."""
    value = os.environ.get(name, _FILE.get(name, ""))
    if value == "" and default is None:
        sys.exit(f"FAILED: {name} is not set (see .env.example).")
    return value or default


SOURCE_ENGINE = setting("SOURCE_ENGINE", "mariadb")
if SOURCE_ENGINE not in ("mariadb", "mysql"):
    sys.exit("FAILED: SOURCE_ENGINE must be mariadb or mysql.")
TENANT_STORE = setting("TENANT_STORE", "fineract_tenants")


class Db:
    """One database on the source or the target server, queried through its command-line client."""

    def __init__(self, server: str, database: str, app: bool = False) -> None:
        self.server, self.database = server, database
        self.engine = "postgres" if server == "target" else "mariadb"  # MySQL takes the same SQL as MariaDB
        if server == "source":
            self.host, self.port = setting("SOURCE_HOST", "127.0.0.1"), setting("SOURCE_PORT", "3306")
            self.user, self.password = setting("SOURCE_USER", "root"), setting("SOURCE_PASSWORD")
            self.client = shlex.split(setting("SOURCE_CLIENT", SOURCE_ENGINE))
        elif server == "target":
            self.host, self.port = setting("TARGET_HOST", "127.0.0.1"), setting("TARGET_PORT", "5432")
            if app:
                self.user, self.password = setting("TARGET_APP_USER", "fineract"), setting("TARGET_APP_PASSWORD")
            else:
                self.user, self.password = setting("TARGET_USER", "postgres"), setting("TARGET_PASSWORD")
            self.client = shlex.split(setting("TARGET_CLIENT", "psql"))
        else:
            raise ValueError(server)

    def command(self, raw: bool = False, quiet_tuples: bool = True, extra: Sequence[str] = ()) -> list[str]:
        if self.engine == "postgres":
            return self.client + ["-h", self.host, "-p", self.port, "-U", self.user, "-d", self.database, "-X", "-q",
                                  "-v", "ON_ERROR_STOP=1"] + (["-A", "-t", "-F", "\t"] if quiet_tuples else []) \
                + list(extra)
        # utf8mb4 always: a client's default follows the OS locale, and latin1 would change every non-ASCII value.
        return self.client + [f"-h{self.host}", f"-P{self.port}", f"-u{self.user}", "--default-character-set=utf8mb4",
                              "-N", "-B"] \
            + (["-r"] if raw else []) + list(extra) + [self.database]

    def env(self) -> dict[str, str]:
        name = "PGPASSWORD" if self.engine == "postgres" else "MYSQL_PWD"
        extra = {"PGOPTIONS": "-c client_min_messages=warning"} if self.engine == "postgres" else {}
        return {**os.environ, name: self.password, **extra}

    def run(self, sql: str, raw: bool = False, quiet_tuples: bool = True, extra: Sequence[str] = ()) -> str:
        """Run SQL (several statements are fine) and return the client's output; stop the script on an error."""
        r = subprocess.run(self.command(raw, quiet_tuples, extra), input=sql, capture_output=True, text=True,
                           env=self.env())
        if r.returncode != 0:
            sys.exit(f"FAILED on the {self.server} ({self.engine}, database {self.database}):\n{r.stderr.strip()}"
                     f"\n--- SQL ---\n{sql[:2000]}")
        return r.stdout

    def rows(self, sql: str, raw: bool = False) -> list[list[str]]:
        """Rows as lists of strings (tab-separated output, NULL as the client prints it)."""
        return [line.split("\t") for line in self.run(sql, raw).splitlines() if line]

    def value(self, sql: str) -> str:
        return self.run(sql).strip()

    def quote(self, name: str) -> str:
        return f'"{name}"' if self.engine == "postgres" else f"`{name}`"


def source(database: str) -> Db:
    return Db("source", database)


def target(database: str, app: bool = False) -> Db:
    return Db("target", database, app)


def _url(base: str, params: str, extra_setting: str) -> str:
    extra = setting(extra_setting, "-")  # e.g. TLS settings for a managed database
    query = "&".join(p for p in (params, "" if extra == "-" else extra) if p)
    return base + ("?" + query if query else "")


def jdbc_source(database: str, params: str = "") -> str:
    """The source's JDBC URL for SeaTunnel. Its MySQL connectors use MySQL Connector/J for MariaDB too."""
    host, port = setting("SOURCE_HOST", "127.0.0.1"), setting("SOURCE_PORT", "3306")
    return _url(f"jdbc:mysql://{host}:{port}/{database}", params, "SOURCE_JDBC_PARAMS")


def jdbc_target(database: str, params: str = "") -> str:
    host, port = setting("TARGET_HOST", "127.0.0.1"), setting("TARGET_PORT", "5432")
    return _url(f"jdbc:postgresql://{host}:{port}/{database}", params, "TARGET_JDBC_PARAMS")


def hocon(value: str) -> str:
    """A value as a quoted string in a SeaTunnel job file (HOCON reads JSON strings), so a password with a quote,
    a backslash or a dollar sign stays as it is."""
    return json.dumps(value)


def job_secret(name: str) -> str:
    """A password for a SeaTunnel job. SeaTunnel replaces placeholders such as ${table_name} in every setting of a
    sink, the password included, and has no way to escape them: such a password would fail to log in."""
    value = setting(name)
    if re.search(r"\$\{\w+\}", value):
        sys.exit(f"FAILED: {name} contains ${{...}}, which SeaTunnel replaces in its job settings (for example "
                 f"${{table_name}}): use a password without it for the migration.")
    return value


def write_private(path: Path, text: str) -> None:
    """Write a file only its owner can read: the generated SeaTunnel jobs hold the database passwords."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    os.fchmod(fd, 0o600)  # an existing file keeps its mode otherwise
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(text)
