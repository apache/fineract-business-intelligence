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

import json

import pytest

from extractor import cli


@pytest.mark.parametrize(
    ("command", "statuses", "exit_code"),
    [
        ("repair", ["partial"], 1),
        ("backfill", ["partial"], 0),
        ("incremental", ["partial"], 0),
        ("reconcile", ["partial"], 0),
        ("repair", ["success", "partial", "skipped"], 1),
        ("repair", ["success"], 0),
        ("repair", ["skipped"], 0),
        ("repair", [], 0),
    ],
)
def test_main_reports_exit_code(command, statuses, exit_code, monkeypatch, capsys):
    results = [{"source_id": str(i), "status": status} for i, status in enumerate(statuses)]
    monkeypatch.setattr(cli, "run_sources", lambda *args, **kwargs: results)

    assert cli.main([command]) == exit_code
    assert json.loads(capsys.readouterr().out) == results


@pytest.mark.parametrize("command", cli.MODES)
def test_main_returns_failure_for_failed_sources(command, monkeypatch, capsys):
    results = [{"source_id": "1", "status": "success"}, {"source_id": "2", "status": "failed"}]
    monkeypatch.setattr(cli, "run_sources", lambda *args, **kwargs: results)

    assert cli.main([command]) == 1
    assert json.loads(capsys.readouterr().out) == results
