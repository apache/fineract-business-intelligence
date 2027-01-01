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

from email.message import Message
from types import SimpleNamespace

import pytest

from scripts import check_licenses


def _installed(monkeypatch, **metadata):
    message = Message()
    message["Name"] = "demo"
    message["Version"] = "1.0"
    for key, value in metadata.items():
        message[key.replace("_", "-")] = value
    monkeypatch.setattr(
        check_licenses.importlib.metadata, "distributions", lambda: [SimpleNamespace(metadata=message)]
    )
    monkeypatch.setattr(check_licenses, "_collect_direct_deps", lambda: frozenset({"demo"}))


@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        ("MIT", "SAFE"),
        ("Apache-2.0 OR GPL-2.0-only", "SAFE"),
        ("GPL-3.0-only", "RESTRICTED"),
        ("MIT AND GPL-3.0-only", "RESTRICTED"),
        ("MIT AND LicenseRef-Custom", "UNKNOWN"),
    ],
)
def test_reads_license_expression(monkeypatch, expression, expected):
    _installed(monkeypatch, License_Expression=expression)
    (result,) = check_licenses._scan_direct_deps(frozenset({"demo"}))
    assert (result["license"], result["classification"]) == (expression, expected)


def test_still_reads_the_license_classifier(monkeypatch):
    _installed(monkeypatch, Classifier="License :: OSI Approved :: MIT License")
    (result,) = check_licenses._scan_direct_deps(frozenset({"demo"}))
    assert (result["license"], result["classification"]) == ("MIT License", "SAFE")


def test_restricted_license_expression_fails_the_check(monkeypatch):
    _installed(monkeypatch, License_Expression="GPL-3.0-only")
    assert check_licenses.main() == 1
