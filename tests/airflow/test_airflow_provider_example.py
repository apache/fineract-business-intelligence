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

import os
from pathlib import Path

import pytest

if os.getenv("FBI_REQUIRE_AIRFLOW", "").lower() != "true":
    pytest.importorskip("airflow")

from airflow.models.dagbag import DagBag  # noqa: E402

DAG_FOLDER = Path(__file__).resolve().parents[2] / "airflow_provider" / "example_dags"


def test_example_dag_loads_and_stays_off():
    dagbag = DagBag(dag_folder=str(DAG_FOLDER), include_examples=False)

    assert dagbag.import_errors == {}

    dag = dagbag.dags["fineract_cob"]
    assert dag.is_paused_upon_creation is True
    assert "report_results" in dag.get_task("run_cob").downstream_task_ids
