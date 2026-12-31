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


from unittest.mock import Mock

import pytest

from airflow_provider.fineract_client import FineractClient


class FakeClient(FineractClient):
    def __init__(self, runs):
        self.runs = runs
        self.started = []

    def get_latest_run(self, job_short_name):
        return self.runs.pop(0)

    def execute_job(self, job_short_name):
        self.started.append(job_short_name)


def test_returns_new_runs_when_the_job_succeeds():
    old_run = {"id": 1, "status": "success"}
    new_run = {"id": 2, "status": "success"}
    client = FakeClient(runs=[old_run, old_run, new_run])

    result = client.run_job_and_wait(job_short_name="LA_ECOB", poll_interval=0)

    assert result == new_run
    assert client.started == ["LA_ECOB"]


def test_raises_when_the_job_fails():
    client = FakeClient([None, {"id": 2, "status": "failed"}])

    with pytest.raises(RuntimeError):
        client.run_job_and_wait("LA_ECOB", poll_interval=0)


def test_raises_when_the_job_times_out():
    client = FakeClient([None, None])

    with pytest.raises(TimeoutError):
        client.run_job_and_wait("LA_ECOB", poll_interval=0, timeout=-1)


def make_client(base_url="https://10.0.0.5", allowed_networks=("10.0.0.0/16",)):
    return FineractClient(base_url, "default", "user", "password", allowed_networks=allowed_networks)


def test_refuses_http():
    with pytest.raises(ValueError):
        make_client(base_url="http://10.0.0.5")


def test_sends_nothing_outside_the_allowed_networks():
    client = make_client(base_url="https://192.168.1.5")
    client.session.request = Mock()

    with pytest.raises(RuntimeError):
        client.get_job("LA_ECOB")

    client.session.request.assert_not_called()


def test_refuses_empty_allowed_networks():
    with pytest.raises(ValueError):
        make_client(allowed_networks=[])
