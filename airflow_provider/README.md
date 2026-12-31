<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Example Airflow provider for Fineract jobs

A small example that runs an Apache Fineract job from Apache Airflow and waits for the result.

When you start a job through the Fineract API, it only answers that the request was accepted. It doesn't tell you when the job finished or if it failed. This example starts the job, waits for the new run, and fails the Airflow task if the run failed. The next task only runs if the job succeeded.

It is optional. The Airflow in this repository does not load it by default, and it does not load any BI data.

## What is inside

| File | What it does |
|---|---|
| `fineract_client.py` | A plain Python client that starts a job and waits for the new run. All the security checks are here |
| `fineract_hook.py` | `FineractHook`, which builds the client from an Airflow connection |
| `fineract_operator.py` | `FineractJobOperator`, which runs a job, waits, and returns the run |
| `example_dags/fineract_cob.py` | An example DAG that runs Loan COB (`LA_ECOB`) and then logs the run id |

## Before you use it

1. In Fineract, create a role with only `READ_SCHEDULER` and `EXECUTEJOB_SCHEDULER`, and a separate user with that role. Never use an admin user. `EXECUTEJOB_SCHEDULER` covers every job, not only COB, so keep the password safe and change it regularly.
2. Set up HTTPS for Fineract with a trusted certificate.
3. Put Airflow and Fineract on a private network that is not connected to the internet. The code can check addresses, but it can't isolate the network for you.
4. If Fineract already runs the same job on a schedule, turn that schedule off so it doesn't run twice.
5. Limit who can edit or trigger the DAG.

## Connection

The hook reads an Airflow connection called `fineract_default`. You can set it with an environment variable:

```bash
export AIRFLOW_CONN_FINERACT_DEFAULT='{"conn_type": "fineract", "host": "https://fineract.example.internal/fineract-provider/api/v1", "login": "<user>", "password": "<password>", "extra": {"tenant": "default", "allowed_networks": ["10.20.0.0/16"]}}'
```

| Setting in `extra` | Meaning |
|---|---|
| `tenant` | The Fineract tenant. The default is `default` |
| `allowed_networks` | Required. The private networks that Airflow and Fineract are in |
| `verify` | `true` (default), or the path to a CA certificate file. Use `false` only for a local Fineract with a self-signed certificate |

For a Fineract on your own machine, use `["127.0.0.0/8", "::1/128"]` for `allowed_networks`.

## Run the example

You need Python 3.11, Airflow 3.1.5 and a running Fineract. From the root of this repository:

```bash
export AIRFLOW_HOME="$HOME/fineract-airflow-example"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow_provider/example_dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export PYTHONPATH="$PWD"

airflow db migrate
airflow dags test fineract_cob
```

This starts Loan COB on the Fineract in your connection.

## Security checks

The client sends nothing to Fineract, not even the password, unless all of these pass:

1. The URL uses `https://`.
2. `allowed_networks` is set.
3. Every address of the Fineract host is private and inside `allowed_networks`.
4. The address that Airflow uses to reach Fineract is private and inside `allowed_networks`.

It also ignores proxy settings from the environment, refuses redirects, and stops a call that gets no answer within 30 seconds.

See section 19 of [SECURITY.md](../SECURITY.md) for the risks.

## Tests

```bash
pytest tests/unit/airflow_provider
```

`tests/airflow/test_airflow_provider_example.py` checks that the DAG loads. It needs Airflow, so run it like the other DAG tests in [docs/testing.md](../docs/testing.md).

## Known limitations

- Fineract doesn't return a run id when a job starts. The client waits for a run that is newer than the last one, so if someone else starts the same job at the same time, it could report their run. A fix is in progress in [FINERACT-3608](https://issues.apache.org/jira/browse/FINERACT-3608), which returns a run id.
- In Fineract versions without [FINERACT-3601](https://issues.apache.org/jira/browse/FINERACT-3601), if the job is already running, Fineract accepts the request but skips the new run. The client may then report the run that was already going. With that fix, Fineract refuses the request and the task fails.
- An Airflow retry starts the job again.
- The task holds an Airflow worker while it waits.
- The network check looks up the addresses just before each call, not on the open connection.
- If a gateway or load balancer is in front of Fineract, the check sees its address, not Fineract's.
- Only basic authentication without 2FA is supported.
