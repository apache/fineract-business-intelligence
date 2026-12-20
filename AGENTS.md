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

# Working on Fineract Business Intelligence

## Project context

Read [CONTRIBUTING.md](CONTRIBUTING.md), [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)
and [SECURITY.md](SECURITY.md) before changing the project. Significant features
or architectural changes need an issue or developer mailing-list discussion first.

The Python extractor and control plane live in `extractor/` and `controlplane/`.
The Java Kafka CDC sink and load generator live in `ingestion/`. Airflow schedules
workflows in `airflow/dags/`; dbt transforms warehouse data in `dbt/`; Superset
provides dashboards in `superset/` and `docker/superset/`. PostgreSQL stores the
warehouse schemas defined in `warehouse/schema/`.

## Development and verification

Run commands from the repository root. Follow the stack setup in
[README.md](README.md) and the prerequisites and full pre-commit checklist in
[docs/testing.md](docs/testing.md). Install the host Python tools in a virtual
environment before running tests:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r extractor/requirements.txt -r dbt/requirements.txt -r requirements-dev.txt
```

| Check | Command | Prerequisites |
| --- | --- | --- |
| Python unit tests | `pytest tests/unit` | Activated Python environment; no warehouse required |
| Python integration tests | `pytest tests/integration` | Running warehouse and the fixtures/setup described in the testing guide |
| Java tests and dependency license gate | `mvn -f ingestion/pom.xml verify` | JDK 17 or newer and Maven; Docker for container tests, warehouse for database tests |
| dbt models and data tests | `docker compose exec dbt dbt build` | Configured and running stack with source data loaded |
| Python lint | `ruff check .` | Activated Python environment |

Airflow DAG integrity tests and additional SQL, shell, Kubernetes and dependency
license checks are documented in [docs/testing.md](docs/testing.md). Database
and container tests may skip when their prerequisites are absent; record skips
and environment limits in the pull request instead of reporting a complete pass.

## Project rules

- All ingestion writes to `raw` go through `meta.apply_staged_batch()`. Preserve
  the shared write path, fencing and ordering guarantees for both engines.
- Every new project-owned source file, including Markdown, needs the full ASF
  Apache License 2.0 header. Copy the header from an existing file of the same
  type. Run Apache RAT using the command and exclusion list in the testing guide.
- Do not add code comments other than the required ASF license header.
- Follow the Python and SQL standards in `CONTRIBUTING.md`. Keep SQL values
  parameterized, credentials in environment configuration and dependencies
  compatible with ASF licensing policy.
- Follow `SECURITY.md` for security-sensitive changes and private vulnerability
  reporting. Do not publish exploit details in issues or pull requests.

## Pull requests and AI assistance

Keep changes focused, reference the related issue, describe resulting behavior,
and report the checks actually run. Follow the
[ASF Generative Tooling Guidance](https://www.apache.org/legal/generative-tooling).
Contributors remain responsible for understanding and validating their changes.
The pull request template offers an optional AI-tools disclosure; it must not be
treated as a required contribution gate. Never include credentials, private data
or conversation transcripts in a disclosure.
