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


import logging

import pendulum
from airflow.sdk import dag, task

from airflow_provider.fineract_operator import FineractJobOperator

logger = logging.getLogger(__name__)

LOAN_COB_JOB_SHORT_NAME = "LA_ECOB"


@dag(
    dag_id="fineract_cob",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
)
def fineract_cob_dag() -> None:
    run_cob = FineractJobOperator(
        job_short_name=LOAN_COB_JOB_SHORT_NAME,
        task_id="run_cob",
        retries=1,
        retry_delay=pendulum.duration(minutes=15),
    )

    @task(task_id="report_results")
    def report_results(run: dict) -> None:
        logger.info("COB completed successfully with run id %s", run["id"])

    report_results(run_cob.output)


fineract_cob_dag()
