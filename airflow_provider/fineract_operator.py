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


from airflow.sdk import BaseOperator, Context

from airflow_provider.fineract_hook import FineractHook


class FineractJobOperator(BaseOperator):
    """
    Run a Fineract job, wait for it to finish, and return the run.

    The task fails if the run fails, times out, or a security check refuses the call.
    """

    def __init__(
        self,
        *,
        job_short_name: str,
        fineract_conn_id: str = "fineract_default",
        poll_interval: int = 5,
        timeout: int = 3600,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.job_short_name = job_short_name
        self.fineract_conn_id = fineract_conn_id
        self.poll_interval = poll_interval
        self.timeout = timeout

    def execute(self, context: Context) -> dict:
        client = FineractHook(fineract_conn_id=self.fineract_conn_id).get_conn()
        return client.run_job_and_wait(
            job_short_name=self.job_short_name, poll_interval=self.poll_interval, timeout=self.timeout
        )
