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


from airflow.sdk import BaseHook

from airflow_provider.fineract_client import FineractClient


class FineractHook(BaseHook):
    """
    Builds a FineractClient from an Airflow connection.

    The connection's extra holds tenant, verify and allowed_networks.
    """

    conn_name_attr = "fineract_conn_id"
    default_conn_name = "fineract_default"
    conn_type = "fineract"
    hook_name = "Fineract"

    def __init__(self, fineract_conn_id: str = default_conn_name) -> None:
        super().__init__()
        self.fineract_conn_id = fineract_conn_id

    def get_conn(self) -> FineractClient:
        """Return a FineractClient for this connection."""
        conn = self.get_connection(self.fineract_conn_id)
        return FineractClient(
            base_url=conn.host,
            tenant=conn.extra_dejson.get("tenant", "default"),
            username=conn.login,
            password=conn.password,
            verify=conn.extra_dejson.get("verify", True),
            allowed_networks=conn.extra_dejson.get("allowed_networks", []),
        )
