-- Licensed to the Apache Software Foundation (ASF) under one or more
-- contributor license agreements. See the NOTICE file distributed with
-- this work for additional information regarding copyright ownership.
-- The ASF licenses this file to You under the Apache License, Version 2.0
-- (the "License"); you may not use this file except in compliance with
-- the License. You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

select
    source_id,
    tenant_id,
    snapshot_date,
    office_id,
    product_id,
    currency_code,
    total_portfolio_amount,
    par_30_amount,
    current_amount,
    watch_list_amount,
    par_30_59_amount,
    par_60_89_amount,
    par_90_plus_amount
from {{ ref('mart_delinquency_par') }}
where
    bucket_key = -1
    and (
        abs(par_30_59_amount + par_60_89_amount + par_90_plus_amount - par_30_amount) > 0.005
        or abs(current_amount + watch_list_amount + par_30_amount - total_portfolio_amount) > 0.005
    )
