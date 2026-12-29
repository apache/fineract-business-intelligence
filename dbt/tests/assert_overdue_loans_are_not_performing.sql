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

with latest_snapshot as (
    select
        source_id,
        tenant_id,
        max(snapshot_date) as snapshot_date
    from {{ ref('fact_loan_snapshot') }}
    group by source_id, tenant_id
)

select distinct
    f.source_id,
    f.tenant_id,
    f.loan_id,
    f.snapshot_date
from {{ ref('fact_loan_snapshot') }} f
inner join latest_snapshot ls
    on
        f.source_id = ls.source_id
        and f.tenant_id = ls.tenant_id
        and f.snapshot_date = ls.snapshot_date
inner join {{ source('raw', 'raw_m_loan_repayment_schedule') }} r
    on
        f.source_id = r.source_id
        and f.tenant_id = r.tenant_id
        and f.loan_id = r.loan_id
where
    f.standard_par_band = 'Performing'
    and not r._is_deleted
    and r.duedate < f.snapshot_date
    and (r.obligations_met_on_date is null or r.obligations_met_on_date > f.snapshot_date)
