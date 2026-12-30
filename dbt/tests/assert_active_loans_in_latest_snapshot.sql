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
        max(snapshot_date) as snapshot_date
    from {{ ref('fact_loan_snapshot') }}
    group by source_id
)

select
    l.source_id,
    l.tenant_id,
    l.loan_id,
    l.maturedon_date,
    l.principal_outstanding_derived
from {{ ref('stg_m_loan') }} l
inner join {{ ref('stg_m_client') }} c
    on
        l.source_id = c.source_id
        and l.tenant_id = c.tenant_id
        and l.client_id = c.client_id
inner join latest_snapshot ls
    on l.source_id = ls.source_id
left join {{ ref('fact_loan_snapshot') }} f
    on
        l.source_id = f.source_id
        and l.tenant_id = f.tenant_id
        and l.loan_id = f.loan_id
        and ls.snapshot_date = f.snapshot_date
where
    l.loan_status_id in (300, 303, 304)
    and l.disbursedon_date < ls.snapshot_date
    and f.loan_id is null
