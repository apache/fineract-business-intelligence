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

-- A loan closed as rescheduled (602) must have no snapshot after its closing date.
-- Warns only: stg_m_loan is read after the fact is built, so a loan closed during a
-- run can show up here until the next build. The unit test guards the rule itself.
{{ config(severity='warn') }}
select
    f.source_id,
    f.tenant_id,
    f.loan_id,
    f.snapshot_date,
    l.closedon_date
from {{ ref('fact_loan_snapshot') }} f
inner join {{ ref('stg_m_loan') }} l
    on
        f.source_id = l.source_id
        and f.tenant_id = l.tenant_id
        and f.loan_id = l.loan_id
where
    l.loan_status_id = 602
    and f.snapshot_date > l.closedon_date
