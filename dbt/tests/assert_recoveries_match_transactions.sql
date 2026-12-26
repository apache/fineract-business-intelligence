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

with expected as (
    select
        t.source_id,
        t.tenant_id,
        l.currency_code,
        sum(t.amount) as recovery_amount
    from {{ ref('stg_m_loan_transaction') }} t
    inner join {{ ref('stg_m_loan') }} l
        on
            t.source_id = l.source_id
            and t.tenant_id = l.tenant_id
            and t.loan_id = l.loan_id
    inner join {{ ref('stg_m_client') }} c
        on
            l.source_id = c.source_id
            and l.tenant_id = c.tenant_id
            and l.client_id = c.client_id
    inner join {{ ref('dim_office') }} o
        on
            c.source_id = o.source_id
            and c.tenant_id = o.tenant_id
            and c.office_id = o.office_id
    inner join {{ ref('dim_product') }} p
        on
            l.source_id = p.source_id
            and l.tenant_id = p.tenant_id
            and l.product_id = p.product_id
    where
        t.transaction_type_enum = 8
        and t.is_reversed = false
    group by t.source_id, t.tenant_id, l.currency_code
),

actual as (
    select
        source_id,
        tenant_id,
        currency_code,
        sum(recovery_repayment_amount) as recovery_amount
    from {{ ref('mart_repayment_behavior') }}
    group by source_id, tenant_id, currency_code
)

select
    coalesce(e.source_id, a.source_id) as source_id,
    coalesce(e.tenant_id, a.tenant_id) as tenant_id,
    coalesce(e.currency_code, a.currency_code) as currency_code,
    e.recovery_amount as expected_amount,
    a.recovery_amount as actual_amount
from expected e
full outer join actual a
    on
        e.source_id = a.source_id
        and e.tenant_id = a.tenant_id
        and e.currency_code = a.currency_code
where abs(coalesce(e.recovery_amount, 0) - coalesce(a.recovery_amount, 0)) > 0.005
