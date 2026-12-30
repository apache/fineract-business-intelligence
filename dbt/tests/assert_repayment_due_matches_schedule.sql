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
        s.source_id,
        s.tenant_id,
        s.duedate as reporting_date,
        c.office_id,
        l.product_id,
        l.currency_code,
        c.client_hash,
        sum(
            coalesce(s.principal_amount, 0) + coalesce(s.interest_amount, 0)
            + coalesce(s.fee_charges_amount, 0) + coalesce(s.penalty_charges_amount, 0)
        ) as expected_amount,
        count(*) as expected_installments
    from {{ ref('stg_m_loan_repayment_schedule') }} s
    inner join {{ ref('stg_m_loan') }} l
        on
            s.source_id = l.source_id
            and s.tenant_id = l.tenant_id
            and s.loan_id = l.loan_id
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
    where l.disbursedon_date is not null
    group by 1, 2, 3, 4, 5, 6, 7
),

actual as (
    select
        source_id,
        tenant_id,
        reporting_date,
        office_id,
        product_id,
        currency_code,
        client_hash,
        sum(contractually_due_amount) as actual_amount,
        sum(total_installments_due) as actual_installments
    from {{ ref('mart_repayment_behavior') }}
    where total_installments_due > 0 or contractually_due_amount <> 0
    group by 1, 2, 3, 4, 5, 6, 7
)

select
    coalesce(e.source_id, a.source_id) as source_id,
    coalesce(e.tenant_id, a.tenant_id) as tenant_id,
    coalesce(e.reporting_date, a.reporting_date) as reporting_date,
    coalesce(e.office_id, a.office_id) as office_id,
    coalesce(e.product_id, a.product_id) as product_id,
    coalesce(e.currency_code, a.currency_code) as currency_code,
    coalesce(e.client_hash, a.client_hash) as client_hash,
    e.expected_amount,
    a.actual_amount,
    e.expected_installments,
    a.actual_installments
from expected e
full outer join actual a
    on
        e.source_id = a.source_id
        and e.tenant_id = a.tenant_id
        and e.reporting_date = a.reporting_date
        and e.office_id = a.office_id
        and e.product_id = a.product_id
        and e.currency_code = a.currency_code
        and e.client_hash = a.client_hash
where
    abs(coalesce(e.expected_amount, 0) - coalesce(a.actual_amount, 0)) > 0.005
    or coalesce(e.expected_installments, 0) <> coalesce(a.actual_installments, 0)
