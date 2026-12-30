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

{% set username = (current_username() or '') | replace("'", "''") %}
select m.*, p.currency_decimal_places
from analytics.mart_repayment_behavior m
left join analytics.dim_loan_product_currency p
    on m.source_id = p.source_id
    and m.tenant_id = p.tenant_id
    and m.product_id = p.product_id
    and m.currency_code = p.currency_code
where (m.source_id, m.reporting_date) in (
    select source_id, max(reporting_date)
    from analytics.mart_repayment_behavior
    where reporting_date <= current_date
      and (repayment_transaction_count > 0 or total_installments_due > 0)
    group by source_id
)
and (
    '{{ username }}' != ''
    and (
        meta.is_admin_user('{{ username }}')
        or exists (
            select 1
            from meta.user_scope('{{ username }}') scope
            where scope.source_id = m.source_id
              and (scope.office_id is null or scope.office_id = m.office_id)
        )
    )
)
