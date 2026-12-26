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

{{ config(materialized='view') }}

with currency_metadata as (
    select
        source_id,
        tenant_id,
        currency_code,
        min(decimal_places) as decimal_places,
        count(distinct decimal_places) > 1 as has_conflict
    from {{ ref('stg_m_currency') }}
    where decimal_places >= 0
    group by source_id, tenant_id, currency_code
)

select
    p.source_id,
    p.tenant_id,
    p.product_id,
    p.currency_code,
    case
        when not coalesce(c.has_conflict, false)
            then coalesce(c.decimal_places, case when p.currency_digits >= 0 then p.currency_digits end)
    end as currency_decimal_places
from {{ ref('dim_product') }} p
left join currency_metadata c
    on
        p.source_id = c.source_id
        and p.tenant_id = c.tenant_id
        and p.currency_code = c.currency_code
