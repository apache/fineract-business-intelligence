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

with tag_history as (
    select * from {{ source('raw', 'raw_m_loan_delinquency_tag_history') }}
    where not _is_deleted
),

ranges as (
    select * from {{ source('raw', 'raw_m_delinquency_range') }}
    where not _is_deleted
),

loans as (
    select * from {{ source('raw', 'raw_m_loan') }}
    where not _is_deleted
),

products as (
    select * from {{ source('raw', 'raw_m_product_loan') }}
    where not _is_deleted
),

buckets as (
    select * from {{ source('raw', 'raw_m_delinquency_bucket') }}
    where not _is_deleted
),

delinquency_events as (
    select
        d.source_id,
        d.tenant_id,
        d.id as delinquency_event_id,
        d.loan_id,
        d.delinquency_range_id,
        r.classification as delinquency_range_classification,
        r.min_age_days,
        r.max_age_days,
        p.delinquency_bucket_id as bucket_id,
        b.name as bucket_name,
        d.addedon_date,
        d.liftedon_date,
        d.created_on_utc,
        d.last_modified_on_utc
    from tag_history d
    left join ranges r
        on
            d.source_id = r.source_id
            and d.tenant_id = r.tenant_id
            and d.delinquency_range_id = r.id
    left join loans l
        on
            d.source_id = l.source_id
            and d.tenant_id = l.tenant_id
            and d.loan_id = l.id
    left join products p
        on
            l.source_id = p.source_id
            and l.tenant_id = p.tenant_id
            and l.product_id = p.id
    left join buckets b
        on
            p.source_id = b.source_id
            and p.tenant_id = b.tenant_id
            and p.delinquency_bucket_id = b.id
)

select * from delinquency_events
