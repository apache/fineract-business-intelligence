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

-- Fineract always records a closing date when it closes a loan as rescheduled.
-- A missing value means the loan rows were loaded before closedon_date was
-- ingested and still need to be extracted again (see docs/cdc-ingestion.md).
{{ config(severity='warn') }}

select
    source_id,
    tenant_id,
    loan_id
from {{ ref('stg_m_loan') }}
where
    loan_status_id = 602
    and closedon_date is null
