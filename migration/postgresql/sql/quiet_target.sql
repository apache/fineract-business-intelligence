-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements. See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership. The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License. You may obtain a copy of the License at
--
-- http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied. See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- Run on the copy after the reconciliation and before Fineract starts on it: turns off every active webhook,
-- so checks on the copy don't call the bank's partners. The ids are kept in their own schema (not public,
-- so snapshots don't see it); sql/unquiet_target.sql turns the same webhooks back on at go-live.
-- Keep FINERACT_EXTERNAL_EVENTS_ENABLED=false and scheduled jobs off (POSTGRES_JOBS=false) on the copy too.
-- Running it again adds webhooks that became active since; emptying the target (sql/prepare_target.sql) drops the list.

CREATE SCHEMA IF NOT EXISTS migration;
CREATE TABLE IF NOT EXISTS migration.quiet_hooks (id bigint PRIMARY KEY);
INSERT INTO migration.quiet_hooks SELECT id FROM m_hook WHERE is_active ON CONFLICT DO NOTHING;
UPDATE m_hook SET is_active = false WHERE id IN (SELECT id FROM migration.quiet_hooks);
SELECT count(*) AS webhooks_turned_off FROM migration.quiet_hooks;
