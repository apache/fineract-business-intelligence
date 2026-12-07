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

-- Run at go-live, after the go/no-go decision: turns back on the webhooks sql/quiet_target.sql turned off.

UPDATE m_hook SET is_active = true WHERE id IN (SELECT id FROM migration.quiet_hooks);
SELECT count(*) AS webhooks_turned_on FROM migration.quiet_hooks;
DROP SCHEMA migration CASCADE;
