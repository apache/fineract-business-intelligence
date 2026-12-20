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

-- Empties the freshly created PostgreSQL tenant database before the copy.
-- Liquibase seeded reference data (permissions, codes, configurations, reports, jobs) whose ids
-- don't all match the MariaDB install (m_permission ids differ, for example), so the source's rows
-- replace them. Liquibase's own history is kept: it belongs to the target's dialect.
-- One TRUNCATE for all tables, so foreign keys between them don't block it.
DO $$
BEGIN
  EXECUTE (
    SELECT 'TRUNCATE TABLE ' || string_agg(format('%I', tablename), ', ')
    FROM pg_tables
    WHERE schemaname = 'public'
      AND tablename NOT IN ('databasechangelog', 'databasechangeloglock'));
END $$;

-- A list of webhooks turned off on an earlier copy (sql/quiet_target.sql) belongs to that copy.
DROP SCHEMA IF EXISTS migration CASCADE;
