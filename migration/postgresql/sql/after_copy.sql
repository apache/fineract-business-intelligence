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

-- Runs after the copy. Expects psql variables batch_job_seq, batch_job_execution_seq and
-- batch_step_execution_seq: the values of MariaDB's batch_*_seq tables.

-- 1. Move every column-owned sequence (serial/identity) past the highest copied id,
--    otherwise the next insert reuses an existing id.
DO $$
DECLARE
  r record;
  m bigint;
BEGIN
  FOR r IN
    SELECT s.seqrelid::regclass AS seq, d.refobjid::regclass AS tbl, a.attname AS col
    FROM pg_sequence s
    JOIN pg_depend d ON d.objid = s.seqrelid AND d.classid = 'pg_class'::regclass AND d.deptype IN ('a', 'i')
    JOIN pg_attribute a ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid
  LOOP
    EXECUTE format('SELECT max(%I) FROM %s', r.col, r.tbl) INTO m;
    IF m IS NOT NULL THEN
      PERFORM setval(r.seq, m);
    END IF;
  END LOOP;
END $$;

-- 2. Spring Batch's standalone sequences: on MariaDB they are emulated by the batch_*_seq tables.
SELECT
    setval(
        'batch_job_seq', greatest(:batch_job_seq, coalesce((SELECT max(job_instance_id) FROM batch_job_instance), 0), 1)
    );
SELECT
    setval(
        'batch_job_execution_seq',
        greatest(:batch_job_execution_seq, coalesce((SELECT max(job_execution_id) FROM batch_job_execution), 0), 1)
    );
SELECT
    setval(
        'batch_step_execution_seq',
        greatest(:batch_step_execution_seq, coalesce((SELECT max(step_execution_id) FROM batch_step_execution), 0), 1)
    );
