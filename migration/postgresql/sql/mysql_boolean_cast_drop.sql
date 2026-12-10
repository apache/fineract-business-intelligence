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

-- Removes the cast sql/mysql_boolean_cast.sql adds for a copy from MySQL: only the one it created (marked by
-- its comment), never a cast that was there before.
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_cast c WHERE c.castsource = 'smallint'::regtype AND c.casttarget = 'boolean'::regtype
             AND obj_description(c.oid, 'pg_cast') LIKE 'fineract-migration:%') THEN
    DROP CAST (smallint AS boolean);
  END IF;
END $$;
