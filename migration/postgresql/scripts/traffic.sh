#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.
#
# Phase 3b: keep Fineract on MariaDB busy during a CDC sync (inserts, updates, deletes through the API),
# until out/traffic.stop exists. Usage: scripts/traffic.sh > out/traffic.log &   then: touch out/traffic.stop
# TRAFFIC_ARGS passes seed-specific ids to write_test.py, e.g. "--savings 85 --datatable m_loan_6LM41".
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
rm -f out/traffic.stop
runs=0; failed=0
until [ -e out/traffic.stop ]; do
  if python3 -I scripts/write_test.py --engine "$SOURCE_ENGINE" --target "${SOURCE_API:-https://localhost:8443}" --no-ddl ${TRAFFIC_ARGS:-} > out/traffic-last.log 2>&1; then
    runs=$((runs + 1))
  else
    failed=$((failed + 1)); cp out/traffic-last.log "out/traffic-failed-$failed.log"
  fi
  echo "$(date +%T) runs=$runs failed=$failed"
done
