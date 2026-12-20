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
# Phase 3b: pause the CDC sync. It stops with a savepoint; scripts/cdc_resume.sh carries on from there.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
seatunnel_java
JOB_ID=$(cdc_running_job)
[ -n "$JOB_ID" ] || { echo "The CDC sync is not running." >&2; exit 1; }
"$SEATUNNEL_HOME/bin/seatunnel.sh" -s "$JOB_ID" > "$OUT/cdc-pause.log" 2>&1 || { echo "FAILED, see $OUT/cdc-pause.log"; exit 1; }
for _ in $(seq 120); do
  case "$(job_status "$JOB_ID")" in SAVEPOINT_DONE|FAILED|FINISHED|CANCELED) break ;; esac
  sleep 1
done
echo "job $JOB_ID: $(job_status "$JOB_ID")"
[ "$(job_status "$JOB_ID")" = SAVEPOINT_DONE ]
