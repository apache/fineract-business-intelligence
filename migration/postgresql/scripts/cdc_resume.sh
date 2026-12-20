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
# Phase 3b: resume the CDC sync from where it stopped, without copying everything again:
# after a pause (from its savepoint) or after the engine crashed or was restarted (from its last checkpoint).
# The changes made on MariaDB meanwhile come from the binlog, which keeps them for binlog_expire_logs_seconds
# (7 days here): resume within that time, or start again with scripts/cdc_start.sh.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
seatunnel_java
start_engine

if [ -n "$(cdc_running_job)" ]; then
  echo "The CDC sync is already running (job $(cdc_running_job))."
  exit 0
fi
# The last job's id is kept by cdc_start.sh and by every resume; its checkpoints are in a folder of that name.
last=$(cat "$CDC_JOB_FILE" 2>/dev/null || true)
if [ -z "$last" ] || [ ! -d "data/seatunnel/checkpoints/$last" ]; then
  echo "No checkpoint of the last CDC job (${last:-unknown}, from $CDC_JOB_FILE): start with scripts/cdc_start.sh." >&2
  exit 1
fi
if [ "$(job_status "$last")" = SAVEPOINT_DONE ]; then
  how="from the savepoint of job $last"; args=(-r "$last")
else
  # The engine no longer knows the job (it was restarted), or the job failed: use its last checkpoint.
  how="from the last checkpoint of job $last"; args=(--restore-with-checkpoint "$last")
fi

echo "resuming $how"
t=$(date +%s); step "resume the CDC job"
"$SEATUNNEL_HOME/bin/seatunnel.sh" --config "$OUT/cdc-sync.conf" "${args[@]}" --async \
  > "$OUT/cdc-resume.log" 2>&1 || { echo "FAILED, see $OUT/cdc-resume.log"; exit 1; }
for _ in $(seq 30); do [ -n "$(cdc_running_job)" ] && break; sleep 2; done
took "$t"
[ -n "$(cdc_running_job)" ] || { echo "FAILED: the job didn't start, see $SEATUNNEL_HOME/logs/" >&2; exit 1; }
cdc_running_job > "$CDC_JOB_FILE"
echo "job $(cdc_running_job) running"
