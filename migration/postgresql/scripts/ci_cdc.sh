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
set -euo pipefail
. scripts/lib.sh

account=${1:?seeded savings account required}
[[ $account =~ ^[0-9]+$ ]]
deposit() {
  python3 -I scripts/ci_seed.py --deposit "$account"
}

wait_balance() {
  for _ in {1..180}; do
    if [[ $(pg -Atc "SELECT account_balance_derived = $1 FROM m_savings_account WHERE id = $account") == t ]]; then
      return
    fi
    sleep 2
  done
  echo "CDC did not replicate balance $1" >&2
  exit 1
}

engine_pid() {
  local pid
  pid=$(pgrep -x -f '.* org\.apache\.seatunnel\.core\.starter\.seatunnel\.SeaTunnelServer( .*)?')
  [[ $pid =~ ^[0-9]+$ && $(readlink "/proc/$pid/cwd") == "$PWD" ]] || exit 1
  echo "$pid"
}

scripts/cdc_start.sh
deposit
wait_balance 124.45
job=$(cat "$CDC_JOB_FILE")
[[ $job =~ ^[0-9]+$ ]]
checkpoint=
for _ in {1..90}; do
  checkpoint=$(find "data/seatunnel/checkpoints/$job" -type f -name "*.ser" -size +0c -print -quit 2>/dev/null || true)
  [[ -z $checkpoint ]] || break
  sleep 2
done
[[ -n $checkpoint && $(cdc_running_job) == "$job" ]]
kill -KILL "$(engine_pid)"
deposit
scripts/cdc_resume.sh
wait_balance 125.45
deposit
wait_balance 126.45
docker compose stop fineract-mariadb
scripts/cdc_cutover.sh
kill -TERM "$(engine_pid)"

python3 -I scripts/snapshot.py --server source --database "$DB" --out out/before
python3 -I scripts/snapshot.py --server target --database "$DB" --out out/after
python3 -I scripts/compare.py out/before out/after --report out/reconciliation.md

scripts/rollback_to_mariadb.sh "${DB}_rollback"
python3 -I scripts/snapshot.py --server source --database "${DB}_rollback" --out out/rollback/target
python3 -I scripts/compare.py out/after out/rollback/target --report out/rollback/reconciliation.md
