# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser(description="Refresh the disposable BI warehouse after a replay checkpoint.")
    parser.add_argument("stage")
    args = parser.parse_args()
    event = json.load(sys.stdin)
    if event["stage"] != args.stage:
        parser.error("Refresh stage does not match the replay event")
    source_id = event["ids"]["source_id"]
    root = Path(__file__).resolve().parents[2]
    mode = "backfill" if args.stage == "disbursement" else "incremental"
    result = subprocess.run(
        [sys.executable, "-m", "extractor.cli", mode, "--source-id", source_id],
        cwd=root,
        capture_output=True,
        text=True,
        check=True,
    )
    rows = json.loads(result.stdout)
    if not any(row["source_id"] == source_id and row["status"] == "success" for row in rows):
        raise SystemExit("Extraction did not complete for the selected source")
    dbt = Path(sys.executable).with_name("dbt")
    subprocess.run(
        [str(dbt), "build", "--project-dir", str(root / "dbt"), "--profiles-dir", str(root / "dbt")],
        cwd=root,
        check=True,
    )


if __name__ == "__main__":
    main()
