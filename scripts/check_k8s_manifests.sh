#!/usr/bin/env bash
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

set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
require_command kubeconform
require_command kube-linter

k8s_schemas=https://raw.githubusercontent.com/yannh/kubernetes-json-schema/e62c03bd5a52fd34ff6ac28d083e2a300e0ae7c1
crd_schemas=https://raw.githubusercontent.com/datreeio/CRDs-catalog/a5b3d7a6b882caf19bebcbf67daa70e1ad7dc934
schema_dir=$(mktemp -d)
trap 'rm -rf -- "$schema_dir"' EXIT

# kubeconform lowercases kinds for lookup, and the upstream CRD schemas accept any kind string.
register_crd() {
  local api_version=$1 kind=$2 resource
  resource=$(printf '%s' "$kind" | tr '[:upper:]' '[:lower:]')
  local schema_path="${api_version%/*}/${resource}_${api_version#*/}.json"
  mkdir -p "$schema_dir/${api_version%/*}"
  cat > "$schema_dir/$schema_path" <<EOF
{
  "properties": {"apiVersion": {"enum": ["$api_version"]}, "kind": {"enum": ["$kind"]}},
  "allOf": [{"\$ref": "$crd_schemas/$schema_path"}]
}
EOF
}

for kind in Kafka KafkaConnect KafkaNodePool KafkaTopic KafkaUser; do
  register_crd kafka.strimzi.io/v1beta2 "$kind"
done
register_crd keda.sh/v1alpha1 ScaledObject

if [[ $# -eq 0 ]]; then
  set -- "$ROOT_DIR/deploy/k8s"
fi
kubeconform -strict -summary -kubernetes-version 1.34.0 \
  -schema-location "$schema_dir/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" \
  -schema-location "$k8s_schemas/{{.NormalizedKubernetesVersion}}-standalone{{.StrictSuffix}}/{{.ResourceKind}}{{.KindSuffix}}.json" \
  "$@"
kube-linter lint "$@"
