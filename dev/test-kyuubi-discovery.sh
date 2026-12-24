#!/bin/bash
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

set -euo pipefail

chart="$(dirname "$0")/../charts/kyuubi"

# Upgrades with Spark Connect disabled must not silently drop Service filters.
check_old_key() {
  local key="$1" value="$2" output
  if output=$(helm template demo "$chart" -n adh -f - 2>&1 <<YAML
discovery:
  $key: $value
YAML
  ); then
    echo "Expected discovery.$key to fail rendering" >&2
    exit 1
  fi
  if ! grep -Fq "Move discovery.$key to discovery.kubernetes.$key" <<<"$output"; then
    echo "$output" >&2
    exit 1
  fi
}

check_old_key namespaces '[engines]'
check_old_key labelSelector 'app.apache.org/discovery,team=analytics'
check_old_key annotationPrefix 'demo.example.org/'

# The migrated values must work without an explicit mode.
rendered=$(helm template demo "$chart" -n adh -f - <<'YAML'
discovery:
  kubernetes:
    namespaces: [engines]
    labelSelector: app.apache.org/discovery,team=analytics
    annotationPrefix: demo.example.org/
YAML
)

conf=$(awk '$1 == "kyuubi-defaults.conf:" {print $2}' <<<"$rendered" | base64 -d)
grep -Fx 'kyuubi.plugin.kubernetes.namespaces=engines' <<<"$conf"
grep -Fx 'kyuubi.plugin.kubernetes.labelSelector=app.apache.org/discovery,team=analytics' <<<"$conf"
grep -Fx 'kyuubi.plugin.kubernetes.annotationPrefix=demo.example.org/' <<<"$conf"

for kind in Role RoleBinding; do
  namespace=$(awk -v kind="$kind" '/^kind:/ {matchKind = ($2 == kind)} matchKind && /^  namespace:/ {print $2}' <<<"$rendered")
  if [[ "$namespace" != engines ]]; then
    echo "Expected $kind in engines, got '$namespace'" >&2
    exit 1
  fi
done
