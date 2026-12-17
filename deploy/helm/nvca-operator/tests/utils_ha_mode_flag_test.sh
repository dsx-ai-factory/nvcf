#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The operator gets --nvca-utils-ha-mode only for a real HA mode. The default (none), an empty value and a null value
# render no flag, so the operator arguments match a chart without the setting.

set -euo pipefail

repo_root="$(cd "$(dirname "$0")/.." && pwd)"
chart="${repo_root}/nvca-operator"
tmp_dir="$(mktemp -d)"
test_service_key="test-service-key"

cleanup() {
  rm -rf "${tmp_dir}"
}
trap cleanup EXIT

fail() {
  echo "utils-ha-mode-flag: $*" >&2
  exit 1
}

render() {
  local name="$1"
  shift
  helm template nvca-operator "${chart}" \
    --set-string ngcConfig.serviceKey="${test_service_key}" \
    "$@" > "${tmp_dir}/${name}.yaml"
}

# operator_args writes the args of the operator container to ${tmp_dir}/<name>.args.json as a JSON array: the container
# named like its Deployment, not nvca-mirror. It fails unless exactly one such container exists and its arguments are a
# non-empty list, so an absent flag is never inferred from a failed extraction or from another container. The checks
# below read the list element by element, so a flag and its value merged into one multiline argument are not taken for
# two arguments.
operator_args() {
  local name="$1" count out="${tmp_dir}/$1.args.json"
  count="$(yq -r 'select(.kind == "Deployment") | .metadata.name as $n | .spec.template.spec.containers[] |
    select(.name == $n) | .name' "${tmp_dir}/${name}.yaml" | grep -c .)" || true
  [[ "${count}" == 1 ]] || fail "${name}: expected exactly one operator container, got ${count}"
  yq -o=json -I=0 'select(.kind == "Deployment") | .metadata.name as $n | .spec.template.spec.containers[] |
    select(.name == $n) | .args' "${tmp_dir}/${name}.yaml" > "${out}" || fail "${name}: cannot read the operator arguments"
  [[ "$(yq -p=json -oy 'tag' "${out}")" == '!!seq' ]] || fail "${name}: the operator arguments are not a list"
  [[ "$(yq -p=json -oy 'length' "${out}")" -gt 0 ]] || fail "${name}: the operator container has no arguments"
  printf '%s\n' "${out}"
}

# flag_count counts the arguments that mention the flag in any form: the bare flag, --nvca-utils-ha-mode=<value>, and
# a flag merged with its value into one argument.
flag_count() {
  yq -p=json -oy '[.[] | select(tag == "!!str" and test("--nvca-utils-ha-mode"))] | length' "$1"
}

assert_no_flag() {
  local name="$1" args
  args="$(operator_args "${name}")"
  [[ "$(flag_count "${args}")" == 0 ]] || fail "${name}: expected no --nvca-utils-ha-mode flag"
}

# assert_flag requires the flag as one argument of its own and the value as the next argument.
assert_flag() {
  local name="$1" want="$2" args count idx got
  args="$(operator_args "${name}")"
  count="$(flag_count "${args}")"
  [[ "${count}" == 1 ]] || fail "${name}: expected exactly one --nvca-utils-ha-mode flag, got ${count}"
  idx="$(yq -p=json -oy 'to_entries | .[] | select(.value == "--nvca-utils-ha-mode") | .key' "${args}")"
  [[ "${idx}" =~ ^[0-9]+$ ]] || fail "${name}: --nvca-utils-ha-mode is not an argument of its own"
  got="$(yq -p=json -oy ".[$((idx + 1))] // \"\"" "${args}")"
  [[ "${got}" == "${want}" ]] || fail "${name}: expected --nvca-utils-ha-mode ${want}, got '${got}'"
}

render default
assert_no_flag default

render none --set-string agent.utilsHAMode=none
assert_no_flag none

render empty --set-string agent.utilsHAMode=
assert_no_flag empty

printf 'agent:\n  utilsHAMode:\n' > "${tmp_dir}/null-values.yaml"
render null --values "${tmp_dir}/null-values.yaml"
assert_no_flag null

render preferred --set-string agent.utilsHAMode=preferred
assert_flag preferred preferred

render enforced --set-string agent.utilsHAMode=enforced
assert_flag enforced enforced

echo "utils-ha-mode-flag: all checks passed"
