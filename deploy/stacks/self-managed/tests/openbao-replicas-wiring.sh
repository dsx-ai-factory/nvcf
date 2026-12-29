#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Test that openbao.server.ha.replicas in environments/<env>.yaml reaches the
# openbao-server release when highAvailability.mode is none, so a small install
# can size the Raft cluster. Unset, nothing is emitted and the chart default
# stands. Under HA the value keeps its floor of 3. Under none an explicit value
# that is not a YAML integer from 1 to 2147483647 fails the render.
set -euo pipefail

stack_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work_dir="$(mktemp -d)"
test_stack_dir="$work_dir/self-managed"
environment_name="openbao-replicas-wiring-test"
environment_file="$test_stack_dir/environments/$environment_name.yaml"
trap 'rm -rf "$work_dir"' EXIT

fail() {
  echo "openbao-replicas-wiring: $*" >&2
  exit 1
}

mkdir -p "$test_stack_dir"
cp -R "$stack_dir"/. "$test_stack_dir"
printf '{}\n' >"$test_stack_dir/secrets/$environment_name-secrets.yaml"

render_values() {
  local output_file="$1"
  HELMFILE_ENV="$environment_name" \
    HELMFILE_CACHE_HOME="$work_dir/helmfile-cache" \
    helmfile \
      --file "$test_stack_dir/helmfile.d/01-dependencies.yaml.gotmpl" \
      --environment default \
      --state-values-set ingress.gatewayApi.controllerNamespace=envoy-gateway-system \
      --state-values-set ingress.gatewayApi.gateways.shared.name=shared-gw \
      --state-values-set ingress.gatewayApi.gateways.shared.namespace=envoy-gateway-system \
      --state-values-set ingress.gatewayApi.gateways.grpc.name=grpc-gw \
      --state-values-set ingress.gatewayApi.gateways.grpc.namespace=envoy-gateway-system \
      --selector name=openbao-server \
      write-values \
      --output-file-template "$output_file" >/dev/null
}

assert_yaml_value() {
  local input_file="$1" expression="$2" want="$3" label="$4" got
  got="$(yq -r "$expression" "$input_file")"
  [[ "$got" == "$want" ]] || fail "$label: expected $want, got ${got:-<none>}"
}

# 1. Unset, mode none: the chart default stands.
printf 'highAvailability:\n  mode: none\n' >"$environment_file"
values="$work_dir/none-unset.yaml"
render_values "$values"
assert_yaml_value "$values" '.openbao.server.ha.replicas' null "none, unset: replicas must not be emitted"

# 2. Set, mode none: the value reaches the chart, including 1.
for want in 1 2 3 5 2147483647; do
  printf 'highAvailability:\n  mode: none\nopenbao:\n  server:\n    ha:\n      replicas: %s\n' "$want" >"$environment_file"
  values="$work_dir/none-$want.yaml"
  render_values "$values"
  assert_yaml_value "$values" '.openbao.server.ha.replicas' "$want" "none, replicas $want"
  assert_yaml_value "$values" '.openbao.server.ha.enabled' null "none, replicas $want: ha.enabled must not be emitted"
done

# 3. Under HA the floor of 3 still holds and a larger value passes.
for pair in 1:3 5:5; do
  set_value="${pair%%:*}" want="${pair##*:}"
  printf 'highAvailability:\n  mode: preferred\nopenbao:\n  server:\n    ha:\n      replicas: %s\n' "$set_value" >"$environment_file"
  values="$work_dir/ha-$set_value.yaml"
  render_values "$values"
  assert_yaml_value "$values" '.openbao.server.ha.replicas' "$want" "preferred, replicas $set_value"
  assert_yaml_value "$values" '.openbao.server.ha.enabled' true "preferred, replicas $set_value: ha.enabled"
done

# 4. Under none, an explicit value that is not a YAML integer from 1 to 2147483647 is
# rejected with a field-specific error, not ignored or passed to the chart.
for raw in '0' '-1' '"3"' '"0"' '""' 'null' '' 'true' 'false' 'abc' '1.5' '[1]' '{a: 1}' '99999999999999999999' '2147483648' '9223372036854775807'; do
  printf 'highAvailability:\n  mode: none\nopenbao:\n  server:\n    ha:\n      replicas: %s\n' "$raw" >"$environment_file"
  if render_values "$work_dir/none-invalid.yaml" 2>"$work_dir/invalid.err"; then
    fail "none, replicas '$raw': expected the render to fail"
  fi
  grep -q 'openbao.server.ha.replicas must be a YAML integer from 1 to 2147483647' "$work_dir/invalid.err" ||
    fail "none, replicas '$raw': expected the field-specific error, got: $(tail -n 3 "$work_dir/invalid.err")"
done

# 5. HA modes keep their existing behaviour for these values: the floor of 3.
for mode in preferred enforced; do
  printf 'highAvailability:\n  mode: %s\nopenbao:\n  server:\n    ha:\n      replicas: 0\n' "$mode" >"$environment_file"
  values="$work_dir/ha-zero-$mode.yaml"
  render_values "$values"
  assert_yaml_value "$values" '.openbao.server.ha.replicas' 3 "$mode, replicas 0 keeps the floor"
done

echo "openbao-replicas-wiring: OK"
