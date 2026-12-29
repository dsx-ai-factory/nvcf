#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Test that openbao.server.ha.replicas in environments/<env>.yaml reaches the
# openbao-server release when highAvailability.mode is none, so a small install
# can size the Raft cluster. Unset, nothing is emitted and the chart default
# stands. Under HA the value keeps its floor of 3. Under none an explicit value
# that is not a YAML integer from 1 to 2147483647 fails the render. With OpenBao
# disabled the value is not validated or forwarded under none, so a stale one
# cannot break the other releases that share global.yaml.gotmpl.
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
  local output_file="$1" selector="${2:-openbao-server}"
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
      --selector "name=$selector" \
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
for mode in preferred enforced; do
  for pair in 1:3 5:5; do
    set_value="${pair%%:*}" want="${pair##*:}"
    printf 'highAvailability:\n  mode: %s\nopenbao:\n  server:\n    ha:\n      replicas: %s\n' "$mode" "$set_value" >"$environment_file"
    values="$work_dir/ha-$mode-$set_value.yaml"
    render_values "$values"
    assert_yaml_value "$values" '.openbao.server.ha.replicas' "$want" "$mode, replicas $set_value"
    assert_yaml_value "$values" '.openbao.server.ha.enabled' true "$mode, replicas $set_value: ha.enabled"
  done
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

# 6. OpenBao disabled (openbao.enabled false): the replica count is not validated or
# forwarded, so a stale value, valid or not, must not fail or change the NATS release,
# which renders the same global values. NATS must still get nonempty values, identical
# to the render without the value.
printf 'highAvailability:\n  mode: none\nopenbao:\n  enabled: false\n' >"$environment_file"
render_values "$work_dir/nats-disabled-unset.yaml" nats
[[ -s "$work_dir/nats-disabled-unset.yaml" ]] || fail "disabled, unset: the NATS values are empty"
stale_case=0
for raw in '0' '-1' '"3"' 'null' 'abc' '1.5' '[1]' '2147483648' '5'; do
  stale_case=$((stale_case + 1))
  printf 'highAvailability:\n  mode: none\nopenbao:\n  enabled: false\n  server:\n    ha:\n      replicas: %s\n' "$raw" >"$environment_file"
  values="$work_dir/nats-disabled-stale-$stale_case.yaml"
  render_values "$values" nats || fail "OpenBao disabled, stale replicas '$raw': the NATS render failed"
  [[ -s "$values" ]] || fail "OpenBao disabled, stale replicas '$raw': the NATS values are empty"
  cmp -s "$values" "$work_dir/nats-disabled-unset.yaml" ||
    fail "OpenBao disabled, stale replicas '$raw': the NATS values differ from the render without the value"
  assert_yaml_value "$values" '.openbao.server.ha.replicas' null "OpenBao disabled, replicas '$raw': replicas must not be emitted"
done

# The release condition selects OpenBao only for a boolean true, so any other value of
# openbao.enabled is treated as disabled here too.
for enabled_value in '"false"' '"true"' 'no' '1' 'null'; do
  printf 'highAvailability:\n  mode: none\nopenbao:\n  enabled: %s\n  server:\n    ha:\n      replicas: 0\n' "$enabled_value" >"$environment_file"
  render_values "$work_dir/nats-nonbool.yaml" nats ||
    fail "openbao.enabled $enabled_value, stale replicas 0: the NATS render failed"
done

# Under HA the floor of 3 is still emitted when OpenBao is disabled, as before.
printf 'highAvailability:\n  mode: preferred\nopenbao:\n  enabled: false\n  server:\n    ha:\n      replicas: 0\n' >"$environment_file"
values="$work_dir/nats-disabled-ha.yaml"
render_values "$values" nats
assert_yaml_value "$values" '.openbao.server.ha.enabled' true "preferred, OpenBao disabled: ha.enabled"
assert_yaml_value "$values" '.openbao.server.ha.replicas' 3 "preferred, OpenBao disabled: replicas keeps the floor"

# 7. Omitted and explicit true enablement behave the same: the value is validated and forwarded.
for enabled_line in '' '  enabled: true'; do
  label=omitted
  [[ -n "$enabled_line" ]] && label=true
  printf 'highAvailability:\n  mode: none\nopenbao:\n%s\n  server:\n    ha:\n      replicas: 1\n' "$enabled_line" >"$environment_file"
  values="$work_dir/enabled-$label.yaml"
  render_values "$values"
  assert_yaml_value "$values" '.openbao.server.ha.replicas' 1 "OpenBao enabled '$label', replicas 1"
  printf 'highAvailability:\n  mode: none\nopenbao:\n%s\n  server:\n    ha:\n      replicas: 0\n' "$enabled_line" >"$environment_file"
  if render_values "$work_dir/enabled-invalid.yaml" 2>"$work_dir/invalid.err"; then
    fail "OpenBao enabled '$label', replicas 0: expected the render to fail"
  fi
  grep -q 'openbao.server.ha.replicas must be a YAML integer' "$work_dir/invalid.err" ||
    fail "OpenBao enabled '$label', replicas 0: expected the field-specific error"
done

echo "openbao-replicas-wiring: OK"
