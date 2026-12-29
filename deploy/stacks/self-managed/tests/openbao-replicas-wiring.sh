#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Test that openbao.server.ha.replicas in environments/<env>.yaml reaches the
# openbao-server release when highAvailability.mode is none only after
# openbao.applyReplicasInNonHA is set to the boolean true, so a small install
# can size the Raft cluster. Without that opt-in the value is ignored under
# none, as it was before the opt-in existed, so an existing environment renders
# exactly as before. With the opt-in, a value that is not a YAML integer from 1
# to 2147483647 fails the render. Under HA the value keeps its floor of 3 and
# the opt-in has no effect. With OpenBao disabled nothing is validated or
# forwarded under none, so a stale value cannot break the other releases that
# share global.yaml.gotmpl.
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

# 2. Set with the opt-in, mode none: the value reaches the chart, including 1.
for want in 1 2 3 5 2147483647; do
  printf 'highAvailability:\n  mode: none\nopenbao:\n  applyReplicasInNonHA: true\n  server:\n    ha:\n      replicas: %s\n' "$want" >"$environment_file"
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

# 4. Under none with the opt-in, an explicit value that is not a YAML integer from 1 to
# 2147483647 is rejected with a field-specific error, not ignored or passed to the chart.
for raw in '0' '-1' '"3"' '"0"' '""' 'null' '' 'true' 'false' 'abc' '1.5' '[1]' '{a: 1}' '99999999999999999999' '2147483648' '9223372036854775807'; do
  printf 'highAvailability:\n  mode: none\nopenbao:\n  applyReplicasInNonHA: true\n  server:\n    ha:\n      replicas: %s\n' "$raw" >"$environment_file"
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
  # The opt-in, even with a value of the wrong type, changes nothing while OpenBao is disabled.
  opt_in_line='  applyReplicasInNonHA: true'
  [[ $((stale_case % 3)) == 0 ]] && opt_in_line='  applyReplicasInNonHA: "yes"'
  [[ $((stale_case % 3)) == 1 ]] && opt_in_line=''
  printf 'highAvailability:\n  mode: none\nopenbao:\n  enabled: false\n%s\n  server:\n    ha:\n      replicas: %s\n' "$opt_in_line" "$raw" >"$environment_file"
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

# 7. Omitted and explicit true enablement behave the same: with the opt-in the value is
# validated and forwarded.
for enabled_line in '' '  enabled: true'; do
  label=omitted
  [[ -n "$enabled_line" ]] && label=true
  printf 'highAvailability:\n  mode: none\nopenbao:\n%s\n  applyReplicasInNonHA: true\n  server:\n    ha:\n      replicas: 1\n' "$enabled_line" >"$environment_file"
  values="$work_dir/enabled-$label.yaml"
  render_values "$values"
  assert_yaml_value "$values" '.openbao.server.ha.replicas' 1 "OpenBao enabled '$label', replicas 1"
  printf 'highAvailability:\n  mode: none\nopenbao:\n%s\n  applyReplicasInNonHA: true\n  server:\n    ha:\n      replicas: 0\n' "$enabled_line" >"$environment_file"
  if render_values "$work_dir/enabled-invalid.yaml" 2>"$work_dir/invalid.err"; then
    fail "OpenBao enabled '$label', replicas 0: expected the render to fail"
  fi
  grep -q 'openbao.server.ha.replicas must be a YAML integer' "$work_dir/invalid.err" ||
    fail "OpenBao enabled '$label', replicas 0: expected the field-specific error"
done

# 8. Backward compatibility: under none without the opt-in (absent, false or null) the
# replica value is ignored whatever it is, as it was before the opt-in existed. The
# openbao-server and NATS values equal the render without the value, so an environment
# that already carries a replica count does not resize its cluster or fail to render.
printf 'highAvailability:\n  mode: none\n' >"$environment_file"
render_values "$work_dir/nats-none-unset.yaml" nats
compat_case=0
for opt_in_line in '' '  applyReplicasInNonHA: false' '  applyReplicasInNonHA: null' '  applyReplicasInNonHA:'; do
  for raw in '1' '2' '3' '5' '0' '-1' '"3"' 'null' 'abc' '1.5' '[1]' '2147483648'; do
    compat_case=$((compat_case + 1))
    printf 'highAvailability:\n  mode: none\nopenbao:\n%s\n  server:\n    ha:\n      replicas: %s\n' "$opt_in_line" "$raw" >"$environment_file"
    values="$work_dir/compat-$compat_case.yaml"
    render_values "$values" || fail "no opt-in '$opt_in_line', replicas '$raw': the openbao-server render failed"
    cmp -s "$values" "$work_dir/none-unset.yaml" ||
      fail "no opt-in '$opt_in_line', replicas '$raw': the openbao-server values differ from the render without the value"
    render_values "$work_dir/compat-nats-$compat_case.yaml" nats ||
      fail "no opt-in '$opt_in_line', replicas '$raw': the NATS render failed"
    cmp -s "$work_dir/compat-nats-$compat_case.yaml" "$work_dir/nats-none-unset.yaml" ||
      fail "no opt-in '$opt_in_line', replicas '$raw': the NATS values differ from the render without the value"
  done
done

# 9. Only the boolean true opts in. Any other type is rejected with a field-specific
# error while OpenBao is enabled under none, so a quoted "true" is never taken as consent.
for raw in '"true"' '"false"' 'yes' '1' '0' '[true]' '{a: true}'; do
  printf 'highAvailability:\n  mode: none\nopenbao:\n  applyReplicasInNonHA: %s\n  server:\n    ha:\n      replicas: 1\n' "$raw" >"$environment_file"
  if render_values "$work_dir/opt-in-invalid.yaml" 2>"$work_dir/invalid.err"; then
    fail "applyReplicasInNonHA '$raw': expected the render to fail"
  fi
  grep -q 'openbao.applyReplicasInNonHA must be the boolean true or false' "$work_dir/invalid.err" ||
    fail "applyReplicasInNonHA '$raw': expected the field-specific error, got: $(tail -n 3 "$work_dir/invalid.err")"
done

# 10. The opt-in is a stack setting: it never reaches the chart values, and it has no effect
# under HA, where the floor of 3 and larger values stay as they are, even for a wrong type.
printf 'highAvailability:\n  mode: none\nopenbao:\n  applyReplicasInNonHA: true\n  server:\n    ha:\n      replicas: 1\n' >"$environment_file"
values="$work_dir/opt-in-leak.yaml"
render_values "$values"
if grep -q 'applyReplicasInNonHA' "$values"; then
  fail "applyReplicasInNonHA reached the openbao-server values"
fi
for mode in preferred enforced; do
  for pair in 1:3 5:5; do
    set_value="${pair%%:*}" want="${pair##*:}"
    printf 'highAvailability:\n  mode: %s\nopenbao:\n  server:\n    ha:\n      replicas: %s\n' "$mode" "$set_value" >"$environment_file"
    render_values "$work_dir/ha-plain.yaml"
    for opt_in in true false '"true"'; do
      printf 'highAvailability:\n  mode: %s\nopenbao:\n  applyReplicasInNonHA: %s\n  server:\n    ha:\n      replicas: %s\n' "$mode" "$opt_in" "$set_value" >"$environment_file"
      values="$work_dir/ha-opt-in.yaml"
      render_values "$values"
      cmp -s "$values" "$work_dir/ha-plain.yaml" ||
        fail "$mode, replicas $set_value, applyReplicasInNonHA $opt_in: the values differ from the render without the opt-in"
      assert_yaml_value "$values" '.openbao.server.ha.replicas' "$want" "$mode, replicas $set_value, applyReplicasInNonHA $opt_in"
    done
  done
done

# 11. With the opt-in and no replica value, the chart default stands.
printf 'highAvailability:\n  mode: none\nopenbao:\n  applyReplicasInNonHA: true\n' >"$environment_file"
values="$work_dir/opt-in-unset.yaml"
render_values "$values"
cmp -s "$values" "$work_dir/none-unset.yaml" || fail "opt-in without a replica value: the values differ from the default render"

# 12. The template default is also off: with the key removed from environments/base.yaml,
# as in an environment built on an older base file, the replica value is still ignored.
yq -i 'del(.openbao.applyReplicasInNonHA)' "$test_stack_dir/environments/base.yaml"
printf 'highAvailability:\n  mode: none\n' >"$environment_file"
render_values "$work_dir/no-base-key-unset.yaml"
printf 'highAvailability:\n  mode: none\nopenbao:\n  server:\n    ha:\n      replicas: 1\n' >"$environment_file"
values="$work_dir/no-base-key.yaml"
render_values "$values"
cmp -s "$values" "$work_dir/no-base-key-unset.yaml" ||
  fail "no applyReplicasInNonHA in base.yaml, replicas 1: the values differ from the render without the value"
assert_yaml_value "$values" '.openbao.server.ha.replicas' null "no applyReplicasInNonHA in base.yaml: replicas must not be emitted"

echo "openbao-replicas-wiring: OK"
