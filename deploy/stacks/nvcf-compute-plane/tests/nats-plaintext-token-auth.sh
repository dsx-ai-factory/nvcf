#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# Test how the NATS token transport settings reach the nvca-operator values.
# A value under global.nvcaOperator.selfManaged in the environment wins when it
# is set, including false. When the environment leaves it unset, the value from
# the registration values file applies. natsRequireSecureTokenTransport: true
# fails the render while the stack pins NVCA releases that ignore it.

set -euo pipefail

stack_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work_dir="$(mktemp -d)"
cluster_name="nats-plaintext"
trap 'rm -rf "${work_dir}"' EXIT

fail() {
  echo "nats-plaintext-token-auth: $*" >&2
  exit 1
}

# A copy of the stack that pins a newer NVCA Operator chart, standing in for
# the first release that carries natsRequireSecureTokenTransport.
newer_stack="${work_dir}/newer-stack"
mkdir -p "${newer_stack}"
cp -R "${stack_dir}/helmfile.d" "${stack_dir}/environments" "${stack_dir}/global.yaml.gotmpl" "${newer_stack}/"
current_chart="$(grep -A1 'chart: nvcf/helm-nvca-operator' "${stack_dir}/helmfile.d/02-nvca.yaml.gotmpl" |
  sed -n 's/^ *version: *//p')"
test -n "${current_chart}" || fail "could not read the nvca-operator chart pin"
newer_chart="$(awk -F. -v OFS=. '{ $3 = $3 + 1; print }' <<<"${current_chart}")"
sed -i.bak "/chart: nvcf\/helm-nvca-operator/{n;s/version: .*/version: ${newer_chart}/;}" \
  "${newer_stack}/helmfile.d/02-nvca.yaml.gotmpl"
rm -f "${newer_stack}/helmfile.d/02-nvca.yaml.gotmpl.bak"
grep -q "version: ${newer_chart}" "${newer_stack}/helmfile.d/02-nvca.yaml.gotmpl" ||
  fail "could not raise the chart pin in the test copy"
current_nvca="$(yq -r '.global.nvcaOperator.selfManaged.nvcaVersion' "${stack_dir}/environments/base.yaml")"
newer_nvca="$(awk -F. -v OFS=. '{ $3 = $3 + 1; print }' <<<"${current_nvca}")"

# write_registration KEY VALUE writes registration values that set
# selfManaged.KEY to VALUE, or leave it out when VALUE is empty.
write_registration() {
  local key="$1" value="$2"
  {
    printf '%s\n' \
      "clusterName: ${cluster_name}" \
      'clusterID: fixture-cluster-id' \
      'clusterGroupID: fixture-cluster-group-id' \
      'selfManaged:' \
      '  natsURL: nats://nats.example.invalid:4222'
    if [[ -n "${value}" ]]; then
      printf '  %s: %s\n' "${key}" "${value}"
    fi
  } >"${work_dir}/${cluster_name}-register-values.yaml"
}

# render STACK [helmfile args...] writes the rendered nvca-operator values.
render() {
  local stack="$1"
  shift
  HELMFILE_ENV=base \
    CLUSTER_NAME="${cluster_name}" \
    NCA_ID=fixture-nca \
    OUTPUT_DIR="${work_dir}" \
    helmfile \
      --file "${stack}/helmfile.d/02-nvca.yaml.gotmpl" \
      --environment default \
      "$@" \
      --selector name=nvca-operator \
      write-values \
      --output-file-template "${work_dir}/values.yaml" >"${work_dir}/render.log" 2>&1
}

# expect KEY REGISTRATION_VALUE ENVIRONMENT_VALUE WANT
expect() {
  local key="$1" registration="$2" environment="$3" want="$4"
  local args=(--state-values-set "global.nvcaOperator.selfManaged.nvcaVersion=${newer_nvca}")
  write_registration "${key}" "${registration}"
  if [[ -n "${environment}" ]]; then
    args+=(--state-values-set "global.nvcaOperator.selfManaged.${key}=${environment}")
  fi
  render "${newer_stack}" "${args[@]}" || {
    cat "${work_dir}/render.log" >&2
    fail "${key}: registration=${registration:-unset} environment=${environment:-unset}: render failed"
  }
  local got
  got="$(yq -r ".selfManaged.${key}" "${work_dir}/values.yaml")"
  test "${got}" = "${want}" ||
    fail "${key}: registration=${registration:-unset} environment=${environment:-unset}: want ${want}, got ${got}"
}

for key in natsAllowPlaintextTokenAuth natsRequireSecureTokenTransport; do
  # The environment leaves the setting unset, so registration values apply.
  expect "${key}" true "" true
  expect "${key}" false "" false
  expect "${key}" "" "" null
  # An environment value wins over the registration values.
  expect "${key}" true false false
  expect "${key}" false true true
  expect "${key}" "" true true
done

# expect_gate STACK REGISTRATION_VALUE ENVIRONMENT_VALUE NVCA_VERSION WANT
# renders with natsRequireSecureTokenTransport from the given sources and
# checks whether the render passes or fails on the release pin.
expect_gate() {
  local stack="$1" registration="$2" environment="$3" nvca="$4" want="$5"
  local key=natsRequireSecureTokenTransport
  local args=()
  write_registration "${key}" "${registration}"
  if [[ -n "${environment}" ]]; then
    args+=(--state-values-set "global.nvcaOperator.selfManaged.${key}=${environment}")
  fi
  if [[ -n "${nvca}" ]]; then
    args+=(--state-values-set "global.nvcaOperator.selfManaged.nvcaVersion=${nvca}")
  fi
  local case="stack=$(basename "${stack}") registration=${registration:-unset} environment=${environment:-unset} nvca=${nvca:-pinned}"
  if render "${stack}" ${args[@]+"${args[@]}"}; then
    test "${want}" = pass || fail "${case}: render must fail on the release pin"
  else
    test "${want}" = fail || {
      cat "${work_dir}/render.log" >&2
      fail "${case}: render must pass"
    }
    grep -q "natsRequireSecureTokenTransport is true, but this stack pins NVCA Operator chart" \
      "${work_dir}/render.log" || {
      cat "${work_dir}/render.log" >&2
      fail "${case}: render failed without the release pin message"
    }
  fi
}

# The pinned releases ignore the setting, so requiring it fails the render.
expect_gate "${stack_dir}" "" true "" fail
expect_gate "${stack_dir}" true "" "" fail
expect_gate "${stack_dir}" true false "" pass
expect_gate "${stack_dir}" "" "" "" pass
expect_gate "${stack_dir}" "" false "" pass
# A newer chart alone is not enough; NVCA must be newer too.
expect_gate "${newer_stack}" "" true "" fail
expect_gate "${newer_stack}" "" true "${newer_nvca}" pass

echo "nats-plaintext-token-auth: ok"
