#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

chart_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work_dir="$(mktemp -d)"
trap 'rm -rf "${work_dir}"' EXIT

fail() {
  echo "resource-quantity-schema: $*" >&2
  exit 1
}

quantity_paths=(
  agent.resources.limits.cpu agent.resources.limits.memory
  agent.resources.requests.cpu agent.resources.requests.memory
  byoo.additionalResourceOverhead.cpu
  byoo.fluentbit.resources.limits.cpu byoo.fluentbit.resources.requests.cpu
  byoo.resources.limits.cpu byoo.resources.requests.cpu
  clusterValidator.resources.limits.cpu clusterValidator.resources.limits.memory
  clusterValidator.resources.requests.cpu clusterValidator.resources.requests.memory
  otelCollector.resources.limits.cpu otelCollector.resources.limits.memory
  otelCollector.resources.requests.cpu otelCollector.resources.requests.memory
  resources.limits.cpu resources.limits.memory
  resources.requests.cpu resources.requests.memory
  storage.internalPersistentStorage.hardResourceQuota.cpu
  storage.sharedStorage.server.resources.limits.cpu
  storage.sharedStorage.server.resources.requests.cpu
  storage.sharedStorage.taskData.storageCapacity utils.resources.cpu
  webhook.resources.limits.cpu webhook.resources.limits.memory
  webhook.resources.requests.cpu webhook.resources.requests.memory
)

render_with_quantity() {
  local chart="$1"
  local path="$2"
  local value="$3"
  local output="$4"
  local error_output="$5"
  local -a extra_args=()

  if [[ "${path}" == storage.internalPersistentStorage.hardResourceQuota.* ]]; then
    extra_args+=(--set-string storage.internalPersistentStorage.storageClassName=dummy)
  fi

  helm template nvca-operator "${chart}" \
    --namespace nvca-operator \
    --set generateImagePullSecret=false \
    --set imagePullSecretName=dummy \
    ${extra_args[@]+"${extra_args[@]}"} \
    --set-string "${path}=${value}" \
    >"${output}" 2>"${error_output}"
}

assert_accepts() {
  local chart="$1"
  local path="$2"
  local value="$3"

  if ! render_with_quantity "${chart}" "${path}" "${value}" \
    "${work_dir}/accepted.yaml" "${work_dir}/accepted.err"; then
    cat "${work_dir}/accepted.err" >&2
    fail "${chart} rejected valid quantity '${value}' for ${path}"
  fi
}

assert_rejects() {
  local chart="$1"
  local path="$2"
  local value="$3"

  if render_with_quantity "${chart}" "${path}" "${value}" \
    "${work_dir}/rejected.yaml" "${work_dir}/rejected.err"; then
    fail "${chart} accepted invalid quantity '${value}' for ${path}"
  fi
  grep -Fiq "does not match pattern" "${work_dir}/rejected.err" || {
    cat "${work_dir}/rejected.err" >&2
    fail "${chart} did not report schema validation for ${path}=${value}"
  }
}

assert_webhook_cpu_limit() {
  local chart="$1"
  local cpu="$2"
  local output="${work_dir}/webhook-${cpu}.yaml"
  local resources="${work_dir}/webhook-${cpu}.json"
  local -a extra_args=()

  if [[ "${cpu}" == null ]]; then
    extra_args+=(--set webhook.resources.limits.cpu=null)
  elif [[ "${cpu}" != absent ]]; then
    extra_args+=(--set-string "webhook.resources.limits.cpu=${cpu}")
  fi

  helm template nvca-operator "${chart}" \
    --namespace nvca-operator \
    --set generateImagePullSecret=false \
    --set imagePullSecretName=dummy \
    ${extra_args[@]+"${extra_args[@]}"} >"${output}"
  yq -o=json '
    select(.kind == "Deployment") |
    .spec.template.spec.containers[].env[] |
    select(.name == "WEBHOOK_RESOURCES_B64") |
    .value | @base64d | from_json' "${output}" >"${resources}"

  if [[ "${cpu}" == absent || "${cpu}" == null ]]; then
    yq -e '(.limits | has("cpu")) == false' "${resources}" >/dev/null ||
      fail "${cpu} webhook CPU limit was not omitted"
  else
    CPU="${cpu}" yq -e '(.limits | has("cpu")) and .limits.cpu == strenv(CPU)' \
      "${resources}" >/dev/null || fail "explicit webhook CPU limit ${cpu} changed"
  fi

  # Only CPU limits may change: retain memory, requests, and sibling containers.
  yq 'del(.limits.cpu)' "${resources}" >"${work_dir}/other-${cpu}.yaml"
  yq -o=json '
    select(.kind == "Deployment") |
    .spec.template.spec.containers[].env[] |
    select(.name == "AGENT_RESOURCES_B64" or .name == "OTEL_COLLECTOR_RESOURCES_B64")' \
    "${output}" >"${work_dir}/siblings-${cpu}.json"
  if [[ "${cpu}" != absent ]]; then
    diff -u "${work_dir}/other-absent.yaml" "${work_dir}/other-${cpu}.yaml"
    diff -u "${work_dir}/siblings-absent.json" "${work_dir}/siblings-${cpu}.json"
  fi
}

valid_quantities=(
  "0" "1" "01" "+1" "-1" "0.5" ".5" "1." "0.0001" "123.456789"
  "1n" "1u" "100m" "1k" "1M" "1G" "1T" "1P" "1E"
  "1Ki" "1Mi" "1Gi" "1.5Gi" "1Ti" "1Pi" "1Ei"
  "1e3" "1e+3" "1E+3" "1e-3"
)

invalid_quantities=(
  "notaquantity" "1K" "1ki" "1mi" "1MiB"
  "1e" "1E+" "1.2.3" "--1" "- 1" "1foo" "NaN" "Inf" " 1" "1 "
)

charts=("${chart_root}/nvca-operator")
for chart in "${charts[@]}"; do
  for path in "${quantity_paths[@]}"; do
    assert_accepts "${chart}" "${path}" "1"
    assert_rejects "${chart}" "${path}" "notaquantity"
  done

  for quantity in "${valid_quantities[@]}"; do
    assert_accepts "${chart}" byoo.resources.requests.cpu "${quantity}"
  done

  # Exercise each schema shape: explicit properties, additionalProperties,
  # and the optional quantity that deliberately accepts an empty string.
  assert_accepts "${chart}" resources.requests.cpu "250m"
  assert_accepts "${chart}" storage.internalPersistentStorage.hardResourceQuota.cpu "2"
  assert_accepts "${chart}" storage.sharedStorage.taskData.storageCapacity "10Gi"
  assert_accepts "${chart}" storage.sharedStorage.taskData.storageCapacity ""

  for quantity in "${invalid_quantities[@]}"; do
    assert_rejects "${chart}" byoo.resources.requests.cpu "${quantity}"
  done

  assert_rejects "${chart}" byoo.resources.requests.cpu ""
  assert_rejects "${chart}" resources.requests.cpu "notaquantity"
  assert_rejects "${chart}" storage.internalPersistentStorage.hardResourceQuota.cpu "notaquantity"
  assert_rejects "${chart}" storage.sharedStorage.taskData.storageCapacity "notaquantity"

  for cpu in absent null 0 400m; do
    assert_webhook_cpu_limit "${chart}" "${cpu}"
  done
done

echo "resource-quantity-schema: all checks passed"
