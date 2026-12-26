#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

chart="$(cd "$(dirname "$0")/../nvca-operator" && pwd)"
tmp_dir="$(mktemp -d)"
test_service_key="test-service-key"

cleanup() {
  rm -rf "${tmp_dir}"
}
trap cleanup EXIT

assert_equal() {
  local expected="$1"
  local actual="$2"
  local description="$3"

  if [[ "${actual}" != "${expected}" ]]; then
    echo "expected ${description} to be ${expected}, got ${actual}" >&2
    exit 1
  fi
}

render_helm_managed() {
  local chart="$1"
  local output="$2"
  shift 2

  helm template nvca-operator "${chart}" \
    --set-string ngcConfig.serviceKey="${test_service_key}" \
    --set-string ngcConfig.clusterSource=helm-managed \
    --set-string clusterID=test-cluster-id \
    --set-string clusterName=test-cluster \
    --set-string ncaID=test-nca \
    --set-string helmManaged.cloudProvider=aws \
    --set-string helmManaged.clusterRegion=us-west-2 \
    --set-string helmManaged.clusterGroupID=test-cluster-group-id \
    --set-string helmManaged.clusterGroupName=test-cluster-group \
    --set-string helmManaged.nvcaVersion=3.0.4 \
    "$@" > "${output}"
}

default_manifest="${tmp_dir}/default_manifest.yaml"
disabled_manifest="${tmp_dir}/disabled_manifest.yaml"
helm_managed_manifest="${tmp_dir}/helm_managed_manifest.yaml"
helm_managed_disabled_manifest="${tmp_dir}/helm_managed_disabled_manifest.yaml"

assert_equal true "$(yq -r '.otelCollector.enabled' "${chart}/values.yaml")" \
  "otelCollector.enabled value"
assert_equal true "$(yq -r '.helmManaged.otelCollector.enabled' "${chart}/values.yaml")" \
  "helmManaged.otelCollector.enabled value"
assert_equal false "$(yq -r '.selfManaged.otelCollector.enabled' "${chart}/values.yaml")" \
  "selfManaged.otelCollector.enabled value"

assert_equal true "$(jq -r '.properties.otelCollector.properties.enabled.default' "${chart}/values.schema.json")" \
  "otelCollector.enabled schema default"
assert_equal true "$(jq -r '.properties.helmManaged.properties.otelCollector.properties.enabled.default' "${chart}/values.schema.json")" \
  "helmManaged.otelCollector.enabled schema default"
assert_equal false "$(jq -r '.properties.selfManaged.properties.otelCollector.properties.enabled.default' "${chart}/values.schema.json")" \
  "selfManaged.otelCollector.enabled schema default"

helm template nvca-operator "${chart}" \
  --set-string ngcConfig.serviceKey="${test_service_key}" > "${default_manifest}"
assert_equal true "$(
  yq -r 'select(.kind == "Deployment") |
    .spec.template.spec.containers[] |
    .env[] | select(.name == "OTEL_COLLECTOR_ENABLED") | .value' \
    "${default_manifest}"
)" "rendered operator collector default"

helm template nvca-operator "${chart}" \
  --set-string ngcConfig.serviceKey="${test_service_key}" \
  --set otelCollector.enabled=false > "${disabled_manifest}"
assert_equal false "$(
  yq -r 'select(.kind == "Deployment") |
    .spec.template.spec.containers[] |
    .env[] | select(.name == "OTEL_COLLECTOR_ENABLED") | .value' \
    "${disabled_manifest}"
)" "rendered operator collector override"

render_helm_managed "${chart}" "${helm_managed_manifest}"
helm_managed_config="$(
  yq -r 'select(.kind == "ConfigMap" and .metadata.name == "nvcfbackend-helm-managed") |
    .data."cluster-dto.yaml"' "${helm_managed_manifest}"
)"
assert_equal true "$(printf '%s\n' "${helm_managed_config}" | yq -r '.otelCollector.enabled')" \
  "rendered Helm-managed collector default"

render_helm_managed "${chart}" "${helm_managed_disabled_manifest}" \
  --set helmManaged.otelCollector.enabled=false
helm_managed_disabled_config="$(
  yq -r 'select(.kind == "ConfigMap" and .metadata.name == "nvcfbackend-helm-managed") |
    .data."cluster-dto.yaml"' "${helm_managed_disabled_manifest}"
)"
assert_equal false "$(printf '%s\n' "${helm_managed_disabled_config}" | yq -r '.otelCollector.enabled')" \
  "rendered Helm-managed collector override"

echo "NVCA OTel collector defaults: managed paths enabled, explicit disable honored, self-managed default unchanged"
