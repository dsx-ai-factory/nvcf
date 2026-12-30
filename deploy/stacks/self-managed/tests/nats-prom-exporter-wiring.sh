#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
# Verifies that nats.promExporter in environments/<env>.yaml reaches the NATS
# release as a whole map and that nothing is rendered when it is unset.

set -euo pipefail

stack_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work_dir="$(mktemp -d)"
test_stack_dir="$work_dir/self-managed"
environment_name="nats-prom-exporter-wiring-test"
environment_file="$test_stack_dir/environments/$environment_name.yaml"
secrets_file="$test_stack_dir/secrets/$environment_name-secrets.yaml"
values_file="$work_dir/nats-values.yaml"
trap 'rm -rf "$work_dir"' EXIT

fail() {
  echo "nats-prom-exporter-wiring: $*" >&2
  exit 1
}

mkdir -p "$test_stack_dir"
cp -R "$stack_dir"/. "$test_stack_dir"
printf '{}\n' >"$secrets_file"

write_values() {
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
      --selector name=nats \
      write-values \
      --output-file-template "$values_file" >/dev/null
}

cat >"$environment_file" <<'EOF2'
global:
  image:
    registry: nvcr.io
    repository: nvidia/nvcf
nats:
  enabled: true
EOF2

write_values

exporter="$(yq -r '.nats.promExporter' "$values_file")"
[[ "$exporter" == "null" ]] ||
  fail "expected no promExporter block when unset, got ${exporter:-<none>}"

cat >"$environment_file" <<'EOF2'
global:
  image:
    registry: nvcr.io
    repository: nvidia/nvcf
nats:
  enabled: true
  promExporter:
    enabled: true
    image:
      digest: sha256:0000000000000000000000000000000000000000000000000000000000000000
    merge:
      securityContext:
        runAsNonRoot: true
        runAsUser: 65534
EOF2

write_values

enabled="$(yq -r '.nats.promExporter.enabled' "$values_file")"
[[ "$enabled" == "true" ]] ||
  fail "expected promExporter.enabled true, got ${enabled:-<none>}"

digest="$(yq -r '.nats.promExporter.image.digest' "$values_file")"
[[ "$digest" == sha256:0000* ]] ||
  fail "expected the image digest to reach the NATS release, got ${digest:-<none>}"

run_as_user="$(yq -r '.nats.promExporter.merge.securityContext.runAsUser' "$values_file")"
[[ "$run_as_user" == "65534" ]] ||
  fail "expected container securityContext runAsUser 65534, got ${run_as_user:-<none>}"

cat >"$environment_file" <<'EOF2'
global:
  image:
    registry: nvcr.io
    repository: nvidia/nvcf
nats:
  enabled: true
  promExporter:
    enabled: false
EOF2

write_values

enabled="$(yq -r '.nats.promExporter.enabled' "$values_file")"
[[ "$enabled" == "false" ]] ||
  fail "expected promExporter.enabled false to be forwarded, got ${enabled:-<none>}"

echo "nats-prom-exporter-wiring: OK"
