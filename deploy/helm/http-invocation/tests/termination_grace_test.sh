#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# A stopping pod waits for invocations in flight, up to its termination grace
# period. The Deployment must take that period from the chart value.

set -euo pipefail

chart_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../nvcf-invocation-service" && pwd)"

render() {
  helm template invocation-service "$chart_root" \
    --namespace nvcf \
    --set-string invocation.image.registry=registry.example.test \
    --set-string invocation.image.repository=nvcf-invocation-service "$@" |
    yq ea -r 'select(.kind == "Deployment") | .spec.template.spec.terminationGracePeriodSeconds' -
}

expected="$(yq -r '.invocation.terminationGracePeriodSeconds' "$chart_root/values.yaml")"
actual="$(render)"
if [[ "$actual" != "$expected" ]]; then
  echo "termination_grace_test.sh: expected default $expected, got '$actual'" >&2
  exit 1
fi

actual="$(render --set invocation.terminationGracePeriodSeconds=600)"
if [[ "$actual" != "600" ]]; then
  echo "termination_grace_test.sh: expected override 600, got '$actual'" >&2
  exit 1
fi

echo "termination_grace_test.sh: Deployment uses invocation.terminationGracePeriodSeconds"
