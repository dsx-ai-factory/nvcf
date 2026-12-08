#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# A stopping pod waits for invocations in flight, up to its termination grace
# period. The Deployment must take that period from the chart value.

set -euo pipefail

chart_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../nvcf-invocation-service" && pwd)"

actual="$(helm template invocation-service "$chart_root" \
  --namespace nvcf \
  --set-string invocation.image.registry=registry.example.test \
  --set-string invocation.image.repository=nvcf-invocation-service \
  --set invocation.terminationGracePeriodSeconds=600 |
  yq ea -r 'select(.kind == "Deployment") | .spec.template.spec.terminationGracePeriodSeconds' -)"
if [[ "$actual" != "600" ]]; then
  echo "termination_grace_test.sh: expected 600 from the chart value, got '$actual'" >&2
  exit 1
fi

echo "termination_grace_test.sh: Deployment uses invocation.terminationGracePeriodSeconds"
