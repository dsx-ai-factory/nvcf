#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

stack_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work_dir="$(mktemp -d)"
trap 'rm -rf "$work_dir"' EXIT
fail() { echo "state-metrics-published-network-policy: $*" >&2; exit 1; }

: "${NVCF_PUBLISHED_CHART_REGISTRY:?NVCF_PUBLISHED_CHART_REGISTRY is required}"
: "${NVCF_PUBLISHED_CHART_REPOSITORY:?NVCF_PUBLISHED_CHART_REPOSITORY is required}"

chart_version="$(awk '
  $1 == "-" && $2 == "name:" { release = $3 }
  release == "state-metrics" && $1 == "version:" { print $2; exit }
' "$stack_dir/helmfile.d/03-observability.yaml.gotmpl")"
test -n "$chart_version" || fail "could not read the state-metrics chart version from the Helmfile"

registry="${NVCF_PUBLISHED_CHART_REGISTRY%/}"
repository="${NVCF_PUBLISHED_CHART_REPOSITORY#/}"
repository="${repository%/}"
helm pull "oci://$registry/$repository/helm-nvcf-state-metrics" \
  --version "$chart_version" --destination "$work_dir" ||
  fail "could not download the pinned state-metrics chart $chart_version"

chart="$work_dir/helm-nvcf-state-metrics-$chart_version.tgz"
test -f "$chart" || fail "download did not create the pinned chart archive"
metadata="$(helm show chart "$chart")"
test "$(printf '%s\n' "$metadata" | yq -r '.version')" = "$chart_version" ||
  fail "downloaded chart version does not match the Helmfile pin"
test "$(printf '%s\n' "$metadata" | yq -r '.name')" = helm-nvcf-state-metrics ||
  fail "downloaded archive is not the state-metrics chart"

NVCF_STATE_METRICS_CHART="$chart" "$stack_dir/tests/state-metrics-network-policy.sh"
