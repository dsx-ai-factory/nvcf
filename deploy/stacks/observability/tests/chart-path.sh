#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Each third-party release installs from a local chart archive when its
# chartPath is set, and from its chart repository otherwise. A local chart adds
# no repository and takes no version.
set -euo pipefail

stack_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work_dir="$(mktemp -d)"
trap 'rm -rf "$work_dir"' EXIT

fail() {
  echo "chart-path: $*" >&2
  exit 1
}

for command in helm helmfile yq jq; do
  command -v "$command" >/dev/null 2>&1 || fail "$command is required"
done

helmfile_args=(
  --file "$stack_dir/helmfile.d/01-observability.yaml.gotmpl"
  --environment default
  --state-values-set observability.profile=control
)

# One scratch chart per release, packaged as an archive.
mkdir -p "$work_dir/charts"
make_archive() {
  local name="$1" source="$work_dir/src/$1"
  mkdir -p "$source/templates"
  printf 'apiVersion: v2\nname: %s\nversion: 9.9.9\n' "$name" >"$source/Chart.yaml"
  printf 'apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: local-%s\n' "$name" \
    >"$source/templates/marker.yaml"
  helm package "$source" --destination "$work_dir/charts" >/dev/null
}
make_archive prometheus-operator-crds
make_archive opentelemetry-operator
make_archive victoria-metrics-single
crds_chart="$work_dir/charts/prometheus-operator-crds-9.9.9.tgz"
otel_chart="$work_dir/charts/opentelemetry-operator-9.9.9.tgz"
vm_chart="$work_dir/charts/victoria-metrics-single-9.9.9.tgz"

# release_field <field> <release> [helmfile args]: one field of one release.
release_field() {
  local field="$1" release="$2"
  shift 2
  HELMFILE_ENV=local helmfile "${helmfile_args[@]}" "$@" \
    list --skip-charts --output json |
    jq -r --arg r "$release" --arg f "$field" '.[] | select(.name == $r) | .[$f]'
}

# repositories [helmfile args]: the declared repository names, sorted.
repositories() {
  HELMFILE_ENV=local helmfile "${helmfile_args[@]}" "$@" build |
    yq -r '.repositories[].name' | sort | paste -sd, -
}

expect() {
  [[ "$2" == "$3" ]] || fail "$1: expected '$3', got '$2'"
}

default_repositories="nvcf,open-telemetry,prometheus-community,victoria-metrics"

# Default: every release uses its repository chart and version.
expect "default prometheus-operator-crds chart" \
  "$(release_field chart prometheus-operator-crds)" \
  "prometheus-community/prometheus-operator-crds"
expect "default opentelemetry-operator chart" \
  "$(release_field chart opentelemetry-operator)" \
  "open-telemetry/opentelemetry-operator"
expect "default victoria-metrics chart" \
  "$(release_field chart victoria-metrics)" \
  "victoria-metrics/victoria-metrics-single"
for release in prometheus-operator-crds opentelemetry-operator victoria-metrics; do
  [[ -n "$(release_field version "$release")" ]] || fail "default $release has no version"
done
expect "default repositories" "$(repositories)" "$default_repositories"

# Each chartPath changes only its own release and repository.
crds_args=(--state-values-set-string "prometheusOperatorCrds.chartPath=$crds_chart")
otel_args=(--state-values-set-string "opentelemetryOperator.chartPath=$otel_chart")
vm_args=(--state-values-set-string "victoriaMetrics.chartPath=$vm_chart")

expect "crds chartPath chart" "$(release_field chart prometheus-operator-crds "${crds_args[@]}")" "$crds_chart"
expect "crds chartPath version" "$(release_field version prometheus-operator-crds "${crds_args[@]}")" ""
expect "crds chartPath leaves otel chart" \
  "$(release_field chart opentelemetry-operator "${crds_args[@]}")" "open-telemetry/opentelemetry-operator"
expect "crds chartPath repositories" "$(repositories "${crds_args[@]}")" "nvcf,open-telemetry,victoria-metrics"

expect "otel chartPath chart" "$(release_field chart opentelemetry-operator "${otel_args[@]}")" "$otel_chart"
expect "otel chartPath version" "$(release_field version opentelemetry-operator "${otel_args[@]}")" ""
expect "otel chartPath leaves victoria chart" \
  "$(release_field chart victoria-metrics "${otel_args[@]}")" "victoria-metrics/victoria-metrics-single"
expect "otel chartPath repositories" "$(repositories "${otel_args[@]}")" "nvcf,prometheus-community,victoria-metrics"

expect "victoria chartPath chart" "$(release_field chart victoria-metrics "${vm_args[@]}")" "$vm_chart"
expect "victoria chartPath version" "$(release_field version victoria-metrics "${vm_args[@]}")" ""
expect "victoria chartPath leaves crds chart" \
  "$(release_field chart prometheus-operator-crds "${vm_args[@]}")" "prometheus-community/prometheus-operator-crds"
expect "victoria chartPath repositories" "$(repositories "${vm_args[@]}")" "nvcf,open-telemetry,prometheus-community"

# All three local: only the NVCF repository remains, and the archives render.
all_args=("${crds_args[@]}" "${otel_args[@]}" "${vm_args[@]}")
expect "all chartPath repositories" "$(repositories "${all_args[@]}")" "nvcf"
for pair in prometheus-operator-crds:prometheus-operator-crds opentelemetry-operator:opentelemetry-operator victoria-metrics:victoria-metrics-single; do
  release="${pair%%:*}"
  chart="${pair##*:}"
  rendered="$(HELMFILE_ENV=local helmfile "${helmfile_args[@]}" "${all_args[@]}" \
    --selector "name=$release" template --skip-deps)" || fail "template failed for $release"
  grep -q "name: local-$chart" <<<"$rendered" || fail "$release did not render the local archive"
done

# A chartPath that is not a string fails the render.
printf 'victoriaMetrics:\n  chartPath: 7\n' >"$work_dir/not-string.yaml"
if output="$(HELMFILE_ENV=local helmfile "${helmfile_args[@]}" \
  --state-values-file "$work_dir/not-string.yaml" list --skip-charts 2>&1)"; then
  fail "a non-string chartPath rendered"
fi
grep -q "victoriaMetrics.chartPath must be a string" <<<"$output" ||
  fail "unexpected failure for a non-string chartPath: $output"

echo "chart-path: ok"
