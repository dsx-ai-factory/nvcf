#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
chart="$repo_root/deploy/helm/nats-auth-callout"
limit=63

fail() {
  echo "nats-auth-callout-metrics-service-name: $*" >&2
  exit 1
}

# render <release> [extra --set args...]
render() {
  local release="$1"
  shift
  helm template "$release" "$chart" \
    --set metrics.enabled=true \
    --set dashboard.enabled=true \
    "$@" ||
    fail "helm template failed for release $release"
}

# check <case> <release> [extra --set args...]
check() {
  local name="$1"
  shift
  local manifests service_names metrics_name primary_name service_name
  manifests="$(render "$@")"

  service_names="$(printf '%s\n' "$manifests" | yq -r 'select(.kind == "Service") | .metadata.name')"
  test -n "$service_names" || fail "$name: no Service rendered"
  while IFS= read -r service_name; do
    test "${#service_name}" -le "$limit" ||
      fail "$name: Service $service_name is ${#service_name} characters, over $limit"
  done <<<"$service_names"

  metrics_name="$(printf '%s\n' "$manifests" |
    yq -r 'select(.kind == "Service" and .metadata.labels."app.kubernetes.io/component" == "metrics") | .metadata.name')"
  test -n "$metrics_name" || fail "$name: metrics Service not rendered"

  primary_name="$(printf '%s\n' "$manifests" |
    yq -r 'select(.kind == "Service" and .metadata.labels."app.kubernetes.io/component" != "metrics") | .metadata.name')"
  test "$primary_name" != "$metrics_name" ||
    fail "$name: the primary and metrics Services share the name $metrics_name"
  test "$(printf '%s\n' "$service_names" | sort | uniq -d)" = "" ||
    fail "$name: duplicate Service names"

  # The dashboard selects on the Prometheus job label, which is the Service name.
  # The line numbers are unneeded: only the set of job values matters.
  local jobs
  jobs="$(printf '%s\n' "$manifests" | grep -o 'job=\\"[^\\]*\\"' | sort -u)"
  test "$jobs" = "job=\\\"$metrics_name\\\"" ||
    fail "$name: dashboard job selectors are [$jobs], expected only the metrics Service $metrics_name"

  echo "nats-auth-callout-metrics-service-name: $name ok ($metrics_name, ${#metrics_name} characters)"
}

# The self-managed stack's release name: the full name is 61 characters.
check "stack release name" nats-auth-callout-service

http_queries="$(render nats-auth-callout-service |
  yq -r 'select(.kind == "ConfigMap" and .data."dashboard.json") | .data."dashboard.json"' |
  jq -r '.panels[].targets[]?.expr')"
for metric in requests_total request_duration_seconds_sum request_duration_seconds_count request_duration_seconds_bucket; do
  grep -Fq "rate(${metric}{" <<<"$http_queries" || fail "dashboard missing HTTP metric $metric"
done
if grep -Fq 'gin_' <<<"$http_queries"; then
  fail "dashboard queries use a gin_ prefix the HTTP router does not export"
fi

# A full name already at the 63-character limit.
check "full name at the limit" nats-auth-callout-service \
  --set fullnameOverride=nats-auth-callout-service-with-a-long-name-padding-padding-12345

# A dash at the 46th character, where the cut lands, must not leave a trailing dash.
check "truncation on a dash" nats-auth-callout-service \
  --set "fullnameOverride=$(printf "a%.0s" {1..45})-bbbbbbbbbbbbbbbb"

# Names that already fit keep the original <fullname>-metrics form.
short_name="$(render short-release | yq -r 'select(.kind == "Service" and .metadata.labels."app.kubernetes.io/component" == "metrics") | .metadata.name')"
test "$short_name" = "short-release-helm-nvcf-nats-auth-callout-service-metrics" ||
  fail "short release: metrics Service is $short_name, expected short-release-helm-nvcf-nats-auth-callout-service-metrics"
echo "nats-auth-callout-metrics-service-name: short release name unchanged ok"

# fullnameOverride lengths around the 55-character cut, and the exact collision
# case: 55 characters followed by -metrics is a valid 63-character primary name.
pad() { printf 'a%.0s' $(seq 1 "$1"); }
for n in 54 55 56 62 63; do
  check "fullname of $n characters" nats-auth-callout-service --set "fullnameOverride=$(pad "$n")"
done
check "primary name already ends in -metrics" nats-auth-callout-service --set "fullnameOverride=$(pad 55)-metrics"
check "short primary name ends in -metrics" nats-auth-callout-service --set "fullnameOverride=app-metrics"

# Two long names that share their first 46 characters must not share a metrics name.
metrics_name_of() {
  render "${release:-x}" "$@" | yq -r 'select(.kind == "Service" and .metadata.labels."app.kubernetes.io/component" == "metrics") | .metadata.name'
}
name_a="$(metrics_name_of --set "fullnameOverride=$(pad 46)-aaaaaaaaaaaaa")"
name_b="$(metrics_name_of --set "fullnameOverride=$(pad 46)-bbbbbbbbbbbbb")"
test "$name_a" != "$name_b" || fail "long names with a shared prefix map to the same metrics Service $name_a"
echo "nats-auth-callout-metrics-service-name: shared-prefix names differ ok"

# Metrics off: no metrics Service, no monitor, one Service.
off="$(helm template r "$chart" --set metrics.enabled=false)"
test "$(printf '%s\n' "$off" | yq -r 'select(.kind == "Service") | .metadata.name' | grep -c .)" = 1 || fail "metrics off: expected one Service"
test "$(printf '%s\n' "$off" | yq -r '.kind' | grep -c '^ServiceMonitor$')" = 0 || fail "metrics off: ServiceMonitor rendered"
echo "nats-auth-callout-metrics-service-name: metrics off ok"

# ServiceMonitor rendering: with metrics on it renders, as in earlier chart versions.
# metrics.serviceMonitor.enabled is kept for compatibility and does not control rendering.
# The boolean metrics.serviceMonitor.create=false is the opt-out.
# A failed render must fail the test, so each count renders first and checks the exit status.
count_kind() {
  local manifests
  manifests="$(helm template "${rel:-r}" "$chart" "${@:2}")" || fail "helm template failed for: ${*:2}"
  printf '%s\n' "$manifests" | yq -r "$1" | awk 'END { print n + 0 } $0 == "true" { n++ }'
}
monitor_count() {
  count_kind '.kind == "ServiceMonitor"' "$@"
}
metrics_service_count() {
  count_kind '.kind == "Service" and .metadata.labels."app.kubernetes.io/component" == "metrics"' "$@"
}
expect_count() {
  test "$3" = "$2" || fail "$1: expected $2, got $3"
}
monitor_matrix() {
  local tag="${rel:+$rel: }"
  expect_count "${tag}defaults: monitors" 0 "$(monitor_count "$@")"
  expect_count "${tag}defaults: metrics Services" 0 "$(metrics_service_count "$@")"
  expect_count "${tag}metrics off: monitors" 0 "$(monitor_count "$@" --set metrics.enabled=false)"
  expect_count "${tag}metrics off: metrics Services" 0 "$(metrics_service_count "$@" --set metrics.enabled=false)"
  expect_count "${tag}metrics on: monitors" 1 "$(monitor_count "$@" --set metrics.enabled=true)"
  expect_count "${tag}metrics on, enabled false: monitors" 1 "$(monitor_count "$@" --set metrics.enabled=true --set metrics.serviceMonitor.enabled=false)"
  expect_count "${tag}metrics on, enabled true: monitors" 1 "$(monitor_count "$@" --set metrics.enabled=true --set metrics.serviceMonitor.enabled=true)"
  expect_count "${tag}metrics on, create true: monitors" 1 "$(monitor_count "$@" --set metrics.enabled=true --set metrics.serviceMonitor.create=true)"
  expect_count "${tag}metrics on, create null: monitors" 1 "$(monitor_count "$@" --set metrics.enabled=true --set metrics.serviceMonitor.create=null)"
  expect_count "${tag}metrics on, create false: monitors" 0 "$(monitor_count "$@" --set metrics.enabled=true --set metrics.serviceMonitor.create=false)"
  expect_count "${tag}metrics on, create false: metrics Services" 1 "$(metrics_service_count "$@" --set metrics.enabled=true --set metrics.serviceMonitor.create=false)"
  expect_count "${tag}metrics on, create false, enabled true: monitors" 0 "$(monitor_count "$@" --set metrics.enabled=true --set metrics.serviceMonitor.enabled=true --set metrics.serviceMonitor.create=false)"
  expect_count "${tag}metrics on: metrics Services" 1 "$(metrics_service_count "$@" --set metrics.enabled=true)"
}
rel=r monitor_matrix
rel=nats-auth-callout-service monitor_matrix
rel=short-release monitor_matrix

# The ServiceMonitor name is the chart full name, unchanged by the metrics Service rename.
for r in nats-auth-callout-service short-release; do
  sm_name="$(helm template "$r" "$chart" --set metrics.enabled=true | yq -r 'select(.kind == "ServiceMonitor") | .metadata.name')"
  test "$sm_name" = "$r-helm-nvcf-nats-auth-callout-service" || fail "$r: ServiceMonitor name is $sm_name"
done
if rejected="$(helm template r "$chart" --set metrics.enabled=false --set metrics.serviceMonitor.enabled=true 2>&1)"; then
  fail "metrics off, monitor on: expected the chart to be rejected"
fi
case "$rejected" in
  *"ServiceMonitor requires metrics to be enabled"*) ;;
  *) fail "metrics off, monitor on: rejected for another reason: $rejected" ;;
esac
echo "nats-auth-callout-metrics-service-name: ServiceMonitor matrix ok"

# Compatibility: with values that do not set create, the ServiceMonitor equals the one the
# chart rendered before create existed. The old chart is read from git when that commit is
# available (a shallow clone may not have it). The current Chart.yaml is used for both
# renders, so a later appVersion bump does not change the comparison.
base_ref=ba3ab8a783d2bda044a17030824e520ec6f14950
if git -C "$repo_root" cat-file -e "$base_ref^{commit}" 2>/dev/null; then
  old_chart="$(mktemp -d)"
  trap 'rm -rf "$old_chart"' EXIT
  git -C "$repo_root" archive "$base_ref" deploy/helm/nats-auth-callout | tar -x -C "$old_chart"
  cp "$chart/Chart.yaml" "$old_chart/deploy/helm/nats-auth-callout/Chart.yaml"
  for r in nats-auth-callout-service short-release; do
    for extra in "" "--set metrics.serviceMonitor.enabled=false" "--set metrics.serviceMonitor.enabled=true" \
      "--set metrics.serviceMonitor.interval=30s --set metrics.serviceMonitor.path=/m"; do
      # shellcheck disable=SC2086
      old="$(helm template "$r" "$old_chart/deploy/helm/nats-auth-callout" --set metrics.enabled=true $extra | yq 'select(.kind == "ServiceMonitor")')"
      # shellcheck disable=SC2086
      new="$(helm template "$r" "$chart" --set metrics.enabled=true $extra | yq 'select(.kind == "ServiceMonitor")')"
      test -n "$old" || fail "compatibility: the base chart rendered no ServiceMonitor for [$extra]"
      test "$old" = "$new" || fail "compatibility: ServiceMonitor differs from ${base_ref:0:9} for $r [$extra]"
    done
  done
  echo "nats-auth-callout-metrics-service-name: ServiceMonitor equals ${base_ref:0:9} for values without create ok"
elif [ -n "${CI:-}" ]; then
  fail "compatibility: commit $base_ref is not available in this checkout, so the base comparison cannot run"
else
  echo "nats-auth-callout-metrics-service-name: ${base_ref:0:9} not available, base ServiceMonitor comparison skipped"
fi

# The monitor carries custom labels and endpoint settings, and selects the metrics Service.
mon="$(helm template r "$chart" \
  --set metrics.enabled=true \
  --set metrics.serviceMonitor.interval=30s --set metrics.serviceMonitor.path=/m \
  --set-string 'metrics.serviceMonitor.labels.nvcf\.nvidia\.com/observability-target=true')"
monitor="$(printf '%s\n' "$mon" | yq 'select(.kind == "ServiceMonitor")')"
msvc="$(printf '%s\n' "$mon" | yq 'select(.kind == "Service" and .metadata.labels."app.kubernetes.io/component" == "metrics")')"
test "$(printf '%s\n' "$monitor" | yq -r '.metadata.labels."nvcf.nvidia.com/observability-target"')" = true || fail "monitor: discovery label not preserved"
test "$(printf '%s\n' "$monitor" | yq -r '.spec.endpoints[0].interval')" = 30s || fail "monitor: interval not honoured"
test "$(printf '%s\n' "$monitor" | yq -r '.spec.endpoints[0].path')" = /m || fail "monitor: path not honoured"
test "$(printf '%s\n' "$monitor" | yq -r '.spec.endpoints[0].port')" = "$(printf '%s\n' "$msvc" | yq -r '.spec.ports[0].name')" || fail "monitor: endpoint port is not the metrics Service port name"
selector_keys="$(printf '%s\n' "$monitor" | yq -r '(.spec.selector.matchLabels // {}) | keys | .[]')"
test -n "$selector_keys" || fail "monitor: selector has no matchLabels, so it would select every Service"
for k in $selector_keys; do
  want="$(printf '%s\n' "$monitor" | yq -r ".spec.selector.matchLabels.\"$k\"")"
  got="$(printf '%s\n' "$msvc" | yq -r ".metadata.labels.\"$k\"")"
  test "$want" = "$got" || fail "monitor selector $k=$want does not match the metrics Service label ($got)"
done
echo "nats-auth-callout-metrics-service-name: ServiceMonitor labels, endpoint and selector ok"

# Exact names. The hash is computed here independently of the chart.
sha8() { printf '%s' "$1" | shasum -a 256 | cut -c1-8; }
expect_name() {
  local what="$1" want="$2" got
  shift 2
  got="$(metrics_name_of "$@")"
  test "$got" = "$want" || fail "$what: metrics Service is $got, expected $want"
}
stack_full="nats-auth-callout-service-helm-nvcf-nats-auth-callout-service"
release=nats-auth-callout-service expect_name "exact name, stack release" "$(printf '%s' "$stack_full" | cut -c1-46 | sed 's/-$//')-$(sha8 "$stack_full")-metrics"
expect_name "exact name, 55 characters" "$(pad 55)-metrics" --set "fullnameOverride=$(pad 55)"
full56="$(pad 56)"
expect_name "exact name, 56 characters" "$(pad 46)-$(sha8 "$full56")-metrics" --set "fullnameOverride=$full56"
# A dash at the cut is trimmed, so no doubled dash is produced from a trailing one.
dash_full="$(pad 45)-bbbbbbbbbbbbbbbb"
expect_name "exact name, dash at the cut" "$(pad 45)-$(sha8 "$dash_full")-metrics" --set "fullnameOverride=$dash_full"
echo "nats-auth-callout-metrics-service-name: exact names ok"
