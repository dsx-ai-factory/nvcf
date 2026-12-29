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
    --set metrics.serviceMonitor.enabled=true \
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

# ServiceMonitor rendering follows metrics.enabled AND metrics.serviceMonitor.enabled.
# A failed render must fail the test, so each count renders first and checks the exit status.
count_kind() {
  local manifests
  manifests="$(helm template r "$chart" "${@:2}")" || fail "helm template failed for: ${*:2}"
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
expect_count "metrics off, monitor off: monitors" 0 "$(monitor_count --set metrics.enabled=false --set metrics.serviceMonitor.enabled=false)"
expect_count "metrics on, monitor off: monitors" 0 "$(monitor_count --set metrics.enabled=true --set metrics.serviceMonitor.enabled=false)"
expect_count "metrics on, monitor omitted: monitors" 0 "$(monitor_count --set metrics.enabled=true)"
expect_count "metrics on, monitor null: monitors" 0 "$(monitor_count --set metrics.enabled=true --set metrics.serviceMonitor.enabled=null)"
expect_count "metrics on, monitor on: monitors" 1 "$(monitor_count --set metrics.enabled=true --set metrics.serviceMonitor.enabled=true)"
expect_count "metrics on, monitor off: metrics Services" 1 "$(metrics_service_count --set metrics.enabled=true --set metrics.serviceMonitor.enabled=false)"
expect_count "metrics off: metrics Services" 0 "$(metrics_service_count --set metrics.enabled=false)"
if rejected="$(helm template r "$chart" --set metrics.enabled=false --set metrics.serviceMonitor.enabled=true 2>&1)"; then
  fail "metrics off, monitor on: expected the chart to be rejected"
fi
case "$rejected" in
  *"ServiceMonitor requires metrics to be enabled"*) ;;
  *) fail "metrics off, monitor on: rejected for another reason: $rejected" ;;
esac
echo "nats-auth-callout-metrics-service-name: ServiceMonitor matrix ok"

# The monitor carries custom labels and endpoint settings, and selects the metrics Service.
mon="$(helm template r "$chart" \
  --set metrics.enabled=true --set metrics.serviceMonitor.enabled=true \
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
