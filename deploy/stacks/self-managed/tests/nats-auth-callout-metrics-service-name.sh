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
  local manifests service_names metrics_name service_name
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

  # The dashboard selects on the Prometheus job label, which is the Service name.
  # The line numbers are unneeded: only the set of job values matters.
  local jobs
  jobs="$(printf '%s\n' "$manifests" | grep -o 'job=\\"[^\\]*\\"' | sort -u)"
  test "$jobs" = "job=\\\"$metrics_name\\\"" ||
    fail "$name: dashboard job selectors are [$jobs], expected only the metrics Service $metrics_name"

  case "$metrics_name" in
    *--*) fail "$name: Service $metrics_name has a doubled dash" ;;
  esac

  echo "nats-auth-callout-metrics-service-name: $name ok ($metrics_name, ${#metrics_name} characters)"
}

# The self-managed stack's release name: the full name is 61 characters.
check "stack release name" nats-auth-callout-service

# A full name already at the 63-character limit.
check "full name at the limit" nats-auth-callout-service \
  --set fullnameOverride=nats-auth-callout-service-with-a-long-name-padding-padding-12345

# A truncation point that lands on a dash must not leave a trailing dash.
check "truncation on a dash" nats-auth-callout-service \
  --set "fullnameOverride=$(printf "a%.0s" {1..54})-bbbbbbbb"

# Names that already fit keep the original <fullname>-metrics form.
short_name="$(render short-release | yq -r 'select(.kind == "Service" and .metadata.labels."app.kubernetes.io/component" == "metrics") | .metadata.name')"
test "$short_name" = "short-release-helm-nvcf-nats-auth-callout-service-metrics" ||
  fail "short release: metrics Service is $short_name, expected short-release-helm-nvcf-nats-auth-callout-service-metrics"
echo "nats-auth-callout-metrics-service-name: short release name unchanged ok"
