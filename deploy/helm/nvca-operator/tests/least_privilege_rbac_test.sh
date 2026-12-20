#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Renders the chart and checks the per-namespace RBAC contract: the
# nvca-namespaced ClusterRole exists, is never bound cluster-wide, impersonates
# only named ServiceAccounts, and the operator may bind it only by name.

set -euo pipefail

chart_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
chart="${chart_root}/nvca-operator"
work_dir="$(mktemp -d)"
trap 'rm -rf "${work_dir}"' EXIT

fail() {
  echo "least-privilege-rbac: $*" >&2
  exit 1
}

render() {
  local manifest="$1"
  shift
  helm template nvca-operator "${chart}" \
    --namespace nvca-operator \
    --set-string ngcConfig.serviceKey=test-service-key \
    --set-string ngcConfig.clusterSource=self-managed \
    --set-string selfManaged.icmsServiceURL=http://icms.example.invalid:8080 \
    --set-string selfManaged.revalServiceURL=http://reval.example.invalid:8080 \
    --set-string selfManaged.natsURL=nats://nats.example.invalid:4222 \
    "$@" >"${manifest}"
}

q() {
  yq ea -N -r "$1" "$2"
}

manifest="${work_dir}/default.yaml"
render "${manifest}"

namespaced='select(.kind == "ClusterRole" and .metadata.name == "nvca-namespaced") | .rules[]'
test -n "$(q "${namespaced} | select(.resources[] == \"secrets\") | .verbs" "${manifest}")" ||
  fail "nvca-namespaced is missing"
open_impersonate="$(q "${namespaced} | select(.verbs[] == \"impersonate\") | select((.resourceNames // []) | length == 0) | .resources" "${manifest}")"
test -z "${open_impersonate}" || fail "nvca-namespaced allows impersonating any ServiceAccount"

test -z "$(q 'select(.kind == "ClusterRoleBinding" and .roleRef.name == "nvca-namespaced") | .metadata.name' "${manifest}")" ||
  fail "nvca-namespaced is bound cluster-wide; it may only be bound per namespace"
test -z "$(q 'select(.kind == "RoleBinding" and .roleRef.name == "nvca-namespaced") | .metadata.name' "${manifest}")" ||
  fail "the chart binds nvca-namespaced in a namespace; the operator owns those bindings"

op_rules='select(.kind == "ClusterRole" and .metadata.name == "nvca-operator-helm-nvca-operator") | .rules[]'
bind_names="$(q "${op_rules} | select(.resources[] == \"clusterroles\") | select(.verbs[] == \"bind\") | (.resourceNames // [\"*\"]) | join(\",\")" "${manifest}")"
test "${bind_names}" = "nvca-namespaced" ||
  fail "the operator may bind ClusterRoles other than nvca-namespaced: '${bind_names}'"

echo "least-privilege-rbac: ok"
