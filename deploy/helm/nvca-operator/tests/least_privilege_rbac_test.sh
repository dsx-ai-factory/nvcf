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

# RBAC treats "*" as every verb and every resource, so the checks below match
# it alongside the literal names. yq's == treats "*" as a glob, so a literal
# "*" is matched with a regular expression.
matches() { # field value
  printf '((.%s // []) | any_c(test("^(%s|[*])$")))' "$1" "$2"
}

# open_impersonate succeeds when nvca-namespaced may impersonate
# ServiceAccounts without naming them.
open_impersonate() {
  test -n "$(q "select(.kind == \"ClusterRole\" and .metadata.name == \"nvca-namespaced\") | .rules[]
    | select($(matches verbs impersonate) and $(matches resources serviceaccounts)
      and ((.resourceNames // []) | length == 0)) | .verbs" "$1")"
}

# operator_bind_names lists the ClusterRoles the operator may bind, "*" for
# any.
operator_bind_names() {
  q "select(.kind == \"ClusterRole\" and .metadata.name == \"nvca-operator-helm-nvca-operator\") | .rules[]
    | select($(matches verbs bind) and $(matches resources clusterroles))
    | (.resourceNames // [\"*\"]) | join(\",\")" "$1" | paste -sd, -
}

# The checks must catch wildcard rules: run them against rules that grant the
# same access with "*".
fixture="${work_dir}/wildcards.yaml"
cat >"${fixture}" <<'YAML'
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: nvca-namespaced
rules:
- apiGroups: [""]
  resources: ["serviceaccounts"]
  verbs: ["*"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: nvca-operator-helm-nvca-operator
rules:
- apiGroups: ["rbac.authorization.k8s.io"]
  resources: ["clusterroles"]
  resourceNames: ["nvca-namespaced"]
  verbs: ["bind"]
- apiGroups: ["rbac.authorization.k8s.io"]
  resources: ["*"]
  verbs: ["*"]
YAML
open_impersonate "${fixture}" || fail "the impersonation check misses a wildcard verb"
test "$(operator_bind_names "${fixture}")" != "nvca-namespaced" || fail "the bind check misses a wildcard rule"

manifest="${work_dir}/default.yaml"
render "${manifest}"

namespaced='select(.kind == "ClusterRole" and .metadata.name == "nvca-namespaced") | .rules[]'
test -n "$(q "${namespaced} | select(.resources[] == \"secrets\") | .verbs" "${manifest}")" ||
  fail "nvca-namespaced is missing"
open_impersonate "${manifest}" && fail "nvca-namespaced allows impersonating any ServiceAccount"

test -z "$(q 'select(.kind == "ClusterRoleBinding" and .roleRef.name == "nvca-namespaced") | .metadata.name' "${manifest}")" ||
  fail "nvca-namespaced is bound cluster-wide; it may only be bound per namespace"
test -z "$(q 'select(.kind == "RoleBinding" and .roleRef.name == "nvca-namespaced") | .metadata.name' "${manifest}")" ||
  fail "the chart binds nvca-namespaced in a namespace; the operator owns those bindings"

op_rules='select(.kind == "ClusterRole" and .metadata.name == "nvca-operator-helm-nvca-operator") | .rules[]'
bind_names="$(operator_bind_names "${manifest}")"
test "${bind_names}" = "nvca-namespaced" ||
  fail "the operator may bind ClusterRoles other than nvca-namespaced: '${bind_names}'"

echo "least-privilege-rbac: ok"
