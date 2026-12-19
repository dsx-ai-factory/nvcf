#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Renders the chart and checks the least-privilege RBAC contract: the
# namespace guard policy fails closed and denies, the operator knows its name,
# no chart role grants cluster-wide Secret or ConfigMap access or open-ended
# impersonation, and the namespaced role is never bound cluster-wide.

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

guard="nvca-operator-helm-nvca-operator-namespace-guard"
policy='select(.kind == "ValidatingAdmissionPolicy")'
binding='select(.kind == "ValidatingAdmissionPolicyBinding")'

test "$(q "${policy} | .metadata.name" "${manifest}")" = "${guard}" ||
  fail "namespace guard policy is not rendered as ${guard}"
test "$(q "${policy} | .spec.failurePolicy" "${manifest}")" = "Fail" ||
  fail "namespace guard policy must fail closed"
test "$(q "${binding} | .spec.policyName" "${manifest}")" = "${guard}" ||
  fail "namespace guard binding does not bind the policy"
test "$(q "${binding} | .spec.validationActions | join(\",\")" "${manifest}")" = "Deny" ||
  fail "namespace guard binding must deny"

identities="$(q "${policy} | .spec.matchConditions[0].expression" "${manifest}")"
grep -qF '"system:serviceaccount:nvca-operator:nvca-operator-helm-nvca-operator"' <<<"${identities}" ||
  fail "namespace guard does not apply to the operator"
# The agent is the "nvca" ServiceAccount of whichever system namespace the
# NVCFBackend names, so the guard matches that name in any namespace.
grep -qF '"nvca"]' <<<"${identities}" || fail "namespace guard does not apply to the agent in every namespace"

var() {
  q "${policy} | .spec.variables[] | select(.name == \"$1\") | .expression" "$2"
}
grep -qF "'nvca-system'" <<<"$(var systemNS "${manifest}")" || fail "namespace guard default system namespace is not nvca-system"
grep -qF "variables.isAgent ? variables.user.split(':')[2]" <<<"$(var systemNS "${manifest}")" ||
  fail "namespace guard does not take the agent's system namespace from its identity"
test "$(var requestsNS "${manifest}")" = "'nvcf-backend'" || fail "namespace guard requests namespace is not nvcf-backend"
test "$(var operatorNS "${manifest}")" = "'nvca-operator'" || fail "namespace guard operator namespace is not the release namespace"
test "$(var modelCacheNS "${manifest}")" = "'nvca-modelcache-init'" || fail "namespace guard model cache namespace is wrong"
grep -qF "miniservice-instance-permissions" <<<"${identities}" ||
  fail "namespace guard does not apply to the instance ServiceAccounts"
grep -qF "authorizer.serviceAccount(variables.systemNS, 'nvca')" <<<"$(var agentSecretsDecision "${manifest}")" ||
  fail "namespace ownership is not decided by the authorizer"

# A 63-character full name keeps the two admission policies, and their
# bindings, distinct: the full name is shortened, not the suffix.
long="${work_dir}/long-name.yaml"
render "${long}" --set-string fullnameOverride="$(printf 'a%.0s' $(seq 1 63))" --set clusterValidator.enabled=true
policy_names="$(q 'select(.kind == "ValidatingAdmissionPolicy") | .metadata.name' "${long}" | sort)"
binding_names="$(q 'select(.kind == "ValidatingAdmissionPolicyBinding") | .metadata.name' "${long}" | sort)"
test "$(wc -l <<<"${policy_names}" | tr -d ' ')" = 2 && test "$(sort -u <<<"${policy_names}" | wc -l | tr -d ' ')" = 2 ||
  fail "admission policy names collide with a long full name: ${policy_names}"
test "$(sort -u <<<"${binding_names}" | wc -l | tr -d ' ')" = 2 ||
  fail "admission policy binding names collide with a long full name: ${binding_names}"
while read -r n; do test "${#n}" -le 63 || fail "admission policy name ${n} is longer than 63 characters"; done <<<"${policy_names}"
grep -q -- "-namespace-guard$" <<<"${policy_names}" && grep -q -- "-validator-job$" <<<"${policy_names}" ||
  fail "admission policy names lost their suffixes: ${policy_names}"
test "$(q 'select(.kind == "ValidatingAdmissionPolicy") | .metadata.name' "${manifest}")" = \
  "nvca-operator-helm-nvca-operator-namespace-guard" || fail "the default namespace guard name changed"

custom="${work_dir}/custom-requests.yaml"
render "${custom}" --set-string worker.requestsNamespace=team-requests
test "$(var requestsNS "${custom}")" = "'team-requests'" || fail "namespace guard ignores worker.requestsNamespace"
test -z "$(q 'select(.kind == "Deployment") | .spec.template.spec.containers[] | .env[]? | select(.name | test("^NVCA_GUARDED_")) | .name' "${custom}")" ||
  fail "the operator still pins the guarded namespaces"

# The operator is not bound to nvca-namespaced in its own namespace, and the
# agent's only write there is deleting the validator reset request.
test -z "$(q 'select(.kind == "RoleBinding" and .roleRef.name == "nvca-namespaced") | .metadata.name' "${manifest}")" ||
  fail "the chart binds nvca-namespaced in a namespace"
agent_role='select(.kind == "Role" and .metadata.name == "nvca-operator-helm-nvca-operator-agent") | .rules[]'
agent_writes="$(q "${agent_role} | select(.verbs[] | test(\"^(create|update|patch|delete|deletecollection|\\\\*)$\")) | (.resourceNames // []) | join(\",\")" "${manifest}")"
test "${agent_writes}" = "cluster-validator-metrics-reset" ||
  fail "the agent may write in the operator namespace beyond the validator reset request: '${agent_writes}'"

env_guard="$(q 'select(.kind == "Deployment") | .spec.template.spec.containers[] | .env[]? | select(.name == "NVCA_NAMESPACE_GUARD_NAME") | .value' "${manifest}")"
test "${env_guard}" = "${guard}" ||
  fail "operator NVCA_NAMESPACE_GUARD_NAME is '${env_guard}', expected ${guard}"

# No ClusterRole the chart binds cluster-wide may impersonate, escalate, or
# bind without a name, and none that runs outside uninstall may read Secrets
# or ConfigMaps. The pre-delete cleanup hook exists only while the release is
# being removed.
hooks="$(q 'select(.kind == "ClusterRoleBinding" and .metadata.annotations."helm.sh/hook" != null) | .roleRef.name' "${manifest}")"
cluster_bound="$(q 'select(.kind == "ClusterRoleBinding") | .roleRef.name' "${manifest}")"
while IFS= read -r role; do
  [ -n "${role}" ] || continue
  rules="select(.kind == \"ClusterRole\" and .metadata.name == \"${role}\") | .rules[]"
  if ! grep -qxF -- "${role}" <<<"${hooks}" &&
    [ -n "$(q "${rules} | select(.apiGroups[] == \"\") | select(.resources[] | test(\"^(secrets|configmaps|\\\\*)$\")) | .verbs" "${manifest}")" ]; then
    fail "cluster-wide ClusterRole ${role} grants Secret or ConfigMap access"
  fi
  if [ -n "$(q "${rules} | select(.verbs[] | test(\"^(impersonate|escalate|\\\\*)$\")) | .resources" "${manifest}")" ]; then
    fail "cluster-wide ClusterRole ${role} grants impersonate or escalate"
  fi
  if [ -n "$(q "${rules} | select(.verbs[] == \"bind\") | select((.resourceNames // []) | length == 0) | .resources" "${manifest}")" ]; then
    fail "cluster-wide ClusterRole ${role} grants bind without resourceNames"
  fi
done <<<"${cluster_bound}"

grep -qxF -- "nvca-namespaced" <<<"${cluster_bound}" &&
  fail "nvca-namespaced must only be bound per namespace"

namespaced='select(.kind == "ClusterRole" and .metadata.name == "nvca-namespaced") | .rules[]'
test -n "$(q "${namespaced} | select(.resources[] == \"secrets\") | .verbs" "${manifest}")" ||
  fail "nvca-namespaced is missing"
open_impersonate="$(q "${namespaced} | select(.verbs[] == \"impersonate\") | select((.resourceNames // []) | length == 0) | .resources" "${manifest}")"
test -z "${open_impersonate}" || fail "nvca-namespaced allows impersonating any ServiceAccount"

# The validator Job pin exists only with the validator, compares against the
# validator CronJob, and denies when that CronJob is missing. Without the
# validator, the guard lets the operator create no Jobs in its namespace.
test "$(var validatorEnabled "${manifest}")" = "false" || fail "validatorEnabled is not false by default"
test -z "$(q 'select(.kind == "ValidatingAdmissionPolicy" and .metadata.name == "nvca-operator-helm-nvca-operator-validator-job") | .metadata.name' "${manifest}")" ||
  fail "the validator Job pin is rendered without the validator"
validator="${work_dir}/validator.yaml"
render "${validator}" --set clusterValidator.enabled=true
pin='select(.kind == "ValidatingAdmissionPolicyBinding" and .metadata.name == "nvca-operator-helm-nvca-operator-validator-job")'
test "$(q "${pin} | .spec.paramRef.name" "${validator}")" = "nvca-operator-helm-nvca-operator-cluster-validator" ||
  fail "the validator Job pin does not read the validator CronJob"
test "$(q "${pin} | .spec.paramRef.parameterNotFoundAction" "${validator}")" = "Deny" ||
  fail "the validator Job pin must deny when the CronJob is missing"
test "$(q "${pin} | .spec.validationActions | join(\",\")" "${validator}")" = "Deny" || fail "the validator Job pin must deny"
test "$(var validatorEnabled "${validator}")" = "true" || fail "validatorEnabled is not true with the validator"

echo "least-privilege-rbac: ok"
