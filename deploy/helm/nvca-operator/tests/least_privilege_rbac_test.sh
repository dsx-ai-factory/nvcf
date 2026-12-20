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
for account in nvca miniservice-instance-permissions helm-instance-permissions; do
  grep -qF "\"${account}\"" <<<"${identities}" || fail "namespace guard does not apply to ServiceAccounts named ${account}"
done

var() {
  q "${policy} | .spec.variables[] | select(.name == \"$1\") | .expression" "$2"
}
test "$(var operatorNS "${manifest}")" = "'nvca-operator'" || fail "namespace guard operator namespace is not the release namespace"
test "$(var modelCacheNS "${manifest}")" = "'nvca-modelcache-init'" || fail "namespace guard model cache namespace is wrong"
# Ownership comes from namespace marks only NVCA can set, not from RBAC, so
# the guard holds while an earlier release's agent role still grants more.
grep -qF "variables.targetWIT != ''" <<<"$(var agentOwned "${manifest}")" ||
  fail "namespace guard does not decide agent ownership from the workload-type mark"
test -z "$(grep -F authorizer "${manifest}" || true)" || fail "namespace guard reads ownership from RBAC"

env_role="$(q 'select(.kind == "Deployment") | .spec.template.spec.containers[] | .env[]? | select(.name == "NVCA_AGENT_ROLE_NAME") | .value' "${manifest}")"
test "${env_role}" = "nvca-operator-helm-nvca-operator-agent" ||
  fail "operator NVCA_AGENT_ROLE_NAME is '${env_role}', expected nvca-operator-helm-nvca-operator-agent"

# The chart ships every agent ClusterRole and binding; the operator only sets
# the binding subjects.
agent_bindings="$(q 'select(.kind == "ClusterRoleBinding" and (.metadata.name | test("-agent(-[a-z0-9-]+)?$"))) | .metadata.name' "${manifest}")"
test "$(wc -l <<<"${agent_bindings}" | tr -d ' ')" = "5" || fail "expected 5 agent ClusterRoleBindings, got: ${agent_bindings}"
test -z "$(q 'select(.kind == "ClusterRoleBinding" and (.metadata.name | test("-agent(-[a-z0-9-]+)?$"))) | .subjects // [] | .[] | .name' "${manifest}")" ||
  fail "the chart binds an agent ClusterRole; the operator must set the subjects"
for role in agent-read agent-mirror-read; do
  test -z "$(q "select(.kind == \"ClusterRoleBinding\" and .roleRef.name == \"nvca-operator-helm-nvca-operator-${role}\") | .metadata.name" "${manifest}")" ||
    fail "${role} is bound cluster-wide; it may only be bound per namespace"
done

op_rules='select(.kind == "ClusterRole" and .metadata.name == "nvca-operator-helm-nvca-operator") | .rules[]'
test -z "$(q "${op_rules} | select(.resources[] | test(\"^cluster(roles|rolebindings)$\")) | select(.verbs[] == \"create\") | .resources" "${manifest}")" ||
  fail "the operator may create ClusterRoles or ClusterRoleBindings"
cr_writes="$(q "${op_rules} | select(.resources[] == \"clusterroles\") | select(.verbs[] | test(\"^(update|patch)$\")) | (.resourceNames // [\"*\"]) | join(\",\")" "${manifest}")"
test "${cr_writes}" = "nvca-operator-helm-nvca-operator" ||
  fail "the operator may change ClusterRoles other than its own: '${cr_writes}'"
test -z "$(q "${op_rules} | select(.resources[] | test(\"^cluster(roles|rolebindings)$\")) | select(.verbs[] | test(\"^(update|patch|delete)$\")) | select((.resourceNames // []) | length == 0) | .resources" "${manifest}")" ||
  fail "the operator may change or delete any ClusterRole or ClusterRoleBinding"

test -z "$(q 'select(.kind == "RoleBinding" and .roleRef.name == "nvca-namespaced") | .metadata.name' "${manifest}")" ||
  fail "the chart binds nvca-namespaced in a namespace"
reset_role='select(.kind == "Role" and .metadata.name == "nvca-operator-helm-nvca-operator-agent-validator-reset") | .rules[]'
agent_writes="$(q "${reset_role} | select(.verbs[] | test(\"^(create|update|patch|delete|deletecollection|\\\\*)$\")) | (.resourceNames // []) | join(\",\")" "${manifest}")"
test "${agent_writes}" = "cluster-validator-metrics-reset" ||
  fail "the agent may write in the operator namespace beyond the validator reset request: '${agent_writes}'"

# Extra types allowed in the agent config are granted through the agent's
# Kubernetes role.
extra="${work_dir}/extra-types.yaml"
render "${extra}" --set-string 'agentConfig.mergeConfig=cluster:
  validationPolicy:
    name: Unrestricted
    allowedExtraKubernetesTypes:
      - group: nvidia.com
        kind: DynamoGraphDeployment
        resource: dynamographdeployments
        version: v1alpha1'
test -n "$(q 'select(.kind == "ClusterRole" and .metadata.name == "nvca-operator-helm-nvca-operator-agent-k8s") | .rules[] | select(.resources[] == "dynamographdeployments") | .verbs' "${extra}")" ||
  fail "an allowed extra type is missing from the agent's Kubernetes role"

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
  # Writing a workload anywhere lets the writer mount that namespace's
  # Secrets and run as its ServiceAccounts, so no cluster-wide role grants it.
  # The uninstall cleanup hook, which exists only during uninstall, is exempt.
  if ! grep -qxF -- "${role}" <<<"${hooks}" && [ -n "$(q "${rules} | select(.resources[] | test(\"^(pods|pods/exec|pods/attach|deployments|replicasets|statefulsets|daemonsets|jobs|cronjobs|serviceaccounts/token)$\")) | select(.verbs[] | test(\"^(create|update|patch|\\\\*)$\")) | .resources" "${manifest}")" ]; then
    fail "cluster-wide ClusterRole ${role} grants workload writes"
  fi
done <<<"${cluster_bound}"

grep -qxF -- "nvca-namespaced" <<<"${cluster_bound}" &&
  fail "nvca-namespaced must only be bound per namespace"

namespaced='select(.kind == "ClusterRole" and .metadata.name == "nvca-namespaced") | .rules[]'
test -n "$(q "${namespaced} | select(.resources[] == \"secrets\") | .verbs" "${manifest}")" ||
  fail "nvca-namespaced is missing"
open_impersonate="$(q "${namespaced} | select(.verbs[] == \"impersonate\") | select((.resourceNames // []) | length == 0) | .resources" "${manifest}")"
test -z "${open_impersonate}" || fail "nvca-namespaced allows impersonating any ServiceAccount"

echo "least-privilege-rbac: ok"
