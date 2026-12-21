#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Renders the chart and checks the per-namespace RBAC contract: the
# nvca-namespaced ClusterRole exists, is never bound cluster-wide, impersonates
# only named ServiceAccounts, and the operator may bind it only by name. Also
# checks the namespace guard: installed only where the policy API is served,
# failing closed, denying, and advertising exactly what it enforces.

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
render "${manifest}" --api-versions admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy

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
capabilities="$(q "${policy} | .metadata.annotations.\"nvca.nvcf.nvidia.io/guard-capabilities\"" "${manifest}")"
test "${capabilities}" = '["agent-boundary/v1"]' ||
  fail "namespace guard capabilities are '${capabilities}', expected [\"agent-boundary/v1\"]"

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
# the guard holds while the agent's cluster-wide role still grants more.
grep -qF "variables.targetWIT != ''" <<<"$(var agentOwned "${manifest}")" ||
  fail "namespace guard does not decide agent ownership from the workload-type mark"
test -z "$(grep -F authorizer "${manifest}" || true)" || fail "namespace guard reads ownership from RBAC"

# An API server without the policy API gets no guard, and the install works.
old_api="${work_dir}/no-policy-api.yaml"
render "${old_api}"
test -z "$(q "select(.kind == \"ValidatingAdmissionPolicy\" or .kind == \"ValidatingAdmissionPolicyBinding\") | .kind" "${old_api}")" ||
  fail "namespace guard is rendered for an API server that does not serve the policy API"

# The chart ships the agent's ClusterRoles and bindings; the operator only
# sets the binding subjects.
env_role="$(q 'select(.kind == "Deployment") | .spec.template.spec.containers[] | .env[]? | select(.name == "NVCA_AGENT_ROLE_NAME") | .value' "${manifest}")"
test "${env_role}" = "nvca-operator-helm-nvca-operator-agent" ||
  fail "operator NVCA_AGENT_ROLE_NAME is '${env_role}', expected nvca-operator-helm-nvca-operator-agent"
agent_bindings="$(q 'select(.kind == "ClusterRoleBinding" and (.metadata.name | test("-agent(-[a-z0-9-]+)?$"))) | .metadata.name' "${manifest}")"
test "$(wc -l <<<"${agent_bindings}" | tr -d ' ')" = "5" || fail "expected 5 agent ClusterRoleBindings, got: ${agent_bindings}"
env_guard="$(q 'select(.kind == "Deployment") | .spec.template.spec.containers[] | .env[]? | select(.name == "NVCA_NAMESPACE_GUARD_NAME") | .value' "${manifest}")"
test "${env_guard}" = "${guard}" ||
  fail "operator NVCA_NAMESPACE_GUARD_NAME is '${env_guard}', expected ${guard}"
op_rules='select(.kind == "ClusterRole" and .metadata.name == "nvca-operator-helm-nvca-operator") | .rules[]'
policy_reads="$(q "${op_rules} | select(.resources[] == \"validatingadmissionpolicies\") | (.verbs | join(\",\")) + \"/\" + ((.resourceNames // [\"*\"]) | join(\",\"))" "${manifest}")"
test "${policy_reads}" = "get/${guard}" ||
  fail "the operator's access to admission policies is '${policy_reads}', expected get on ${guard} only"
test -z "$(q 'select(.kind == "ClusterRoleBinding" and (.metadata.name | test("-agent(-[a-z0-9-]+)?$"))) | .subjects // [] | .[] | .name' "${manifest}")" ||
  fail "the chart binds an agent ClusterRole; the operator must set the subjects"
for role in agent-read agent-mirror-read; do
  test -z "$(q "select(.kind == \"ClusterRoleBinding\" and .roleRef.name == \"nvca-operator-helm-nvca-operator-${role}\") | .metadata.name" "${manifest}")" ||
    fail "${role} is bound cluster-wide; it may only be bound per namespace"
done
reset_role='select(.kind == "Role" and .metadata.name == "nvca-operator-helm-nvca-operator-agent-validator-reset") | .rules[]'
agent_writes="$(q "${reset_role} | select(.verbs[] | test(\"^(create|update|patch|delete|deletecollection|\\\\*)$\")) | (.resourceNames // []) | join(\",\")" "${manifest}")"
test "${agent_writes}" = "cluster-validator-metrics-reset" ||
  fail "the agent may write in the operator namespace beyond the validator reset request: '${agent_writes}'"

# No agent ClusterRole grants Secret or ConfigMap access, impersonation,
# escalate, bind, namespace writes, or workload writes.
for role in $(q 'select(.kind == "ClusterRole" and (.metadata.name | test("-agent(-[a-z0-9-]+)?$"))) | .metadata.name' "${manifest}"); do
  rules="select(.kind == \"ClusterRole\" and .metadata.name == \"${role}\") | .rules[]"
  case "${role}" in
    *-agent-read | *-agent-mirror-read) ;; # bound per namespace only, checked above
    *)
      test -z "$(q "${rules} | select(.apiGroups[] == \"\") | select(.resources[] | test(\"^(secrets|configmaps|\\\\*)$\")) | .verbs" "${manifest}")" ||
        fail "agent ClusterRole ${role} grants Secret or ConfigMap access"
      ;;
  esac
  if [[ "${role}" == *-agent-provisioning ]]; then
    # Provisioning: namespaces, RoleBinding create, and bind on
    # nvca-namespaced only. The namespace guard confines all three.
    got="$(q "${rules} | (.resources | join(\",\")) + \":\" + (.verbs | join(\",\")) + \":\" + ((.resourceNames // []) | join(\",\"))" "${manifest}" | sort | tr '\n' ';')"
    test "${got}" = "clusterroles:bind:nvca-namespaced;namespaces:create,update,patch,delete:;rolebindings:create:;" ||
      fail "agent provisioning role grants '${got}'"
    continue
  fi
  test -z "$(q "${rules} | select(.verbs[] | test(\"^(impersonate|escalate|bind|\\\\*)$\")) | .resources" "${manifest}")" ||
    fail "agent ClusterRole ${role} grants impersonate, escalate, or bind"
  test -z "$(q "${rules} | select(.resources[] | test(\"^(namespaces|pods|pods/exec|pods/attach|deployments|replicasets|statefulsets|daemonsets|jobs|cronjobs|serviceaccounts|serviceaccounts/token|roles|rolebindings)$\")) | select(.verbs[] | test(\"^(create|update|patch|delete|deletecollection|\\\\*)$\")) | .resources" "${manifest}")" ||
    fail "agent ClusterRole ${role} grants namespace or workload writes"
done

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
test -n "$(q 'select(.kind == "ClusterRole" and .metadata.name == "nvca-operator-helm-nvca-operator-allowed-extra-types") | .rules[] | select(.resources[] == "dynamographdeployments") | .verbs' "${extra}")" ||
  fail "an allowed extra type is missing from the operator's extra-types role"

# NVCA matches config keys without regard to case, so the chart must as well.
mixed="${work_dir}/extra-types-mixed-case.yaml"
render "${mixed}" --set-string 'agentConfig.mergeConfig=Cluster:
  ValidationPolicy:
    name: Unrestricted
    AllowedExtraKubernetesTypes:
      - Group: nvidia.com
        Kind: DynamoGraphDeployment
        Resource: dynamographdeployments
        Version: v1alpha1'
for role in nvca-operator-helm-nvca-operator-agent-k8s nvca-operator-helm-nvca-operator-allowed-extra-types; do
  test -n "$(q "select(.kind == \"ClusterRole\" and .metadata.name == \"${role}\") | .rules[] | select(.resources[] == \"dynamographdeployments\") | .verbs" "${mixed}")" ||
    fail "an allowed extra type under mixed-case config keys is missing from ${role}"
done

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

# A release name long enough to be shortened must not make an agent role name
# equal the operator's ClusterRole name or another role's name.
for override in "$(printf 'n%.0s' {1..40})-agent" "$(printf 'n%.0s' {1..39})-agent-read" "$(printf 'n%.0s' {1..62})"; do
  long="${work_dir}/long-name.yaml"
  render "${long}" --set-string "fullnameOverride=${override}"
  names="$(q 'select(.kind == "ClusterRole") | .metadata.name' "${long}")"
  test -z "$(sort <<<"${names}" | uniq -d)" ||
    fail "ClusterRole names collide with fullnameOverride=${override}: $(sort <<<"${names}" | uniq -d | tr '\n' ' ')"
  agent_role="$(q 'select(.kind == "Deployment") | .spec.template.spec.containers[].env[] | select(.name == "NVCA_AGENT_ROLE_NAME") | .value' "${long}")"
  grep -qxF "${agent_role}" <<<"${names}" || fail "the operator's agent role name ${agent_role} is not a rendered ClusterRole"
  while read -r name; do
    test "${#name}" -le 63 || fail "agent ClusterRole name ${name} is longer than 63 characters"
  done < <(grep -F "${agent_role}" <<<"${names}")
done

# The guard allows the agent's mirror read binding only in the namespace the
# operator resolves as the Secret mirror source: an agentConfig.mergeConfig
# override wins over agent.secretMirrorNamespace, and no selector means none.
mirror_ns() {
  local out="${work_dir}/mirror.yaml"
  render "${out}" --api-versions admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy "$@"
  q 'select(.kind == "ValidatingAdmissionPolicy") | .spec.validations[].expression' "${out}" |
    grep -A1 -- '-agent-mirror-read' | sed -n "s/.*variables.ns == '\([^']*\)'.*/\1/p"
}
test "$(mirror_ns --set-string agent.secretMirrorNamespace=team-secrets)" = "" ||
  fail "the guard allows mirror read access while mirroring has no label selector"
test "$(mirror_ns --set-string agent.secretMirrorNamespace=team-secrets --set-string agent.secretMirrorLabelSelector=mirror=true)" = "team-secrets" ||
  fail "the guard does not allow mirror read access in agent.secretMirrorNamespace"
test "$(mirror_ns --set-string agent.secretMirrorNamespace=team-secrets --set-string 'agentConfig.mergeConfig=Agent:
  SecretMirrorSourceNamespace: other-secrets
  SecretMirrorLabelSelector: mirror=true')" = "other-secrets" ||
  fail "the guard does not follow a mirror source set in agentConfig.mergeConfig"

echo "least-privilege-rbac: ok"
