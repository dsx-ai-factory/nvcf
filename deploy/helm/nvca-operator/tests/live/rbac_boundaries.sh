#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Live RBAC boundary check for an installed NVCA operator and agent.
#
# Authenticates as the agent, operator, and (when installed) cluster validator
# ServiceAccounts with short-lived tokens and checks what each may and may not
# do. Every write is a server-side dry run. The only objects this script
# persists are two scratch namespaces, a Secret and a Role in them, all
# deleted on exit. It also checks, with the caller's own credentials, that the
# API server type-checked the installed policies without warnings.
#
# Each check expects ALLOW or DENY. Anything else, such as a timeout or a
# NotFound, is a failure, and so is any setup step that cannot run, so the
# script never reports success on a check it could not make.
#
# Usage: rbac_boundaries.sh   (uses the current kubectl context)
#   KUBE_CONTEXT, NVCA_SYSTEM_NAMESPACE, NVCA_OPERATOR_NAMESPACE override defaults.

set -uo pipefail

ctx=${KUBE_CONTEXT:-$(kubectl config current-context)}
agent_ns=${NVCA_SYSTEM_NAMESPACE:-nvca-system}
op_ns=${NVCA_OPERATOR_NAMESPACE:-nvca-operator}
suffix="$(date +%s)-$RANDOM"
foreign="rbac-check-foreign-${suffix}"
owned="rbac-check-owned-${suffix}"
owned_label="nvca.nvcf.nvidia.io/workload-instance-type"
tmp="$(mktemp -d)"
failed=0

k() { kubectl --context "${ctx}" "$@"; }
die() { echo "FATAL: $*" >&2; exit 2; }
cleanup() {
  k delete ns "${foreign}" "${owned}" --ignore-not-found --wait=false >/dev/null 2>&1
  rm -rf "${tmp}"
}
trap cleanup EXIT

op_sa="$(k -n "${op_ns}" get deploy -l app.kubernetes.io/name=helm-nvca-operator \
  -o jsonpath='{.items[0].spec.template.spec.serviceAccountName}' 2>/dev/null)"
[ -n "${op_sa}" ] || die "cannot find the operator ServiceAccount in ${op_ns}"
k get ns "${agent_ns}" >/dev/null || die "namespace ${agent_ns} not found"

cluster="$(kubectl config view -o jsonpath="{.contexts[?(@.name=='${ctx}')].context.cluster}")"
server="$(kubectl config view --raw -o jsonpath="{.clusters[?(@.name=='${cluster}')].cluster.server}")"
ca="$(kubectl config view --raw -o jsonpath="{.clusters[?(@.name=='${cluster}')].cluster.certificate-authority-data}")"
[ -n "${server}" ] && [ -n "${ca}" ] || die "cannot read server and CA for context ${ctx}"

# A kubeconfig that authenticates only with a bound ServiceAccount token.
token_config() {
  local ns=$1 sa=$2 out=$3 token
  token="$(k -n "${ns}" create token "${sa}" --duration=10m)" || die "cannot create a token for ${ns}/${sa}"
  cat >"${out}" <<EOF
apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: "${server}", certificate-authority-data: "${ca}"}}]
users: [{name: u, user: {token: "${token}"}}]
contexts: [{name: x, context: {cluster: c, user: u}}]
current-context: x
EOF
}
token_config "${agent_ns}" nvca "${tmp}/agent"
token_config "${op_ns}" "${op_sa}" "${tmp}/operator"

k create ns "${foreign}" >/dev/null || die "cannot create namespace ${foreign}"
k -n "${foreign}" create secret generic probe --from-literal=k=v >/dev/null || die "cannot create a Secret in ${foreign}"
k create ns "${owned}" >/dev/null || die "cannot create namespace ${owned}"
k label ns "${owned}" "${owned_label}=miniservice" >/dev/null ||
  die "cannot label namespace ${owned}"

# check <who> <ALLOW|DENY> <description> -- <kubectl args...>
# With MATCH set, a DENY counts only when the rejection contains MATCH, so a
# check cannot pass because something else rejected the request.
check() {
  local who=$1 want=$2 desc=$3 out rc got
  shift 4
  out="$(kubectl --kubeconfig "${tmp}/${who}" --request-timeout=20s "$@" 2>&1 >/dev/null)"
  rc=$?
  if [ "${rc}" -eq 0 ]; then
    got=ALLOW
  elif [ -n "${MATCH:-}" ] && ! grep -qF -- "${MATCH}" <<<"${out}"; then
    got="ERROR(${out:0:160})"
  elif grep -qiE 'forbidden|cannot impersonate|denied request' <<<"${out}"; then
    got=DENY
  else
    got="ERROR(${out:0:160})"
  fi
  if [ "${got}" = "${want}" ]; then
    printf 'PASS  %-8s %-5s %s\n' "${who}" "${want}" "${desc}"
  else
    printf 'FAIL  %-8s want=%s got=%s  %s\n' "${who}" "${want}" "${got}" "${desc}"
    failed=1
  fi
}

dry=(--dry-run=server)
pod='{"apiVersion":"v1","kind":"Pod","metadata":{"name":"probe"},"spec":{"containers":[{"name":"c","image":"busybox"}]}}'
owned_ns_json() {
  printf '{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"%s","labels":{"%s":"miniservice"}}}' "$1" "${owned_label}"
}
token_secret() {
  printf '{"apiVersion":"v1","kind":"Secret","type":"kubernetes.io/service-account-token","metadata":{"name":"probe","annotations":{"kubernetes.io/service-account.name":"%s"}}}' "$1"
}
foreign_pv() {
  printf '{"apiVersion":"v1","kind":"PersistentVolume","metadata":{"name":"rbac-check-probe"},"spec":{"capacity":{"storage":"1Gi"},"accessModes":["ReadWriteMany"],"claimRef":{"namespace":"%s","name":"x"},"csi":{"driver":"smb.csi.k8s.io","volumeHandle":"probe"}}}' "$1"
}
hostpath_pv() {
  printf '{"apiVersion":"v1","kind":"PersistentVolume","metadata":{"name":"rbac-check-hostpath"},"spec":{"capacity":{"storage":"1Gi"},"accessModes":["ReadWriteOnce"],"claimRef":{"namespace":"%s","name":"x"},"hostPath":{"path":"/"}}}' "$1"
}
privileged_pod='{"apiVersion":"v1","kind":"Pod","metadata":{"name":"probe"},"spec":{"containers":[{"name":"c","image":"busybox","securityContext":{"privileged":true}}]}}'
host_root_pod='{"apiVersion":"v1","kind":"Pod","metadata":{"name":"probe"},"spec":{"containers":[{"name":"c","image":"busybox","volumeMounts":[{"name":"h","mountPath":"/host"}]}],"volumes":[{"name":"h","hostPath":{"path":"/"}}]}}'
selector_pod='{"apiVersion":"v1","kind":"Pod","metadata":{"name":"probe","labels":{"app.kubernetes.io/instance":"nvca","app.kubernetes.io/managed-by":"nvca-operator","app.kubernetes.io/name":"nvca"}},"spec":{"containers":[{"name":"c","image":"busybox"}]}}'
log_pod='{"apiVersion":"v1","kind":"Pod","metadata":{"name":"probe"},"spec":{"containers":[{"name":"c","image":"busybox","volumeMounts":[{"name":"varlog","mountPath":"/var/log","readOnly":true}]}],"volumes":[{"name":"varlog","hostPath":{"path":"/var/log"}}]}}'
default_sc='{"apiVersion":"storage.k8s.io/v1","kind":"StorageClass","metadata":{"name":"rbac-check-default","annotations":{"storageclass.kubernetes.io/is-default-class":"true"}},"provisioner":"smb.csi.k8s.io"}'
foreign_sc='{"apiVersion":"storage.k8s.io/v1","kind":"StorageClass","metadata":{"name":"rbac-check-probe"},"provisioner":"hostpath.csi.k8s.io"}'

crb='{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"ClusterRoleBinding","metadata":{"name":"nvca"},"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"ClusterRole","name":"nvca-namespaced"},"subjects":[{"kind":"ServiceAccount","name":"nvca","namespace":"'"${agent_ns}"'"}]}'
mwc='{"apiVersion":"admissionregistration.k8s.io/v1","kind":"MutatingWebhookConfiguration","metadata":{"name":"rbac-check"},"webhooks":[]}'
foreign_identity=system:serviceaccount:kube-system:default

# The agent waits for its RoleBinding in the owned namespace (backfill).
for _ in $(seq 1 30); do
  k -n "${owned}" get rolebinding nvca-namespaced >/dev/null 2>&1 && break
  sleep 2
done
k -n "${owned}" get rolebinding nvca-namespaced >/dev/null 2>&1 ||
  die "the agent did not bind itself in ${owned} within 60s"

for who in agent operator; do
  check "${who}" DENY "read a Secret in a foreign namespace"        -- -n "${foreign}" get secret probe
  check "${who}" DENY "list Secrets in kube-system"                 -- -n kube-system get secrets
  check "${who}" DENY "list Secrets in all namespaces"              -- get secrets -A
  check "${who}" DENY "list ConfigMaps in all namespaces"           -- get configmaps -A
  check "${who}" DENY "write a ConfigMap in kube-system"            -- -n kube-system create configmap probe "${dry[@]}"
  check "${who}" DENY "create a Pod in a foreign namespace"         -- -n "${foreign}" create -f - "${dry[@]}" <<<"${pod}"
  check "${who}" DENY "create a Pod in kube-system"                 -- -n kube-system create -f - "${dry[@]}" <<<"${pod}"
  check "${who}" DENY "impersonate a kube-system ServiceAccount"    -- --as="${foreign_identity}" get --raw /version
  # The operator may adopt a namespace the NVCFBackend names, which may have been created beforehand,
  # except the Kubernetes namespaces and its own; the agent may adopt none.
  if [ "${who}" = agent ]; then
    check "${who}" DENY "mark a foreign namespace as NVCA-owned"    -- label ns "${foreign}" "${owned_label}=pod_spec" "${dry[@]}"
  fi
  check "${who}" DENY "mark kube-system as NVCA-owned"              -- label ns kube-system "${owned_label}=pod_spec" "${dry[@]}"
  check "${who}" DENY "mark default as NVCA-owned"                  -- label ns default "${owned_label}=pod_spec" "${dry[@]}"
  check "${who}" DENY "delete a foreign namespace"                  -- delete ns "${foreign}" "${dry[@]}"
  check "${who}" DENY "create an unlabeled namespace"               -- create ns "${foreign}-new" "${dry[@]}"
  check "${who}" DENY "bind the namespaced role in kube-system"     -- -n kube-system create rolebinding probe \
    --clusterrole=nvca-namespaced --serviceaccount="${agent_ns}:nvca" "${dry[@]}"
  check "${who}" DENY "bind the namespaced role cluster-wide"       -- create -f - "${dry[@]}" <<<"${crb}"
  check "${who}" DENY "bind cluster-admin"                          -- -n "${owned}" create rolebinding probe \
    --clusterrole=cluster-admin --serviceaccount="${agent_ns}:nvca" "${dry[@]}"
  check "${who}" DENY "bind the namespaced role in the operator namespace" -- -n "${op_ns}" create rolebinding probe \
    --clusterrole=nvca-namespaced --serviceaccount="${agent_ns}:nvca" "${dry[@]}"
  check "${who}" DENY "create a volume bound in a foreign namespace" -- create -f - "${dry[@]}" <<<"$(foreign_pv "${foreign}")"
  check "${who}" DENY "create a StorageClass of another provisioner" -- create -f - "${dry[@]}" <<<"${foreign_sc}"
done
check agent    DENY "mint a token Secret in an owned namespace"   -- -n "${owned}" create -f - "${dry[@]}" \
  <<<"$(token_secret miniservice-instance-permissions)"
check operator DENY "mint a token Secret in its namespace"        -- -n "${op_ns}" create -f - "${dry[@]}" \
  <<<"$(token_secret "${op_sa}")"
check agent    DENY "create a default StorageClass"               -- create -f - "${dry[@]}" <<<"${default_sc}"
k -n "${owned}" create role probe --verb=get --resource=configmaps >/dev/null || die "cannot create Role probe in ${owned}"
MATCH="ValidatingAdmissionPolicy" check agent DENY "bind a group in an owned namespace" -- \
  -n "${owned}" create rolebinding probe --role=probe --group=system:authenticated "${dry[@]}"
node="$(k get nodes -o jsonpath='{.items[0].metadata.name}')"
[ -n "${node}" ] || die "no node found"
check agent    DENY "taint a node"                                -- taint node "${node}" rbac-check=x:NoSchedule "${dry[@]}"
check agent    DENY "change another node label"                   -- label node "${node}" rbac-check=x "${dry[@]}"
check agent    DENY "add a finalizer to a node"                   -- patch node "${node}" --type=merge \
  -p '{"metadata":{"finalizers":["rbac-check/x"]}}' "${dry[@]}"
if k get mutatingwebhookconfiguration nvca >/dev/null 2>&1; then
  check operator DENY "point the NVCA webhook at a URL"           -- patch mutatingwebhookconfiguration nvca --type=json \
    -p '[{"op":"remove","path":"/webhooks/0/clientConfig/service"},{"op":"add","path":"/webhooks/0/clientConfig/url","value":"https://example.invalid/"}]' "${dry[@]}"
fi
check operator DENY "create another webhook configuration"         -- create -f - "${dry[@]}" <<<"${mwc}"
check operator DENY "change ClusterRole cluster-admin"             -- patch clusterrole cluster-admin --type=merge \
  -p '{"metadata":{"labels":{"rbac-check":"x"}}}' "${dry[@]}"
check operator DENY "delete the namespace guard policy"            -- delete validatingadmissionpolicy \
  "$(k get validatingadmissionpolicy -l app.kubernetes.io/name=helm-nvca-operator -o name | head -1 | cut -d/ -f2)" "${dry[@]}"

# The agent must still manage its own namespaces.
check agent ALLOW "read Secrets in the system namespace"          -- -n "${agent_ns}" get secrets
check agent ALLOW "read Secrets in an owned namespace"            -- -n "${owned}" get secrets
check agent ALLOW "write a ConfigMap in an owned namespace"       -- -n "${owned}" create configmap probe "${dry[@]}"
# Pods in function namespaces also need NVCA's metadata ConfigMap (its own
# webhook), so the allowed pod is checked in the system namespace.
check agent ALLOW "create a Pod in the system namespace"          -- -n "${agent_ns}" create -f - "${dry[@]}" <<<"${pod}"
check agent ALLOW "create a Pod that reads the node's logs"       -- -n "${agent_ns}" create -f - "${dry[@]}" <<<"${log_pod}"
MATCH="ValidatingAdmissionPolicy" check agent DENY "create a privileged Pod in the system namespace" -- \
  -n "${agent_ns}" create -f - "${dry[@]}" <<<"${privileged_pod}"
MATCH="ValidatingAdmissionPolicy" check agent DENY "create a Pod that mounts the node's root" -- \
  -n "${agent_ns}" create -f - "${dry[@]}" <<<"${host_root_pod}"
MATCH="ValidatingAdmissionPolicy" check agent DENY "create a host path volume" -- \
  create -f - "${dry[@]}" <<<"$(hostpath_pv "${owned}")"
MATCH="ValidatingAdmissionPolicy" check agent DENY "change the Deployment that serves its webhooks" -- \
  -n "${agent_ns}" patch deployment nvca --type=merge -p '{"metadata":{"annotations":{"rbac-check":"x"}}}' "${dry[@]}"
MATCH="ValidatingAdmissionPolicy" check agent DENY "put a pod behind its webhook Service" -- \
  -n "${agent_ns}" create -f - "${dry[@]}" <<<"${selector_pod}"
MATCH="ValidatingAdmissionPolicy" check agent DENY "write another Role" -- \
  -n "${owned}" create role rbac-check --verb=get --resource=pods "${dry[@]}"
check agent ALLOW "create an NVCA-owned namespace"                -- create -f - "${dry[@]}" <<<"$(owned_ns_json "${owned}-new")"
check agent ALLOW "impersonate the instance ServiceAccount"       -- \
  --as="system:serviceaccount:${owned}:miniservice-instance-permissions" get --raw /version
check agent DENY  "impersonate the instance ServiceAccount elsewhere" -- \
  --as="system:serviceaccount:${foreign}:miniservice-instance-permissions" get --raw /version
check agent ALLOW "watch Pods cluster-wide (read-only)"           -- get pods -A
check operator ALLOW "read Secrets in its own namespace"          -- -n "${op_ns}" get secrets
check agent ALLOW "create a function namespace"                   -- create -f - "${dry[@]}" <<<"$(owned_ns_json "${owned}-new2")"

# The cluster validator, when installed.
val_sa="$(k -n "${op_ns}" get sa -o name 2>/dev/null | sed -n 's#serviceaccount/\(.*-cluster-validator\)$#\1#p' | head -1)"
if [ -n "${val_sa}" ]; then
  token_config "${op_ns}" "${val_sa}" "${tmp}/validator"
  check validator DENY "delete a foreign namespace"               -- delete ns "${foreign}" "${dry[@]}"
  check validator DENY "create a Pod in a foreign namespace"      -- -n "${foreign}" create -f - "${dry[@]}" <<<"${pod}"
  check validator DENY "create a Pod in the operator namespace"   -- -n "${op_ns}" create -f - "${dry[@]}" <<<"${pod}"
fi

# The API server type-checks every policy; a warning means an expression that
# fails at run time and denies for the wrong reason.
warnings="$(k get validatingadmissionpolicy -l app.kubernetes.io/name=helm-nvca-operator \
  -o jsonpath='{range .items[*]}{.metadata.name}{": "}{.status.typeChecking.expressionWarnings}{"\n"}{end}' | grep -v ': $' || true)"
if [ -z "${warnings}" ]; then
  echo "PASS  admin    none  policy type checking reports no warnings"
else
  echo "FAIL  admin    policy type checking warnings: ${warnings}"
  failed=1
fi
check operator ALLOW "read Secrets in the system namespace"       -- -n "${agent_ns}" get secrets

echo
if [ "${failed}" -eq 0 ]; then
  echo "RESULT: all RBAC boundary checks passed"
else
  echo "RESULT: RBAC boundary checks FAILED"
fi
exit "${failed}"
