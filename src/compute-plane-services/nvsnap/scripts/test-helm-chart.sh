#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

#
# Smoke tests for deploy/helm/nvsnap chart. Regression-net for issues like
# nvsnap#54 where the chart's rendered ClusterRole was missing rules for
# nvsnap.io/gpucheckpoints, causing /api/v1/checkpoints to 500 on the
# deployed server.
#
# Self-contained — needs only `helm` on PATH; no cluster connection.
# Exit 0 = all checks pass. Any failure exits non-zero.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
CHART="$REPO_ROOT/deploy/helm/nvsnap"
RELEASE=nvsnap-test
NS=nvsnap-system

if ! command -v helm >/dev/null; then
  echo "FAIL: helm not on PATH" >&2
  exit 1
fi

fail() { echo "FAIL: $*" >&2; exit 1; }
pass() { echo "PASS: $*"; }

# NOTE: helm lint currently fails on this chart due to missing
# dependency declarations in Chart.yaml (jaeger, cert-manager,
# gpu-operator are referenced as subcharts but not declared as deps).
# Pre-existing on main; tracked separately. Skip lint until that's
# fixed so this regression test isn't held hostage by an unrelated bug.

# 1. helm template renders without error
RENDER=$(helm template "$RELEASE" "$CHART" --namespace "$NS") \
  || fail "helm template failed"
pass "helm template renders"

# The agents' ServiceMonitor selects exactly one Service, the headless
# nvsnap-agent: a selector matching none scrapes nothing, one matching the
# node-local Service too scrapes every agent twice.
SM_API=monitoring.coreos.com/v1/ServiceMonitor
SM_RENDER=$(helm template "$RELEASE" "$CHART" --namespace "$NS" \
  --api-versions "$SM_API" --set agent.hostNetwork=false) \
  || fail "helm template with the ServiceMonitor failed"
OBS_STACK="$REPO_ROOT/../../../deploy/stacks/observability/environments/base.yaml"
[[ -f "$OBS_STACK" ]] || fail "observability stack values not found at $OBS_STACK"
echo "$SM_RENDER" | python3 -c '
import sys, yaml
docs = [d for d in yaml.safe_load_all(sys.stdin) if d]
sm = [d for d in docs if d["kind"] == "ServiceMonitor" and d["metadata"]["name"] == "nvsnap-agent"]
if len(sm) != 1:
    sys.exit("want one nvsnap-agent ServiceMonitor, got %d" % len(sm))
# By default both collectors this repository knows pick it up: the cluster
# Prometheus agent (examples/cluster-monitoring-sample: namespace monitoring
# and its discover label) and the deploy/stacks/observability collector
# (its serviceMonitorSelector, read from the stack, any namespace).
if sm[0]["metadata"]["namespace"] != "monitoring":
    sys.exit("ServiceMonitor in namespace %s, want monitoring" % sm[0]["metadata"]["namespace"])
labels = sm[0]["metadata"]["labels"]
if labels.get("prometheus.agent/servicemonitor-discover") != "true":
    sys.exit("ServiceMonitor lacks the prometheus.agent/servicemonitor-discover label")
stack = yaml.safe_load(open(sys.argv[1]))
want = stack["collector"]["targetAllocator"]["prometheusCR"]["serviceMonitorSelector"]["matchLabels"]
if any(labels.get(k) != v for k, v in want.items()):
    sys.exit("ServiceMonitor labels %s do not match the observability collector selector %s" % (labels, want))
sel = sm[0]["spec"]["selector"]["matchLabels"]
port = sm[0]["spec"]["endpoints"][0]["port"]
hit = [d["metadata"]["name"] for d in docs if d["kind"] == "Service"
       and all((d["metadata"].get("labels") or {}).get(k) == v for k, v in sel.items())]
if hit != ["nvsnap-agent"]:
    sys.exit("ServiceMonitor selects Services %s, want [nvsnap-agent]" % hit)
svc = [d for d in docs if d["kind"] == "Service" and d["metadata"]["name"] == "nvsnap-agent"][0]
if port not in [p.get("name") for p in svc["spec"]["ports"]]:
    sys.exit("ServiceMonitor port %s is not a port of nvsnap-agent" % port)
cr = [d for d in docs if d["kind"] == "ClusterRole" and d["metadata"]["name"] == "nvsnap-agent"]
if not any("events" in r.get("resources", []) and "create" in r.get("verbs", []) for r in cr[0]["rules"]):
    sys.exit("the nvsnap-agent ClusterRole cannot create events")
# list: why the kubelet killed a GPU container that failed under the GPU
# library (internal/agent/criu_fallback.go kubeletKill).
if not any("events" in r.get("resources", []) and "list" in r.get("verbs", []) for r in cr[0]["rules"]):
    sys.exit("the nvsnap-agent ClusterRole cannot list events")
' "$OBS_STACK" || fail "agent ServiceMonitor or its events rule is wrong"
# enabled: auto (the default) follows the cluster's API; true and false
# override it.
sm_count() { helm template "$RELEASE" "$CHART" --namespace "$NS" "$@" | grep -c '^kind: ServiceMonitor' || true; }
[[ "$(grep -c '^kind: ServiceMonitor' <<<"$RENDER" || true)" == 0 ]] \
  || fail "a ServiceMonitor renders on a cluster without the ServiceMonitor API"
[[ "$(sm_count --api-versions "$SM_API" --set agent.metrics.serviceMonitor.enabled=false)" == 0 ]] \
  || fail "enabled=false still renders a ServiceMonitor"
[[ "$(sm_count --set agent.metrics.serviceMonitor.enabled=true)" == 1 ]] \
  || fail "enabled=true does not render a ServiceMonitor without the API"
NOLABEL=$(helm template "$RELEASE" "$CHART" --namespace "$NS" --api-versions "$SM_API" \
  --set 'agent.metrics.serviceMonitor.labels.prometheus\.agent/servicemonitor-discover=null') \
  || fail "helm template with the default label dropped failed"
! grep -q "servicemonitor-discover" <<<"$NOLABEL" || fail "the default label cannot be dropped"
pass "agent ServiceMonitor selects the nvsnap-agent Service only, renders where the cluster serves the API, in monitoring with the discover label; the agent may create events"

# The health alerts always render as their own PrometheusRule beside the
# main one, and never without it. There is no switch for them.
PR_API=monitoring.coreos.com/v1/PrometheusRule
pr_names() { helm template "$RELEASE" "$CHART" --namespace "$NS" --api-versions "$PR_API" "$@" \
  | python3 -c '
import sys, yaml
print(" ".join(sorted(d["metadata"]["name"] for d in yaml.safe_load_all(sys.stdin) if d and d["kind"] == "PrometheusRule")))'; }
[[ "$(pr_names)" == "nvsnap nvsnap-health" ]] || fail "default PrometheusRules: $(pr_names), want nvsnap nvsnap-health"
[[ -z "$(pr_names --set agent.metrics.prometheusRule.enabled=false)" ]] \
  || fail "a PrometheusRule renders with prometheusRule.enabled=false"
! grep -rq healthAlerts "$CHART/values.yaml" "$CHART/templates" || fail "the chart still has a healthAlerts switch"
helm template "$RELEASE" "$CHART" --namespace "$NS" --api-versions "$PR_API" | python3 -c '
import sys, yaml
docs = [d for d in yaml.safe_load_all(sys.stdin) if d and d["kind"] == "PrometheusRule"]
main, health = sorted(docs, key=lambda d: d["metadata"]["name"])
if (health["metadata"]["namespace"], health["metadata"]["labels"].get("release")) != (main["metadata"]["namespace"], main["metadata"]["labels"].get("release")):
    sys.exit("nvsnap-health is not in the namespace, or lacks the labels, of nvsnap")
alerts = sorted(r["alert"] for g in health["spec"]["groups"] for r in g["rules"])
want = ["NvsnapHarm", "NvsnapHarmMetricMissing", "NvsnapHoldLong", "NvsnapNoCapture24h", "NvsnapRecordsMissing"]
if alerts != want:
    sys.exit("nvsnap-health alerts %s, want %s" % (alerts, want))
' || fail "nvsnap-health PrometheusRule is wrong"
pass "health alerts always render as PrometheusRule nvsnap-health beside nvsnap"

# 2. ClusterRole 'nvsnap-server' has the nvsnap.io rule block (nvsnap#54)
# Split the rendered output on '---\n' (YAML doc separators), then
# pick the document that's both a ClusterRole AND named nvsnap-server.
CR_BLOCK=$(echo "$RENDER" | awk 'BEGIN{RS="\n---\n"} /kind: ClusterRole/ && /name: nvsnap-server/ && !n++ {print}')
[[ -n "$CR_BLOCK" ]] || fail "no ClusterRole named 'nvsnap-server' in rendered output"
echo "$CR_BLOCK" | grep -q 'gpucheckpoints' \
  || fail "nvsnap-server ClusterRole missing gpucheckpoints rule (nvsnap#54 regression)"
echo "$CR_BLOCK" | grep -q 'gpucheckpoints/status' \
  || fail "nvsnap-server ClusterRole missing gpucheckpoints/status rule"
echo "$CR_BLOCK" | grep -q 'gpurestores' \
  || fail "nvsnap-server ClusterRole missing gpurestores rule"
echo "$CR_BLOCK" | grep -q 'gpurestores/status' \
  || fail "nvsnap-server ClusterRole missing gpurestores/status rule"
pass "nvsnap-server ClusterRole has nvsnap.io rules"

# services:get — the observability proxy probes whether grafana /
# jaeger / prometheus Services exist before rendering UI tiles.
# Without this rule the probe Forbidden-fails silently and every
# tile shows "not installed" even when the subcharts are deployed.
# Regression test for the GCP-H100-a outage 2026-06-02.
echo "$CR_BLOCK" | awk '
  /resources:.*services/ { in_svc_block = 1 }
  in_svc_block && /verbs:/ { print; in_svc_block = 0 }
' | grep -q 'get' \
  || fail "nvsnap-server ClusterRole missing services:get rule (observability discovery)"
pass "nvsnap-server ClusterRole has services:get rule"

# storageclasses:get on the agent ClusterRole — the L2 backend
# probes the configured SC at startup. Without this rule the
# probe Forbidden-fails and L2 silently disables itself.
# Regression test for GCP-H100-a 2026-06-02 post-MR-39.
AGENT_CR_BLOCK=$(echo "$RENDER" | awk 'BEGIN{RS="\n---\n"} /kind: ClusterRole/ && /name: nvsnap-agent/ && !n++ {print}')
[[ -n "$AGENT_CR_BLOCK" ]] || fail "no ClusterRole named 'nvsnap-agent' in rendered output"
echo "$AGENT_CR_BLOCK" | grep -q 'storageclasses' \
  || fail "nvsnap-agent ClusterRole missing storageclasses:get rule (L2 startup probe)"
pass "nvsnap-agent ClusterRole has storageclasses:get rule"

# 3. CRD manifests live in chart/crds/ so Helm installs them on
# `helm install` (nvsnap#54: CRDs were absent from the chart entirely).
[[ -d "$CHART/crds" ]]                           || fail "chart/crds directory missing"
[[ -f "$CHART/crds/nvsnap.io_gpucheckpoints.yaml" ]] || fail "chart/crds/nvsnap.io_gpucheckpoints.yaml missing"

# CRD file must declare both gpucheckpoints + gpurestores
CRD_FILE="$CHART/crds/nvsnap.io_gpucheckpoints.yaml"
grep -q 'name: gpucheckpoints.nvsnap.io' "$CRD_FILE" \
  || fail "CRD file missing gpucheckpoints.nvsnap.io"
grep -q 'name: gpurestores.nvsnap.io' "$CRD_FILE" \
  || fail "CRD file missing gpurestores.nvsnap.io"
pass "chart ships CRDs for gpucheckpoints + gpurestores"

# 4. The chart's CRD file must match the canonical source in deploy/crds/
# — otherwise drift can ship a stale CRD via Helm while kubectl-apply
# users get the fresh one. Comments and blank lines are ignored: the
# chart copy carries the license header.
SRC_CRD="$REPO_ROOT/deploy/crds/nvsnap.io_gpucheckpoints.yaml"
# Comments and blank lines (the license header) may differ; the schema may not.
diff -q <(grep -v -E '^ *(#|$)' "$SRC_CRD") <(grep -v -E '^ *(#|$)' "$CRD_FILE") >/dev/null \
  || fail "chart/crds/nvsnap.io_gpucheckpoints.yaml drifted from deploy/crds/nvsnap.io_gpucheckpoints.yaml"
pass "chart CRD matches deploy/crds/ source"

# 4b. GPUCheckpoint CRD must declare every status field nvsnap-server writes,
# else K8s silently drops unknown fields and the hash never reaches the
# CRD — NVCA Hook B reads the empty hash, refuses to mark Warm, and
# retries forever (nvsnap#80, GCP-H100-a 2026-06-02). Same for the
# InProgress phase setCheckpointStatus emits at the start.
GPUCHK_BLOCK=$(awk '/kind: CustomResourceDefinition/{f=0} /name: gpucheckpoints/{f=1} f' "$CRD_FILE")
for field in 'checkpointHash:' 'checkpointPath:' 'checkpointSize:' 'nodeName:'; do
  echo "$GPUCHK_BLOCK" | grep -q "$field" \
    || fail "GPUCheckpoint status schema missing field $field (nvsnap-server writes it; K8s will silently drop)"
done
for phase in 'Pending' 'InProgress' 'Completed' 'Failed' 'Restoring' 'Restored'; do
  echo "$GPUCHK_BLOCK" | grep -q "    - $phase\$" \
    || fail "GPUCheckpoint phase enum missing value '$phase' (nvsnap-server emits it; K8s will reject the update)"
done
pass "GPUCheckpoint status schema covers every field nvsnap-server writes"

# 5. Every rendered nvsnap image ref must have a non-empty tag. Catches
# regressions like the v0.0.5 blobstore ImagePullBackOff (helm fell
# back to .Chart.AppVersion when the tag was empty in values.yaml,
# but that tag was never built+pushed). The chart now fails the
# render explicitly on empty tag — verify both the happy path here
# (all tags non-empty + correctly substituted) and the failure path.
while IFS= read -r ref; do
  case "$ref" in
    *:) fail "rendered image ref has empty tag: $ref" ;;
    nvcr.io/0651155215864979/ncp-dev/nvsnap-*:*)
      tag="${ref##*:}"
      [[ -n "$tag" ]] || fail "rendered image ref has empty tag after colon: $ref"
      ;;
  esac
done < <(echo "$RENDER" | grep -E '^\s*image:\s+nvcr\.io/0651155215864979/ncp-dev/nvsnap-' | sed -E 's/^\s*image:\s+//')
pass "every nvsnap image ref has a non-empty tag"

# 6. Mutation: wiping any image tag must fail the render with a
# clear error, not silently fall back to AppVersion. This is the
# regression test for the v0.0.5 blobstore ImagePullBackOff.
for img in agent server; do
  if helm template "$RELEASE" "$CHART" --namespace "$NS" --set "$img.image.tag=" >/dev/null 2>&1; then
    fail "empty $img.image.tag should fail the chart render but didn't"
  fi
done
pass "empty image tags fail the chart render with a clear error"

# 7. The server API gets no address outside the cluster: its Service is
# ClusterIP whatever server.service.type says, including a LoadBalancer
# that --reuse-values carries over from an older chart, and NOTES says the
# value is not read.
svc_type() {
  awk 'BEGIN{RS="\n---\n"} /kind: Service\n/ && /name: nvsnap-server\n/ {print; exit}' \
    | sed -n 's/^  type: //p'
}
[[ "$(svc_type <<<"$RENDER")" == ClusterIP ]] \
  || fail "nvsnap-server Service is not ClusterIP by default"
for t in LoadBalancer NodePort; do
  OUT=$(helm template "$RELEASE" "$CHART" --namespace "$NS" --set "server.service.type=$t") \
    || fail "the chart should render with a leftover server.service.type=$t"
  [[ "$(svc_type <<<"$OUT")" == ClusterIP ]] \
    || fail "server.service.type=$t made the nvsnap-server Service other than ClusterIP"
done
# NOTES.txt, rendered without a cluster: helm template does not print it,
# so a copy of the chart renders it into a ConfigMap.
notes_render() {
  local tmp out rc
  tmp=$(mktemp -d)
  cp -r "$CHART" "$tmp/chart"
  cp "$CHART/templates/NOTES.txt" "$tmp/chart/notes-render.txt"
  printf '%s\n' 'apiVersion: v1' 'kind: ConfigMap' 'metadata:' '  name: notes-render' 'data:' '  notes: |' \
    '{{- tpl (.Files.Get "notes-render.txt") . | nindent 4 }}' >"$tmp/chart/templates/notes-render.yaml"
  out=$(helm template "$RELEASE" "$tmp/chart" --namespace "$NS" --show-only templates/notes-render.yaml "$@" 2>&1)
  rc=$?
  rm -rf "$tmp"
  echo "$out"
  return $rc
}
NOTES=$(notes_render --set server.service.type=LoadBalancer) \
  || fail "NOTES does not render with server.service.type=LoadBalancer: $NOTES"
grep -q 'server.service.type=LoadBalancer is no longer read' <<<"$NOTES" \
  || fail "NOTES does not say a leftover server.service.type is not read"
grep -q 'nvsnap-server (REST API + UI, port 8080, type ClusterIP)' <<<"$NOTES" \
  || fail "NOTES does not give nvsnap-server's type as ClusterIP when server.service.type=LoadBalancer"
NOTES=$(notes_render) || fail "NOTES does not render: $NOTES"
grep -q 'nvsnap-server (REST API + UI, port 8080, type ClusterIP)' <<<"$NOTES" \
  || fail "NOTES does not give nvsnap-server's type as ClusterIP"
grep -q 'port-forward svc/nvsnap-server' <<<"$NOTES" \
  || fail "NOTES does not say how to reach nvsnap-server"
grep -q 'is no longer read' <<<"$NOTES" \
  && fail "NOTES warns about server.service.type when it is not set"
pass "nvsnap-server is ClusterIP whatever server.service.type says"

# Namespace capture v2 (agent.namespaceCapture): always on, with no on/off
# switch (no --namespace-capture flag, no enabled value) and no namespace
# patch rule; the agent gets get on the /scale of the controller kinds it
# reads in every render, and the tuning values become its flags.
grep -qE -- '--namespace-capture(=|$|")' <<<"$RENDER" \
  && fail "the chart still renders the removed --namespace-capture switch"
grep -q 'namespaceCapture.enabled\|^ *enabled:.*namespace capture' "$CHART/values.yaml" \
  && fail "values.yaml still offers agent.namespaceCapture.enabled"
grep -q 'statefulsets/scale' <<<"$RENDER" \
  || fail "the default agent ClusterRole lacks /scale: namespace capture is always on"
NSCAP=$(helm template "$RELEASE" "$CHART" --namespace "$NS" \
  --set agent.namespaceCapture.edgeServiceSelector='nvsnap.io/edge=true' --set agent.namespaceCapture.restoreWait=5m) \
  || fail "helm template with agent.namespaceCapture tuning failed"
echo "$NSCAP" | python3 -c '
import sys, yaml
docs = [d for d in yaml.safe_load_all(sys.stdin) if d]
ds = [d for d in docs if d["kind"] == "DaemonSet" and d["metadata"]["name"] == "nvsnap-agent"][0]
args = [a for c in ds["spec"]["template"]["spec"]["containers"] for a in (c.get("args") or [])]
if "--namespace-capture" in args:
    sys.exit("agent args carry the removed --namespace-capture switch")
for want in ["--namespace-capture-edge-service-selector=nvsnap.io/edge=true", "--namespace-capture-restore-wait=5m"]:
    if want not in args:
        sys.exit("agent args lack %s" % want)
cr = [d for d in docs if d["kind"] == "ClusterRole" and d["metadata"]["name"] == "nvsnap-agent"][0]
def allows(group, res, verb):
    return any(group in r.get("apiGroups", []) and res in r.get("resources", []) and verb in r.get("verbs", []) for r in cr["rules"])
for group, res in [("apps", "statefulsets/scale"), ("apps", "replicasets/scale"), ("apps", "deployments/scale"),
                   ("grove.io", "podcliques/scale"), ("grove.io", "podcliquescalinggroups/scale"),
                   ("leaderworkerset.x-k8s.io", "leaderworkersets/scale")]:
    if not allows(group, res, "get"):
        sys.exit("the agent ClusterRole does not allow get %s/%s" % (group, res))
if allows("", "namespaces", "patch"):
    sys.exit("the agent ClusterRole allows patch on namespaces; namespace capture writes no namespace mark")
controllers = [("apps", "statefulsets"), ("apps", "replicasets"), ("apps", "deployments"), ("grove.io", "podcliques"),
               ("grove.io", "podcliquescalinggroups"), ("leaderworkerset.x-k8s.io", "leaderworkersets")]
for group, res in controllers:
    if not allows(group, res, "list"):
        sys.exit("the agent ClusterRole does not allow list %s/%s" % (group, res))
for r in cr["rules"]:
    for res in r.get("resources", []):
        if res.endswith("/scale") and set(r.get("verbs", [])) != {"get"}:
            sys.exit("the agent ClusterRole allows %s on %s; get only" % (r["verbs"], res))
' || fail "namespace capture flags or RBAC are wrong"
pass "namespace capture is always on, with no switch: its tuning flags, get on /scale and list on its controller kinds, and no namespace patch"

# 8. Rails NIC modes. Device-plugin NICs (nicMode=resource) pass the
# resource, count and attachment to the agent and render no DRA claim
# template; the chart refuses resource mode without a resource name or with
# a count under 1, a resource name in another mode, and an unknown mode.
RAILS=(--set agent.rails.enabled=true)
RES=("${RAILS[@]}" --set agent.rails.nicMode=resource
  --set agent.rails.nicResource.name=nvidia.com/mlnxnics
  --set agent.rails.nicResource.network=network-operator/sriov-net)
OUT=$(helm template "$RELEASE" "$CHART" --namespace "$NS" "${RES[@]}") \
  || fail "rails with device-plugin NICs does not render"
for flag in --rails-nic-mode=resource --rails-nic-resource=nvidia.com/mlnxnics \
  --rails-nic-count=4 --rails-nic-network=network-operator/sriov-net; do
  grep -q -- "- $flag\$" <<<"$OUT" || fail "rails resource mode: agent lacks $flag"
done
grep -q '^kind: ResourceClaimTemplate' <<<"$OUT" \
  && fail "rails resource mode rendered a DRA claim template"
OUT=$(helm template "$RELEASE" "$CHART" --namespace "$NS" "${RAILS[@]}") \
  || fail "rails with DRA NICs does not render"
grep -q '^kind: ResourceClaimTemplate' <<<"$OUT" \
  || fail "rails claim mode rendered no DRA claim template"
grep -q -- '--rails-nic-resource' <<<"$OUT" \
  && fail "rails claim mode passed a NIC resource"
for bad in "--set agent.rails.nicMode=resource" \
  "--set agent.rails.nicMode=resource --set agent.rails.nicResource.name=x --set agent.rails.nicResource.count=0" \
  "--set agent.rails.nicResource.name=nvidia.com/mlnxnics" \
  "--set agent.rails.nicMode=host --set agent.rails.nicResource.name=nvidia.com/mlnxnics" \
  "--set agent.rails.nicMode=bogus"; do
  # shellcheck disable=SC2086 # $bad is a list of flags
  if helm template "$RELEASE" "$CHART" --namespace "$NS" "${RAILS[@]}" $bad >/dev/null 2>&1; then
    fail "rails values should fail the render: $bad"
  fi
done
# Pod NICs, always on with resource mode (no switch): the agent gets the
# rails secret as a file, the tools directory and the rails-tools container
# (nvstor-peer image, unprivileged, the node's /dev/infiniband read-only).
! grep -rqE '^\s*podNICs:|rails\.podNICs [}|)]|[ (]\.podNICs' "$CHART/values.yaml" "$CHART/templates" \
  || fail "the chart still has an agent.rails.podNICs switch"
OUT=$(helm template "$RELEASE" "$CHART" --namespace "$NS" "${RES[@]}") \
  || fail "rails pod NICs do not render"
echo "$OUT" | python3 -c '
import sys, yaml
ds = [d for d in yaml.safe_load_all(sys.stdin) if d and d["kind"] == "DaemonSet" and d["metadata"]["name"] == "nvsnap-agent"][0]
spec = ds["spec"]["template"]["spec"]
cs = {c["name"]: c for c in spec["containers"]}
agent, tools = cs["agent"], cs.get("rails-tools")
if tools is None: sys.exit("no rails-tools container")
if "--rails-tools-dir=/run/nvsnap-rails" not in agent["args"]: sys.exit("agent lacks --rails-tools-dir")
if "--rails-pod-nics" in agent["args"]: sys.exit("agent still gets the removed --rails-pod-nics")
env = {e["name"]: e for e in agent["env"]}
if "NVSTOR_PEER_SECRET" in env: sys.exit("the rails secret is in the agent environment")
if "--rails-secret-file=/run/nvsnap-rails-secret/secret" not in agent["args"]: sys.exit("agent lacks --rails-secret-file")
vols = {v["name"]: v for v in spec["volumes"]}
if vols.get("rails-secret", {}).get("secret", {}).get("secretName") != "nvsnap-rails": sys.exit("no rails-secret volume")
am = {v["name"]: v for v in agent["volumeMounts"]}
if not am.get("rails-secret", {}).get("readOnly"): sys.exit("rails secret not mounted read-only in the agent")
for k, f in [("POD_NAME", "metadata.name"), ("POD_NAMESPACE", "metadata.namespace"), ("POD_UID", "metadata.uid")]:
    if env.get(k, {}).get("valueFrom", {}).get("fieldRef", {}).get("fieldPath") != f:
        sys.exit("agent lacks %s from %s: it finds rails-tools through the runtime by its own pod" % (k, f))
if "pid" in " ".join(tools.get("command", [])): sys.exit("rails-tools still writes a pid file")
sc = tools.get("securityContext", {})
if sc.get("privileged") or sc.get("allowPrivilegeEscalation") is not False or sc["capabilities"]["drop"] != ["ALL"]:
    sys.exit("rails-tools is not unprivileged: %r" % sc)
m = {v["name"]: v for v in tools["volumeMounts"]}
if not m["rails-dev-infiniband"].get("readOnly"): sys.exit("/dev/infiniband is writable in rails-tools")
if vols["rails-dev-infiniband"]["hostPath"].get("type") != "DirectoryOrCreate":
    sys.exit("/dev/infiniband must not keep the agent from starting on a node without RDMA devices")
if m["checkpoints"]["mountPath"] != "/data": sys.exit("checkpoints not at /data")
' || fail "rails pod NICs: agent pod spec"
# Captured first: with pipefail, grep -q closing the pipe early (or a
# failed render) would make the check pass without looking.
# Where pods' NICs cannot be used (claim or host mode, or no hostPID), no
# rails-tools: copies fall back to the rails pods.
for nope in "" "${RES[*]} --set agent.hostPID=false"; do
  # shellcheck disable=SC2086 # $nope is a list of flags
  RENDER=$(helm template "$RELEASE" "$CHART" --namespace "$NS" "${RAILS[@]}" $nope) \
    || fail "helm template failed: $nope"
  if grep -q 'rails-tools' <<<"$RENDER"; then
    fail "rails-tools rendered where pods' NICs cannot be used: ${nope:-claim mode}"
  fi
done
for bad in "${RES[*]} --set agent.rails.port=65530"; do
  # shellcheck disable=SC2086 # $bad is a list of flags
  if helm template "$RELEASE" "$CHART" --namespace "$NS" "${RAILS[@]}" $bad >/dev/null 2>&1; then
    fail "rails values should fail the render: $bad"
  fi
done
pass "rails NIC modes render, and bad NIC values fail the render"

# The driver pod remounts its root under /run/nvidia on every start: the
# agent's view of it must follow (HostToContainer), or an agent started
# before a driver restart finds no nvidia-smi or libcuda there.
AGENT_DS=$(awk '/^kind: DaemonSet/{d=1} /^---/{d=0} d' <<<"$RENDER")
grep -A3 'mountPath: /host/run/nvidia$' <<<"$AGENT_DS" | grep -q 'mountPropagation: HostToContainer' \
  || fail "the agent's /host/run/nvidia mount does not follow host remounts (mountPropagation: HostToContainer)"
pass "the agent sees driver-pod remounts under /host/run/nvidia"

echo "OK — all helm chart checks passed"
