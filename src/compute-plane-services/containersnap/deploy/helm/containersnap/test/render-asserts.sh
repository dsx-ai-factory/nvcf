#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Chart render assertions.
#
# Each scenario renders the chart with a representative values combo and
# asserts on the rendered YAML for properties that `helm lint` and
# `kubeconform` do not catch. Specifically:
#
#   1. Numeric helm values that get YAML-parsed as float64 must render
#      as plain decimal integers — not scientific notation. (Caught the
#      `erofsCacheCapBytes: 107374182400` → `"1.073741824e+11"` bug only
#      after a manual --dry-run; CI was clean.)
#
#   2. The watchdog container's image must be DIFFERENT from the
#      installer container's image. (Sharing the image
#      triggers a snapshotter-switch first-install race on fresh nodes.)
#
#   3. Required environment variables are present on the installer
#      container.
#
# Run from the repo root:
#   deploy/helm/containersnap/test/render-asserts.sh
#
# Exits nonzero on the first failure.

set -euo pipefail

CHART="${CHART:-$(cd "$(dirname "$0")/.." && pwd)}"
PASS=0
FAIL=0

# --- helpers ---------------------------------------------------------

red()    { printf '\033[31m%s\033[0m\n' "$*"; }
green()  { printf '\033[32m%s\033[0m\n' "$*"; }
yellow() { printf '\033[33m%s\033[0m\n' "$*"; }

scenario() {
  yellow "=== $* ==="
}

# assert_grep <pattern> <rendered.yaml> <description>
# Passes if the pattern is found in the rendered YAML.
assert_grep() {
  local pattern="$1"; local file="$2"; local desc="$3"
  if grep -qE -- "$pattern" "$file"; then
    green "  PASS: $desc"
    PASS=$((PASS + 1))
  else
    red   "  FAIL: $desc"
    red   "        pattern: $pattern"
    FAIL=$((FAIL + 1))
  fi
}

# assert_not_grep <pattern> <rendered.yaml> <description>
# Passes if the pattern is NOT found in the rendered YAML.
assert_not_grep() {
  local pattern="$1"; local file="$2"; local desc="$3"
  if grep -qE -- "$pattern" "$file"; then
    red   "  FAIL: $desc"
    red   "        unexpected match for: $pattern"
    grep -nE -- "$pattern" "$file" | head -3 | sed 's/^/        /' >&2
    FAIL=$((FAIL + 1))
  else
    green "  PASS: $desc"
    PASS=$((PASS + 1))
  fi
}

# Extract a container's image from rendered YAML by container name.
# Uses yq if available, else falls back to awk.
container_image() {
  local file="$1"; local container="$2"
  if command -v yq >/dev/null 2>&1; then
    yq eval ".spec.template.spec.containers[]
              | select(.name == \"$container\") | .image" "$file" \
      | grep -v '^null$' | head -1
    return
  fi
  # awk fallback: find the named container block, then its image: line.
  awk -v name="$container" '
    /^      - name: / { in_block = ($4 == name) ? 1 : 0; next }
    in_block && /^        image: / { print $2; exit }
  ' "$file"
}

# Same for initContainers.
init_container_image() {
  local file="$1"; local container="$2"
  if command -v yq >/dev/null 2>&1; then
    yq eval ".spec.template.spec.initContainers[]
              | select(.name == \"$container\") | .image" "$file" \
      | grep -v '^null$' | head -1
    return
  fi
  awk -v name="$container" '
    /^        - name: / { in_block = ($4 == name) ? 1 : 0; next }
    in_block && /^          image: / { print $2; exit }
  ' "$file"
}

# --- scenarios -------------------------------------------------------

TMPDIR_R=$(mktemp -d)
trap 'rm -rf "$TMPDIR_R"' EXIT

# Scenario 1: default values, mesh discovery (current production deploy shape).
scenario "default + mesh discovery"
helm template containersnap "$CHART" --namespace containersnap \
    --set 'discovery.mesh.seedPeers=10.0.0.1:9881\,10.0.0.2:9881' \
    > "$TMPDIR_R/default-mesh.yaml"

# Required env vars present
assert_grep '^[[:space:]]+- name: CONTAINERSNAP_EROFS_CACHE_CAP_BYTES$' \
    "$TMPDIR_R/default-mesh.yaml" \
    "CONTAINERSNAP_EROFS_CACHE_CAP_BYTES env var present"
assert_grep '^[[:space:]]+- name: CONTAINERSNAP_SEED_PEER$' \
    "$TMPDIR_R/default-mesh.yaml" \
    "CONTAINERSNAP_SEED_PEER env var present"
assert_grep '^[[:space:]]+- name: CONTAINERSNAP_HTTP_PORT$' \
    "$TMPDIR_R/default-mesh.yaml" \
    "CONTAINERSNAP_HTTP_PORT env var present"
assert_grep '^[[:space:]]+- name: CONTAINERSNAP_BT_PORT$' \
    "$TMPDIR_R/default-mesh.yaml" \
    "CONTAINERSNAP_BT_PORT env var present"

# BT swarming must default OFF: the env var renders "0" unless btPort
# is set. install-on-host.sh only puts --bt-port on the unit line when
# the value is non-zero.
if grep -A1 'CONTAINERSNAP_BT_PORT' "$TMPDIR_R/default-mesh.yaml" \
   | grep -E '^[[:space:]]+value: "0"$' >/dev/null; then
  green "  PASS: CONTAINERSNAP_BT_PORT defaults to \"0\" (BT disabled)"
  PASS=$((PASS + 1))
else
  red   "  FAIL: CONTAINERSNAP_BT_PORT default is not \"0\""
  grep -A1 'CONTAINERSNAP_BT_PORT' "$TMPDIR_R/default-mesh.yaml" | sed 's/^/        /' >&2
  FAIL=$((FAIL + 1))
fi

# CONTAINERSNAP_MODE env var is the dispatcher between install/revert.
assert_grep '^[[:space:]]+- name: CONTAINERSNAP_MODE$' \
    "$TMPDIR_R/default-mesh.yaml" \
    "CONTAINERSNAP_MODE env var present"

# CONTAINERSNAP_INSTALLER_IMAGE env var must be set
# and must match exactly what the init container's `image:` field
# resolves to. Without it, the install script can't rmi its own image
# at the end of install, and future pod replacements hit the
# snapshotter-switch re-extract race.
assert_grep '^[[:space:]]+- name: CONTAINERSNAP_INSTALLER_IMAGE$' \
    "$TMPDIR_R/default-mesh.yaml" \
    "CONTAINERSNAP_INSTALLER_IMAGE env var present"
# The value next to CONTAINERSNAP_INSTALLER_IMAGE must match the installer
# image referenced by the init container. Otherwise we'd rmi the wrong
# image at end-of-install.
INSTALLER_IMAGE_RENDER=$(init_container_image "$TMPDIR_R/default-mesh.yaml" install)
INSTALLER_IMAGE_ENV=$(grep -A1 'CONTAINERSNAP_INSTALLER_IMAGE' "$TMPDIR_R/default-mesh.yaml" \
                     | grep -E '^[[:space:]]+value: ' | head -1 \
                     | sed -E 's/.*value: "([^"]+)".*/\1/')
if [[ "$INSTALLER_IMAGE_RENDER" == "$INSTALLER_IMAGE_ENV" ]]; then
  green "  PASS: CONTAINERSNAP_INSTALLER_IMAGE matches init container image"
  PASS=$((PASS + 1))
else
  red   "  FAIL: CONTAINERSNAP_INSTALLER_IMAGE value ($INSTALLER_IMAGE_ENV)"
  red   "        does not match init container image ($INSTALLER_IMAGE_RENDER)"
  red   "        the snapshotter-switch mitigation would rmi the wrong image at end-of-install"
  FAIL=$((FAIL + 1))
fi
# Default mode renders as "install".
if grep -A2 'CONTAINERSNAP_MODE' "$TMPDIR_R/default-mesh.yaml" \
   | grep -E '^[[:space:]]+value: "install"$' >/dev/null; then
  green "  PASS: CONTAINERSNAP_MODE defaults to \"install\""
  PASS=$((PASS + 1))
else
  red   "  FAIL: CONTAINERSNAP_MODE default is not \"install\""
  grep -A2 'CONTAINERSNAP_MODE' "$TMPDIR_R/default-mesh.yaml" | sed 's/^/        /' >&2
  FAIL=$((FAIL + 1))
fi

# Default tolerations must include the nvidia.com/gpu taint. Without
# this, the DS won't schedule on GPU nodes — a surprise
# on GPU clusters.
if grep -A2 'tolerations:' "$TMPDIR_R/default-mesh.yaml" \
   | grep "nvidia.com/gpu" >/dev/null \
   || grep -B0 -A6 "nvidia.com/gpu" "$TMPDIR_R/default-mesh.yaml" >/dev/null; then
  green "  PASS: default tolerations include nvidia.com/gpu"
  PASS=$((PASS + 1))
else
  red   "  FAIL: default tolerations missing nvidia.com/gpu (DS will not schedule on GPU nodes)"
  FAIL=$((FAIL + 1))
fi

# Default priorityClassName should be EMPTY (omitted from rendered pod).
# A non-empty default like system-node-critical is rejected by GKE
# namespace quotas in user namespaces and silently breaks scheduling.
if grep -E '^[[:space:]]+priorityClassName:' "$TMPDIR_R/default-mesh.yaml" >/dev/null; then
  red   "  FAIL: default render emits priorityClassName — should be empty + omitted"
  grep -nE 'priorityClassName' "$TMPDIR_R/default-mesh.yaml" | sed 's/^/        /' >&2
  FAIL=$((FAIL + 1))
else
  green "  PASS: priorityClassName is omitted by default"
  PASS=$((PASS + 1))
fi

# erofsCacheCapBytes must render as plain decimal integer.
# Catches the scientific-notation regression class:
#   "1.073741824e+11" instead of "107374182400".
# The rendered env var value line must match: value: "<digits>"
assert_grep \
    '- name: CONTAINERSNAP_EROFS_CACHE_CAP_BYTES[[:space:]]*$' \
    "$TMPDIR_R/default-mesh.yaml" \
    "CONTAINERSNAP_EROFS_CACHE_CAP_BYTES name line on its own"

# Grep for the value: line that immediately follows the cap-bytes env name.
# Must be: value: "<one-or-more-decimal-digits>"   (NO ".", NO "e")
# grep -A6 gets past template comments (up to 6 comment lines) between the
# env name and the value: line.
if grep -A6 "CONTAINERSNAP_EROFS_CACHE_CAP_BYTES" "$TMPDIR_R/default-mesh.yaml" \
   | grep -E '^[[:space:]]+value: "[0-9]+"$' >/dev/null; then
  green "  PASS: CONTAINERSNAP_EROFS_CACHE_CAP_BYTES renders as plain decimal integer"
  PASS=$((PASS + 1))
else
  red   "  FAIL: CONTAINERSNAP_EROFS_CACHE_CAP_BYTES not a plain integer"
  red   "        expected:  value: \"<digits>\""
  red   "        got:"
  grep -A6 "CONTAINERSNAP_EROFS_CACHE_CAP_BYTES" "$TMPDIR_R/default-mesh.yaml" \
    | sed 's/^/        /' >&2
  FAIL=$((FAIL + 1))
fi

# Watchdog and installer must use different images.
INSTALLER_IMAGE=$(init_container_image "$TMPDIR_R/default-mesh.yaml" install)
WATCHDOG_IMAGE=$(container_image "$TMPDIR_R/default-mesh.yaml" watchdog)
echo "    installer: $INSTALLER_IMAGE"
echo "    watchdog:  $WATCHDOG_IMAGE"
if [[ -z "$INSTALLER_IMAGE" || -z "$WATCHDOG_IMAGE" ]]; then
  red "  FAIL: could not extract installer or watchdog image from rendered yaml"
  FAIL=$((FAIL + 1))
elif [[ "$INSTALLER_IMAGE" == "$WATCHDOG_IMAGE" ]]; then
  red "  FAIL: watchdog uses the SAME image as installer ($INSTALLER_IMAGE)"
  red "        This triggers snapshotter-switch first-install race."
  FAIL=$((FAIL + 1))
else
  green "  PASS: watchdog image differs from installer image"
  PASS=$((PASS + 1))
fi

# Scenario 2: large erofsCacheCapBytes override (what triggered that bug).
scenario "erofsCacheCapBytes=1 TiB override"
helm template containersnap "$CHART" --namespace containersnap \
    --set discovery.mesh.seedPeers=10.0.0.1:9881 \
    --set erofsCacheCapBytes=1099511627776 \
    > "$TMPDIR_R/big-cap.yaml"
if grep -A6 "CONTAINERSNAP_EROFS_CACHE_CAP_BYTES" "$TMPDIR_R/big-cap.yaml" \
   | grep -E '^[[:space:]]+value: "1099511627776"$' >/dev/null; then
  green "  PASS: 1 TiB cap renders as 1099511627776, not scientific notation"
  PASS=$((PASS + 1))
else
  red   "  FAIL: 1 TiB cap did not render as plain integer"
  grep -A6 "CONTAINERSNAP_EROFS_CACHE_CAP_BYTES" "$TMPDIR_R/big-cap.yaml" \
    | sed 's/^/        /' >&2
  FAIL=$((FAIL + 1))
fi

# Scenario 2a-bt: btPort override plumbs through to CONTAINERSNAP_BT_PORT.
scenario "btPort=9882 override"
helm template containersnap "$CHART" --namespace containersnap \
    --set discovery.mesh.seedPeers=10.0.0.1:9881 \
    --set btPort=9882 \
    > "$TMPDIR_R/bt-port.yaml"
if grep -A1 'CONTAINERSNAP_BT_PORT' "$TMPDIR_R/bt-port.yaml" \
   | grep -E '^[[:space:]]+value: "9882"$' >/dev/null; then
  green "  PASS: btPort=9882 renders CONTAINERSNAP_BT_PORT=\"9882\""
  PASS=$((PASS + 1))
else
  red   "  FAIL: btPort=9882 did not plumb through to CONTAINERSNAP_BT_PORT env var"
  grep -A1 'CONTAINERSNAP_BT_PORT' "$TMPDIR_R/bt-port.yaml" | sed 's/^/        /' >&2
  FAIL=$((FAIL + 1))
fi

# Scenario 2b: revert mode renders with CONTAINERSNAP_MODE=revert.
scenario "mode=revert"
helm template containersnap "$CHART" --namespace containersnap \
    --set 'discovery.mesh.seedPeers=10.0.0.1:9881\,10.0.0.2:9881' \
    --set mode=revert \
    > "$TMPDIR_R/revert.yaml"
if grep -A2 'CONTAINERSNAP_MODE' "$TMPDIR_R/revert.yaml" \
   | grep -E '^[[:space:]]+value: "revert"$' >/dev/null; then
  green "  PASS: mode=revert renders CONTAINERSNAP_MODE=\"revert\""
  PASS=$((PASS + 1))
else
  red   "  FAIL: mode=revert did not plumb through to CONTAINERSNAP_MODE env var"
  grep -A2 'CONTAINERSNAP_MODE' "$TMPDIR_R/revert.yaml" | sed 's/^/        /' >&2
  FAIL=$((FAIL + 1))
fi

# Scenario 3: etcd discovery still renders cleanly.
scenario "etcd discovery"
helm template containersnap "$CHART" --namespace containersnap \
    --set discovery.db.url=etcd-0:2379 \
    --set discovery.db.token=user:secret \
    > "$TMPDIR_R/etcd.yaml"
assert_grep 'CONTAINERSNAP_DB_URL' "$TMPDIR_R/etcd.yaml" \
    "CONTAINERSNAP_DB_URL env var present in etcd mode"

# --- metrics: ServiceMonitor, PrometheusRule, dashboard ----------------

scenario "metrics objects where the Prometheus operator is installed"
helm template containersnap "$CHART" --namespace containersnap \
    --api-versions monitoring.coreos.com/v1/ServiceMonitor \
    --api-versions monitoring.coreos.com/v1/PrometheusRule \
    --set metrics.serviceMonitor.labels.release=prom \
    --set metrics.prometheusRule.labels.release=prom \
    --set metrics.dashboard.enabled=true \
    > "$TMPDIR_R/metrics.yaml"
assert_grep '^kind: ServiceMonitor$' "$TMPDIR_R/metrics.yaml" "ServiceMonitor rendered"
assert_grep '^kind: PrometheusRule$' "$TMPDIR_R/metrics.yaml" "PrometheusRule rendered"
assert_grep '^    release: prom$' "$TMPDIR_R/metrics.yaml" "selector labels passed through"
assert_grep '^  jobLabel: app.kubernetes.io/component$' "$TMPDIR_R/metrics.yaml" \
    "job label comes from the Service's component label (the rules use job=containersnapd)"
assert_grep '^    app.kubernetes.io/component: containersnapd$' "$TMPDIR_R/metrics.yaml" \
    "metrics Service carries component=containersnapd"
assert_grep 'summary: "containersnapd on \{\{ \$labels.instance \}\} does not answer"' "$TMPDIR_R/metrics.yaml" \
    "alert templates reach Prometheus unexpanded by Helm"
rules=$(grep -c '^ *- alert: ' "$TMPDIR_R/metrics.yaml" || true)
want=$(grep -c '^ *- alert: ' "$CHART/files/containersnap-alerts.yaml")
if [ "$rules" = "$want" ]; then green "  PASS  all $want alert rules rendered"; PASS=$((PASS+1));
else red "  FAIL  $rules alert rules rendered, want $want"; FAIL=$((FAIL+1)); fi
assert_grep '^  containersnap-dashboard.json: \|-$' "$TMPDIR_R/metrics.yaml" "dashboard ConfigMap rendered"
assert_grep '^      hostNetwork: true$' "$TMPDIR_R/metrics.yaml" \
    "pod on the host network, so the Service's endpoints reach the host daemon"

scenario "no Prometheus operator: no CRD objects"
helm template containersnap "$CHART" --namespace containersnap > "$TMPDIR_R/nocrd.yaml"
assert_not_grep '^kind: (ServiceMonitor|PrometheusRule)$' "$TMPDIR_R/nocrd.yaml" \
    "ServiceMonitor and PrometheusRule skipped without their CRDs"
assert_not_grep 'containersnap-dashboard.json' "$TMPDIR_R/nocrd.yaml" "dashboard off by default"

# --- summary ---------------------------------------------------------

echo
if (( FAIL == 0 )); then
  green "All $PASS chart-render assertions passed."
  exit 0
else
  red "Chart-render assertions: $PASS passed, $FAIL FAILED."
  exit 1
fi
