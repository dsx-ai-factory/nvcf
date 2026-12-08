#!/bin/bash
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

# bench-vllm.sh — End-to-end P2P benchmark for a container image.
#
# Protocol (record its output under docs/results/; see docs/BENCHMARKS.md):
#   1. Wipe image + containersnap state on source and follower (fresh baseline)
#   2. Schedule baseline pod on source (the peer) — registry pull
#   3. Poll source's chain-index until it stops growing (erofs builds done)
#   4. Schedule P2P pod on follower — should adopt from source
#   5. Check follower's containersnapd logs for "P2P ADOPTED" — fail loudly if not
#   6. Print one-line summary: baseline, P2P, speedup, adoption count
#
# The image must be in the snapshotter's allow-refs (docker.io/, nvcr.io/).
#
# Usage:
#   bash bench-vllm.sh <image> <source-node-name> <follower-node-name> \
#       [--kubeconfig PATH] [--ssh-user user] [--source-ip IP] [--follower-ip IP]
#
# Example:
#   bash bench-vllm.sh docker.io/vllm/vllm-openai:v0.19.1 \
#       node-a node-b \
#       --kubeconfig ~/.kube/containersnap-config --ssh-user user \
#       --source-ip 10.0.0.10 --follower-ip 10.0.0.11

set -euo pipefail

# --- Args ---
if [ $# -lt 3 ]; then
    echo "Usage: $0 <image> <source-node-name> <follower-node-name> [--kubeconfig PATH] [--ssh-user user] [--source-ip IP] [--follower-ip IP]"
    exit 1
fi

IMAGE="$1"; shift
SOURCE_NODE="$1"; shift
FOLLOWER_NODE="$1"; shift

KUBECONFIG_PATH="${KUBECONFIG:-${HOME}/.kube/containersnap-config}"
SSH_USER="$(whoami)"
SOURCE_IP=""
FOLLOWER_IP=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        --kubeconfig) KUBECONFIG_PATH="$2"; shift 2 ;;
        --ssh-user)   SSH_USER="$2"; shift 2 ;;
        --source-ip)  SOURCE_IP="$2"; shift 2 ;;
        --follower-ip) FOLLOWER_IP="$2"; shift 2 ;;
        *) echo "Unknown option: $1"; exit 1 ;;
    esac
done

if [ -z "$SOURCE_IP" ] || [ -z "$FOLLOWER_IP" ]; then
    echo "ERROR: --source-ip and --follower-ip are required (SSH targets)"
    exit 1
fi

export KUBECONFIG="$KUBECONFIG_PATH"

# Per-image pod-safe name. strip non-alphanumeric for a stable ID.
SAFE_IMAGE=$(echo "$IMAGE" | tr -c 'a-zA-Z0-9' '-' | tr '[:upper:]' '[:lower:]' | sed 's/--*/-/g' | sed 's/^-//;s/-$//' | cut -c1-40)
POD_BASELINE="bench-base-${SAFE_IMAGE}"
POD_P2P="bench-p2p-${SAFE_IMAGE}"

echo "=== P2P benchmark: $IMAGE ==="
echo "  Source (peer):     $SOURCE_NODE @ $SOURCE_IP"
echo "  Follower:          $FOLLOWER_NODE @ $FOLLOWER_IP"
echo "  Kubeconfig:        $KUBECONFIG_PATH"
echo "  Baseline pod:      $POD_BASELINE"
echo "  P2P pod:           $POD_P2P"
echo ""

# --- Helper: run a bash script on a remote host as root ---
run_remote() {
    local host="$1"; local script="$2"
    echo "$script" | ssh -o StrictHostKeyChecking=no "${SSH_USER}@${host}" "sudo bash -s" 2>&1
}

# --- Step 1: Sanity check ---
# Earlier versions of this script attempted partial state wipes (meta.db,
# containersnap snapshotter dir, content prune) so the benchmark could be re-run
# in place. Every approach had a different ripple effect through containerd's
# tightly-coupled stores, breaking system pods. We've stopped trying.
#
# The benchmark now ASSUMES a freshly bootstrapped cluster (cluster-nuke →
# k8s-bootstrap → deploy-cluster). To re-run, re-bootstrap. ~15 min of
# determinism is worth the price of avoiding an entire class of state bugs.
#
# This step verifies the source image isn't already cached (which would
# invalidate the baseline measurement).
echo "=== [1/6] Sanity check: source image not pre-cached ==="
SANITY_SCRIPT='
set +e
echo "containersnapd: $(systemctl is-active containersnapd) | containerd: $(systemctl is-active containerd)"
# Warn (do not fail) if image is already cached on either node
if ctr -n k8s.io images list 2>/dev/null | grep -F "'"$IMAGE"'" >/dev/null; then
    echo "WARNING: $(hostname) already has '"$IMAGE"' cached. Baseline number will be warm-cache."
fi
'
echo ">>> $SOURCE_IP"
run_remote "$SOURCE_IP" "$SANITY_SCRIPT" | tail -2
echo ">>> $FOLLOWER_IP"
run_remote "$FOLLOWER_IP" "$SANITY_SCRIPT" | tail -2
echo ""

# --- Step 2: Schedule baseline pod on source ---
echo "=== [2/6] Baseline pod on source (registry pull) ==="
kubectl delete pod "$POD_BASELINE" --ignore-not-found=true --force --grace-period=0 >/dev/null 2>&1 || true
cat <<YAML | kubectl apply -f -
apiVersion: v1
kind: Pod
metadata: { name: ${POD_BASELINE}, namespace: default, labels: { bench: baseline } }
spec:
  nodeName: ${SOURCE_NODE}
  restartPolicy: Never
  tolerations:
  - key: node-role.kubernetes.io/control-plane
    operator: Exists
    effect: NoSchedule
  containers:
  - name: bench
    image: ${IMAGE}
    command: ["sh", "-c", "echo READY && sleep 120"]
    resources: { limits: { memory: 2Gi, cpu: "1" } }
YAML

echo "  Waiting for baseline pod Ready (max 10 min)..."
if ! kubectl wait --for=condition=Ready pod/${POD_BASELINE} --timeout=600s; then
    echo "ERROR: baseline pod never reached Ready"
    kubectl describe pod ${POD_BASELINE} | tail -30
    exit 1
fi

# Extract "Pulled in ..." duration. With pipefail set above, a `grep` that
# matches nothing exits 1 and kills the script — silently — at exactly
# this point. That's the warm-cache failure mode (no Pulled event at all
# when the image is already on disk). Run the regex extraction without
# pipefail so an empty pull-event log just produces empty strings rather
# than a fatal exit.
set +o pipefail
BASELINE_STR=$(kubectl get events --field-selector involvedObject.name=${POD_BASELINE} --no-headers 2>/dev/null | grep -oE 'in [0-9]+m?[0-9.]+m?[0-9.]*s' | head -1)
BASELINE_SEC=$(kubectl describe pod ${POD_BASELINE} 2>&1 | grep -oE 'in [0-9]+m[0-9.]+s|in [0-9.]+s' | head -1 | sed -e 's/in //' -e 's/m/*60+/' -e 's/s//' | bc 2>/dev/null)
set -o pipefail
if [ -z "$BASELINE_STR" ]; then
    BASELINE_STR="warm-cache (no Pulled event)"
    BASELINE_SEC="warm"
    echo "  Baseline pull: $BASELINE_STR — image already on disk, baseline number is meaningless"
    echo "  (proceeding anyway; the P2P speedup comparison won't be valid this run)"
else
    echo "  Baseline pull: $BASELINE_STR (${BASELINE_SEC:-unknown} seconds)"
fi
echo ""

# --- Step 3: Wait for source's erofs build to settle ---
echo "=== [3/6] Waiting for erofs index on source to settle ==="
PREV=-1
for i in $(seq 1 30); do
    # chain-index count is logged every 30s. Grab the most recent.
    CUR=$(run_remote "$SOURCE_IP" 'journalctl -u containersnapd --since "2 minutes ago" --no-pager 2>/dev/null | grep -oE "chain-index: [0-9]+ entries" | tail -1 | grep -oE "[0-9]+"' | tail -1)
    CUR="${CUR:-0}"
    echo "  $(date +%H:%M:%S) source chain-index: $CUR entries"
    if [ "$CUR" != "0" ] && [ "$CUR" = "$PREV" ]; then
        echo "  Stable at $CUR."
        break
    fi
    PREV=$CUR
    sleep 15
done
SRC_CHAIN_COUNT="$CUR"
if [ "$SRC_CHAIN_COUNT" = "0" ] || [ -z "$SRC_CHAIN_COUNT" ]; then
    echo "ERROR: source built no erofs images (chain-index empty). P2P cannot work."
    run_remote "$SOURCE_IP" 'ls /var/lib/containersnap/overlay/erofs/ 2>/dev/null | wc -l'
    exit 1
fi
echo ""

# --- Step 4: Schedule P2P pod on follower ---
echo "=== [4/6] P2P pod on follower (should adopt from source) ==="
kubectl delete pod "$POD_P2P" --ignore-not-found=true --force --grace-period=0 >/dev/null 2>&1 || true
P2P_START_WALL=$(date -u +%s)
cat <<YAML | kubectl apply -f -
apiVersion: v1
kind: Pod
metadata: { name: ${POD_P2P}, namespace: default, labels: { bench: p2p } }
spec:
  nodeName: ${FOLLOWER_NODE}
  restartPolicy: Never
  containers:
  - name: bench
    image: ${IMAGE}
    command: ["sh", "-c", "echo READY && sleep 120"]
    resources: { limits: { memory: 2Gi, cpu: "1" } }
YAML

echo "  Waiting for P2P pod Ready (max 10 min)..."
if ! kubectl wait --for=condition=Ready pod/${POD_P2P} --timeout=600s; then
    echo "ERROR: P2P pod never reached Ready"
    kubectl describe pod ${POD_P2P} | tail -30
    exit 1
fi

P2P_SEC=$(kubectl describe pod ${POD_P2P} 2>&1 | grep -oE 'in [0-9]+m[0-9.]+s|in [0-9.]+s' | head -1 | sed -e 's/in //' -e 's/m/*60+/' -e 's/s//' | bc 2>/dev/null || echo "unknown")
P2P_STR=$(kubectl describe pod ${POD_P2P} 2>&1 | grep -oE 'in [0-9]+m?[0-9.]+m?[0-9.]*s' | head -1)
echo "  P2P pull: $P2P_STR ($P2P_SEC seconds)"
echo ""

# --- Step 5: Verify adoption actually happened ---
echo "=== [5/6] Verifying P2P adoption from containersnapd logs on follower ==="
ADOPT_LOG=$(run_remote "$FOLLOWER_IP" 'journalctl -u containersnapd --since "15 minutes ago" --no-pager 2>/dev/null | grep -iE "P2P ADOPTED|P2P FAILED|TRYING P2P" || true')
ADOPT_COUNT=$(echo "$ADOPT_LOG" | grep -c "P2P ADOPTED" || true)
FAIL_COUNT=$(echo "$ADOPT_LOG" | grep -c "P2P FAILED" || true)
TRIED_COUNT=$(echo "$ADOPT_LOG" | grep -c "TRYING P2P" || true)
echo "  TRYING P2P:  $TRIED_COUNT"
echo "  P2P ADOPTED: $ADOPT_COUNT"
echo "  P2P FAILED:  $FAIL_COUNT"
if [ "$ADOPT_COUNT" = "0" ]; then
    echo ""
    echo "ERROR: P2P adoption never triggered — follower did a registry pull, not a P2P fetch."
    echo "  Recent adoption-related log:"
    echo "$ADOPT_LOG" | tail -20
    exit 1
fi
echo ""

# --- Step 6: Summary ---
echo "=== [6/6] Results: $IMAGE ==="
if [ "$BASELINE_SEC" = "warm" ]; then
    printf "  baseline=warm-cache  p2p=%ss  adopted=%s  (no speedup — registry pull was skipped)\n" "$P2P_SEC" "$ADOPT_COUNT"
elif [ -n "$BASELINE_SEC" ] && [ "$BASELINE_SEC" != "unknown" ] && [ -n "$P2P_SEC" ] && [ "$P2P_SEC" != "unknown" ] && [ "$P2P_SEC" != "0" ]; then
    SPEEDUP=$(echo "scale=1; $BASELINE_SEC / $P2P_SEC" | bc)
    printf "  baseline=%ss  p2p=%ss  speedup=%sx  adopted=%s\n" "$BASELINE_SEC" "$P2P_SEC" "$SPEEDUP" "$ADOPT_COUNT"
else
    printf "  baseline=%ss  p2p=%ss  adopted=%s  (speedup: parsing failed)\n" "$BASELINE_SEC" "$P2P_SEC" "$ADOPT_COUNT"
fi
echo ""
echo "PASS"
