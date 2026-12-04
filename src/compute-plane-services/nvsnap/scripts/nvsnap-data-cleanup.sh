#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Free the node directories nvsnap used before its data moved (a new
# agent.dataRoot, or per-path keys removed): docs/operate/INSTALL.md,
# "Moving data". Moving the paths orphans what the old directories hold;
# this removes it, one node at a time, keeping what is still in use.
#
# In use is read from the pods, not from mount tables: a restored pod's
# hostPath binds live in its container's mount namespace, invisible from the
# host's. Kept, under each old directory:
#   - every top-level entry that a hostPath volume of a pod on the node names,
#     contains or lies in (a restored pod's checkpoint directory and its
#     gpushare store, a cachedir mount, an overlay, a model);
#   - every entry named gpushare-pods (the live GPU memory stores of pods
#     restored before the move);
#   - everything, if a pod on the node mounts the old directory itself.
# A pod that mounts a parent (the agent's / or runtime root, a node
# exporter's /) keeps nothing by that: it does not use nvsnap's entries.
# Pods annotated nvsnap.io/criu-restore or nvsnap.io/restore-from are listed;
# their hostPaths are among those kept.
#
# The old directories are given, not assumed: read them from the previous
# release (helm get values nvsnap -n nvsnap-system --all --revision <n>,
# keys agent.hostPaths.{checkpoints,nvsnapCache,nvsnapStaging,nvsnapOverlays,
# nvsnapModels} and agent.nodeModelCache.root).
#
# Dry run by default: prints what it would keep and remove. --apply removes.
# Runs `kubectl debug node/<node>` with --image, which must have sh: use the
# nvsnap agent image from your registry (SRC-07), not a public one.
#
# Usage:
#   scripts/nvsnap-data-cleanup.sh --node <node> --image <registry>/nvsnap-agent:<tag> \
#     --old-dir /var/lib/containerd/nvsnap-checkpoints --old-dir /var/lib/containerd/nvsnap-cache [--apply]
#
# Test: scripts/nvsnap-data-cleanup-test.sh

set -euo pipefail

NODE="" IMAGE="" APPLY=false
OLD_DIRS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --node) NODE="$2"; shift 2 ;;
    --image) IMAGE="$2"; shift 2 ;;
    --old-dir) OLD_DIRS+=("${2%/}"); shift 2 ;;
    --apply) APPLY=true; shift ;;
    -h|--help) sed -n '2,/^set -euo/p' "$0" | sed '$d'; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
[[ -n "$NODE" ]] || { echo "--node is required" >&2; exit 2; }
[[ -n "$IMAGE" ]] || { echo "--image is required (the nvsnap agent image from your registry)" >&2; exit 2; }
[[ ${#OLD_DIRS[@]} -gt 0 ]] || { echo "at least one --old-dir is required" >&2; exit 2; }

# Never a directory that holds more than nvsnap's data.
for d in "${OLD_DIRS[@]}"; do
  case "$d" in
    /*) ;;
    *) echo "--old-dir must be absolute: $d" >&2; exit 2 ;;
  esac
  case "$d" in
    ""|/|/var|/var/lib|/var/lib/kubelet|/var/lib/kubelet/pods|/var/lib/kubelet/pods/*|/var/lib/containerd|/var/lib/containers|/var/lib/containers/storage|/var/lib/containers/storage/*|/var/lib/containerd/io.containerd.*)
      echo "refusing --old-dir $d: it holds more than nvsnap's data" >&2; exit 2 ;;
  esac
done

PODS_JSON=$(kubectl get pods -A --field-selector "spec.nodeName=$NODE" -o json)
# The hostPaths of the node's pods, one per line; restored pods to stderr.
KEEP=$(python3 -c '
import json, sys
pods = json.load(sys.stdin)["items"]
for p in pods:
    md = p["metadata"]
    ann = md.get("annotations") or {}
    hps = [v["hostPath"]["path"].rstrip("/") or "/" for v in p["spec"].get("volumes") or [] if v.get("hostPath")]
    if "nvsnap.io/criu-restore" in ann or "nvsnap.io/restore-from" in ann:
        print("restored pod %s/%s, hostPaths: %s" % (md["namespace"], md["name"], ", ".join(hps) or "none"), file=sys.stderr)
    for h in hps:
        print(h)
' <<<"$PODS_JSON" | sort -u)

# Runs on the node, with the host's / at $R. Args: apply, then the old
# directories, "--", then the kept host paths.
REMOTE='
R=${NVSNAP_HOST_ROOT:-/host}
apply=$1; shift
dirs=""
while [ "$1" != "--" ]; do dirs="$dirs $1"; shift; done
shift
for d in $dirs; do
  if [ ! -d "$R$d" ]; then echo "absent: $d"; continue; fi
  whole=""
  for k in "$@"; do
    [ "$k" = "$d" ] && whole=$k
  done
  if [ -n "$whole" ]; then echo "keep (a pod mounts $whole): $d"; continue; fi
  for e in "$R$d"/* "$R$d"/.[!.]*; do
    [ -e "$e" ] || [ -L "$e" ] || continue
    p=${e#"$R"}
    if [ "${p##*/}" = gpushare-pods ]; then echo "keep (live gpushare stores): $p"; continue; fi
    used=""
    for k in "$@"; do
      case "$k/" in "$p"/*) used=$k ;; esac
    done
    if [ -n "$used" ]; then echo "keep (pod hostPath $used): $p"; continue; fi
    if [ "$apply" = true ]; then rm -rf "$e" && echo "removed: $p"; else echo "would remove: $p"; fi
  done
done
'

echo "node $NODE: $(grep -c . <<<"$KEEP" || true) pod hostPaths in use" >&2
# shellcheck disable=SC2086 # KEEP is one path per line; paths have no spaces
kubectl debug "node/$NODE" --image="$IMAGE" --profile=sysadmin --quiet --attach=true -- \
  sh -c "$REMOTE" sh "$APPLY" "${OLD_DIRS[@]}" -- $KEEP
$APPLY || echo "dry run: nothing removed; rerun with --apply" >&2
echo "the debug pod stays on the node: kubectl get pods -A | grep node-debugger" >&2
