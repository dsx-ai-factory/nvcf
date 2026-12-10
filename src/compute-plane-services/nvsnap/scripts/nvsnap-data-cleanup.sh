#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Free the node directories nvsnap used before its data moved (a new
# agent.dataRoot, or per-path keys removed): docs/operate/INSTALL.md,
# "Moving data". Moving the paths orphans what the old directories hold;
# this removes it, one node at a time, keeping what is still in use.
#
# Only nvsnap data directories are accepted: an --old-dir, once normalised
# (// and /./ collapsed, trailing / dropped, no ..), must be named nvsnap-*
# or be one of checkpoints, cache, staging, overlays, models, model-cache
# under a directory named nvsnap (the agent.dataRoot layout), and no
# component of it may be a symlink on the node. Everything else is refused.
#
# Kept, per top-level entry of each old directory:
#   - an entry a hostPath volume of a pod on the node names, contains or lies
#     in (a restored pod's checkpoint directory and gpushare store, the
#     gpushare-pods root while a pod started before the move mounts it, a
#     cachedir mount). A restored pod's binds live in its container's mount
#     namespace, so they are read from the pods, not from a mount table;
#   - an entry the host's mount table (/proc/1/mountinfo, read through the
#     debug pod, which sees the host's) has a mountpoint in, or uses as an
#     overlay lowerdir, upperdir or workdir (the agent's restore overlays:
#     merged under the overlays root, lowerdir in the cache; model volume
#     binds under the models root);
#   - everything, if a pod mounts the old directory itself.
# A pod or mount on a parent (the agent's /, the runtime root, a node
# exporter's /) keeps nothing by that. Removal is rm -rf --one-file-system,
# so it never descends into a mount it missed.
#
# It refuses to run while an nvsnap agent on the node still mounts an old
# directory (that agent has not moved yet), or a pod mounts a relative path.
#
# The old directories are given, not assumed: read them from the previous
# release (helm get values nvsnap -n nvsnap-system --all --revision <n>,
# keys agent.hostPaths.{checkpoints,nvsnapCache,nvsnapStaging,nvsnapOverlays,
# nvsnapModels} and agent.nodeModelCache.root).
#
# Dry run by default: prints what it would keep and remove. --apply removes.
# Runs `kubectl debug node/<node>` with --image (twice with --apply), which
# must have sh and GNU rm: use the nvsnap agent image from your registry
# (SRC-07), not a public one.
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
    --old-dir) OLD_DIRS+=("$2"); shift 2 ;;
    --apply) APPLY=true; shift ;;
    -h|--help) sed -n '2,/^set -euo/p' "$0" | sed '$d'; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
[[ -n "$NODE" ]] || { echo "--node is required" >&2; exit 2; }
[[ -n "$IMAGE" ]] || { echo "--image is required (the nvsnap agent image from your registry)" >&2; exit 2; }
[[ ${#OLD_DIRS[@]} -gt 0 ]] || { echo "at least one --old-dir is required" >&2; exit 2; }

# The planner. Mode "dirs": checks the old directories and the pods, prints
# the normalised directories. Mode "plan": reads the node listing on stdin,
# prints KEEP/REMOVE lines (tab-separated).
# shellcheck disable=SC2016 # Python source, not shell
PLANNER='
import json, os, re, sys

LAYOUT = {"checkpoints", "cache", "staging", "overlays", "models", "model-cache"}

def norm(p):
    p = re.sub("/+", "/", p)
    return os.path.normpath(p) if p else p

def within(a, b):  # a is b or lies under it
    return a == b or a.startswith(b.rstrip("/") + "/")

def split_esc(s, sep=None):
    """Unescapes a mountinfo field and splits it on unescaped sep: octal
    escapes (\\040 is a space), and a backslash before any other character
    (newer kernels print ":" in overlay layer paths as "\\:", a backslash
    as "\\\\")."""
    parts, cur, i = [], "", 0
    while i < len(s):
        c = s[i]
        if c == "\\" and re.match(r"[0-7]{3}", s[i + 1:i + 4]):
            cur += chr(int(s[i + 1:i + 4], 8))
            i += 4
            continue
        if c == "\\" and i + 1 < len(s):
            cur += s[i + 1]
            i += 2
            continue
        if sep is not None and c == sep:
            parts.append(cur)
            cur = ""
        else:
            cur += c
        i += 1
    parts.append(cur)
    return parts

def unesc(s):
    return split_esc(s)[0]

mode, pods_file = sys.argv[1], sys.argv[2]
dirs = []
for raw in sys.argv[3:]:
    if not raw.startswith("/"):
        sys.exit("refusing --old-dir %s: not absolute" % raw)
    if ".." in raw.split("/"):
        sys.exit("refusing --old-dir %s: .. in the path" % raw)
    d = norm(raw)
    base, parent = os.path.basename(d), os.path.basename(os.path.dirname(d))
    if not (base.startswith("nvsnap-") or (base in LAYOUT and parent == "nvsnap")):
        sys.exit("refusing --old-dir %s: not an nvsnap data directory (nvsnap-*, or nvsnap/<%s>)" % (raw, "|".join(sorted(LAYOUT))))
    if any(within(d, p) for p in ("/var/lib/kubelet/pods", "/proc", "/sys", "/dev")):
        sys.exit("refusing --old-dir %s" % raw)
    dirs.append(d)
for a in dirs:
    for b in dirs:
        if a != b and within(a, b):
            sys.exit("refusing --old-dir %s: inside --old-dir %s" % (a, b))

keep, agent_uses = [], []
for p in json.load(open(pods_file))["items"]:
    md = p["metadata"]
    who = "%s/%s" % (md["namespace"], md["name"])
    hps = []
    for v in p["spec"].get("volumes") or []:
        hp = (v.get("hostPath") or {}).get("path")
        if hp is None:
            continue
        if not hp.startswith("/"):
            sys.exit("pod %s mounts hostPath %r: cannot judge it; refusing" % (who, hp))
        hps.append(norm(hp))
    if (md.get("labels") or {}).get("app.kubernetes.io/name") == "nvsnap-agent":
        agent_uses += ["%s mounts %s" % (who, h) for h in hps for d in dirs if within(h, d)]
    ann = md.get("annotations") or {}
    if mode == "dirs" and ("nvsnap.io/criu-restore" in ann or "nvsnap.io/restore-from" in ann):
        print("restored pod %s, hostPaths: %s" % (who, ", ".join(hps) or "none"), file=sys.stderr)
    keep += [(h, "pod %s hostPath %s" % (who, h)) for h in hps]
if agent_uses:
    sys.exit("an nvsnap agent on the node still uses an old directory (move it first): " + "; ".join(agent_uses))

if mode == "dirs":
    print("\n".join(dirs))
    sys.exit(0)

# The node listing: "D <dir>", "L <dir>" (a component is a symlink),
# "E <entry>", "M <mountinfo line>", and "END" last. A listing cut short,
# or a mount table without the root mount, fails closed: the mount-based
# keep rules would silently keep nothing.
lines = sys.stdin.read().rstrip("\n").split("\n")
if not lines or lines[-1] != "END":
    sys.exit("the node listing is incomplete (no END marker last); removing nothing")
entries, mounts = [], []
for line in lines[:-1]:
    tag, _, rest = line.partition(" ")
    if tag == "L":
        sys.exit("refusing --old-dir %s: a component of it is a symlink on the node" % rest)
    if tag == "E":
        entries.append(norm(rest))
    elif tag == "M":
        f = rest.split(" ")
        if len(f) < 5:
            continue
        mp = norm(unesc(f[4]))
        mounts.append((mp, "mountpoint " + mp))
        if " - " in rest:
            sb = rest.split(" - ", 1)[1].split(" ")
            if sb[0] == "overlay" and len(sb) > 2:
                # Options split on unescaped ",", then each layer list on
                # unescaped ":", unescaping last.
                opts, cur, i = [], "", 0
                while i < len(sb[2]):
                    if sb[2][i] == "\\" and i + 1 < len(sb[2]):
                        cur += sb[2][i:i + 2]
                        i += 2
                        continue
                    if sb[2][i] == ",":
                        opts.append(cur)
                        cur = ""
                    else:
                        cur += sb[2][i]
                    i += 1
                opts.append(cur)
                for o in opts:
                    k, _, v = o.partition("=")
                    if k in ("lowerdir", "upperdir", "workdir"):
                        for path in split_esc(v, ":"):
                            if path:
                                mounts.append((norm(path), "overlay %s of %s" % (k, mp)))
if not any(m == "/" and w.startswith("mountpoint") for m, w in mounts):
    sys.exit("the node mount table has no root mount; it is incomplete, removing nothing")

whole = {d for d in dirs for h, _ in keep if h == d}
for d in sorted(whole):
    print("KEEP\t%s\ta pod mounts the old directory itself" % d)
for e in entries:
    d = next((d for d in dirs if within(e, d) and e != d), None)
    if d is None or d in whole:
        continue
    # In use: a pod path or mount at or under the entry (a parent of the old
    # directory, such as /, is no use of it).
    why = next((w for h, w in keep + mounts if within(h, e)), None)
    print("KEEP\t%s\t%s" % (e, why) if why else "REMOVE\t%s" % e)
'

PODS_FILE=$(mktemp)
PENDING_FILE=$(mktemp)
trap 'rm -f "$PODS_FILE" "$PENDING_FILE"' EXIT
# The node's pods, and every Pending pod in the cluster: a restore pod not
# yet bound may still land on this node and mount an old checkpoint entry,
# so what it names is kept as if it ran here.
kubectl get pods -A --field-selector "spec.nodeName=$NODE" -o json >"$PODS_FILE"
kubectl get pods -A --field-selector "status.phase=Pending" -o json >"$PENDING_FILE"
python3 - "$PODS_FILE" "$PENDING_FILE" <<'PY'
import json, sys
node, pending = (json.load(open(f)) for f in sys.argv[1:3])
seen = {(p["metadata"].get("namespace"), p["metadata"]["name"]) for p in node.get("items", [])}
node["items"] = node.get("items", []) + [p for p in pending.get("items", [])
    if (p["metadata"].get("namespace"), p["metadata"]["name"]) not in seen]
json.dump(node, open(sys.argv[1], "w"))
PY
DIRS_OUT=$(python3 -c "$PLANNER" dirs "$PODS_FILE" "${OLD_DIRS[@]}")
mapfile -t DIRS <<<"$DIRS_OUT"

debug() { kubectl debug "node/$NODE" --image="$IMAGE" --profile=sysadmin --quiet --attach=true -- sh -c "$1" sh "${@:2}"; }

# On the node, with the host's / at $R: each old directory's entries, its
# symlinked components, and the host's mount table.
# shellcheck disable=SC2016 # expands on the node
LIST='
R=${NVSNAP_HOST_ROOT:-/host}
for d in "$@"; do
  p=""
  rest=${d#/}
  while [ -n "$rest" ]; do
    c=${rest%%/*}
    case "$rest" in */*) rest=${rest#*/} ;; *) rest="" ;; esac
    p="$p/$c"
    if [ -L "$R$p" ]; then echo "L $d"; continue 2; fi
  done
  [ -d "$R$d" ] || { echo "absent: $d" >&2; continue; }
  echo "D $d"
  for e in "$R$d"/* "$R$d"/.[!.]* "$R$d"/..?*; do
    [ -e "$e" ] || [ -L "$e" ] || continue
    echo "E ${e#"$R"}"
  done
done
sed "s/^/M /" "$R/proc/1/mountinfo" || exit 1
echo END
'
LISTING=$(debug "$LIST" "${DIRS[@]}")
PLAN=$(python3 -c "$PLANNER" plan "$PODS_FILE" "${DIRS[@]}" <<<"$LISTING")
REMOVE=()
while IFS=$'\t' read -r verdict path why; do
  case "$verdict" in
    KEEP) echo "keep ($why): $path" ;;
    REMOVE) REMOVE+=("$path"); $APPLY || echo "would remove: $path" ;;
  esac
done <<<"$PLAN"

if $APPLY && [[ ${#REMOVE[@]} -gt 0 ]]; then
  # shellcheck disable=SC2016 # expands on the node
  RM='
R=${NVSNAP_HOST_ROOT:-/host}
rm --help 2>&1 | grep -q one-file-system || { echo "this image has no GNU rm --one-file-system; refusing" >&2; exit 1; }
failed=0
for p in "$@"; do
  case "$p" in /*) ;; *) echo "skip $p" >&2; continue ;; esac
  if rm -rf --one-file-system -- "$R$p"; then echo "removed: $p"; else echo "not removed: $p" >&2; failed=1; fi
done
exit "$failed"
'
  debug "$RM" "${REMOVE[@]}"
fi
$APPLY || echo "dry run: nothing removed; rerun with --apply" >&2
echo "the debug pods stay on the node: kubectl get pods -A | grep node-debugger" >&2
