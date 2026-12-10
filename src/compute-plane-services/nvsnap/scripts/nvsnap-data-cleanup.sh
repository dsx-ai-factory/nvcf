#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Free the node directories nvsnap used before its data moved (a new
# agent.dataRoot, or per-path keys removed): docs/operate/INSTALL.md,
# "Moving data". One node at a time.
#
# It removes only what nvsnap's own records say nvsnap created and nothing
# live names. It never infers "unused" from mounts or symlinks. An entry of
# an old directory is removed only when all of these hold:
#   - the old directory is a checkpoint directory (nvsnap-checkpoints, or
#     checkpoints under a dataRoot);
#   - the entry is a real directory with a plain name (letters, digits,
#     . _ -; not starting with .) holding a regular metadata.json, the
#     record the agent writes with every checkpoint;
#   - no nvsnap record (ConfigMaps labelled app.kubernetes.io/managed-by=nvsnap,
#     any namespace), no pod annotation (any pod, any namespace) and no
#     hostPath of a pod on the node or Pending anywhere names it.
# Everything else (caches, staging, overlays, models, unknown entries,
# symlinks, odd names) is reported as "not removed (no nvsnap record)" and
# kept: remove it by hand once you know nothing uses it (RUNBOOK.md,
# "Old data directories after a move").
#
# Only nvsnap data directories are accepted: an --old-dir, once normalised,
# must be named nvsnap-* or be one of checkpoints, cache, staging, overlays,
# models, model-cache under a directory named nvsnap (the agent.dataRoot
# layout), or under a root given with --old-data-root (a previous dataRoot
# not named nvsnap; never a system, kubelet or runtime directory), and no
# component of it may be a symlink on the node. It refuses to run while an
# nvsnap agent on the node still mounts an old directory, when the nvsnap
# records cannot be read, or on an incomplete node listing. On the node,
# right before removing, each entry is checked again; removal is
# rm -rf --one-file-system. kubectl debug does not return the node script's
# exit status, so the node prints NVSNAP_CLEANUP_STATUS=<n> last; anything
# but 0 fails the run.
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
#   scripts/nvsnap-data-cleanup.sh --node <node> --image <...> --old-data-root /mnt/nvme/data \
#     --old-dir /mnt/nvme/data/checkpoints [--apply]
#
# Test: scripts/nvsnap-data-cleanup-test.sh

set -euo pipefail

NODE="" IMAGE="" APPLY=false
OLD_DIRS=() OLD_ROOTS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --node) NODE="$2"; shift 2 ;;
    --image) IMAGE="$2"; shift 2 ;;
    --old-dir) OLD_DIRS+=("$2"); shift 2 ;;
    --old-data-root) OLD_ROOTS+=("$2"); shift 2 ;;
    --apply) APPLY=true; shift ;;
    -h|--help) sed -n '2,/^set -euo/p' "$0" | sed '$d'; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
[[ -n "$NODE" ]] || { echo "--node is required" >&2; exit 2; }
[[ -n "$IMAGE" ]] || { echo "--image is required (the nvsnap agent image from your registry)" >&2; exit 2; }
[[ ${#OLD_DIRS[@]} -gt 0 ]] || { echo "at least one --old-dir is required" >&2; exit 2; }

# The planner. Mode "dirs": checks the old directories and the agent,
# prints the normalised directories. Mode "plan": reads the node listing on
# stdin and writes the (old dir, entry) pairs to remove, NUL-separated.
# shellcheck disable=SC2016 # Python source, not shell
PLANNER='
import json, os, re, sys

LAYOUT = {"checkpoints", "cache", "staging", "overlays", "models", "model-cache"}
PLAIN = re.compile(r"^[A-Za-z0-9_-][A-Za-z0-9._-]*$")

def norm(p):
    p = re.sub("/+", "/", p)
    return os.path.normpath(p) if p else p

def within(a, b):  # a is b or lies under it
    return a == b or a.startswith(b.rstrip("/") + "/")

mode, node, pods_file = sys.argv[1], sys.argv[2], sys.argv[3]
args = sys.argv[4:]
# --old-data-root: a previous agent.dataRoot not named nvsnap, given
# explicitly. Never a system or runtime directory, or one above them.
PROTECTED = ["/var/lib/kubelet", "/var/lib/containerd", "/var/lib/containers", "/etc", "/usr", "/boot",
             "/run", "/var/log", "/var/lib", "/var", "/opt", "/home", "/root", "/srv", "/tmp"]
old_roots = set()
for raw in filter(None, os.environ.get("NVSNAP_OLD_DATA_ROOTS", "").split("\n")):
    r = norm(raw)
    if not raw.startswith("/") or ".." in raw.split("/") or r == "/":
        sys.exit("refusing --old-data-root %s: not an absolute directory" % raw)
    if any(within(q, r) for q in PROTECTED) or any(within(r, q) for q in
            ("/var/lib/kubelet/pods", "/var/lib/containerd", "/var/lib/containers", "/proc", "/sys", "/dev", "/etc", "/usr", "/boot")):
        sys.exit("refusing --old-data-root %s: a system, kubelet or runtime directory" % raw)
    old_roots.add(r)
if mode == "plan":  # plan <node> <pods> <dir>... <records> <remove file>
    args, (records_file, remove_file) = args[:-2], args[-2:]
dirs = []
for raw in args:
    if not raw.startswith("/"):
        sys.exit("refusing --old-dir %s: not absolute" % raw)
    if ".." in raw.split("/"):
        sys.exit("refusing --old-dir %s: .. in the path" % raw)
    d = norm(raw)
    base, parent = os.path.basename(d), os.path.basename(os.path.dirname(d))
    if base in LAYOUT and os.path.dirname(d) in old_roots:
        pass  # <--old-data-root>/<layout>, a dataRoot not named nvsnap
    elif not (base.startswith("nvsnap-") or (base in LAYOUT and parent == "nvsnap")):
        sys.exit("refusing --old-dir %s: not an nvsnap data directory (nvsnap-*, or nvsnap/<%s>)" % (raw, "|".join(sorted(LAYOUT))))
    if any(within(d, p) for p in ("/var/lib/kubelet/pods", "/proc", "/sys", "/dev")):
        sys.exit("refusing --old-dir %s" % raw)
    dirs.append(d)
for a in dirs:
    for b in dirs:
        if a != b and within(a, b):
            sys.exit("refusing --old-dir %s: inside --old-dir %s" % (a, b))

# What live pods name: every annotation of every pod, and the hostPaths of
# the pods on the node and of Pending pods anywhere (they may land here).
# A hostPath at or inside an entry keeps it, one on the old directory
# keeps all of it; one on a parent (such as / of the agent) keeps nothing by that.
names, hostpaths, agent_uses = [], [], []
for p in json.load(open(pods_file))["items"]:
    md, spec = p["metadata"], p.get("spec") or {}
    who = "%s/%s" % (md.get("namespace"), md["name"])
    names += [v for v in (md.get("annotations") or {}).values() if isinstance(v, str)]
    if spec.get("nodeName") != node and (p.get("status") or {}).get("phase") != "Pending":
        continue
    hps = [norm(v["hostPath"]["path"]) for v in spec.get("volumes") or [] if (v.get("hostPath") or {}).get("path")]
    if (md.get("labels") or {}).get("app.kubernetes.io/name") == "nvsnap-agent":
        agent_uses += ["%s mounts %s" % (who, h) for h in hps for d in dirs if within(h, d)]
    hostpaths += [(h, who) for h in hps]
if agent_uses:
    sys.exit("an nvsnap agent on the node still uses an old directory (move it first): " + "; ".join(agent_uses))
if mode == "dirs":
    print("\n".join(dirs))
    sys.exit(0)

# Every key and value of every nvsnap record.
for r in json.load(open(records_file))["items"]:
    for k, v in (r.get("data") or {}).items():
        names += [k, v]

# The node listing: "D <dir>", "L <dir>" (a component is a symlink),
# "C <entry>" (a real directory holding a regular metadata.json),
# "E <entry>" (anything else), "X <dir>" (a name with a control
# character), and "END" last.
lines = sys.stdin.read().rstrip("\n").split("\n")
if not lines or lines[-1] != "END":
    sys.exit("the node listing is incomplete (no END marker last); removing nothing")
remove = []
for line in lines[:-1]:
    tag, _, e = line.partition(" ")
    if tag == "L":
        sys.exit("refusing --old-dir %s: a component of it is a symlink on the node" % e)
    if tag == "X":
        print("not removed (no nvsnap record): an entry of %s with a control character in its name" % e)
    if tag not in ("C", "E"):
        continue
    d, b = os.path.dirname(e), os.path.basename(e)
    ckpt_dir = os.path.basename(d) in ("nvsnap-checkpoints", "checkpoints")
    if tag == "E" or not ckpt_dir or d not in dirs or not PLAIN.match(b):
        print("not removed (no nvsnap record): %s" % e)
        continue
    why = next(("named by a pod annotation or an nvsnap record" for n in names if b in n), None) \
        or next(("hostPath of pod %s" % who for h, who in hostpaths if within(h, e) or h == d), None)
    if why:
        print("keep (%s): %s" % (why, e))
    else:
        remove.append((d, e))
with open(remove_file, "w") as f:
    for d, e in remove:
        f.write(d + "\0" + e + "\0")
'

PODS_FILE=$(mktemp) RECORDS_FILE=$(mktemp) REMOVE_FILE=$(mktemp)
trap 'rm -f "$PODS_FILE" "$RECORDS_FILE" "$REMOVE_FILE"' EXIT
kubectl get pods -A -o json >"$PODS_FILE"
for r in "${OLD_ROOTS[@]}"; do [[ "$r" != *$'\n'* ]] || { echo "refusing --old-data-root with a newline" >&2; exit 2; }; done
NVSNAP_OLD_DATA_ROOTS=$(printf '%s\n' "${OLD_ROOTS[@]}")
export NVSNAP_OLD_DATA_ROOTS
DIRS_OUT=$(python3 -c "$PLANNER" dirs "$NODE" "$PODS_FILE" "${OLD_DIRS[@]}")
mapfile -t DIRS <<<"$DIRS_OUT"
# Without the records nothing can be shown unnamed: a failure stops here.
kubectl get configmaps -A -l app.kubernetes.io/managed-by=nvsnap -o json >"$RECORDS_FILE"

debug() { kubectl debug "node/$NODE" --image="$IMAGE" --profile=sysadmin --quiet --attach=true -- sh -c "$1" sh "${@:2}"; }

# On the node, with the host's / at $R: each old directory's entries, and
# its symlinked components.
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
    if [ -L "$R$p" ]; then printf "L %s\n" "$d"; continue 2; fi
  done
  [ -d "$R$d" ] || { printf "absent: %s\n" "$d" >&2; continue; }
  printf "D %s\n" "$d"
  for e in "$R$d"/* "$R$d"/.[!.]* "$R$d"/..?*; do
    [ -e "$e" ] || [ -L "$e" ] || continue
    case "${e#"$R$d"/}" in *[[:cntrl:]]*) printf "X %s\n" "$d"; continue ;; esac
    if [ -d "$e" ] && [ ! -L "$e" ] && [ -f "$e/metadata.json" ] && [ ! -L "$e/metadata.json" ]; then
      printf "C %s\n" "${e#"$R"}"
    else
      printf "E %s\n" "${e#"$R"}"
    fi
  done
done
echo END
'
LISTING=$(debug "$LIST" "${DIRS[@]}")
python3 -c "$PLANNER" plan "$NODE" "$PODS_FILE" "${DIRS[@]}" "$RECORDS_FILE" "$REMOVE_FILE" <<<"$LISTING"
PAIRS=()
while IFS= read -r -d '' d && IFS= read -r -d '' e; do PAIRS+=("$d" "$e"); done <"$REMOVE_FILE"
for ((i = 1; i < ${#PAIRS[@]}; i += 2)); do
  printf '%s: %s\n' "$($APPLY && echo "to remove" || echo "would remove")" "${PAIRS[i]}"
done

if $APPLY && [[ ${#PAIRS[@]} -gt 0 ]]; then
  # On the node, right before removing, each entry is checked again: a
  # plain child of its old directory, no symlinked component, a real
  # directory holding a regular metadata.json.
  # shellcheck disable=SC2016 # expands on the node
  RM='
R=${NVSNAP_HOST_ROOT:-/host}
rm --help 2>&1 | grep -q one-file-system || { echo "this image has no GNU rm --one-file-system; refusing" >&2; exit 1; }
failed=0
while [ $# -ge 2 ]; do
  d=$1 e=$2; shift 2
  b=${e#"$d"/}
  case "$e" in "$d"/*) ;; *) echo "refusing an entry not under its directory" >&2; failed=1; continue ;; esac
  case "$b" in ""|.*|*/*|*[!A-Za-z0-9._-]*) echo "refusing an entry that is not a plain child of $d" >&2; failed=1; continue ;; esac
  p="" rest=${e#/} link=0
  while [ -n "$rest" ]; do
    c=${rest%%/*}
    case "$rest" in */*) rest=${rest#*/} ;; *) rest="" ;; esac
    p="$p/$c"
    if [ -L "$R$p" ]; then link=1; fi
  done
  if [ "$link" = 1 ] || [ ! -d "$R$e" ] || [ ! -f "$R$e/metadata.json" ] || [ -L "$R$e/metadata.json" ]; then
    printf "not removed (changed since the listing): %s\n" "$e"; continue
  fi
  if rm -rf --one-file-system -- "$R$e"; then printf "removed: %s\n" "$e"; else printf "not removed: %s\n" "$e" >&2; failed=1; fi
done
[ $# -eq 0 ] || { echo "odd removal arguments; stopped" >&2; failed=1; }
# kubectl debug --attach does not return this exit status; the caller reads
# this line instead, and treats its absence as a failure.
echo "NVSNAP_CLEANUP_STATUS=$failed"
exit "$failed"
'
  RM_OUT=$(debug "$RM" "${PAIRS[@]}" 2>&1) || true
  grep -v '^NVSNAP_CLEANUP_STATUS=' <<<"$RM_OUT" || true
  if [[ "$(tail -n 1 <<<"$RM_OUT")" != "NVSNAP_CLEANUP_STATUS=0" ]]; then
    echo "the node removal did not finish cleanly (see above); some entries may remain" >&2
    exit 1
  fi
fi
$APPLY || echo "dry run: nothing removed; rerun with --apply" >&2
echo "entries reported as not removed are left for you: RUNBOOK.md, \"Old data directories after a move\"" >&2
echo "the debug pods stay on the node: kubectl get pods -A | grep node-debugger" >&2
