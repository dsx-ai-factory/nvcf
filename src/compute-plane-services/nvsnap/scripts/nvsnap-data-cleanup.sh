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
# under a directory named nvsnap (the agent.dataRoot layout), or under a
# root given with --old-data-root (a previous dataRoot not named nvsnap; never
# a system, kubelet or runtime directory), and no component of it may be a
# symlink on the node. Everything else is refused.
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
#   - everything, if a pod mounts the old directory itself;
#   - an entry a Pending pod anywhere names (it may still bind to the node);
#   - an entry a mount held by any process on the node (every
#     /proc/<pid>/mountinfo) has its root in: a pod keeps what it bound at
#     start, even through a symlink repointed since;
#   - an entry any of those paths reaches through a symlink or a bind mount:
#     right before removing, the node resolves every path in use as the host
#     does and compares it with the entry's contents by device and inode.
# --apply is refused, nothing removed, when an entry name has a control
# character or a path in use cannot be resolved. Plans travel NUL-separated.
# kubectl debug does not return the node script's exit status, so the node
# prints NVSNAP_CLEANUP_STATUS=<n> last; anything but 0 fails the run.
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
#   scripts/nvsnap-data-cleanup.sh --node <node> --image <...> --old-data-root /mnt/nvme/data \
#     --old-dir /mnt/nvme/data/checkpoints --old-dir /mnt/nvme/data/cache [--apply]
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
args = sys.argv[3:]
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
if mode == "plan":  # plan <pods> <dir>... <remove file> <uses file>
    args, (remove_file, uses_file) = args[:-2], args[-2:]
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
entries, mounts, host_mounts, held = [], [], [], []
for line in lines[:-1]:
    tag, _, rest = line.partition(" ")
    if tag == "L":
        sys.exit("refusing --old-dir %s: a component of it is a symlink on the node" % rest)
    if tag == "X":
        sys.exit("refusing: an entry of %s has a control character (tab, newline, ...) in its name; "
                 "remove it by hand after checking it, then rerun. Nothing was removed" % rest)
    if tag == "E":
        entries.append(norm(rest))
    elif tag == "B":
        # A mount some process holds, in any mount namespace: "<dev> <root
        # within that filesystem>". The hostPath bind of a pod shows here as what
        # it bound when it started, whatever its path resolves to now.
        dev, _, root = rest.partition(" ")
        held.append((dev, norm(unesc(root))))
    elif tag == "M":
        f = rest.split(" ")
        if len(f) < 5:
            continue
        mp = norm(unesc(f[4]))
        host_mounts.append((mp, f[2], norm(unesc(f[3]))))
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

CNTRL = re.compile("[\x00-\x1f\x7f]")
whole = {d for d in dirs for h, _ in keep if h == d}
for d in sorted(whole):
    print("keep (a pod mounts the old directory itself): %s" % d)
remove = []
for e in entries:
    d = next((d for d in dirs if within(e, d) and e != d), None)
    if d is None or d in whole:
        continue
    # Only a direct child of an old directory is ever removed.
    if os.path.dirname(e) != d or os.path.basename(e) in ("", ".", "..") or CNTRL.search(e):
        sys.exit("refusing: listed entry %r is not a plain child of %s; nothing was removed" % (e, d))
    # In use: a pod path or mount at or under the entry (a parent of the old
    # directory, such as /, is no use of it). Symlinked and bind-mounted
    # uses are caught on the node, by what they resolve to, before removal.
    why = next((w for h, w in keep + mounts if within(h, e)), None)
    if not why:
        # The entry as its filesystem names it: the host mount holding it
        # (longest mountpoint), its root plus the rest of the path.
        hm = max((m for m in host_mounts if within(e, m[0])), key=lambda m: len(m[0]), default=None)
        if hm is None:
            sys.exit("refusing: no host mount holds %r; nothing was removed" % e)
        mp, dev, root = hm
        rel = norm(root.rstrip("/") + "/" + e[len(mp):].lstrip("/")) if mp != "/" else norm(root.rstrip("/") + e)
        why = next(("a process holds a mount of %s (device %s)" % (r, dv) for dv, r in held
                    if dv == dev and within(r, rel)), None)
    if why:
        print("keep (%s): %s" % (why, e))
    else:
        remove.append((d, e))
# NUL-separated, so no name can be misread: (old dir, entry) pairs, and
# every path in use (pod hostPaths, mountpoints, overlay layers) for the
# node to resolve.
with open(remove_file, "w") as f:
    for d, e in remove:
        f.write(d + "\0" + e + "\0")
with open(uses_file, "w") as f:
    for h, _ in keep + mounts:
        if h.startswith("/") and h != "/":
            f.write(h + "\0")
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
for r in "${OLD_ROOTS[@]}"; do [[ "$r" != *$'\n'* ]] || { echo "refusing --old-data-root with a newline" >&2; exit 2; }; done
NVSNAP_OLD_DATA_ROOTS=$(printf '%s\n' "${OLD_ROOTS[@]}")
export NVSNAP_OLD_DATA_ROOTS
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
    if [ -L "$R$p" ]; then printf "L %s\n" "$d"; continue 2; fi
  done
  [ -d "$R$d" ] || { printf "absent: %s\n" "$d" >&2; continue; }
  printf "D %s\n" "$d"
  for e in "$R$d"/* "$R$d"/.[!.]* "$R$d"/..?*; do
    [ -e "$e" ] || [ -L "$e" ] || continue
    # A name with a control character (tab, newline, ...) cannot travel in
    # this line format; say so without printing it.
    case "${e#"$R$d"/}" in *[[:cntrl:]]*) printf "X %s\n" "$d"; continue ;; esac
    printf "E %s\n" "${e#"$R"}"
  done
done
sed "s/^/M /" "$R/proc/1/mountinfo" || exit 1
for f in "$R"/proc/[0-9]*/mountinfo; do
  [ -r "$f" ] && cut -d" " -f3,4 "$f"
done 2>/dev/null | sort -u | sed "s/^/B /"
echo END
'
LISTING=$(debug "$LIST" "${DIRS[@]}")
REMOVE_FILE=$(mktemp) USES_FILE=$(mktemp)
trap 'rm -f "$PODS_FILE" "$PENDING_FILE" "$REMOVE_FILE" "$USES_FILE"' EXIT
python3 -c "$PLANNER" plan "$PODS_FILE" "${DIRS[@]}" "$REMOVE_FILE" "$USES_FILE" <<<"$LISTING"
# NUL-separated: (old dir, entry) pairs to remove, and the paths in use.
PAIRS=() USES=()
while IFS= read -r -d '' d && IFS= read -r -d '' e; do PAIRS+=("$d" "$e"); done <"$REMOVE_FILE"
while IFS= read -r -d '' u; do USES+=("$u"); done <"$USES_FILE"
for ((i = 1; i < ${#PAIRS[@]}; i += 2)); do
  printf '%s: %q\n' "$($APPLY && echo "to remove, if the node agrees" || echo "would remove")" "${PAIRS[i]}"
done

if $APPLY && [[ ${#PAIRS[@]} -gt 0 ]]; then
  # On the node, right before removing: every path in use is resolved as
  # the host resolves it (symlinks followed under the host root), and an
  # entry is removed only when it is a plain child of its old directory and
  # no path in use is the entry or lies inside it, compared by device and
  # inode (a symlinked or bind-mounted use). A path in use that cannot be
  # resolved stops the run before anything is removed.
  # shellcheck disable=SC2016 # expands on the node
  RM='
R=${NVSNAP_HOST_ROOT:-/host}
nl="
"
rm --help 2>&1 | grep -q one-file-system || { echo "this image has no GNU rm --one-file-system; refusing" >&2; exit 1; }
# hreal PATH: PATH with its symlinks followed as the host would (links
# read under $R), printed without $R. Fails on a loop or a link target
# with a control character.
hreal() {
  _o="" _r=${1#/} _h=0
  while [ -n "$_r" ]; do
    _c=${_r%%/*}
    case "$_r" in */*) _r=${_r#*/} ;; *) _r="" ;; esac
    case "$_c" in ""|.) continue ;; ..) _o=${_o%/*}; continue ;; esac
    if [ -L "$R$_o/$_c" ]; then
      _h=$((_h + 1)); [ "$_h" -le 40 ] || return 1
      _t=$(readlink -- "$R$_o/$_c" && echo x) || return 1
      _t=${_t%x}; _t=${_t%"$nl"}
      case "$_t" in ""|*[[:cntrl:]]*) return 1 ;; /*) _o="" ;; esac
      _t=${_t#/}
      _r="$_t${_r:+/$_r}"
    else
      _o="$_o/$_c"
    fi
  done
  printf "%s\n" "${_o:-/}"
}
U=$(mktemp) && S=$(mktemp) || exit 1
trap "rm -f \"\$U\" \"\$S\"" EXIT
while [ $# -gt 0 ]; do
  if [ "$1" = "--" ]; then shift; break; fi
  u=$1; shift
  # Resolved first: "$R$u" itself would follow an absolute link against
  # the root of this pod, not of the host.
  r=$(hreal "$u") || { echo "cannot resolve a path in use ($u); removing nothing" >&2; exit 1; }
  [ -e "$R$r" ] || continue
  di=$(stat -c "%d:%i" -- "$R$r") || { echo "cannot stat a path in use ($u); removing nothing" >&2; exit 1; }
  echo "$di" >>"$U" || { echo "cannot record a path in use; removing nothing" >&2; exit 1; }
done
failed=0
while [ $# -ge 2 ]; do
  d=$1 e=$2; shift 2
  b=${e#"$d"/}
  case "$e" in "$d"/*) ;; *) echo "refusing an entry not under its directory" >&2; failed=1; continue ;; esac
  case "$b" in ""|.|..|*/*|*[[:cntrl:]]*) echo "refusing an entry that is not a plain child of $d" >&2; failed=1; continue ;; esac
  rd=$(hreal "$d") && [ "$rd" = "$d" ] || { printf "refusing: %s no longer resolves to itself\n" "$d" >&2; failed=1; continue; }
  [ -e "$R$e" ] || [ -L "$R$e" ] || continue
  dd=$(stat -c "%d:%i" -- "$R$d") || { failed=1; continue; }
  if grep -qxF "$dd" "$U"; then printf "keep (a path in use resolves to %s): %s\n" "$d" "$e"; continue; fi
  if [ ! -L "$R$e" ]; then
    find "$R$e" -xdev -exec stat -c "%d:%i" -- {} + >"$S" || { printf "cannot read %s; not removed\n" "$e" >&2; failed=1; continue; }
    if [ -s "$U" ] && grep -qxF -f "$U" "$S"; then printf "keep (a path in use resolves into it): %s\n" "$e"; continue; fi
  fi
  if rm -rf --one-file-system -- "$R$e"; then printf "removed: %s\n" "$e"; else printf "not removed: %s\n" "$e" >&2; failed=1; fi
done
[ $# -eq 0 ] || { echo "odd removal arguments; stopped" >&2; failed=1; }
# kubectl debug --attach does not return this exit status; the caller reads
# this line instead, and treats its absence as a failure.
echo "NVSNAP_CLEANUP_STATUS=$failed"
exit "$failed"
'
  RM_OUT=$(debug "$RM" "${USES[@]}" -- "${PAIRS[@]}" 2>&1) || true
  grep -v '^NVSNAP_CLEANUP_STATUS=' <<<"$RM_OUT" || true
  if [[ "$(tail -n 1 <<<"$RM_OUT")" != "NVSNAP_CLEANUP_STATUS=0" ]]; then
    echo "the node removal did not finish cleanly (see above); some entries may remain" >&2
    exit 1
  fi
fi
$APPLY || echo "dry run: nothing removed; rerun with --apply" >&2
echo "the debug pods stay on the node: kubectl get pods -A | grep node-debugger" >&2
