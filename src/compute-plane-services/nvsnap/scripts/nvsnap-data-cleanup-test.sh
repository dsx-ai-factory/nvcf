#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Test of scripts/nvsnap-data-cleanup.sh against a fake kubectl and a fake
# host tree (with the host's mount table): it keeps what the node's pods
# mount and what the host's mounts use (overlay lowerdirs, mountpoints),
# removes the rest only with --apply, normalises and allowlists the old
# directories, and refuses while an agent still uses one.
# Run: scripts/nvsnap-data-cleanup-test.sh (CI: .github/workflows/nvsnap-chart.yml)

set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT="$HERE/nvsnap-data-cleanup.sh"
[ -x "$SCRIPT" ] || { echo "FAIL: $SCRIPT missing or not executable" >&2; exit 1; }
T=$(mktemp -d)
trap 'rm -rf "$T"' EXIT
fails=0
ok() { echo "ok: $*"; }
bad() { echo "FAIL: $*" >&2; fails=$((fails + 1)); }
HOST="$T/host"
OLD=/var/lib/containerd
exists() { [ -e "$HOST$1" ]; }
expect_kept() { if exists "$1"; then ok "kept $1"; else bad "removed $1, which is in use"; fi; }
expect_gone() { if exists "$1"; then bad "kept $1, which nothing uses"; else ok "removed $1"; fi; }

build_host() {
  rm -rf "$HOST"
  mkdir -p "$HOST$OLD/nvsnap-checkpoints/ckpt-restored/gpushare" \
           "$HOST$OLD/nvsnap-checkpoints/ckpt-orphan" \
           "$HOST$OLD/nvsnap-checkpoints/gpushare-pods/uid-old" \
           "$HOST$OLD/nvsnap-cache/hash-mounted/tree" \
           "$HOST$OLD/nvsnap-cache/hash-lower/tree" \
           "$HOST$OLD/nvsnap-cache/hash-orphan" \
           "$HOST$OLD/nvsnap-cache/with space" \
           "$HOST$OLD/nvsnap-overlays/uid-live/merged" \
           "$HOST$OLD/nvsnap-overlays/uid-gone" \
           "$HOST$OLD/nvsnap-models/key-bound" \
           "$HOST$OLD/nvsnap-models/key-orphan" \
           "$HOST$OLD/nvsnap-staging/x" \
           "$HOST$OLD/io.containerd.snapshotter.v1.overlayfs/snapshots" \
           "$HOST/etc/x" "$HOST/mnt/nvme/data" "$HOST/proc/1"
  touch "$HOST$OLD/nvsnap-checkpoints/cuda-checkpoint"
  # The host's mount table: a live restore overlay (merged under overlays,
  # lowerdir in the cache, no pod names the cache) and a model volume bind.
  cat >"$HOST/proc/1/mountinfo" <<EOF
22 1 259:1 / / rw,relatime shared:1 - ext4 /dev/nvme0n1p1 rw
900 22 0:90 / $OLD/nvsnap-overlays/uid-live/merged rw,relatime shared:500 - overlay overlay rw,lowerdir=$OLD/nvsnap-cache/hash-lower/tree,upperdir=$OLD/nvsnap-overlays/uid-live/upper,workdir=$OLD/nvsnap-overlays/uid-live/work
901 22 259:7 /pv-1 $OLD/nvsnap-models/key-bound ro,relatime shared:501 - ext4 /dev/nvme1n1 ro
EOF
}

# Pods: a restored pod mounting its checkpoint's gpushare store and a cache
# tree (one with a space); the new agent (moved) mounting parents.
write_pods() { # [extra pod json ...]
  local extra=""
  for p in "$@"; do extra="$extra, $p"; done
  cat >"$T/pods.json" <<EOF
{"items": [
 {"metadata": {"namespace": "fn", "name": "restored-0", "annotations": {"nvsnap.io/criu-restore": "ckpt-restored"}},
  "spec": {"volumes": [
   {"name": "gs", "hostPath": {"path": "$OLD/nvsnap-checkpoints/ckpt-restored/gpushare"}},
   {"name": "cache", "hostPath": {"path": "$OLD//nvsnap-cache/hash-mounted/tree/"}},
   {"name": "sp", "hostPath": {"path": "$OLD/nvsnap-cache/with space"}},
   {"name": "e", "emptyDir": {}}]}},
 {"metadata": {"namespace": "nvsnap-system", "name": "nvsnap-agent-x", "labels": {"app.kubernetes.io/name": "nvsnap-agent"}},
  "spec": {"volumes": [{"name": "r", "hostPath": {"path": "/"}}, {"name": "s", "hostPath": {"path": "$OLD"}},
                       {"name": "c", "hostPath": {"path": "/var/lib/kubelet/nvsnap/checkpoints"}}]}}
 $extra
]}
EOF
}

mkdir -p "$T/bin"
cat >"$T/bin/kubectl" <<EOF
#!/usr/bin/env bash
case "\$1" in
  get)
    case "\$*" in
      *status.phase=Pending*) if [ -e "$T/pending.json" ]; then cat "$T/pending.json"; else echo '{"items": []}'; fi ;;
      *) cat "$T/pods.json" ;;
    esac ;;
  debug)
    echo "\$*" >>"$T/debug-args"
    while [ "\$1" != "--" ]; do shift; done; shift
    # kubectl debug --attach returns 0 whatever the container's exit
    # status (it streams the logs), so this fake does too.
    if [ -e "$T/truncate" ]; then
      NVSNAP_HOST_ROOT="$HOST" "\$@" | sed '\$d'; exit 0
    fi
    NVSNAP_HOST_ROOT="$HOST" "\$@"; exit 0 ;;
  *) echo "unexpected kubectl \$*" >&2; exit 1 ;;
esac
EOF
chmod +x "$T/bin/kubectl"
export PATH="$T/bin:$PATH"
run() { "$SCRIPT" --node n1 --image nvcr.io/example/nvsnap-agent:v1 "$@" 2>&1; }
ALL=(--old-dir "$OLD/nvsnap-checkpoints" --old-dir "$OLD/nvsnap-cache/" --old-dir "$OLD//nvsnap-overlays"
     --old-dir "$OLD/./nvsnap-models" --old-dir "$OLD/nvsnap-staging")

# Dry run.
build_host; write_pods
out=$(run "${ALL[@]}") || bad "dry run failed: $out"
if exists "$OLD/nvsnap-checkpoints/ckpt-orphan" && exists "$OLD/nvsnap-cache/hash-orphan"; then
  ok "dry run removes nothing"; else bad "dry run removed something"; fi
grep -q "would remove: $OLD/nvsnap-checkpoints/ckpt-orphan" <<<"$out" && ok "dry run names what it would remove" \
  || bad "dry run plan lacks ckpt-orphan: $out"
grep -q "restored pod fn/restored-0" <<<"$out" && ok "lists restored pods" || bad "restored pod not listed: $out"
grep -q -- "--image=nvcr.io/example/nvsnap-agent:v1" "$T/debug-args" && ok "debug pod uses the given image" \
  || bad "debug args: $(cat "$T/debug-args")"

# Apply.
out=$(run --apply "${ALL[@]}") || bad "apply failed: $out"
for p in "$OLD/nvsnap-checkpoints/ckpt-restored/gpushare" "$OLD/nvsnap-cache/hash-mounted/tree" \
         "$OLD/nvsnap-cache/with space" \
         "$OLD/nvsnap-cache/hash-lower/tree" "$OLD/nvsnap-overlays/uid-live/merged" \
         "$OLD/nvsnap-models/key-bound" "$OLD/io.containerd.snapshotter.v1.overlayfs/snapshots"; do
  expect_kept "$p"
done
# gpushare-pods: no pod started before the move mounts it any more.
for p in "$OLD/nvsnap-checkpoints/ckpt-orphan" "$OLD/nvsnap-checkpoints/cuda-checkpoint" \
         "$OLD/nvsnap-checkpoints/gpushare-pods" "$OLD/nvsnap-cache/hash-orphan" \
         "$OLD/nvsnap-overlays/uid-gone" "$OLD/nvsnap-models/key-orphan" "$OLD/nvsnap-staging/x"; do
  expect_gone "$p"
done

# gpushare-pods is kept while a pod started before the move mounts it.
build_host
write_pods '{"metadata": {"namespace": "fn", "name": "premove"}, "spec": {"volumes": [{"name": "nvsnap-gpushare-store", "hostPath": {"path": "'"$OLD"'/nvsnap-checkpoints/gpushare-pods"}}]}}'
run --apply --old-dir "$OLD/nvsnap-checkpoints" >/dev/null || bad "apply failed"
expect_kept "$OLD/nvsnap-checkpoints/gpushare-pods/uid-old"

# A Pending pod, not yet bound to any node, keeps what it names: it may
# land on this node after the listing.
build_host; write_pods
echo '{"items": [{"metadata": {"namespace": "fn", "name": "pending-0"}, "spec": {"volumes": [{"name": "c", "hostPath": {"path": "'"$OLD"'/nvsnap-checkpoints/ckpt-orphan"}}]}}]}' >"$T/pending.json"
run --apply --old-dir "$OLD/nvsnap-checkpoints" >/dev/null || bad "apply failed"
expect_kept "$OLD/nvsnap-checkpoints/ckpt-orphan"
rm -f "$T/pending.json"

# A removal that fails makes the run fail, even when a later one succeeds.
build_host; write_pods
chmod 555 "$HOST$OLD/nvsnap-overlays"
if out=$(run --apply --old-dir "$OLD/nvsnap-cache" --old-dir "$OLD/nvsnap-overlays" --old-dir "$OLD/nvsnap-staging"); then
  bad "a failed removal exited 0: $out"; else ok "a failed removal fails the run"; fi
chmod 755 "$HOST$OLD/nvsnap-overlays"
expect_gone "$OLD/nvsnap-staging/x"

# A pod that mounts the old directory itself keeps all of it.
build_host
write_pods '{"metadata": {"namespace": "x", "name": "y"}, "spec": {"volumes": [{"name": "o", "hostPath": {"path": "'"$OLD"'/nvsnap-staging/"}}]}}'
run --apply --old-dir "$OLD/nvsnap-staging" >/dev/null || bad "apply failed"
expect_kept "$OLD/nvsnap-staging/x"

# Refused, and nothing removed: not nvsnap data directories, however spelt.
build_host; write_pods
for d in / /etc /mnt/nvme /var/lib /var/lib/containerd "$OLD//" "/var//lib/containerd" "$OLD/." "$OLD/./" \
         "$OLD/nvsnap-cache/.." /var/lib/containers/storage /var/lib/kubelet/pods/abc/nvsnap-x relative/nvsnap-cache; do
  if out=$(run --apply --old-dir "$d"); then bad "accepted --old-dir $d: $out"; else ok "refuses --old-dir $d"; fi
done
expect_kept "$OLD/io.containerd.snapshotter.v1.overlayfs/snapshots"
expect_kept "/etc/x"
expect_kept "/mnt/nvme/data"
# The dataRoot layout is accepted.
mkdir -p "$HOST/mnt/nvme/nvsnap/cache/h"
if run --old-dir /mnt/nvme/nvsnap/cache >/dev/null; then ok "accepts <dataRoot>/cache"; else bad "refused /mnt/nvme/nvsnap/cache"; fi

# A symlinked component is refused.
build_host; write_pods
ln -s "$OLD/nvsnap-cache" "$HOST/var/lib/nvsnap-link"
if run --apply --old-dir /var/lib/nvsnap-link >/dev/null; then bad "followed a symlinked --old-dir"; else ok "refuses a symlinked --old-dir"; fi
expect_kept "$OLD/nvsnap-cache/hash-orphan"

# An agent on the node still mounting an old directory: refuse.
build_host
write_pods '{"metadata": {"namespace": "nvsnap-system", "name": "nvsnap-agent-old", "labels": {"app.kubernetes.io/name": "nvsnap-agent"}}, "spec": {"volumes": [{"name": "c", "hostPath": {"path": "'"$OLD"'/nvsnap-checkpoints"}}]}}'
if run --apply --old-dir "$OLD/nvsnap-checkpoints" >/dev/null; then bad "ran while an agent uses the old directory"
else ok "refuses while an agent uses the old directory"; fi
expect_kept "$OLD/nvsnap-checkpoints/ckpt-orphan"

if "$SCRIPT" --node n1 --old-dir "$OLD/nvsnap-cache" >/dev/null 2>&1; then bad "ran without --image"; else ok "requires --image"; fi

# N1: an incomplete node listing fails closed. A mount table without the
# root mount, or a listing cut short (no END marker last), removes nothing.
build_host; write_pods
sed -i '1d' "$HOST/proc/1/mountinfo"
if run --apply --old-dir "$OLD/nvsnap-cache" >/dev/null; then bad "ran with a mount table lacking the root mount"
else ok "refuses a mount table without the root mount"; fi
expect_kept "$OLD/nvsnap-cache/hash-orphan"
build_host; write_pods
touch "$T/truncate"
if run --apply --old-dir "$OLD/nvsnap-cache" >/dev/null; then bad "ran on a listing cut short"
else ok "refuses a listing without its END marker"; fi
rm -f "$T/truncate"
expect_kept "$OLD/nvsnap-cache/hash-orphan"

# N4: overlay lowerdir escapes. Newer kernels print ":" in a layer path as
# "\:" and a backslash as "\\"; layers are split on unescaped ":" only.
build_host; write_pods
mkdir -p "$HOST$OLD/nvsnap-cache/h:colon/tree" "$HOST$OLD/nvsnap-cache/h\\back/tree" "$HOST$OLD/nvsnap-cache/h-second"
cat >>"$HOST/proc/1/mountinfo" <<EOF
902 22 0:91 / /run/x/merged rw - overlay overlay rw,lowerdir=$OLD/nvsnap-cache/h\\:colon/tree:$OLD/nvsnap-cache/h\\\\back/tree:$OLD/nvsnap-cache/h-second,upperdir=/run/x/u,workdir=/run/x/w
EOF
run --apply --old-dir "$OLD/nvsnap-cache" >/dev/null || bad "apply failed"
expect_kept "$OLD/nvsnap-cache/h:colon/tree"
expect_kept "$OLD/nvsnap-cache/h\\back/tree"
expect_kept "$OLD/nvsnap-cache/h-second"
expect_gone "$OLD/nvsnap-cache/hash-orphan"

# Hostile names. A tab or newline in an entry name made the plan line
# parse wrong: the removal argument became the old directory itself, and
# --apply deleted kept entries. Any control character in a name now refuses
# --apply outright, and nothing is removed.
for bad_name in "$(printf '\thash-tab')" "$(printf 'hash\nnewline')" "$(printf 'trail\t')"; do
  build_host; write_pods
  mkdir -p "$HOST$OLD/nvsnap-cache/$bad_name/tree"
  if out=$(run --apply --old-dir "$OLD/nvsnap-cache"); then
    bad "--apply ran with a control character in an entry name: $(printf %q "$bad_name")"
  else ok "refuses --apply on entry name $(printf %q "$bad_name")"; fi
  expect_kept "$OLD/nvsnap-cache/hash-mounted/tree"
  expect_kept "$OLD/nvsnap-cache/hash-lower/tree"
  expect_kept "$OLD/nvsnap-cache/hash-orphan"
  expect_kept "$OLD/nvsnap-cache/$bad_name/tree"
done

# A pod that mounts a symlink to an old entry (absolute or relative link,
# or a link to a directory inside the entry) keeps that entry: what is in
# use is judged by what the path resolves to on the node, not its string.
build_host
mkdir -p "$HOST$OLD/nvsnap-cache/hash-abs/w" "$HOST$OLD/nvsnap-cache/hash-rel/w" "$HOST$OLD/nvsnap-cache/hash-sub/tree/w" "$HOST/data"
ln -s "$OLD/nvsnap-cache/hash-abs" "$HOST/data/model-abs"
ln -s "../var/lib/containerd/nvsnap-cache/hash-rel" "$HOST/data/model-rel"
ln -s "$OLD/nvsnap-cache/hash-sub/tree" "$HOST/data/model-sub"
ln -s /data "$HOST/srv"   # a symlinked parent on the way
write_pods '{"metadata": {"namespace": "fn", "name": "serving-0"}, "spec": {"volumes": [
  {"name": "a", "hostPath": {"path": "/data/model-abs"}},
  {"name": "r", "hostPath": {"path": "/srv/model-rel/w"}},
  {"name": "s", "hostPath": {"path": "/data/model-sub"}}]}}'
run --apply --old-dir "$OLD/nvsnap-cache" >/dev/null || bad "apply failed"
expect_kept "$OLD/nvsnap-cache/hash-abs/w"
expect_kept "$OLD/nvsnap-cache/hash-rel/w"
expect_kept "$OLD/nvsnap-cache/hash-sub/tree/w"
expect_gone "$OLD/nvsnap-cache/hash-orphan"

# A pod path that exists but cannot be resolved (a symlink loop) makes the
# judgment impossible: --apply refuses and removes nothing.
build_host
ln -s /data/loop-b "$HOST/data-loop-a"; mkdir -p "$HOST/data"; ln -s /data-loop-a "$HOST/data/loop-b"
write_pods '{"metadata": {"namespace": "fn", "name": "loopy"}, "spec": {"volumes": [{"name": "l", "hostPath": {"path": "/data-loop-a"}}]}}'
if run --apply --old-dir "$OLD/nvsnap-cache" >/dev/null; then bad "ran with an unresolvable pod path"
else ok "refuses an unresolvable pod path"; fi
expect_kept "$OLD/nvsnap-cache/hash-orphan"

cp "$T/apply-out" /tmp/claude-326660296/s/551606516773/scratchpad/apply-out 2>/dev/null || true
# A pod mounted an entry through a symlink that was later repointed: the
# path now resolves elsewhere, but the mount the pod holds (seen in a
# process's mount table) still names the old entry, which is kept.
build_host
mkdir -p "$HOST$OLD/nvsnap-cache/hash-A/w" "$HOST$OLD/nvsnap-cache/hash-B/w" "$HOST/data" "$HOST/proc/4242"
ln -s "$OLD/nvsnap-cache/hash-B" "$HOST/data/model"
echo "1 0 259:1 $OLD/nvsnap-cache/hash-A /model rw,relatime - ext4 /dev/nvme0n1p1 rw" >"$HOST/proc/4242/mountinfo"
write_pods '{"metadata": {"namespace": "fn", "name": "serving-1"}, "spec": {"volumes": [{"name": "m", "hostPath": {"path": "/data/model"}}]}}'
run --apply --old-dir "$OLD/nvsnap-cache" >/dev/null || bad "apply failed"
expect_kept "$OLD/nvsnap-cache/hash-A/w"
expect_kept "$OLD/nvsnap-cache/hash-B/w"
expect_gone "$OLD/nvsnap-cache/hash-orphan"
# The same through an escaped name (a space is \040 in mountinfo).
build_host
mkdir -p "$HOST$OLD/nvsnap-cache/hash C/w" "$HOST/proc/4243"
echo "1 0 259:1 $OLD/nvsnap-cache/hash\040C/w /m rw - ext4 /dev/nvme0n1p1 rw" >"$HOST/proc/4243/mountinfo"
write_pods
run --apply --old-dir "$OLD/nvsnap-cache" >/dev/null || bad "apply failed"
expect_kept "$OLD/nvsnap-cache/hash C/w"

# A dataRoot not named nvsnap: its layout directories are accepted only
# under an --old-data-root given explicitly.
build_host; write_pods
mkdir -p "$HOST/mnt/nvme/data/cache/h1"
if run --old-dir /mnt/nvme/data/cache >/dev/null; then bad "accepted /mnt/nvme/data/cache without --old-data-root"
else ok "refuses <root>/cache without --old-data-root"; fi
run --apply --old-data-root /mnt/nvme/data --old-dir /mnt/nvme/data/cache >/dev/null || bad "refused <root>/cache under --old-data-root"
expect_gone "/mnt/nvme/data/cache/h1"
for r in / /var/lib/containerd /var/lib/kubelet /var/lib/kubelet/pods relative; do
  if run --old-data-root "$r" --old-dir "${r%/}/cache" >/dev/null; then bad "accepted --old-data-root $r"
  else ok "refuses --old-data-root $r"; fi
done

[ "$fails" -eq 0 ] || { echo "$fails failure(s)" >&2; exit 1; }
echo "OK — nvsnap-data-cleanup checks passed"
