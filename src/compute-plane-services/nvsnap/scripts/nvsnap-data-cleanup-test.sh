#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Test of scripts/nvsnap-data-cleanup.sh against a fake kubectl and a fake
# host tree. It removes only what nvsnap's own records say it created (a
# checkpoint directory with its metadata.json) and nothing live names (an
# nvsnap record, a pod annotation, a pod hostPath); everything else is
# reported and kept, whatever mounts or symlinks point at it.
# Run: scripts/nvsnap-data-cleanup-test.sh (CI: .github/workflows/nvsnap-chart.yml)

set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT="$HERE/nvsnap-data-cleanup.sh"
[ -x "$SCRIPT" ] || { echo "FAIL: $SCRIPT missing or not executable" >&2; exit 1; }
T=$(mktemp -d)
trap 'chmod -R u+w "$T" 2>/dev/null; rm -rf "$T"' EXIT
fails=0
ok() { echo "ok: $*"; }
bad() { echo "FAIL: $*" >&2; fails=$((fails + 1)); }
HOST="$T/host"
OLD=/var/lib/containerd
CK=$OLD/nvsnap-checkpoints
exists() { [ -e "$HOST$1" ] || [ -L "$HOST$1" ]; }
expect_kept() { if exists "$1"; then ok "kept $(printf %q "$1")"; else bad "removed $(printf %q "$1")"; fi; }
expect_gone() { if exists "$1"; then bad "kept $(printf %q "$1"), which nvsnap created and nothing names"; else ok "removed $1"; fi; }
ckpt() { mkdir -p "$HOST$CK/$1"; echo '{"id": "'"$1"'"}' >"$HOST$CK/$1/metadata.json"; }

build_host() {
  rm -rf "$HOST"
  mkdir -p "$HOST$CK/gpushare-pods/uid-old" "$HOST$CK/.pod-holds" "$HOST$CK/no-metadata/x" \
           "$HOST$OLD/nvsnap-cache/hash-a/tree" "$HOST$OLD/io.containerd.snapshotter.v1.overlayfs/snapshots" \
           "$HOST/etc/x" "$HOST/mnt/nvme/data" "$HOST/srv"
  ckpt ckpt-orphan; ckpt ckpt-orphan-2; ckpt ckpt-restored; ckpt ckpt-recorded; ckpt ckpt-hostpath
  echo '{}' >"$HOST$OLD/nvsnap-cache/hash-a/metadata.json"   # not a checkpoint directory
  touch "$HOST$CK/cuda-checkpoint"
}

# Pods: a restored pod on another node (its annotation names a checkpoint),
# a pod on the node mounting a checkpoint by hostPath, and the moved agent.
write_pods() { # [extra pod json ...]
  local extra=""
  for p in "$@"; do extra="$extra, $p"; done
  cat >"$T/pods.json" <<EOF
{"items": [
 {"metadata": {"namespace": "fn", "name": "restored-0", "annotations": {"nvsnap.io/criu-restore": "ckpt-restored"}},
  "spec": {"nodeName": "n2", "volumes": [{"name": "e", "emptyDir": {}}]}},
 {"metadata": {"namespace": "fn", "name": "reader"},
  "spec": {"nodeName": "n1", "volumes": [{"name": "c", "hostPath": {"path": "$CK//ckpt-hostpath/"}}]}},
 {"metadata": {"namespace": "nvsnap-system", "name": "nvsnap-agent-x", "labels": {"app.kubernetes.io/name": "nvsnap-agent"}},
  "spec": {"nodeName": "n1", "volumes": [{"name": "r", "hostPath": {"path": "/"}}, {"name": "s", "hostPath": {"path": "$OLD"}},
                       {"name": "c", "hostPath": {"path": "/var/lib/kubelet/nvsnap/checkpoints"}}]}}
 $extra
]}
EOF
  cat >"$T/records.json" <<EOF
{"items": [{"metadata": {"namespace": "nvsnap-system", "name": "nvsnap-criu-group-abc"},
            "data": {"state": "complete", "checkpoint.0": "ckpt-recorded"}}]}
EOF
}

mkdir -p "$T/bin"
cat >"$T/bin/kubectl" <<EOF
#!/usr/bin/env bash
case "\$1 \$2" in
  "get pods") cat "$T/pods.json" ;;
  "get configmaps")
    [ -e "$T/records-fail" ] && { echo "forbidden" >&2; exit 1; }
    cat "$T/records.json" ;;
  debug*)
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
ALL=(--old-dir "$CK/" --old-dir "$OLD//nvsnap-cache")
KEPT=("$CK/ckpt-restored" "$CK/ckpt-recorded" "$CK/ckpt-hostpath" "$CK/no-metadata/x" "$CK/gpushare-pods/uid-old"
      "$CK/.pod-holds" "$CK/cuda-checkpoint" "$OLD/nvsnap-cache/hash-a/tree" "$OLD/io.containerd.snapshotter.v1.overlayfs/snapshots")

# Dry run: nothing removed, the plan named.
build_host; write_pods
out=$(run "${ALL[@]}") || bad "dry run failed: $out"
exists "$CK/ckpt-orphan" && ok "dry run removes nothing" || bad "dry run removed something"
grep -q "would remove: $CK/ckpt-orphan\$" <<<"$out" && ok "dry run names what it would remove" || bad "plan lacks ckpt-orphan: $out"
grep -q "not removed (no nvsnap record): $OLD/nvsnap-cache/hash-a" <<<"$out" && ok "reports what it leaves to the operator" \
  || bad "hash-a not reported: $out"
grep -q -- "--image=nvcr.io/example/nvsnap-agent:v1" "$T/debug-args" && ok "debug pod uses the given image" \
  || bad "debug args: $(cat "$T/debug-args")"

# Apply: only unnamed nvsnap checkpoints go.
out=$(run --apply "${ALL[@]}") || bad "apply failed: $out"
for p in "${KEPT[@]}"; do expect_kept "$p"; done
expect_gone "$CK/ckpt-orphan"; expect_gone "$CK/ckpt-orphan-2"

# Hostile names: a tab or newline in a name, even with a metadata.json, is
# reported and kept; the rest still goes.
for n in "$(printf '\tckpt-tab')" "$(printf 'ckpt\nnewline')" "$(printf 'trail\t')"; do
  build_host; write_pods; ckpt "$n"
  out=$(run --apply --old-dir "$CK") || bad "apply failed with name $(printf %q "$n"): $out"
  expect_kept "$CK/$n/metadata.json"
  expect_gone "$CK/ckpt-orphan"
  for p in "${KEPT[@]::3}"; do expect_kept "$p"; done
done

# A retargeted symlink: a pod mounted the checkpoint through a link that now
# points elsewhere. Its restore annotation still names it; and a symlink in
# the old directory, or a checkpoint whose metadata.json is a link, is no
# nvsnap record: all kept.
build_host; ckpt ckpt-served; ckpt ckpt-elsewhere
ln -s "$CK/ckpt-elsewhere" "$HOST/srv/model"
write_pods '{"metadata": {"namespace": "fn", "name": "serving", "annotations": {"nvsnap.io/criu-restore": "ckpt-served"}}, "spec": {"nodeName": "n1", "volumes": [{"name": "m", "hostPath": {"path": "/srv/model"}}]}}'
ln -s "$CK/ckpt-orphan" "$HOST$CK/ckpt-link"
mkdir -p "$HOST$CK/ckpt-metalink"; ln -s "$CK/ckpt-orphan/metadata.json" "$HOST$CK/ckpt-metalink/metadata.json"
out=$(run --apply --old-dir "$CK") || bad "apply failed: $out"
expect_kept "$CK/ckpt-served/metadata.json"
expect_kept "$CK/ckpt-link"
expect_kept "$CK/ckpt-metalink/metadata.json"
expect_gone "$CK/ckpt-orphan-2"

# Ninth pass, item 6, live model weights. A serving pod mounted the model
# directory that `current` selected (rev-1); `current` was then retargeted
# to rev-2, and cleanup ran with --apply. The weights file, reopened
# through the existing mount, still reads back. With a real bind mount
# where the host allows one (unshare -rm); otherwise the original directory
# is held as a process working directory, which follows its inode across
# the retarget exactly as a mount does.
build_host; write_pods
W=$OLD/nvsnap-model-cache
mkdir -p "$HOST$W/rev-1" "$HOST$W/rev-2" "$HOST/srv/mnt" "$HOST/proc/1"
echo "22 1 259:1 / / rw - ext4 /dev/nvme0n1p1 rw" >"$HOST/proc/1/mountinfo"
printf 'weights-v1\n' >"$HOST$W/rev-1/model.safetensors"; printf 'weights-v2\n' >"$HOST$W/rev-2/model.safetensors"
echo '{}' >"$HOST$W/rev-1/metadata.json"
ln -s "$W/rev-1" "$HOST$W/current"
write_pods '{"metadata": {"namespace": "fn", "name": "llm"}, "spec": {"nodeName": "n1", "volumes": [{"name": "w", "hostPath": {"path": "'"$W"'/current"}}]}}'
if unshare -rm true 2>/dev/null; then
  got=$(unshare -rm bash -c 'mount --bind "$1" "$2" || exit 9
    ln -sfn "$3" "$4"
    "$5" --node n1 --image nvcr.io/example/nvsnap-agent:v1 --apply --old-dir "$6" >/dev/null 2>&1 || echo "apply failed" >&2
    cat "$2/model.safetensors"' sh "$HOST$W/rev-1" "$HOST/srv/mnt" "$W/rev-2" "$HOST$W/current" "$SCRIPT" "$W" 2>&1) || true
  how="a bind mount"
else
  (cd "$HOST$W/rev-1" && exec sleep 300) & holder=$!
  sleep 0.2
  ln -sfn "$W/rev-2" "$HOST$W/current"
  run --apply --old-dir "$W" >/dev/null || bad "live weights: apply failed"
  got=$(cat "/proc/$holder/cwd/model.safetensors" 2>&1) || true
  kill "$holder" 2>/dev/null; wait "$holder" 2>/dev/null || true
  how="a held working directory (no unprivileged mount here)"
fi
if [ "$got" = weights-v1 ]; then ok "live weights: read back through $how after the retarget and cleanup"
else bad "live weights: through $how, got $(printf %q "$got") instead of weights-v1"; fi
expect_kept "$W/rev-1/model.safetensors"

# A bind mount: an entry with no nvsnap record is kept whatever is mounted
# on or from it (the host mount table is not read to call anything unused).
build_host; write_pods
mkdir -p "$HOST$CK/bound/w" "$HOST/proc/1"
echo "901 22 259:7 / $CK/bound rw - ext4 /dev/nvme1n1 rw" >"$HOST/proc/1/mountinfo"
out=$(run --apply --old-dir "$CK") || bad "apply failed: $out"
expect_kept "$CK/bound/w"

# Without the nvsnap records nothing can be shown unused: refuse.
build_host; write_pods; touch "$T/records-fail"
if out=$(run --apply --old-dir "$CK"); then bad "ran without the nvsnap records: $out"; else ok "refuses without the nvsnap records"; fi
rm -f "$T/records-fail"
expect_kept "$CK/ckpt-orphan"

# A Pending pod anywhere naming a checkpoint by hostPath keeps it.
build_host
write_pods '{"metadata": {"namespace": "fn", "name": "pending-0"}, "spec": {"volumes": [{"name": "c", "hostPath": {"path": "'"$CK"'/ckpt-orphan"}}]}, "status": {"phase": "Pending"}}'
run --apply --old-dir "$CK" >/dev/null || bad "apply failed"
expect_kept "$CK/ckpt-orphan"

# A checkpoint named anywhere in a pod annotation is kept.
build_host
write_pods '{"metadata": {"namespace": "fn", "name": "a", "annotations": {"nvsnap.io/restore-from": "x/ckpt-orphan/y"}}, "spec": {"nodeName": "n3"}}'
run --apply --old-dir "$CK" >/dev/null || bad "apply failed"
expect_kept "$CK/ckpt-orphan"

# A removal that fails makes the run fail.
build_host; write_pods
chmod 555 "$HOST$CK"
if out=$(run --apply --old-dir "$CK"); then bad "a failed removal exited 0: $out"; else ok "a failed removal fails the run"; fi
chmod 755 "$HOST$CK"

# A listing cut short (no END marker last) removes nothing.
build_host; write_pods; touch "$T/truncate"
if run --apply --old-dir "$CK" >/dev/null; then bad "ran on a listing cut short"; else ok "refuses a listing without its END marker"; fi
rm -f "$T/truncate"
expect_kept "$CK/ckpt-orphan"

# Refused, and nothing removed: not nvsnap data directories, however spelt.
build_host; write_pods
for d in / /etc /mnt/nvme /var/lib /var/lib/containerd "$OLD//" "/var//lib/containerd" "$OLD/." "$OLD/./" \
         "$OLD/nvsnap-cache/.." /var/lib/containers/storage /var/lib/kubelet/pods/abc/nvsnap-x relative/nvsnap-cache; do
  if out=$(run --apply --old-dir "$d"); then bad "accepted --old-dir $d: $out"; else ok "refuses --old-dir $d"; fi
done
expect_kept "$OLD/io.containerd.snapshotter.v1.overlayfs/snapshots"
expect_kept "/etc/x"
# A symlinked component of an old directory is refused.
ln -s "$CK" "$HOST/var/lib/nvsnap-link"
if run --apply --old-dir /var/lib/nvsnap-link >/dev/null; then bad "followed a symlinked --old-dir"; else ok "refuses a symlinked --old-dir"; fi
expect_kept "$CK/ckpt-orphan"
# An agent on the node still mounting an old directory: refuse.
build_host
write_pods '{"metadata": {"namespace": "nvsnap-system", "name": "nvsnap-agent-old", "labels": {"app.kubernetes.io/name": "nvsnap-agent"}}, "spec": {"nodeName": "n1", "volumes": [{"name": "c", "hostPath": {"path": "'"$CK"'"}}]}}'
if run --apply --old-dir "$CK" >/dev/null; then bad "ran while an agent uses the old directory"
else ok "refuses while an agent uses the old directory"; fi
expect_kept "$CK/ckpt-orphan"
if "$SCRIPT" --node n1 --old-dir "$CK" >/dev/null 2>&1; then bad "ran without --image"; else ok "requires --image"; fi
# A dataRoot layout: <dataRoot>/checkpoints, under nvsnap or an explicit
# --old-data-root; never a system or runtime directory as that root.
build_host; write_pods
mkdir -p "$HOST/mnt/nvme/data/checkpoints/c1" "$HOST/mnt/nvme/nvsnap/checkpoints/c2"
echo '{}' >"$HOST/mnt/nvme/data/checkpoints/c1/metadata.json"; echo '{}' >"$HOST/mnt/nvme/nvsnap/checkpoints/c2/metadata.json"
run --apply --old-dir /mnt/nvme/nvsnap/checkpoints >/dev/null || bad "refused <dataRoot>/checkpoints"
expect_gone /mnt/nvme/nvsnap/checkpoints/c2
if run --old-dir /mnt/nvme/data/checkpoints >/dev/null; then bad "accepted /mnt/nvme/data/checkpoints without --old-data-root"
else ok "refuses <root>/checkpoints without --old-data-root"; fi
run --apply --old-data-root /mnt/nvme/data --old-dir /mnt/nvme/data/checkpoints >/dev/null || bad "refused <root>/checkpoints under --old-data-root"
expect_gone /mnt/nvme/data/checkpoints/c1
for r in / /var/lib/containerd /var/lib/kubelet /var/lib/kubelet/pods relative; do
  if run --old-data-root "$r" --old-dir "${r%/}/checkpoints" >/dev/null; then bad "accepted --old-data-root $r"
  else ok "refuses --old-data-root $r"; fi
done

[ "$fails" -eq 0 ] || { echo "$fails failure(s)" >&2; exit 1; }
echo "OK — nvsnap-data-cleanup checks passed"
