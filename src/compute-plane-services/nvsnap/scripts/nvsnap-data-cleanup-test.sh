#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Test of scripts/nvsnap-data-cleanup.sh against a fake kubectl and a fake
# host tree: it keeps what the node's pods mount (read from the pods, not a
# mount table) and gpushare-pods, removes the rest only with --apply, and
# refuses directories that hold more than nvsnap's data.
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
mkdir -p "$HOST$OLD/nvsnap-checkpoints/ckpt-restored/gpushare" \
         "$HOST$OLD/nvsnap-checkpoints/ckpt-orphan" \
         "$HOST$OLD/nvsnap-checkpoints/gpushare-pods/uid-1" \
         "$HOST$OLD/nvsnap-cache/hash-mounted/tree" \
         "$HOST$OLD/nvsnap-cache/hash-orphan" \
         "$HOST$OLD/nvsnap-staging/x" \
         "$HOST$OLD/io.containerd.content.v1.content"
touch "$HOST$OLD/nvsnap-checkpoints/cuda-checkpoint"

# A restored pod mounts its checkpoint's gpushare store and a cache tree; the
# agent and a node exporter mount parents (/ and the runtime root), which
# use none of nvsnap's entries.
cat >"$T/pods.json" <<EOF
{"items": [
 {"metadata": {"namespace": "fn", "name": "restored-0", "annotations": {"nvsnap.io/criu-restore": "ckpt-restored"}},
  "spec": {"volumes": [
   {"name": "gs", "hostPath": {"path": "$OLD/nvsnap-checkpoints/ckpt-restored/gpushare"}},
   {"name": "cache", "hostPath": {"path": "$OLD/nvsnap-cache/hash-mounted/tree/"}},
   {"name": "e", "emptyDir": {}}]}},
 {"metadata": {"namespace": "nvsnap-system", "name": "nvsnap-agent-x"},
  "spec": {"volumes": [{"name": "r", "hostPath": {"path": "/"}}, {"name": "s", "hostPath": {"path": "$OLD"}}]}}
]}
EOF

mkdir -p "$T/bin"
cat >"$T/bin/kubectl" <<EOF
#!/usr/bin/env bash
case "\$1" in
  get) cat "$T/pods.json" ;;
  debug)
    echo "\$*" >"$T/debug-args"
    while [ "\$1" != "--" ]; do shift; done; shift
    NVSNAP_HOST_ROOT="$HOST" exec "\$@" ;;
  *) echo "unexpected kubectl \$*" >&2; exit 1 ;;
esac
EOF
chmod +x "$T/bin/kubectl"
export PATH="$T/bin:$PATH"

run() { "$SCRIPT" --node n1 --image nvcr.io/example/nvsnap-agent:v1 "$@" 2>&1; }
exists() { [ -e "$HOST$1" ]; }

out=$(run --old-dir "$OLD/nvsnap-checkpoints" --old-dir "$OLD/nvsnap-cache" --old-dir "$OLD/nvsnap-staging/")
if exists "$OLD/nvsnap-checkpoints/ckpt-orphan" && exists "$OLD/nvsnap-cache/hash-orphan"; then
  ok "dry run removes nothing"
else bad "dry run removed something"; fi
grep -q "would remove: $OLD/nvsnap-checkpoints/ckpt-orphan" <<<"$out" && ok "dry run names what it would remove" \
  || bad "dry run plan lacks ckpt-orphan: $out"
grep -q "restored pod fn/restored-0" <<<"$out" && ok "lists restored pods" || bad "restored pod not listed: $out"
grep -q -- "--image=nvcr.io/example/nvsnap-agent:v1" "$T/debug-args" && ok "debug pod uses the given image" \
  || bad "debug args: $(cat "$T/debug-args")"

out=$(run --apply --old-dir "$OLD/nvsnap-checkpoints" --old-dir "$OLD/nvsnap-cache" --old-dir "$OLD/nvsnap-staging")
for kept in "$OLD/nvsnap-checkpoints/ckpt-restored/gpushare" "$OLD/nvsnap-checkpoints/gpushare-pods/uid-1" \
            "$OLD/nvsnap-cache/hash-mounted/tree" "$OLD/io.containerd.content.v1.content"; do
  exists "$kept" && ok "kept $kept" || bad "removed $kept, which is in use: $out"
done
for gone in "$OLD/nvsnap-checkpoints/ckpt-orphan" "$OLD/nvsnap-checkpoints/cuda-checkpoint" \
            "$OLD/nvsnap-cache/hash-orphan" "$OLD/nvsnap-staging/x"; do
  exists "$gone" && bad "kept $gone, which nothing uses: $out" || ok "removed $gone"
done

# A pod that mounts the old directory itself keeps all of it.
mkdir -p "$HOST$OLD/nvsnap-overlays/a"
python3 - "$T/pods.json" "$OLD/nvsnap-overlays" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
d["items"].append({"metadata": {"namespace": "x", "name": "y"}, "spec": {"volumes": [{"name": "o", "hostPath": {"path": sys.argv[2]}}]}})
json.dump(d, open(sys.argv[1], "w"))
PY
run --apply --old-dir "$OLD/nvsnap-overlays" >/dev/null
exists "$OLD/nvsnap-overlays/a" && ok "a pod mounting the old directory keeps it" || bad "removed a mounted old directory"

for d in / /var/lib /var/lib/containerd /var/lib/containers/storage /var/lib/kubelet/pods/abc relative/dir; do
  if run --old-dir "$d" >/dev/null; then bad "accepted --old-dir $d"; else ok "refuses --old-dir $d"; fi
done
if "$SCRIPT" --node n1 --old-dir "$OLD/nvsnap-cache" >/dev/null 2>&1; then bad "ran without --image"; else ok "requires --image"; fi

[ "$fails" -eq 0 ] || { echo "$fails failure(s)" >&2; exit 1; }
echo "OK — nvsnap-data-cleanup checks passed"
