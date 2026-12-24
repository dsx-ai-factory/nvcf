#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# Exercise the workload decisions without kubectl, cluster credentials or GPUs.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$here/e2e.sh"
source "$here/restore-guard.sh"

expect() {
    if [[ $1 != "$2" ]]; then
        printf 'Expected %q, got %q\n' "$1" "$2" >&2
        exit 1
    fi
}
reject() {
    if "$@" >/dev/null 2>&1; then
        echo "Expected $1 to refuse the input" >&2
        exit 1
    fi
}

expect criu-v2 "$(capture_path_for_workload 1 false)"
expect rootfs "$(capture_path_for_workload 2 false)"
expect criu-v2 "$(capture_path_for_workload 4 true)"
expect rootfs "$(capture_path_for_workload 1 true rootfs)"
expect criu "$(capture_path_for_workload 2 false criu)"
reject capture_path_for_workload 4s false

id=abc123__20261222-102030
expect "$id" "$(checkpoint_id_from_output <<< $'Starting\nCheckpoint ID: '"$id"$'\r\nHash: abc123')"
reject checkpoint_id_from_output <<< "No Checkpoint ID: available"
reject checkpoint_id_from_output <<< "Checkpoint ID:"
reject checkpoint_id_from_output <<< "Checkpoint ID: bad value"
reject checkpoint_id_from_output <<< "Checkpoint ID: ../untrusted"
reject checkpoint_id_from_output <<< $'Checkpoint ID: one\nCheckpoint ID: two'

workloads="$here/../../deploy/k8s/workloads"
small="$workloads/vllm-small-restore.yaml"
cached="$workloads/vllm-small-rootfs-restore.yaml"
expect "$small" "$(restore_template_for_workload criu-v2 "$small")"
expect "$cached" "$(restore_template_for_workload rootfs "$small")"
expect "$workloads/vllm-70b-restore.yaml" "$(restore_template_for_workload rootfs "$workloads/vllm-70b-restore.yaml")"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
render_restore_manifest criu-v2 "$id" worker-1 "$small" > "$tmp/criu"
assert_no_placeholders "$tmp/criu" || exit 1
grep -Fq "value: \"$id\"" "$tmp/criu"
grep -Fq 'nodeName: worker-1' "$tmp/criu"
render_restore_manifest rootfs a1b2 worker-2 "$cached" > "$tmp/rootfs"
assert_no_placeholders "$tmp/rootfs" || exit 1
grep -Fq 'nvsnap.io/restore-from: "a1b2"' "$tmp/rootfs"
grep -Fq 'nodeName: worker-2' "$tmp/rootfs"
benchmarks="$here/../../deploy/k8s/benchmarks"
render_restore_manifest rootfs a1b2 "" "$benchmarks/e5-mistral-restore.yaml" > "$tmp/bench"
assert_no_placeholders "$tmp/bench" || exit 1
grep -Fq 'nvsnap.io/restore-from: "a1b2"' "$tmp/bench"
if grep -q '^[[:space:]]*nodeName:' "$tmp/bench"; then
    echo "A portable rootfs manifest acquired a node pin" >&2
    exit 1
fi
reject render_restore_manifest rootfs a1b2 "" "$cached"
reject render_restore_manifest criu-v2 "$id" "" "$small"

gemma="$benchmarks/gemma-4-31b-nim"
gemma_cached=$(restore_template_for_workload rootfs "$gemma-restore.yaml")
expect "$gemma-rootfs-restore.yaml" "$gemma_cached"
grep -Fq 'nvsnap.io/capture: "true"' "$gemma.yaml"
render_restore_manifest rootfs a1b2 "" "$gemma_cached" > "$tmp/gemma"
assert_no_placeholders "$tmp/gemma" || exit 1
grep -Fq 'nvsnap.io/restore-from: "a1b2"' "$tmp/gemma"
grep -Fxq '    - name: nim' "$tmp/gemma"
reject grep -Eq '^[[:space:]]*nodeName:|name: NIM_CACHE_PATH|restore-entrypoint' "$tmp/gemma"
expect "$gemma-restore.yaml" "$(restore_template_for_workload criu "$gemma-restore.yaml")"
render_restore_manifest criu "$id" worker-1 "$gemma-restore.yaml" > "$tmp/gemma-criu"
assert_no_placeholders "$tmp/gemma-criu" || exit 1
grep -Fq 'nodeName: worker-1' "$tmp/gemma-criu"
reject grep -Eq 'name: NIM_CACHE_PATH|name: nim-cache|/opt/nim/\.cache' "$gemma.yaml" "$tmp/gemma" "$tmp/gemma-criu"

# Exercise the script through its first cleanup, stopping before any
# benchmark work. Neither Gemma variant may remove the other's restore.
cat > "$tmp/bench-env" <<'EOF'
kubectl() {
    case "$*" in
        "get nodes "*|"get ds "*) return 0 ;;
        "-n nvsnap-system delete pod "*) printf '%s %s\n' "$5" "$6" > "$BENCH_NAMES"; exit 0 ;;
        *) exit 1 ;;
    esac
}
EOF
for variant in gemma-4-31b gemma-4-31b-nim; do
    names="$tmp/$variant-names"
    BASH_ENV="$tmp/bench-env" KUBECONFIG=/dev/null BENCH_NAMES="$names" \
        bash "$here/../test-bench.sh" "$variant" >/dev/null
    expect "bench-$variant bench-$variant-restored" "$(<"$names")"
    grep -Fxq "  name: bench-$variant-restored" "$benchmarks/$variant-restore.yaml"
done
grep -Fxq '  name: bench-gemma-4-31b-nim-restored' "$tmp/gemma"

echo '- { name: CHECKPOINT_ID, value: "__CHECKPOINT_ID__" }' > "$tmp/inline"
expect "- { name: CHECKPOINT_ID, value: \"$id\" }" "$(render_restore_manifest criu "$id" worker-1 "$tmp/inline")"
reject render_restore_manifest criu 'a&b' worker-1 "$small"
reject render_restore_manifest rootfs a1b2 worker-2 "$small"

inference_response_ok '"choices"' <<< '{"choices":[{"text":"ok"}]}'
inference_response_ok '"embedding"' <<< '{"data":[{"embedding":[0.5,0]}]}'
inference_response_ok '"text"' <<< '{"text":"hello"}'
inference_response_ok '"object"' <<< '{"object":"list"}'
reject inference_response_ok '"choices"' <<< '{"choices":[]}'
reject inference_response_ok '"choices"' <<< '{"choices":[null]}'
reject inference_response_ok '"choices"' <<< '{"choices":[{}]}'
reject inference_response_ok '"choices"' <<< '{"error":{"type":"choices"}}'
reject inference_response_ok '"choices"' <<< 'not JSON "choices"'
reject inference_response_ok '"embedding"' <<< '{"data":[{"embedding":[]}]}'
reject inference_response_ok '"embedding"' <<< '{"data":[{"object":"embedding"}]}'
reject inference_response_ok '"embedding"' <<< '{"data":[{"embedding":["invalid"]}]}'
echo "e2e harness tests passed"
