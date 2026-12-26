# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Workload and restore decisions shared by the cluster test scripts.

# An explicit capture path wins. With gpushare, multi-GPU workloads can
# take the same CRIU path as a single-GPU workload.
capture_path_for_workload() {
    local gpus="$1" gpushare="$2" override="${3:-}"
    if [[ -n $override ]]; then
        printf '%s\n' "$override"
    elif [[ ! $gpus =~ ^[0-9]+$ ]]; then
        echo "Invalid GPU count" >&2
        return 1
    elif [[ $gpushare == true || $gpus =~ ^0*[01]$ ]]; then
        echo criu-v2
    else
        echo rootfs
    fi
}

# Some workloads use a separate plain engine pod for a rootfs restore.
restore_template_for_workload() {
    local path="$1" template="$2" cached="${2%-restore.yaml}-rootfs-restore.yaml"
    if [[ $path == rootfs && -f $cached ]]; then
        template=$cached
    fi
    printf '%s\n' "$template"
}

# Read checkpoint.sh's one result line. Never treat a diagnostic, a
# missing value or a second result as the checkpoint to restore.
checkpoint_id_from_output() {
    awk '
        /^[[:space:]]*Checkpoint ID:/ {
            sub(/\r$/, "")
            count++
            if (NF == 3 && $2 == "ID:" && $3 ~ /^[a-zA-Z0-9][a-zA-Z0-9_.-]*$/) id=$3
        }
        END {
            if (count != 1 || id == "") exit 1
            print id
        }'
}

# Replace literal placeholders in block and inline YAML. A rootfs
# template without a node pin stays portable across the cluster.
render_restore_manifest() {
    local path="$1" id="$2" node="$3" template="$4" placeholder=__CHECKPOINT_ID__
    if [[ $path == rootfs ]]; then
        placeholder=__CAPTURE_HASH__
    fi
    if [[ $path != rootfs || -n $node ]] || grep -Eq '^[^#]*__NODE_NAME__' "$template"; then
        if [[ ! $node =~ ^[a-zA-Z0-9][a-zA-Z0-9.-]*$ ]]; then
            echo "Missing or invalid restore node name" >&2
            return 1
        fi
    fi
    if [[ ! $id =~ ^[a-zA-Z0-9][a-zA-Z0-9_.-]*$ ]]; then
        echo "Invalid restore identifier" >&2
        return 1
    fi
    if ! grep -Eq "^[^#]*$placeholder" "$template"; then
        echo "Missing $placeholder in $template for $path restore" >&2
        return 1
    fi
    sed -e "s|$placeholder|$id|g" -e "s|__NODE_NAME__|$node|g" "$template"
}

# A key in an error message or an empty result does not prove inference.
# Preserve caller-supplied grep patterns outside the built-in API shapes.
inference_response_ok() {
    local pattern="$1"
    case "$pattern" in
        '"choices"'|'"embedding"'|'"object"'|'"text"') ;;
        *) grep -q -- "$pattern"; return ;;
    esac
    python3 -c '
import json, sys
try:
    body = json.load(sys.stdin)
except ValueError:
    sys.exit(1)
if not isinstance(body, dict) or body.get("error"):
    sys.exit(1)
field = json.loads(sys.argv[1])
if field == "embedding":
    data = body.get("data")
    if not isinstance(data, list) or not data or not isinstance(data[0], dict):
        sys.exit(1)
    body = data[0]
value = body.get(field)
if field == "embedding":
    ok = isinstance(value, list) and value and all(type(v) in (int, float) for v in value)
elif field == "choices":
    ok = isinstance(value, list) and value and isinstance(value[0], dict) and isinstance(value[0].get("text"), str)
else:
    ok = isinstance(value, str) and value
sys.exit(0 if ok else 1)
' "$pattern"
}
