#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Check that libnvsnap_gpushare.so's dlopen hands every call it does not
# redirect to glibc's dlopen as a tail call (an indirect jump), never an
# indirect call: glibc searches the RUNPATH and namespace of the code that
# called dlopen, which a call from inside the library would make ours
# (docker/agent/gpushare/gpushare.c, "NCCL's verbs library"). GCC 8, which
# the gpushare builder has, has no musttail; -O2 makes the tail call.
#
#   scripts/check-gpushare-tailcall.sh libnvsnap_gpushare.so
set -euo pipefail

lib="$1"
read -r jumps calls < <(objdump -d --no-show-raw-insn "$lib" | awk '
    /^[0-9a-f]+ <dlopen>:$/ { in_fn = 1; next }
    /^[0-9a-f]+ </ { in_fn = 0; next }
    in_fn && ($2 ~ /^jmp/ && $3 ~ /^\*/ || $2 == "br") { j++ }
    in_fn && ($2 ~ /^call/ && $3 ~ /^\*/ || $2 == "blr") { c++ }
    END { print j + 0, c + 0 }')
if [ "$jumps" -lt 1 ] || [ "$calls" -ne 0 ]; then
    echo "$(basename "$lib"): dlopen hands calls on with $jumps indirect jump(s) and $calls indirect call(s); want a tail call only" >&2
    exit 1
fi
echo "$(basename "$lib"): dlopen hands calls on as a tail call"
