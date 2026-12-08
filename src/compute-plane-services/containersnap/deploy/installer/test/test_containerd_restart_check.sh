#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Tests containerd_needs_restart in uninstall-on-host.sh, the check that
# decides whether revert restarts containerd, and that revert restarts
# containerd before it stops containersnapd. A revert on a node once
# skipped the restart while containerd still had the containersnap plugin,
# so new containers failed to start.
#
# The function is read from uninstall-on-host.sh itself, not copied.
#
# Run from the containersnap directory:
#   bash deploy/installer/test/test_containerd_restart_check.sh

set -euo pipefail

here=$(dirname "$0")
eval "$(sed -n '/^containerd_needs_restart() {/,/^}/p' "$here/../uninstall-on-host.sh")"
declare -F containerd_needs_restart >/dev/null || { echo "FAIL: function not found"; exit 1; }

HEADER='TYPE                                   ID                       PLATFORMS      STATUS'
LINE='io.containerd.snapshotter.v1           containersnap            linux/amd64    ok'
OTHER='io.containerd.snapshotter.v1           overlayfs                linux/amd64    ok'

with_plugin()    { echo "$HEADER"; echo "$OTHER"; echo "$LINE"; }
without_plugin() { echo "$HEADER"; echo "$OTHER"; }
ctr_fails()      { echo "ctr: failed to dial" >&2; return 1; }
# The plugin early in a long answer written line by line, as ctr's table is.
slow_writer()    { echo "$HEADER"; echo "$LINE"; for i in $(seq 1 3000); do echo "$OTHER $i"; done; }
named_alike()    { echo "$HEADER"; echo "io.containerd.snapshotter.v1           containersnap-old        linux/amd64    ok"; }

fail=0
expect() {
    local want=$1; shift
    if containerd_needs_restart "$@"; then got=restart; else got=skip; fi
    if [ "$got" = "$want" ]; then echo "ok   $*: $got"; else echo "FAIL $*: got $got, want $want"; fail=1; fi
}

# containerd must be restarted before containersnapd stops (see the
# uninstall-on-host.sh header): compare where each command first appears.
restart_at=$(grep -n 'systemctl restart containerd' "$here/../uninstall-on-host.sh" | head -1 | cut -d: -f1)
stop_at=$(grep -n 'systemctl stop containersnapd' "$here/../uninstall-on-host.sh" | head -1 | cut -d: -f1)
if [ -n "$restart_at" ] && [ -n "$stop_at" ] && [ "$restart_at" -lt "$stop_at" ]; then
    echo "ok   containerd restarted (line $restart_at) before containersnapd stops (line $stop_at)"
else
    echo "FAIL containerd restart (line ${restart_at:-none}) must come before containersnapd stop (line ${stop_at:-none})"; fail=1
fi

expect restart with_plugin
expect restart slow_writer
expect restart ctr_fails
expect skip    without_plugin
expect skip    named_alike
exit $fail
