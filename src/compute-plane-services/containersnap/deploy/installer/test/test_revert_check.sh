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

# Tests containerd_runs_containersnap in uninstall-on-host.sh: the check that
# decides whether a revert finishes now or is staged until containerd next
# starts. A wrong "no" would stop containersnapd while containerd still sends
# it every new snapshot, so that no pod could start on the node.
#
# The function is read from uninstall-on-host.sh itself, not copied.
#
# Run from the containersnap directory:
#   bash deploy/installer/test/test_revert_check.sh

set -euo pipefail

here=$(dirname "$0")
eval "$(sed -n '/^containerd_runs_containersnap() {/,/^}/p' "$here/../uninstall-on-host.sh")"
declare -F containerd_runs_containersnap >/dev/null || { echo "FAIL: function not found"; exit 1; }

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
    if containerd_runs_containersnap "$@"; then got=stage; else got=finish; fi
    if [ "$got" = "$want" ]; then echo "ok   $*: $got"; else echo "FAIL $*: got $got, want $want"; fail=1; fi
}

# Revert never restarts containerd.
if grep -nE 'systemctl (restart|reload|try-restart|reload-or-restart) containerd' "$here/../uninstall-on-host.sh" "$here/../install-on-host.sh"; then
    echo "FAIL install or revert restarts or reloads containerd"; fail=1
else
    echo "ok   neither install nor revert restarts or reloads containerd"
fi

expect stage  with_plugin
expect stage  slow_writer
expect stage  ctr_fails
expect finish without_plugin
expect finish named_alike
exit $fail
