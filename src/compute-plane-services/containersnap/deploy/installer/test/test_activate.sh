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

# Tests containersnap-activate.sh, the hook that finishes a snapshotter
# switch when containerd starts, with ctr and systemctl replaced by stubs
# and the host paths under a scratch ROOT.
#
# Run from the containersnap directory:
#   bash deploy/installer/test/test_activate.sh

set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
script=$here/../containersnap-activate.sh
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

mkdir -p "$work/bin"
cat > "$work/bin/ctr" <<'STUB'
#!/bin/sh
[ "$1" = "-n" ] && shift 2
case "$1 $2" in
    "version "*) [ -e "$FAKE/up" ] ;;
    "plugins ls") cat "$FAKE/plugins" ;;
    "images ls") cat "$FAKE/images" ;;
    "images rm") echo "$3" >> "$FAKE/removed" ;;
    *) exit 1 ;;
esac
STUB
cat > "$work/bin/systemctl" <<'STUB'
#!/bin/sh
echo "$*" >> "$FAKE/systemctl"
STUB
chmod +x "$work/bin/ctr" "$work/bin/systemctl"

HEADER='TYPE                                   ID                       PLATFORMS      STATUS'
OVERLAY='io.containerd.snapshotter.v1           overlayfs                linux/amd64    ok'
SNAP='io.containerd.snapshotter.v1           containersnap            linux/amd64    ok'

fail=0
n=0
# setup <case> <loaded|unloaded|down> [drop] [revert[=content]]
setup() {
    n=$((n + 1))
    export ROOT=$work/root$n FAKE=$work/fake$n
    mkdir -p "$ROOT/etc/containerd" "$ROOT/usr/local/bin" \
             "$ROOT/etc/systemd/system/containerd.service.d" \
             "$ROOT/etc/systemd/system/multi-user.target.wants" "$FAKE"
    for f in usr/local/bin/containersnapd usr/local/bin/mkfs.erofs usr/local/bin/containersnap-activate \
             etc/systemd/system/containersnapd.service \
             etc/systemd/system/multi-user.target.wants/containersnapd.service \
             etc/systemd/system/containerd.service.d/50-containersnap.conf; do
        : > "$ROOT/$f"
    done
    printf 'docker.io/library/a:1\nnvcr.io/b:2\n' > "$FAKE/images"
    case $1 in
        loaded) : > "$FAKE/up"; { echo "$HEADER"; echo "$OVERLAY"; echo "$SNAP"; } > "$FAKE/plugins" ;;
        loaded-long) : > "$FAKE/up"; { echo "$HEADER"; echo "$SNAP"; for i in $(seq 1 3000); do echo "$OVERLAY $i"; done; } > "$FAKE/plugins" ;;
        unloaded) : > "$FAKE/up"; { echo "$HEADER"; echo "$OVERLAY"; } > "$FAKE/plugins" ;;
        down) : > "$FAKE/plugins" ;;
    esac
    shift
    for m in "$@"; do
        case $m in
            drop) : > "$ROOT/etc/containerd/containersnap-drop-pending" ;;
            revert) : > "$ROOT/etc/containerd/containersnap-revert-pending" ;;
            revert=*) echo "${m#revert=}" > "$ROOT/etc/containerd/containersnap-revert-pending" ;;
        esac
    done
}
run() {
    if ! PATH=$work/bin:$PATH CONTAINERSNAP_ACTIVATE_WAIT=2 sh "$script" > "$FAKE/out" 2>&1; then
        echo "FAIL case $n: exited non-zero"; fail=1
    fi
}
check() { # check <description> <test expression...>
    local desc=$1; shift
    if "$@"; then echo "ok   $n: $desc"; else echo "FAIL $n: $desc"; sed 's/^/     | /' "$FAKE/out"; fail=1; fi
}
removed() { [ -f "$FAKE/removed" ] && wc -l < "$FAKE/removed" | tr -d ' ' || echo 0; }
installed() { [ -e "$ROOT/usr/local/bin/containersnapd" ]; }
marker() { [ -e "$ROOT/etc/containerd/containersnap-$1-pending" ]; }

setup loaded; run
check "no marker: nothing dropped" [ "$(removed)" = 0 ]

setup loaded drop; run
check "switched: both images dropped" [ "$(removed)" = 2 ]
check "switched: drop marker cleared" eval '! marker drop'

setup loaded-long drop; run
check "plugin found in a long plugin list" [ "$(removed)" = 2 ]

setup unloaded drop; run
check "not yet switched: nothing dropped" [ "$(removed)" = 0 ]
check "not yet switched: drop marker kept" marker drop

setup loaded revert; run
check "revert before containerd restarts: nothing dropped" [ "$(removed)" = 0 ]
check "revert before containerd restarts: containersnapd kept" installed
check "revert before containerd restarts: marker kept" marker revert

setup unloaded revert; run
check "revert finished: images dropped" [ "$(removed)" = 2 ]
check "revert finished: files removed" eval '! installed && [ ! -e "$ROOT/etc/systemd/system/containerd.service.d/50-containersnap.conf" ]'
check "revert finished: containersnapd stopped without blocking" grep -qx 'stop --no-block containersnapd.service' "$FAKE/systemctl"
check "revert finished: marker cleared" eval '! marker revert'

setup unloaded revert=keep-images; run
check "never switched: images kept" [ "$(removed)" = 0 ]
check "never switched: files removed" eval '! installed'

setup down drop revert; run
check "containerd not answering: nothing done" [ "$(removed)" = 0 ]
check "containerd not answering: markers kept" eval 'marker drop && marker revert && installed'

exit $fail
