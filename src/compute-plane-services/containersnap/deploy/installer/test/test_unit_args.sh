#!/bin/bash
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

# Tests the two readers of the containersnapd unit's ExecStart line:
#   data_root_of (install-on-host.sh): the installer refuses to move the data
#     root from under injected layers; an empty answer would skip that check.
#   revert_args (uninstall-on-host.sh): the revert runs containersnapd with
#     the unit's own arguments in revert mode; a wrong answer reverts the
#     wrong hosts files or data root.
# Both functions are read from the scripts themselves, not copied.
#
# Run from the containersnap directory:
#   bash deploy/installer/test/test_unit_args.sh

set -euo pipefail

here=$(dirname "$0")
eval "$(sed -n '/^data_root_of() {/,/^}/p' "$here/../install-on-host.sh")"
eval "$(sed -n '/^revert_args() {/,/^}/p' "$here/../uninstall-on-host.sh")"
declare -F data_root_of revert_args >/dev/null || { echo "FAIL: functions not found"; exit 1; }

fail=0
check() { # DESC WANT GOT
    if [ "$2" = "$3" ]; then
        echo "  PASS: $1"
    else
        printf '  FAIL: %s\n        want: %q\n        got:  %q\n' "$1" "$2" "$3"
        fail=1
    fi
}
unit=$(mktemp)
trap 'rm -f "$unit"' EXIT
with_unit() { printf '%s\n' "$@" > "$unit"; }

EXEC="ExecStart=/usr/local/bin/containersnapd --mode containerd --data-root /var/lib/containersnap --containerd-root /var/lib/containerd --containerd-config-path /etc/containerd/certs.d --containerd-trigger-port 19891 --allow-refs docker.io/,nvcr.io/ --http-port 9880 --erofs-cache-cap-bytes 0"

with_unit "[Unit]" "Before=containerd.service" "[Service]" "Type=notify" "$EXEC" "Restart=always"
check "data root of the installed unit" /var/lib/containersnap "$(data_root_of "$unit")"
check "revert arguments of the installed unit" \
    "--mode containerd-revert --data-root /var/lib/containersnap --containerd-root /var/lib/containerd --containerd-config-path /etc/containerd/certs.d --containerd-trigger-port 19891 --allow-refs docker.io/,nvcr.io/ --http-port 9880 --erofs-cache-cap-bytes 0" \
    "$(revert_args "$unit")"

with_unit "[Service]" "ExecStart=/usr/local/bin/containersnapd --data-root /nvme/cs --mode containerd"
check "data root on another disk" /nvme/cs "$(data_root_of "$unit")"
check "--mode last on the line" "--data-root /nvme/cs --mode containerd-revert" "$(revert_args "$unit")"

with_unit "[Service]" "ExecStart=/usr/local/bin/containersnapd --mode crio --data-root /x"
check "a CRI-O unit is not turned into a containerd revert" "--mode crio --data-root /x" "$(revert_args "$unit")"

with_unit "[Service]" "ExecStart=/usr/local/bin/containersnapd --mode containerd --data-root"
check "--data-root without a value yields nothing" "" "$(data_root_of "$unit")"

with_unit "[Service]" "ExecStart=/usr/local/bin/containersnapd --mode containerd"
check "no --data-root yields nothing" "" "$(data_root_of "$unit")"

with_unit "[Service]" "   ExecStart=/usr/local/bin/containersnapd --data-root /indented"
check "an indented ExecStart is not a directive" "" "$(data_root_of "$unit")"

with_unit "[Service]" "ExecStart=/usr/local/bin/containersnapd --mode containerd --data-root /first" \
    "ExecStart=/usr/local/bin/containersnapd --mode containerd --data-root /second"
check "first ExecStart wins (data root)" /first "$(data_root_of "$unit")"
check "first ExecStart wins (revert)" "--mode containerd-revert --data-root /first" "$(revert_args "$unit")"

exit $fail
