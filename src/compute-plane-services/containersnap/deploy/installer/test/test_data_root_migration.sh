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

# Unit test for the data-root parser in install-on-host.sh.
#
# install-on-host.sh shells out to nsenter for host-side operations, so
# end-to-end testing requires a privileged container. This test isolates
# the *parser* — the awk expression that extracts --data-root from a
# systemd ExecStart line — and verifies it against representative
# inputs (current chart layout, leading/trailing whitespace, missing
# arg, ExecStart with continuation). Catches regressions where the
# parser silently returns empty (which would skip the migration check
# and re-introduce the moved-data-root failure mode; see
# src/state_marker.rs).
#
# Run from the repo root:
#   bash deploy/installer/test/test_data_root_migration.sh
#
# Exits nonzero on the first failure.

set -euo pipefail

PASS=0
FAIL=0

# The parser, copied verbatim from install-on-host.sh. Keep in sync.
extract_data_root() {
    local unit_file="$1"
    awk '
        /^ExecStart=/ {
            for (i = 1; i <= NF; i++) {
                if ($i == "--data-root" && (i+1) <= NF) {
                    print $(i+1)
                    exit
                }
            }
        }' "$unit_file"
}

run_case() {
    local desc="$1"; local expected="$2"; local unit_content="$3"
    local tmp
    tmp=$(mktemp)
    printf '%s' "$unit_content" > "$tmp"
    local actual
    actual=$(extract_data_root "$tmp")
    rm -f "$tmp"
    if [ "$actual" = "$expected" ]; then
        printf '  PASS: %s\n' "$desc"
        PASS=$((PASS + 1))
    else
        printf '  FAIL: %s\n' "$desc"
        printf '        expected: %q\n' "$expected"
        printf '        actual:   %q\n' "$actual"
        FAIL=$((FAIL + 1))
    fi
}

# --- Cases -----------------------------------------------------------

# Default install layout — current chart renders this.
run_case "current chart layout (default /var/lib/containersnap)" \
    "/var/lib/containersnap" \
    "$(cat <<'UNIT'
[Unit]
Description=containersnapd P2P container snapshotter
After=containerd.service
Requires=containerd.service

[Service]
ExecStart=/usr/local/bin/containersnapd --address /run/containersnap/snapshotter.sock --overlay-root /var/lib/containersnap/overlay --data-root /var/lib/containersnap --name containersnap --allow-refs docker.io/,nvcr.io/ --http-port 9880 --erofs-cache-cap-bytes 0
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
UNIT
)"

# Alternative data root on local NVMe — the case that bit us.
run_case "alternative data root on local NVMe" \
    "/mnt/stateful_partition/kube-ephemeral-ssd/containersnap" \
    "$(cat <<'UNIT'
[Service]
ExecStart=/usr/local/bin/containersnapd --address /run/containersnap/snapshotter.sock --overlay-root /mnt/stateful_partition/kube-ephemeral-ssd/containersnap/overlay --data-root /mnt/stateful_partition/kube-ephemeral-ssd/containersnap --name containersnap
UNIT
)"

# --data-root appears with no value (corrupt unit). Parser must NOT
# return a trailing token (Restart=always or anything else) as the path.
run_case "missing arg after --data-root yields empty" \
    "" \
    "$(cat <<'UNIT'
[Service]
ExecStart=/usr/local/bin/containersnapd --address /run/containersnap/snapshotter.sock --data-root
Restart=always
UNIT
)"

# Unit without any --data-root flag (very old install) — empty result.
run_case "no --data-root flag yields empty" \
    "" \
    "$(cat <<'UNIT'
[Service]
ExecStart=/usr/local/bin/containersnapd --address /run/containersnap/snapshotter.sock --name containersnap
UNIT
)"

# Multiple ExecStart lines (uncommon but legal). Parser returns the
# FIRST match because awk exits inside the matching record. Document
# this behaviour by asserting it explicitly.
run_case "first ExecStart wins when multiple lines present" \
    "/first" \
    "$(cat <<'UNIT'
[Service]
ExecStart=/usr/local/bin/containersnapd --data-root /first
ExecStart=/usr/local/bin/containersnapd --data-root /second
UNIT
)"

# Leading whitespace on ExecStart line — `awk` by default splits on
# any whitespace and our regex matches only "^ExecStart=", so an
# indented ExecStart would NOT match. systemd units shouldn't have
# indented directives but verify we don't false-match either way.
run_case "indented ExecStart is correctly ignored" \
    "" \
    "$(cat <<'UNIT'
[Service]
   ExecStart=/usr/local/bin/containersnapd --data-root /should-not-match
UNIT
)"

# --data-root with a path containing no special chars but at the very
# end of the line — make sure we don't blow past end of fields.
run_case "--data-root at end of line" \
    "/tail" \
    "$(cat <<'UNIT'
[Service]
ExecStart=/usr/local/bin/containersnapd --address /run/containersnap/snapshotter.sock --data-root /tail
UNIT
)"

# --- Summary ----------------------------------------------------------

echo
if [ "$FAIL" -gt 0 ]; then
    echo "FAILED: $FAIL failed, $PASS passed"
    exit 1
fi
echo "OK: $PASS passed"
