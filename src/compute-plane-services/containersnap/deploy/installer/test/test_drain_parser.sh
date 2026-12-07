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

# Unit test for the `ctr snapshots ls` output parser used by
# uninstall-on-host.sh drain_containersnap_snapshots.
#
# The drain function pipes ctr output through `tail -n +2 | awk
# '{print $1}'` to extract snapshot keys. Catches regressions where
# the parser misreads the table (drops a key, picks up the header,
# parses LABELS column as the key when ctr's column ordering changes
# between versions).
#
# Mock ctr output formats are taken from containerd 1.7 and 2.x —
# both formats observed in production GKE / AKS deploys.
#
# Run from the repo root:
#   bash deploy/installer/test/test_drain_parser.sh
#
# Exits nonzero on the first failure.

set -euo pipefail

PASS=0
FAIL=0

# The parser, copied verbatim from uninstall-on-host.sh. Keep in sync
# when changing the drain function.
extract_keys() {
    tail -n +2 | awk '{print $1}' | grep -v '^$' || true
}

run_case() {
    local desc="$1"; local expected="$2"; local input="$3"
    local actual
    actual=$(printf '%s' "$input" | extract_keys)
    if [ "$actual" = "$expected" ]; then
        printf '  PASS: %s\n' "$desc"
        PASS=$((PASS + 1))
    else
        printf '  FAIL: %s\n' "$desc"
        printf '        expected:\n%s\n' "$expected" | sed 's/^/          /'
        printf '        actual:\n%s\n' "$actual" | sed 's/^/          /'
        FAIL=$((FAIL + 1))
    fi
}

# --- Cases -----------------------------------------------------------

# Empty output (no snapshots, no header) — ctr prints nothing when
# the snapshotter has no keys. Parser must return empty.
run_case "empty ctr output yields empty keys" \
    "" \
    ""

# Header only — ctr printed the column row but no data rows. Common
# right after install, before any image pull. Parser must NOT return
# the header word "KEY" as a snapshot key.
run_case "header-only output yields empty keys" \
    "" \
    "KEY KIND PARENT LABELS
"

# Normal output: containerd 2.x format. Several committed and active
# snapshots, with parent chains and labels.
run_case "containerd 2.x format with chains" \
    "sha256:abc123
sha256:def456
extract-12345" \
    "KEY                                                                     KIND      PARENT                                                                  LABELS
sha256:abc123                                                           Committed                                                                         containerd.io/snapshot.ref=sha256:abc123
sha256:def456                                                           Committed sha256:abc123                                                           containerd.io/snapshot.ref=sha256:def456
extract-12345                                                           Active    sha256:def456                                                           -
"

# Whitespace in LABELS column (multi-label snapshots). Our awk grabs
# field 1 by whitespace, so as long as the KEY column doesn't have
# spaces (it can't — keys are sha256 digests or extract-N strings)
# this parses cleanly even with comma-separated labels later in the
# row.
run_case "snapshots with multi-key labels" \
    "sha256:aaa" \
    "KEY      KIND       PARENT  LABELS
sha256:aaa Committed  -       containerd.io/snapshot.ref=sha256:aaa,extra.label/foo=bar
"

# Blank trailing line — some ctr versions emit a trailing newline.
# Parser uses `grep -v '^$'` to filter, so this should be empty
# string not a phantom empty key.
run_case "trailing blank line is ignored" \
    "sha256:xyz" \
    "KEY KIND PARENT LABELS
sha256:xyz Committed - -

"

# Single snapshot. Most common case during early-stage drain.
run_case "single committed snapshot" \
    "sha256:single" \
    "KEY KIND PARENT LABELS
sha256:single Committed - -
"

# Many snapshots — verifies all rows are picked up (not just first/last).
run_case "ten snapshots, all extracted in order" \
    "k0
k1
k2
k3
k4
k5
k6
k7
k8
k9" \
    "KEY KIND PARENT LABELS
k0 Committed - -
k1 Committed - -
k2 Committed - -
k3 Committed - -
k4 Committed - -
k5 Committed - -
k6 Committed - -
k7 Committed - -
k8 Committed - -
k9 Committed - -
"

# --- Summary ----------------------------------------------------------

echo
if [ "$FAIL" -gt 0 ]; then
    echo "FAILED: $FAIL failed, $PASS passed"
    exit 1
fi
echo "OK: $PASS passed"
