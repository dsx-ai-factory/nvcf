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

# Functional test of update_containerd_config.py: an edit is idempotent,
# --revert restores the original, and a containerd 1.7 (version 2) config
# gets the snapshotter set in both the 1.7 and 2.x sections with snapshot
# annotations enabled. Needs python3 with the toml module.
#
#   bash deploy/test_update_containerd_config.sh

set -euo pipefail
EDITOR="$(cd "$(dirname "$0")" && pwd)/update_containerd_config.py"
T="$(mktemp -d)"
trap 'rm -rf "$T"' EXIT
SOCK=/run/containersnap/snapshotter.sock

cat > "$T/sample.toml" <<'TOML'
version = 2
[plugins]
  [plugins."io.containerd.grpc.v1.cri"]
    [plugins."io.containerd.grpc.v1.cri".containerd]
      snapshotter = "overlayfs"
  [plugins."io.containerd.cri.v1.images"]
    snapshotter = "overlayfs"
  [plugins."io.containerd.transfer.v1.local"]
    max_concurrent_downloads = 3
TOML
cp "$T/sample.toml" "$T/sample.toml.orig"
python3 "$EDITOR" "$T/sample.toml" --socket "$SOCK" --platforms linux/amd64
cp "$T/sample.toml" "$T/sample.toml.afterfirst"
python3 "$EDITOR" "$T/sample.toml" --socket "$SOCK" --platforms linux/amd64
diff -q "$T/sample.toml" "$T/sample.toml.afterfirst"
python3 "$EDITOR" "$T/sample.toml" --revert
diff -q "$T/sample.toml" "$T/sample.toml.orig"
echo "PASS: idempotent edit and revert"

cat > "$T/c17.toml" <<'TOML'
version = 2
[plugins]
  [plugins."io.containerd.grpc.v1.cri"]
    [plugins."io.containerd.grpc.v1.cri".containerd]
      snapshotter = "overlayfs"
TOML
python3 "$EDITOR" "$T/c17.toml" --socket "$SOCK" --platforms linux/amd64
python3 - "$T/c17.toml" <<'PY'
import sys, toml
c = toml.load(sys.argv[1])
v2 = c["plugins"]["io.containerd.grpc.v1.cri"]
v3 = c["plugins"]["io.containerd.cri.v1.images"]
assert v2["containerd"]["snapshotter"] == "containersnap", v2
assert v2["disable_snapshot_annotations"] is False, v2
assert v3["snapshotter"] == "containersnap", v3
assert v3["disable_snapshot_annotations"] is False, v3
PY
echo "PASS: containerd 1.7 and 2.x sections"
