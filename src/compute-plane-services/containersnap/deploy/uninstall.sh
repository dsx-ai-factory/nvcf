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

# uninstall.sh — Remove containersnapd cleanly without breaking the cluster.
#
# Reverts to overlayfs. Existing images need re-pull (expected —
# switching snapshotters always requires this).
#
# Usage: sudo bash uninstall.sh

set -euo pipefail

BINARY="/usr/local/bin/containersnapd"
SERVICE="/etc/systemd/system/containersnapd.service"
SOCKET="/run/containersnap/snapshotter.sock"
OVERLAY_ROOT="/var/lib/containersnap/overlay"
DATA_ROOT="/var/lib/containersnap"
CONTAINERD_CONFIG="/etc/containerd/config.toml"
CONTAINERD_META="/var/lib/containerd/io.containerd.metadata.v1.bolt/meta.db"

echo "=== containersnapd uninstall ==="

# Revert the containerd configuration first, and check nothing in it still
# names containersnap: containersnapd keeps serving until this succeeds, so
# a failure here leaves containerd working.
echo "Reverting the containerd configuration..."
EDITOR="$(dirname "$0")/update_containerd_config.py"
python3 "$EDITOR" "$CONTAINERD_CONFIG" --revert
if ! containerd --config "$CONTAINERD_CONFIG" config dump \
        | python3 "$EDITOR" --check-dump - --want absent; then
    echo "ERROR: containerd's configuration still names containersnap; fix it, then run this again" >&2
    exit 1
fi

# Stop containersnapd.
if systemctl is-active containersnapd >/dev/null 2>&1; then
    echo "Stopping containersnapd..."
    systemctl stop containersnapd
fi
systemctl disable containersnapd 2>/dev/null || true

# Unmount all erofs mounts under our root.
echo "Unmounting erofs mounts..."
mount | grep "type erofs" | grep "$DATA_ROOT" | awk '{print $3}' | while read -r mp; do
    echo "  umount $mp"
    umount -l "$mp" 2>/dev/null || true
done

# Remove containersnapd files.
echo "Removing containersnapd files..."
rm -f "$BINARY"
rm -f "$SERVICE"
rm -f /usr/local/bin/containersnap-activate \
      /etc/systemd/system/containerd.service.d/50-containersnap.conf \
      /etc/containerd/containersnap-drop-pending /etc/containerd/containersnap-revert-pending
rmdir /etc/systemd/system/containerd.service.d 2>/dev/null || true
rm -f "$SOCKET"
rm -rf "$DATA_ROOT"

# Wipe containerd meta.db — required for clean snapshotter switch back.
echo "Wiping containerd metadata..."
systemctl stop containerd
if [ -f "$CONTAINERD_META" ]; then
    rm -f "$CONTAINERD_META"
    echo "  Removed meta.db (containerd will rebuild on start)"
fi

echo "Restarting containerd..."
systemctl start containerd

# Wait and verify.
sleep 2
if systemctl is-active containerd >/dev/null 2>&1; then
    echo ""
    echo "=== containersnapd uninstalled ==="
    echo "  containerd is running with overlayfs"
    echo "  Images will need re-pull (expected after snapshotter switch)"
else
    echo ""
    echo "ERROR: containerd failed to start after uninstall"
    journalctl -u containerd -n 10 --no-pager
    exit 1
fi

systemctl daemon-reload
