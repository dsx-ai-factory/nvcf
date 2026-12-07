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
rm -f "$SOCKET"
rm -rf "$DATA_ROOT"

# Revert containerd config.
echo "Reverting containerd to overlayfs..."
if [ -f "${CONTAINERD_CONFIG}.pre-containersnap" ]; then
    cp "${CONTAINERD_CONFIG}.pre-containersnap" "$CONTAINERD_CONFIG"
    echo "  Restored config from pre-containersnap backup"
else
    # Remove containersnap proxy section and revert snapshotter.
    if grep -q 'proxy_plugins.containersnap' "$CONTAINERD_CONFIG" 2>/dev/null; then
        sed -i '/# containersnap P2P snapshotter/,/address = /d' "$CONTAINERD_CONFIG"
        sed -i "s/snapshotter = 'containersnap'/snapshotter = 'overlayfs'/" "$CONTAINERD_CONFIG"
        echo "  Removed containersnap config, reverted to overlayfs"
    fi
fi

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
