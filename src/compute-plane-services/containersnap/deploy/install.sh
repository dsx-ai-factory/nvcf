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

# install.sh — Install containersnapd on a node (safe for running clusters).
#
# Idempotent. Does NOT wipe containerd meta.db (would kill running pods), and
# does not restart containerd: containerd has no configuration reload, so
# containersnap becomes its snapshotter when containerd next starts (run this
# before containerd's first start, at node bootstrap, for no wait). At that
# start containersnap-activate (a containerd.service ExecStartPost) drops the
# images cached under the previous snapshotter.
#
# Usage:
#   sudo bash install.sh --binary <path> [--peer <ip>] [--allow-refs <prefixes>]
#
# Example:
#   sudo bash install.sh --binary /tmp/containersnapd --peer 10.0.0.11
#
# Prerequisites:
#   - containerd 2.x installed and running
#   - mkfs.erofs installed (erofs-utils package)
#   - python3 with toml module (apt install -y python3-toml)
#   - containersnapd binary available at --binary path
#   - update_containerd_config.py available at --config-script path
#     (defaults to alongside this install.sh)

set -euo pipefail

# Defaults
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
BINARY_SRC=""
BINARY_DST="/usr/local/bin/containersnapd"
SERVICE_FILE="/etc/systemd/system/containersnapd.service"
SOCKET="/run/containersnap/snapshotter.sock"
OVERLAY_ROOT="/var/lib/containersnap/overlay"
DATA_ROOT="/var/lib/containersnap"
CONTAINERD_CONFIG="/etc/containerd/config.toml"
CONFIG_SCRIPT="${SCRIPT_DIR}/update_containerd_config.py"
# containersnap-activate: beside this script in the installer image, under
# installer/ in the repository.
ACTIVATE_SRC="${SCRIPT_DIR}/containersnap-activate.sh"
[ -f "$ACTIVATE_SRC" ] || ACTIVATE_SRC="${SCRIPT_DIR}/installer/containersnap-activate.sh"
PEER=""
REGISTRY=""
DB_URL=""
DB_TOKEN=""
DB_BACKEND="etcd"
ALLOW_REFS="docker.io/,nvcr.io/"
PLATFORMS="linux/amd64"

# Parse arguments
while [[ $# -gt 0 ]]; do
    case "$1" in
        --binary) BINARY_SRC="$2"; shift 2 ;;
        --config-script) CONFIG_SCRIPT="$2"; shift 2 ;;
        --peer) PEER="$2"; shift 2 ;;
        --registry) REGISTRY="$2"; shift 2 ;;
        --db-url) DB_URL="$2"; shift 2 ;;
        --db-token) DB_TOKEN="$2"; shift 2 ;;
        --db-backend) DB_BACKEND="$2"; shift 2 ;;
        --allow-refs) ALLOW_REFS="$2"; shift 2 ;;
        --platforms) PLATFORMS="$2"; shift 2 ;;
        *) echo "Unknown option: $1"; exit 1 ;;
    esac
done

# --- Validation ---
if [ -z "$BINARY_SRC" ]; then
    echo "ERROR: --binary <path> is required"
    exit 1
fi
if [ ! -f "$BINARY_SRC" ]; then
    echo "ERROR: binary not found at $BINARY_SRC"
    exit 1
fi
if [ ! -f "$CONFIG_SCRIPT" ]; then
    echo "ERROR: config script not found at $CONFIG_SCRIPT"
    echo "       pass --config-script <path> or run from the deploy/ directory"
    exit 1
fi
if ! systemctl is-active containerd >/dev/null 2>&1; then
    echo "ERROR: containerd is not running. Install + start containerd first."
    exit 1
fi
if ! command -v mkfs.erofs >/dev/null 2>&1; then
    echo "ERROR: mkfs.erofs not found. Install erofs-utils: apt install -y erofs-utils"
    exit 1
fi
if ! python3 -c 'import toml' >/dev/null 2>&1; then
    echo "ERROR: python3 toml module missing. Install: apt install -y python3-toml"
    exit 1
fi
if [ ! -f "$CONTAINERD_CONFIG" ]; then
    echo "ERROR: $CONTAINERD_CONFIG not found"
    exit 1
fi

echo "=== containersnapd install ==="
echo "  Binary:     $BINARY_SRC"
echo "  Allow-refs: $ALLOW_REFS"
echo "  Platforms:  $PLATFORMS"
if [ -n "$DB_URL" ]; then
    echo "  DB:         $DB_BACKEND at $DB_URL"
elif [ -n "$REGISTRY" ]; then
    echo "  Registry:   $REGISTRY"
elif [ -n "$PEER" ]; then
    echo "  Peer:       $PEER"
fi
echo ""

# --- Stop existing containersnapd (idempotent) ---
if systemctl is-active containersnapd >/dev/null 2>&1; then
    echo "[1/6] Stopping existing containersnapd..."
    systemctl stop containersnapd
fi

# --- Install binary and dirs ---
echo "[2/6] Installing binary..."
cp "$BINARY_SRC" "$BINARY_DST"
chmod +x "$BINARY_DST"
mkdir -p "$(dirname "$SOCKET")"
mkdir -p "$OVERLAY_ROOT"
mkdir -p "$DATA_ROOT"

# --- Install systemd unit ---
echo "[3/6] Installing systemd unit..."
EXEC_START="$BINARY_DST --address $SOCKET --overlay-root $OVERLAY_ROOT --data-root $DATA_ROOT --name containersnap --allow-refs $ALLOW_REFS"
if [ -n "$DB_URL" ]; then
    EXEC_START="$EXEC_START --db-url $DB_URL --db-backend $DB_BACKEND"
    if [ -n "$DB_TOKEN" ]; then
        EXEC_START="$EXEC_START --db-token $DB_TOKEN"
    fi
elif [ -n "$REGISTRY" ]; then
    EXEC_START="$EXEC_START --registry $REGISTRY"
elif [ -n "$PEER" ]; then
    EXEC_START="$EXEC_START --peer $PEER"
fi

cat > "$SERVICE_FILE" << EOF
[Unit]
Description=containersnapd P2P container snapshotter
After=containerd.service
Requires=containerd.service

[Service]
ExecStart=$EXEC_START
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
EOF
install -m 0755 "$ACTIVATE_SRC" /usr/local/bin/containersnap-activate
mkdir -p /etc/systemd/system/containerd.service.d
printf '%s\n' '# Written by containersnap; removed by its revert.' '[Service]' \
    'ExecStartPost=-/usr/local/bin/containersnap-activate' \
    > /etc/systemd/system/containerd.service.d/50-containersnap.conf
systemctl daemon-reload
systemctl enable containersnapd >/dev/null 2>&1

# --- Configure containerd via Python TOML editor ---
echo "[4/6] Configuring containerd..."
# Markers for containersnap-activate. A containerd already running
# containersnap needs no image drop.
rm -f /etc/containerd/containersnap-revert-pending
plugins=$(ctr plugins ls 2>/dev/null || true)
if ! grep -E "snapshotter.v1.+containersnap.+ok" >/dev/null <<<"$plugins"; then
    : > /etc/containerd/containersnap-drop-pending
fi
python3 "$CONFIG_SCRIPT" "$CONTAINERD_CONFIG" \
    --socket "$SOCKET" \
    --platforms "$PLATFORMS"
# Check containerd's own merge of config.toml and its imports.
if ! containerd --config "$CONTAINERD_CONFIG" config dump \
        | python3 "$CONFIG_SCRIPT" --check-dump -; then
    if python3 "$CONFIG_SCRIPT" "$CONTAINERD_CONFIG" --revert; then
        rm -f /etc/containerd/containersnap-drop-pending
        echo "ERROR: containerd's merged configuration does not use containersnap; edits undone"
    else
        echo "ERROR: containerd's merged configuration does not use containersnap, and undoing"
        echo "       the edits failed: check /etc/containerd by hand before containerd restarts"
    fi
    exit 1
fi

# --- Start containersnapd ---
echo "[5/6] Starting containersnapd..."
systemctl start containersnapd

# Wait for socket (up to 30s)
for i in $(seq 1 30); do
    [ -S "$SOCKET" ] && break
    sleep 1
done
if [ ! -S "$SOCKET" ]; then
    echo "ERROR: containersnapd socket not created after 30s"
    journalctl -u containersnapd -n 20 --no-pager
    exit 1
fi

# --- containerd is not restarted ---
# The running containerd keeps its snapshotter until it next starts. The
# hook finishes the switch now if containerd already runs containersnap.
echo "[6/6] Checking containerd (it is not restarted)..."
/usr/local/bin/containersnap-activate || true
plugins=$(ctr plugins ls 2>/dev/null || true)
if grep -E "snapshotter.v1.+containersnap.+ok" >/dev/null <<<"$plugins"; then
    echo "  containerd runs with containersnap"
else
    echo "  containerd uses containersnap from its next start (reboot or upgrade)"
fi

echo ""
echo "=== containersnapd installed successfully ==="
echo "  Binary:     $BINARY_DST"
echo "  Socket:     $SOCKET"
echo "  Overlay:    $OVERLAY_ROOT"
echo "  containersnapd:    $(systemctl is-active containersnapd)"
echo "  containerd: $(systemctl is-active containerd)"
echo ""
