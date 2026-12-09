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

# crio-install.sh: install containersnapd in CRI-O mode on this node.
#
# Run as root on the node, from a directory holding containersnapd,
# update_crio_config.py, crio-rollback.sh and, unless the host already has
# one, a static mkfs.erofs (built by deploy/installer/Dockerfile).
# It never restarts CRI-O, so there is no need to cordon or drain.
#
#   sudo bash crio-install.sh [--data-root DIR] [--registry ghcr.io ...] \
#       [-- <extra containersnapd flags>]
#
# --data-root (default /var/lib/containersnap) holds the erofs images. Put it
# on a large data disk rather than a small root disk:
# erofs images of the images pulled here take about as much space as those
# images unpacked. containersnapd stops building them at the free-space floor
# (--disk-min-free-bytes, --disk-min-free-pct) and at --erofs-cache-cap-bytes.
#
# Steps, each undone by crio-rollback.sh:
#   1. install /usr/local/bin/containersnapd and containersnapd.service
#      (Type=notify, ordered before crio.service, so injected layers are
#      mounted again before CRI-O starts after a reboot); start it and check
#      its pull trigger answers on 127.0.0.1
#   2. write the registries.conf drop-in that puts the trigger first among
#      each covered registry's mirrors, and a path unit that rewrites it when
#      other registries.conf files change; reload CRI-O (SIGHUP, no restart).
#      Pulls use containersnap from here on.
#
# storage.conf is not changed: containersnapd injects layers into CRI-O's
# own store while CRI-O runs.
#
# Needs: CRI-O installed, kernel erofs support, python3 >= 3.11.

set -euo pipefail
# modprobe, losetup and ss live in sbin, which a minimal PATH may lack.
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

SRC="$(cd "$(dirname "$0")" && pwd)"
# Binaries sit next to this script, or in ../bin (installer image layout).
BIN_SRC="$SRC"
[ -f "$SRC/containersnapd" ] || BIN_SRC="$(cd "$SRC/../bin" 2>/dev/null && pwd || echo "$SRC")"
BIN=/usr/local/bin/containersnapd
UNIT=/etc/systemd/system/containersnapd.service
REG_UNIT=containersnap-registries
CONF=/etc/containers/storage.conf
DATA_ROOT=/var/lib/containersnap
PORT=19890
REGISTRIES=()
EXTRA=()
while [ $# -gt 0 ]; do
    case "$1" in
        --registry) REGISTRIES+=(--registry "$2"); shift 2 ;;
        --data-root) DATA_ROOT="${2%/}"; shift 2 ;;
        --) shift; EXTRA=("$@"); break ;;
        *) echo "usage: $0 [--data-root DIR] [--registry R ...] [-- containersnapd flags]" >&2; exit 2 ;;
    esac
done

say() { echo "crio-install: $*"; }
die() { echo "crio-install: ERROR: $*" >&2; exit 1; }

# Prerequisites: check everything before changing anything.
case "$DATA_ROOT" in /?*) ;; *) die "--data-root must be an absolute path" ;; esac
if [ -f "$UNIT" ]; then
    # The read-only-store release listed a store in storage.conf, which
    # only its own rollback (and CRI-O's next start) takes away.
    grep -q -- '--layer-store' "$UNIT" \
        && die "an earlier release (read-only store) is installed; run its crio-rollback.sh first"
    current=$(sed -n 's/.* --data-root \([^ ]*\).*/\1/p' "$UNIT" | head -1)
    [ "$current" = "$DATA_ROOT" ] \
        || die "already installed with --data-root $current; run $current/crio-rollback.sh first"
fi
[ -f "$BIN_SRC/containersnapd" ] || die "containersnapd not found in $SRC or $SRC/../bin"
for f in update_crio_config.py crio-rollback.sh; do
    [ -f "$SRC/$f" ] || die "$SRC/$f missing"
done
command -v crio >/dev/null || die "CRI-O is not installed"
command -v mkfs.erofs >/dev/null || [ -f "$BIN_SRC/mkfs.erofs" ] \
    || die "no mkfs.erofs on the host or in $BIN_SRC"
python3 -c 'import tomllib' 2>/dev/null || die "python3 >= 3.11 required"
modprobe erofs 2>/dev/null || true
grep -qw erofs /proc/filesystems || die "kernel has no erofs support"
ss -ltn "sport = :$PORT" | grep LISTEN >/dev/null && die "port $PORT on this host is taken"
# The running CRI-O's graph root; else storage.conf's; else the default.
GRAPHROOT=$(crio status config 2>/dev/null | sed -n 's/^[[:space:]]*root[[:space:]]*=[[:space:]]*"\(.*\)"/\1/p' | head -1)
[ -n "$GRAPHROOT" ] || GRAPHROOT=$(python3 "$SRC/update_crio_config.py" graphroot --conf "$CONF")
DRIVER=$(crio status config 2>/dev/null | sed -n 's/^[[:space:]]*storage_driver[[:space:]]*=[[:space:]]*"\(.*\)"/\1/p' | head -1)
[ -z "$DRIVER" ] || [ "$DRIVER" = overlay ] || die "CRI-O's storage driver is $DRIVER; containersnap needs overlay"
say "graphroot $GRAPHROOT, trigger 127.0.0.1:$PORT"

# 1. containersnapd
install -m 0755 "$BIN_SRC/containersnapd" "$BIN"
if ! command -v mkfs.erofs >/dev/null; then
    install -m 0755 "$BIN_SRC/mkfs.erofs" /usr/local/bin/mkfs.erofs
    mkdir -p "$DATA_ROOT" && touch "$DATA_ROOT/installed-mkfs.erofs"
    say "installed /usr/local/bin/mkfs.erofs"
fi
mkdir -p "$DATA_ROOT"
install -m 0755 "$SRC/crio-rollback.sh" "$DATA_ROOT/crio-rollback.sh"
install -m 0644 "$SRC/update_crio_config.py" "$DATA_ROOT/update_crio_config.py"
cat > "$UNIT" <<EOF
# Installed by containersnap crio-install.sh; remove with $DATA_ROOT/crio-rollback.sh
[Unit]
Description=containersnapd (erofs layers injected into CRI-O + pull trigger)
After=network-online.target
Wants=network-online.target
# Mount injected layers again before CRI-O starts (boot).
Before=crio.service

[Service]
Type=notify
ExecStart=$BIN --mode crio --crio-storage $GRAPHROOT --data-root $DATA_ROOT --crio-trigger-port $PORT ${EXTRA[*]}
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target crio.service
EOF
# Units for step 2, written now so one daemon-reload covers all (it can take
# minutes on hosts with very large mount tables).
REG_CMD="/usr/bin/python3 $DATA_ROOT/update_crio_config.py registries --port $PORT ${REGISTRIES[*]}"
echo "$REG_CMD" > "$DATA_ROOT/registries.cmd"
cat > "/etc/systemd/system/$REG_UNIT.service" <<EOF
# Installed by containersnap crio-install.sh; remove with $DATA_ROOT/crio-rollback.sh
[Unit]
Description=Rewrite containersnap's registries.conf drop-in, reload CRI-O if it changed

[Service]
Type=oneshot
ExecStart=/bin/sh -c '$REG_CMD --changed-exit-code 10; rc=\$?; if [ \$rc = 10 ]; then systemctl is-active --quiet crio || exit 0; exec systemctl reload crio; fi; exit \$rc'
EOF
cat > "/etc/systemd/system/$REG_UNIT.path" <<EOF
# Installed by containersnap crio-install.sh; remove with $DATA_ROOT/crio-rollback.sh
[Unit]
Description=Watch registries.conf files for containersnap

[Path]
PathChanged=/etc/containers/registries.conf
PathChanged=/etc/containers/registries.conf.d
PathChanged=/root/.config/containers/registries.conf
PathChanged=/root/.config/containers/registries.conf.d

[Install]
WantedBy=multi-user.target
EOF
# Enable before the reload: the [Install] symlinks are unit configuration
# too, and enabling after it leaves systemd asking for another reload.
systemctl enable --no-reload containersnapd "$REG_UNIT.path"
systemctl daemon-reload
systemctl start containersnapd
for _ in $(seq 1 20); do
    curl -fsS "http://127.0.0.1:$PORT/v2/" >/dev/null 2>&1 && break
    sleep 0.5
done
curl -fsS "http://127.0.0.1:$PORT/v2/" >/dev/null 2>&1 \
    || { journalctl -u containersnapd -n 30 --no-pager; bash "$DATA_ROOT/crio-rollback.sh"; die "pull trigger not answering"; }
say "containersnapd running; trigger answers on 127.0.0.1:$PORT"

# 2. registries.conf drop-in, kept in step with other tools' files; the
# service reloads CRI-O (SIGHUP, no restart) when the drop-in changed.
systemctl start "$REG_UNIT.service"
systemctl start "$REG_UNIT.path"

say "done. Pulls from covered registries go through containersnap now."
say "rollback: sudo bash $DATA_ROOT/crio-rollback.sh"
