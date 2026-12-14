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

# install.sh — install containersnapd on this containerd node, by hand.
#
# The same install the Helm chart's DaemonSet runs (installer/
# install-on-host.sh), run on the node itself. Idempotent. containerd is
# not restarted, reloaded or reconfigured.
#
# Usage:
#   sudo bash install.sh --binary <containersnapd> [--peer <ip>] [--registry <url>]
#        [--db-url <endpoints> [--db-token <user:pw>] [--db-backend etcd]]
#        [--allow-refs <prefixes>] [--data-root <dir>]
#
# Needs: containerd running with the CRI registry config_path set and the
# overlayfs snapshotter (docs/operate/containerd.md#requirements),
# mkfs.erofs (erofs-utils) on PATH, python3 >= 3.11.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
binary=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        --binary) binary="$2"; shift 2 ;;
        --peer) export CONTAINERSNAP_PEER="$2"; shift 2 ;;
        --registry) export CONTAINERSNAP_REGISTRY="$2"; shift 2 ;;
        --db-url) export CONTAINERSNAP_DB_URL="$2"; shift 2 ;;
        --db-token) export CONTAINERSNAP_DB_TOKEN="$2"; shift 2 ;;
        --db-backend) export CONTAINERSNAP_DB_BACKEND="$2"; shift 2 ;;
        --allow-refs) export CONTAINERSNAP_ALLOW_REFS="$2"; shift 2 ;;
        --data-root) export CONTAINERSNAP_DATA_ROOT="$2"; shift 2 ;;
        *) echo "unknown option: $1" >&2; exit 1 ;;
    esac
done
[ -n "$binary" ] && [ -f "$binary" ] || { echo "--binary <containersnapd> is required" >&2; exit 1; }

# installer/install-on-host.sh in the repository; beside this script in
# the installer image.
on_host="$SCRIPT_DIR/installer/install-on-host.sh"
[ -f "$on_host" ] || on_host="$SCRIPT_DIR/install-on-host.sh"

bin_dir=$(mktemp -d)
trap 'rm -rf "$bin_dir"' EXIT
install -m 0755 "$binary" "$bin_dir/containersnapd"
CONTAINERSNAP_HOST_ROOT="" CONTAINERSNAP_ON_HOST=1 CONTAINERSNAP_BIN_DIR="$bin_dir" \
    bash "$on_host"
