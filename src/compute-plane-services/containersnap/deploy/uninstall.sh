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

# uninstall.sh — remove containersnapd from this containerd node, by hand.
#
# The same revert the Helm chart runs in revert mode (installer/
# uninstall-on-host.sh), run on the node itself. Images and containers are
# kept; containerd is not restarted.
#
# Usage: sudo bash uninstall.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
on_host="$SCRIPT_DIR/installer/uninstall-on-host.sh"
[ -f "$on_host" ] || on_host="$SCRIPT_DIR/uninstall-on-host.sh"
CONTAINERSNAP_HOST_ROOT="" CONTAINERSNAP_ON_HOST=1 bash "$on_host"
