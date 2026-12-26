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

# Dispatch entrypoint for the containersnap installer DaemonSet's init container.
# Selects install-on-host.sh or uninstall-on-host.sh based on $CONTAINERSNAP_MODE.
#
#   CONTAINERSNAP_MODE=install (default) — apply the install
#   CONTAINERSNAP_MODE=revert            — revert a previous install on this host
#
# Any other value is rejected loudly. This dispatcher lets the chart
# template a single init container whose behavior is controlled by a
# Helm value (.Values.mode), without forking the DaemonSet template
# itself.

set -euo pipefail

MODE="${CONTAINERSNAP_MODE:-install}"

case "$MODE" in
install)
    exec /opt/containersnap/install-on-host.sh
    ;;
revert)
    exec /opt/containersnap/uninstall-on-host.sh
    ;;
*)
    echo "[containersnap-entrypoint] FATAL: unknown CONTAINERSNAP_MODE='$MODE'" >&2
    echo "[containersnap-entrypoint] expected one of: install, revert" >&2
    exit 1
    ;;
esac
