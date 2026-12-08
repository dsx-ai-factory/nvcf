#!/usr/bin/env python3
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

"""Read what containersnapd needs from containerd's running configuration.

Reads `containerd config dump` on stdin; never edits anything. containersnapd
works with containerd as it is configured, so the checks below are
preconditions, not settings to change:

  - the CRI registry `config_path` is set: containerd then reads each
    registry's hosts.toml on every pull, which is where the pull trigger
    is listed (containerd 1.7: plugins."io.containerd.grpc.v1.cri".registry;
    2.x: plugins."io.containerd.cri.v1.images".registry);
  - the CRI snapshotter is overlayfs: layers are injected as overlayfs
    snapshots;
  - containerd does not run the containersnap proxy snapshotter of earlier
    releases (leave it first: docs/operate/containerd.md).

On success prints three lines, `root`, `config_path` and `snapshotter`, and
exits 0. Otherwise prints why on stderr and exits 1 (unsupported) or 3
(earlier proxy-snapshotter install).

Usage: containerd config dump | containerd_config.py
"""

import sys
import tomllib

CRI_17 = "io.containerd.grpc.v1.cri"
CRI_IMAGES_2 = "io.containerd.cri.v1.images"
LEGACY_NAME = "containersnap"


class Unsupported(Exception):
    """containerd's configuration lacks something containersnapd needs."""


class Legacy(Exception):
    """containerd runs the proxy snapshotter of an earlier release."""


def read(dump: str) -> dict:
    """Return root, config_path and snapshotter from a config dump."""
    cfg = tomllib.loads(dump)
    plugins = cfg.get("plugins", {})
    if LEGACY_NAME in cfg.get("proxy_plugins", {}):
        raise Legacy("proxy_plugins has a containersnap entry")

    if CRI_IMAGES_2 in plugins:  # containerd 2.x
        images = plugins[CRI_IMAGES_2]
        snapshotter = images.get("snapshotter", "")
        registry = images.get("registry", {})
    elif CRI_17 in plugins:  # containerd 1.x
        cri = plugins[CRI_17]
        snapshotter = cri.get("containerd", {}).get("snapshotter", "")
        registry = cri.get("registry", {})
    else:
        raise Unsupported("no CRI plugin in containerd's configuration")

    if snapshotter == LEGACY_NAME:
        raise Legacy("the CRI snapshotter is containersnap")
    if snapshotter != "overlayfs":
        raise Unsupported(
            f"the CRI snapshotter is {snapshotter or '(unset)'}; containersnapd needs overlayfs"
        )
    config_path = registry.get("config_path", "")
    if not config_path:
        why = "the CRI registry config_path is not set"
        if registry.get("mirrors"):
            why += " (registry.mirrors is used instead)"
        raise Unsupported(
            why + "; containerd reads no hosts.toml, so the pull trigger cannot be listed"
        )
    return {
        "root": cfg.get("root", "/var/lib/containerd"),
        "config_path": config_path,
        "snapshotter": snapshotter,
    }


def main() -> int:
    try:
        got = read(sys.stdin.read())
    except Legacy as e:
        print(f"containerd runs the earlier containersnap snapshotter: {e}", file=sys.stderr)
        return 3
    except (Unsupported, tomllib.TOMLDecodeError) as e:
        print(f"unsupported containerd configuration: {e}", file=sys.stderr)
        return 1
    print(got["root"])
    print(got["config_path"])
    print(got["snapshotter"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
