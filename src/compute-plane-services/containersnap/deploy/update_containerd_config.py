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

"""
Configure containerd to use containersnap as a proxy snapshotter plugin.

Safety properties (idempotent TOML editor):
  - Idempotent: reloading doesn't duplicate entries
  - TOML-aware: uses `toml` library, not regex
  - Pristine backup: .bak only on first run
  - Restores backup if write fails
  - Validates result before accepting

Configures:
  - [proxy_plugins.containersnap] with type, address, platforms (containerd 2.x)
  - Default snapshotter in both CRI image and grpc plugin sections

Usage:
  update_containerd_config.py [config-file] [--socket PATH] [--platforms LIST]
  update_containerd_config.py --revert [config-file]
"""

import argparse
import os
import shutil
import sys

import toml


def load(path):
    with open(path, "r") as f:
        return toml.load(f)


def write_with_rollback(path, config):
    backup = path + ".bak"
    if not os.path.exists(backup):
        shutil.copy2(path, backup)
        print(f"created pristine backup: {backup}")

    try:
        with open(path, "w") as f:
            toml.dump(config, f)
        # Verify we can re-parse what we wrote
        toml.load(path)
    except Exception as e:
        print(f"error writing/parsing config, restoring: {e}")
        shutil.copy2(backup, path)
        raise


def configure_containersnap(config_path, socket, platforms):
    if not os.path.exists(config_path):
        raise SystemExit(f"containerd config not found: {config_path}")

    config = load(config_path)

    # 1) Add [proxy_plugins.containersnap]
    pp = config.setdefault("proxy_plugins", {})
    containersnap = pp.setdefault("containersnap", {})

    desired = {
        "type": "snapshot",
        "address": socket,
        "platforms": platforms,
    }

    if containersnap == desired:
        print("containersnap proxy plugin already configured correctly")
    else:
        containersnap.clear()
        containersnap.update(desired)
        print("configured [proxy_plugins.containersnap]")

    # 2) Set default snapshotter to containersnap in both places that control snapshotter choice:
    #    - [plugins."io.containerd.grpc.v1.cri".containerd] snapshotter
    #    - [plugins."io.containerd.cri.v1.images"] snapshotter (containerd 2.x)
    changed = []
    plugins = config.setdefault("plugins", {})

    # containerd 1.x / 2.x v2-schema CRI plugin path. Even on 2.x clusters
    # the v2 schema is still readable (it's a soft-deprecation), so writing
    # both keys keeps the same config valid across the version boundary.
    cri_1x = plugins.setdefault("io.containerd.grpc.v1.cri", {})
    cri_1x_runtime = cri_1x.setdefault("containerd", {})
    if cri_1x_runtime.get("snapshotter") != "containersnap":
        cri_1x_runtime["snapshotter"] = "containersnap"
        changed.append("plugins.io.containerd.grpc.v1.cri.containerd.snapshotter")

    # On containerd 1.7 the CRI plugin defaults `disable_snapshot_annotations`
    # to `true`, which strips `containerd.io/snapshot.ref` (and the rest of
    # the snapshot annotations) from the labels passed to Prepare. That label
    # is exactly how our snapshotter detects which chain ID a Prepare is for —
    # without it, every image goes through the registry-pull path and P2P
    # adoption never fires. containerd 2.x flipped the default to `false`.
    # Force it explicitly so the deploy works the same way on either version.
    if cri_1x.get("disable_snapshot_annotations") is not False:
        cri_1x["disable_snapshot_annotations"] = False
        changed.append("plugins.io.containerd.grpc.v1.cri.disable_snapshot_annotations")

    # containerd 2.x v3-schema CRI images plugin. Ignored by 1.x; required by
    # 2.x for snapshotter selection because the v2 path moved.
    cri_2x = plugins.setdefault("io.containerd.cri.v1.images", {})
    if cri_2x.get("snapshotter") != "containersnap":
        cri_2x["snapshotter"] = "containersnap"
        changed.append("plugins.io.containerd.cri.v1.images.snapshotter")
    if cri_2x.get("disable_snapshot_annotations") is not False:
        cri_2x["disable_snapshot_annotations"] = False
        changed.append("plugins.io.containerd.cri.v1.images.disable_snapshot_annotations")

    # containerd 2.x transfer plugin requires unpack_config entries listing
    # every (platform, snapshotter) pair it knows how to unpack. Without this,
    # pulls fail with "no unpack platforms defined: invalid argument".
    transfer = plugins.setdefault("io.containerd.transfer.v1.local", {})
    unpack = transfer.setdefault("unpack_config", [])

    desired_entries = [{"platform": p, "snapshotter": "containersnap"} for p in platforms]
    # Keep entries for other snapshotters (e.g. overlayfs) untouched; only
    # ensure an containersnap entry exists for each requested platform.
    existing_platforms = {
        e.get("platform") for e in unpack if e.get("snapshotter") == "containersnap"
    }
    for entry in desired_entries:
        if entry["platform"] not in existing_platforms:
            unpack.append(entry)
            changed.append(
                f"plugins.io.containerd.transfer.v1.local.unpack_config+={entry}"
            )

    if changed:
        print(f"set default snapshotter to containersnap at: {', '.join(changed)}")
    else:
        print("default snapshotter already containersnap")

    write_with_rollback(config_path, config)
    print(f"✓ containerd config updated: {config_path}")


def revert(config_path):
    backup = config_path + ".bak"
    if not os.path.exists(backup):
        raise SystemExit(f"no backup found at {backup} — nothing to revert")
    shutil.copy2(backup, config_path)
    print(f"✓ reverted {config_path} from {backup}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("config", nargs="?", default="/etc/containerd/config.toml")
    ap.add_argument("--socket", default="/run/containersnap/snapshotter.sock")
    ap.add_argument(
        "--platforms",
        default="linux/amd64",
        help="comma-separated platform list (containerd 2.x requires at least one)",
    )
    ap.add_argument("--revert", action="store_true", help="restore pristine backup")
    args = ap.parse_args()

    if args.revert:
        revert(args.config)
        return

    platforms = [p.strip() for p in args.platforms.split(",") if p.strip()]
    configure_containersnap(args.config, args.socket, platforms)


if __name__ == "__main__":
    main()
