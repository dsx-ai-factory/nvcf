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

"""Generate NOTICE from the source tree and the Rust dependency graph.

    scripts/gen-notice.py            write NOTICE
    scripts/gen-notice.py --check    exit 1 if NOTICE is out of date

The dependency list is every third-party crate built for Linux
(x86_64 and aarch64) with all features, as `cargo metadata` resolves it
from Cargo.lock.
"""
import json
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TARGETS = ["x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu"]

HEAD = """containersnap
Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.

This product is licensed under the Apache License, Version 2.0 (see
LICENSE). It includes or depends on the third-party software listed
below, each under its own license.

Third-party source in this tree
-------------------------------

proto/snapshots.proto
proto/leases.proto
proto/images.proto
proto/types/mount.proto
proto/types/descriptor.proto
    containerd snapshots, leases and images APIs, mount and descriptor types
    https://github.com/containerd/containerd
    Copyright The containerd Authors.
    License: Apache-2.0

Third-party programs in the installer image
-------------------------------------------

mkfs.erofs (erofs-utils), built from source by deploy/installer/Dockerfile
    https://github.com/erofs/erofs-utils
    License: GPL-2.0-or-later (run as a separate program, not linked)
    Source: the upstream tag pinned by EROFS_UTILS_VERSION in that Dockerfile.
    Statically linked with lz4 (BSD-2-Clause), zlib (Zlib) and libuuid
    from util-linux (BSD-3-Clause), from the Alpine packages of the build.

Rust crates (built from crates.io; license as each crate declares it)
---------------------------------------------------------------------
"""


def crates():
    seen = {}
    for target in TARGETS:
        out = subprocess.run(
            ["cargo", "metadata", "--format-version", "1", "--all-features",
             "--locked", "--filter-platform", target],
            cwd=ROOT, capture_output=True, text=True, check=True).stdout
        meta = json.loads(out)
        reachable = {n["id"] for n in meta["resolve"]["nodes"]}
        for p in meta["packages"]:
            if p["id"] not in reachable or p.get("source") is None:
                continue  # workspace members and path crates are ours
            key = (p["name"], p["version"])
            seen[key] = (p.get("license") or "see crate", p.get("repository") or "")
    return sorted(seen.items())


def render():
    lines = [HEAD]
    for (name, version), (lic, repo) in crates():
        lines.append(f"{name} {version}\n    License: {lic}\n")
        if repo:
            lines.append(f"    {repo}\n")
    return "".join(lines)


def main():
    text = render()
    path = os.path.join(ROOT, "NOTICE")
    if "--check" in sys.argv[1:]:
        try:
            current = open(path, encoding="utf-8").read()
        except FileNotFoundError:
            current = ""
        if current != text:
            print("NOTICE is out of date: run scripts/gen-notice.py", file=sys.stderr)
            return 1
        return 0
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
