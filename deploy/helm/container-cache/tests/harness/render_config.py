#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Render the container-cache chart and lay its ConfigMaps out on disk at the
# paths the StatefulSet mounts them, so the proxy can run outside Kubernetes
# on exactly the config the chart ships.
#
#   python3 render_config.py <out-dir> [extra helm args...]
#
# Produces <out-dir>/etc/nginx/nginx.conf, <out-dir>/etc/nginx/conf.d/sites/*.conf
# and <out-dir>/etc/nginx/conf.d/lua/*.lua.

import os
import subprocess
import sys

import yaml

CHART = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "deploy")

# The Nucleus block points `resolver` at an in-cluster DNS name, which nginx
# resolves at startup and cannot reach outside Kubernetes.
DEFAULT_ARGS = ["--set", "nucleus.enabled=false"]


def target_path(key):
    if key == "nginx.conf":
        return os.path.join("etc", "nginx", "nginx.conf")
    if key.endswith(".lua"):
        return os.path.join("etc", "nginx", "conf.d", "lua", key)
    if key.endswith(".conf"):
        return os.path.join("etc", "nginx", "conf.d", "sites", key)
    return None


def extract(rendered, out_dir):
    written = []
    for doc in yaml.safe_load_all(rendered):
        if not doc or doc.get("kind") != "ConfigMap":
            continue
        for key, value in (doc.get("data") or {}).items():
            rel = target_path(key)
            if rel is None:
                continue
            path = os.path.join(out_dir, rel)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w") as handle:
                handle.write(value)
            written.append(rel)
    return sorted(written)


def main():
    if len(sys.argv) < 2:
        sys.exit(f"usage: {sys.argv[0]} <out-dir> [extra helm args...]")
    out_dir, extra = sys.argv[1], sys.argv[2:]
    rendered = subprocess.run(
        ["helm", "template", "cc", os.path.abspath(CHART), *DEFAULT_ARGS, *extra],
        check=True, capture_output=True, text=True).stdout
    written = extract(rendered, out_dir)
    if "etc/nginx/nginx.conf" not in written:
        sys.exit("render produced no nginx.conf")
    for rel in written:
        print(rel)


if __name__ == "__main__":
    main()
