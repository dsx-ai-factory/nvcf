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
CRI-O configuration for containersnap.

storage.conf (read only):
  graphroot      print CRI-O's graph root.

registries.conf (CRI-O reloads it on SIGHUP: systemctl reload crio):
  registries     write the drop-in that makes our pull trigger the first mirror
                 of each covered registry; with --remove, delete it.

containers/image merges [[registry]] entries by prefix, last file wins, so the
drop-in restates each covered registry's merged entry with our mirror put
first and every other setting (other mirrors included) kept. It goes in the
directory containers/image reads last, root's
~/.config/containers/registries.conf.d (read whether or not
~/.config/containers/registries.conf exists), as zz-containersnap.conf.

Writes are atomic (temp file + rename) and keep an existing file's mode and
owner. Needs Python >= 3.11 (tomllib).
"""

import argparse
import os
import re
import sys
import tomllib

DEFAULT_CONF = "/etc/containers/storage.conf"
DEFAULT_GRAPHROOT = "/var/lib/containers/storage"
DEFAULT_HOME = "/root"
DEFAULT_PORT = 19890
DROPIN = "zz-containersnap.conf"
# Always covered, in addition to registries that already have mirrors.
DEFAULT_REGISTRIES = ["docker.io", "nvcr.io"]

# ------------------------------------------------------------- registries.conf

def config_files(home, etc="/etc/containers"):
    """registries.conf files in the order containers/image 5.36 merges them
    (sysregistriesv2 newConfigWrapperWithHomeDir + dropInConfigs), ours excluded."""
    user_main = os.path.join(home, ".config/containers/registries.conf")
    user_dir = os.path.join(home, ".config/containers/registries.conf.d")
    if os.path.exists(user_main):
        main, dirs = user_main, [user_dir]
    else:
        main, dirs = os.path.join(etc, "registries.conf"), [os.path.join(etc, "registries.conf.d"), user_dir]
    files = [main] if os.path.exists(main) else []
    for d in dirs:
        try:
            names = sorted(os.listdir(d))
        except FileNotFoundError:
            continue
        files += [os.path.join(d, n) for n in names if n.endswith(".conf") and n != DROPIN
                  and os.path.isfile(os.path.join(d, n))]
    return files


def merged_registries(files):
    """prefix -> [[registry]] table, merged by prefix as containers/image does."""
    out = {}
    for f in files:
        with open(f, "rb") as fh:
            cfg = tomllib.load(fh)
        if "registries" in cfg and isinstance(cfg["registries"], dict):
            raise SystemExit(f"{f}: registries.conf v1 format is not supported")
        for r in cfg.get("registry", []):
            prefix = r.get("prefix") or r.get("location")
            if prefix:
                out[prefix] = r
    return out


def toml_value(v):
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, str):
        return '"' + v.replace("\\", "\\\\").replace('"', '\\"') + '"'
    raise SystemExit(f"unsupported registries.conf value {v!r}")


def render_dropin(registries, port, merged):
    out = ["# Written by containersnap (update_crio_config.py registries); do not edit.",
           "# Puts containersnap's pull trigger first among each registry's mirrors.",
           "# It answers 404 to every manifest request, so pulls continue to the",
           "# mirrors and registry below exactly as before.", ""]
    for reg in registries:
        entry = dict(merged.get(reg, {}))
        entry.setdefault("prefix", reg)
        entry.setdefault("location", reg)
        mirrors = [m for m in entry.pop("mirror", []) if not m.get("location", "").startswith("127.0.0.1:")]
        out.append("[[registry]]")
        for k in sorted(entry):
            out.append(f"{k} = {toml_value(entry[k])}")
        for m in [{"location": f"127.0.0.1:{port}/{reg}", "insecure": True}] + mirrors:
            out.append("")
            out.append("[[registry.mirror]]")
            for k in sorted(m):
                out.append(f"{k} = {toml_value(m[k])}")
        out.append("")
    return "\n".join(out)


def covered(merged, extra):
    """Registries to cover: the defaults, any given, and every registry that
    already has mirrors (the ones this cluster pulls through)."""
    regs = list(DEFAULT_REGISTRIES) + list(extra)
    regs += [p for p, r in merged.items() if r.get("mirror") and "*" not in p and "/" not in p]
    seen, out = set(), []
    for r in regs:
        if r not in seen:
            seen.add(r)
            out.append(r)
    return out


# ------------------------------------------------------------------------ main

def write_atomic(path, text):
    try:
        st = os.stat(path)
    except FileNotFoundError:
        st = None
    tmp = f"{path}.containersnap-tmp"
    with open(tmp, "w") as f:
        f.write(text)
    if st:
        os.chmod(tmp, st.st_mode & 0o7777)
        os.chown(tmp, st.st_uid, st.st_gid)
    else:
        os.chmod(tmp, 0o644)
    os.replace(tmp, path)


def registries_cmd(a):
    path = os.path.join(a.home, ".config/containers/registries.conf.d", DROPIN)
    if a.remove:
        if os.path.exists(path):
            os.remove(path)
            print(f"{path}: removed")
            return True
        print(f"{path}: absent; unchanged")
        return False
    merged = merged_registries(config_files(a.home, a.etc))
    text = render_dropin(covered(merged, a.registry), a.port, merged)
    # The result must parse, and every covered registry must list our mirror first.
    check = tomllib.loads(text)
    for r in check["registry"]:
        if not r["mirror"][0]["location"].startswith(f"127.0.0.1:{a.port}/"):
            raise SystemExit("render check failed")
    try:
        with open(path) as f:
            if f.read() == text:
                print(f"{path}: up to date")
                return False
    except FileNotFoundError:
        pass
    os.makedirs(os.path.dirname(path), exist_ok=True)
    write_atomic(path, text)
    print(f"{path}: written ({', '.join(r['prefix'] for r in check['registry'])})")
    return True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=["graphroot", "registries"])
    ap.add_argument("--conf", default=DEFAULT_CONF)
    ap.add_argument("--home", default=DEFAULT_HOME, help="CRI-O's home directory (root's)")
    ap.add_argument("--etc", default="/etc/containers", help=argparse.SUPPRESS)
    ap.add_argument("--port", type=int, default=DEFAULT_PORT, help="containersnapd --crio-trigger-port")
    ap.add_argument("--registry", action="append", default=[], help="also cover this registry (repeatable)")
    ap.add_argument("--remove", action="store_true", help="registries: delete the drop-in")
    ap.add_argument("--changed-exit-code", type=int, default=0,
                    help="registries: exit with this code when the drop-in changed")
    a = ap.parse_args()

    if a.action == "registries":
        changed = registries_cmd(a)
        return a.changed_exit_code if changed else 0
    try:
        with open(a.conf) as f:
            text = f.read()
    except FileNotFoundError:
        text = ""
    print(tomllib.loads(text).get("storage", {}).get("graphroot", DEFAULT_GRAPHROOT))
    return 0


if __name__ == "__main__":
    sys.exit(main())
