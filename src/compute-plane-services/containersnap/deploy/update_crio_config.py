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

storage.conf (read by CRI-O at startup; restart CRI-O to apply):
  add / remove   our read-only store in [storage.options].additionalimagestores.
                 Edited as text so comments and formatting survive. Every edit
                 is checked by parsing the result: it must equal the original
                 with only that list changed, or nothing is written.
  graphroot      print CRI-O's graph root.

registries.conf (CRI-O reloads it on SIGHUP: systemctl reload crio):
  registries     write the drop-in that makes our pull trigger the first mirror
                 of each covered registry; with --remove, delete it.

CRI-O's store:
  images-on-store  print the IDs of images (and containers) whose layers
                 include one of our store's: they must be removed before the
                 store is unlisted, or containers/storage fails for the node.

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
import json
import os
import re
import sys
import tomllib

DEFAULT_CONF = "/etc/containers/storage.conf"
DEFAULT_STORE = "/var/lib/containersnap/crio/store"
DEFAULT_GRAPHROOT = "/var/lib/containers/storage"
DEFAULT_HOME = "/root"
DEFAULT_PORT = 19890
DROPIN = "zz-containersnap.conf"
# Always covered, in addition to registries that already have mirrors.
DEFAULT_REGISTRIES = ["docker.io", "nvcr.io"]

KEY = "additionalimagestores"
# The list may span lines (`[\n]` on Ubuntu's CRI-O packages); paths hold no ']'.
KEY_RE = re.compile(r"^([ \t]*" + KEY + r"[ \t]*=[ \t]*)\[([^\]]*)\]", re.M)
SECTION_RE = re.compile(r"^\s*\[([^\]]+)\]\s*(#.*)?$")


# ---------------------------------------------------------------- storage.conf

def stores(cfg):
    return cfg.get("storage", {}).get("options", {}).get(KEY, [])


def options_span(lines):
    """(header index, end index) of the [storage.options] table, or None."""
    start = None
    for i, line in enumerate(lines):
        m = SECTION_RE.match(line)
        if not m:
            continue
        if start is not None:
            return start, i
        if m.group(1).strip() == "storage.options":
            start = i
    return (start, len(lines)) if start is not None else None


def render(values):
    return "[" + ", ".join(f'"{v}"' for v in values) + "]"


def edit(text, store, add):
    """Return the new text, or None if nothing needs to change."""
    before = tomllib.loads(text)
    current = list(stores(before))
    if add == (store in current):
        return None
    wanted = [store] + current if add else [v for v in current if v != store]

    lines = text.splitlines(keepends=True)
    span = options_span(lines)
    if span:
        head = "".join(lines[: span[0] + 1])
        body = "".join(lines[span[0] + 1 : span[1]])
        tail = "".join(lines[span[1] :])
        m = KEY_RE.search(body)
    else:
        m = None
    # Add inserts exactly `"<store>", ` after the `[`; remove deletes exactly
    # that, so add then remove gives back the original bytes. A list someone
    # reformatted since is rewritten on one line instead.
    token = f'"{store}", '
    if m:
        inner_at = m.start(2)
        inner = m.group(2)
        if add:
            body = body[:inner_at] + token + body[inner_at:]
        elif token in inner:
            body = body[:inner_at] + inner.replace(token, "", 1) + body[m.end(2):]
        else:
            body = body[: m.start()] + f"{m.group(1)}{render(wanted)}" + body[m.end() :]
        new = head + body + tail
    elif current:
        raise SystemExit(f"{KEY} is not a list under [storage.options]; edit it by hand")
    elif span:
        lines.insert(span[0] + 1, f"{KEY} = [{token}]\n")
        new = "".join(lines)
    else:
        if lines and not lines[-1].endswith("\n"):
            lines[-1] += "\n"
        lines += ["\n", "[storage.options]\n", f"{KEY} = {render(wanted)}\n"]
        new = "".join(lines)

    # The only difference must be the list we meant to change.
    after = tomllib.loads(new)
    if stores(after) != wanted:
        raise SystemExit(f"edit check failed: got {stores(after)}, wanted {wanted}")
    for cfg in (before, after):
        options = cfg.get("storage", {}).get("options")
        if options is not None:
            options.pop(KEY, None)
            if not options:
                del cfg["storage"]["options"]
    if after != before:
        raise SystemExit("edit check failed: other settings would change; nothing written")
    return new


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


# ------------------------------------------------------------- CRI-O's store

def load_list(path):
    try:
        with open(path) as f:
            return json.load(f)
    except FileNotFoundError:
        return []


def on_store(graphroot, store):
    """(image IDs, container IDs) in CRI-O's store whose layer chain reaches
    a layer of our read-only store."""
    ours = {l["id"] for l in load_list(os.path.join(store, "overlay-layers/layers.json"))}
    parent = {}
    for f in ("layers.json", "volatile-layers.json"):
        for l in load_list(os.path.join(graphroot, "overlay-layers", f)):
            parent[l["id"]] = l.get("parent") or None

    def reaches(layer):
        seen = set()
        while layer and layer not in seen:
            if layer in ours:
                return True
            seen.add(layer)
            layer = parent.get(layer)
        return False

    images = [i["id"] for i in load_list(os.path.join(graphroot, "overlay-images/images.json"))
              if reaches(i.get("layer"))]
    containers = [c["id"] for c in load_list(os.path.join(graphroot, "overlay-containers/containers.json"))
                  if reaches(c.get("layer"))]
    return images, containers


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
    ap.add_argument("action", choices=["add", "remove", "graphroot", "registries", "images-on-store"])
    ap.add_argument("--graphroot", default=DEFAULT_GRAPHROOT)
    ap.add_argument("--conf", default=DEFAULT_CONF)
    ap.add_argument("--store", default=DEFAULT_STORE)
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
    if a.action == "images-on-store":
        images, containers = on_store(a.graphroot, a.store)
        for i in images:
            print(f"image {i}")
        for c in containers:
            print(f"container {c}")
        return 0

    with open(a.conf) as f:
        text = f.read()
    if a.action == "graphroot":
        print(tomllib.loads(text).get("storage", {}).get("graphroot", DEFAULT_GRAPHROOT))
        return 0
    new = edit(text, a.store, a.action == "add")
    if new is None:
        print(f"{a.conf}: already {'has' if a.action == 'add' else 'lacks'} {a.store}; unchanged")
        return 0
    write_atomic(a.conf, new)
    print(f"{a.conf}: {'added' if a.action == 'add' else 'removed'} {a.store} in {KEY}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
