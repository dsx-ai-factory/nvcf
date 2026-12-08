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
Point containerd at containersnap, undo it, and check the result.

containerd reads config.toml and then each file in its `imports`, in order;
a glob expands in lexical order. A plugin section defined in a later file
replaces the earlier one whole: settings are not merged inside it
(containerd services/server/config mergeConfig). A GPU operator's
conf.d/99-nvidia.toml, for example, carries the whole CRI section, so an edit
to config.toml's CRI section has no effect; and the toolkit rebuilds that
drop-in from config.toml when its pod restarts. This editor therefore sets
each key both in config.toml and in the last file that defines its plugin
section, records every edit in
containersnap-edits.json beside config.toml, and --revert undoes exactly
those edits. Whatever this editor decides, the installer checks the merged
result with `containerd config dump` and --check-dump before it reloads
containerd.

Usage:
  update_containerd_config.py [CONFIG] [--root DIR] [--socket PATH] [--platforms LIST]
  update_containerd_config.py --revert [CONFIG] [--root DIR]
  containerd config dump | update_containerd_config.py --check-dump - [--want absent]

CONFIG and the paths in `imports` are host paths; --root is where the host's
root is mounted (the installer uses /host).
"""

import argparse
import copy
import glob
import json
import os
import shutil
import sys

import toml

SNAPSHOTTER = "containersnap"
STATE_NAME = "containersnap-edits.json"
CRI_V1 = "io.containerd.grpc.v1.cri"  # containerd 1.7, and the version 2 schema
IMAGES_V2 = "io.containerd.cri.v1.images"  # containerd 2.x
TRANSFER = "io.containerd.transfer.v1.local"
MISSING = {"missing": True}  # stands for "the key was absent", also in JSON


def host(root, path):
    return path if root == "/" else os.path.join(root, path.lstrip("/"))


def merge_order(root, config_path, config):
    """config.toml, then each import in the order containerd reads them."""
    files = [config_path]
    base = os.path.dirname(config_path)
    for imp in config.get("imports", []):
        if not os.path.isabs(imp):
            imp = os.path.join(base, imp)
        for m in sorted(glob.glob(host(root, imp))):
            if root != "/":
                m = "/" + os.path.relpath(m, root)
            if m not in files:
                files.append(m)
    return files


def get(tree, path):
    for key in path:
        if not isinstance(tree, dict) or key not in tree:
            return MISSING
        tree = tree[key]
    return tree


def set_key(tree, path, value):
    """Set the key at path; return the tables it had to create."""
    created = []
    for i, key in enumerate(path[:-1]):
        if key not in tree:
            tree[key] = {}
            created.append(list(path[: i + 1]))
        tree = tree[key]
    tree[path[-1]] = value
    return created


def delete_key(tree, path, created):
    parent = get(tree, path[:-1])
    if isinstance(parent, dict):
        parent.pop(path[-1], None)
    # Remove the tables the edit created, innermost first, once empty: an
    # empty plugin section would still replace an earlier file's section.
    for table in sorted(created, key=len, reverse=True):
        if get(tree, table) == {}:
            get(tree, table[:-1]).pop(table[-1], None)


def last_definer(files, docs, plugin):
    owner = files[0]
    for f in files:
        if plugin in docs[f].get("plugins", {}):
            owner = f
    return owner


def write_atomic(path, text):
    tmp = path + ".containersnap-tmp"  # not *.toml, so no conf.d glob reads it
    with open(tmp, "w") as f:
        f.write(text)
    if os.path.exists(path):
        shutil.copymode(path, tmp)
    os.replace(tmp, path)


def save(root, originals, docs, changed):
    """Write every changed file; if one fails, put back those already written."""
    done = []
    try:
        for f in changed:
            text = toml.dumps(docs[f])
            toml.loads(text)
            write_atomic(host(root, f), text)
            done.append(f)
    except Exception:
        for f in done:
            write_atomic(host(root, f), originals[f])
        raise


def state_file(root, config_path):
    return os.path.join(os.path.dirname(host(root, config_path)), STATE_NAME)


def read(root, f, originals, docs):
    with open(host(root, f)) as fh:
        originals[f] = fh.read()
    docs[f] = toml.loads(originals[f])


# Keys an earlier editor set in config.toml. It kept the untouched file as
# config.toml.bak and recorded nothing else; it also set
# disable_snapshot_annotations on the CRI plugin itself, where containerd
# 1.7 ignores it.
LEGACY_PATHS = [
    ["proxy_plugins", SNAPSHOTTER],
    ["plugins", CRI_V1, "containerd", "snapshotter"],
    ["plugins", CRI_V1, "containerd", "disable_snapshot_annotations"],
    ["plugins", CRI_V1, "disable_snapshot_annotations"],
    ["plugins", IMAGES_V2, "snapshotter"],
    ["plugins", IMAGES_V2, "disable_snapshot_annotations"],
    ["plugins", TRANSFER, "unpack_config"],
]


def looks_set_by_us(path, value):
    """Whether value is what this editor sets at path. Keeps a backup some
    other tool made from undoing keys containersnap never touched."""
    if path[0] == "proxy_plugins":
        return value is not MISSING
    if path[-1] == "snapshotter":
        return value == SNAPSHOTTER
    if path[-1] == "disable_snapshot_annotations":
        return value is False
    return isinstance(value, list) and any(
        isinstance(e, dict) and e.get("snapshotter") == SNAPSHOTTER for e in value)


def legacy_edits(root, config_path, current_text):
    """The edits an earlier editor made, rebuilt from its config.toml.bak.

    Used only when no edits are recorded, a config.toml.bak exists and
    config.toml names containersnap: then the backup is that editor's copy
    of the file before it. Returns [] otherwise.
    """
    bak = host(root, config_path) + ".bak"
    if SNAPSHOTTER not in current_text or not os.path.exists(bak):
        return []
    with open(bak) as fh:
        before_doc = toml.loads(fh.read())
    current = toml.loads(current_text)
    edits = []
    for path in LEGACY_PATHS:
        before, after = get(before_doc, path), get(current, path)
        if before == after or not looks_set_by_us(path, after):
            continue
        created = [list(path[:i]) for i in range(1, len(path))
                   if get(before_doc, path[:i]) is MISSING and get(current, path[:i]) is not MISSING]
        edits.append({"file": config_path, "path": path, "before": before,
                      "after": after, "created": created})
    if edits:
        print(f"no {STATE_NAME}; rebuilt {len(edits)} edits from "
              f"{os.path.basename(bak)}, made by an earlier containersnap editor")
    return edits


def apply(root, config_path, socket, platforms):
    if not os.path.exists(host(root, config_path)):
        raise SystemExit(f"containerd config not found: {config_path}")
    originals, docs = {}, {}
    read(root, config_path, originals, docs)
    files = merge_order(root, config_path, docs[config_path])
    for f in files[1:]:
        read(root, f, originals, docs)
        if "imports" in docs[f]:
            raise SystemExit(f"{f} has its own imports; configure containerd by hand")

    state_path = state_file(root, config_path)
    if os.path.exists(state_path):
        with open(state_path) as fh:
            state = json.load(fh)
    else:
        state = {"version": 1,
                 "edits": legacy_edits(root, config_path, originals[config_path])}
    recorded = {(e["file"], tuple(e["path"])): e for e in state["edits"]}
    changed = []

    def ensure(f, path, value):
        current = get(docs[f], path)
        if current == value:
            print(f"{f}: {'.'.join(path)} already set")
            return
        created = set_key(docs[f], path, copy.deepcopy(value))
        key = (f, tuple(path))
        if key in recorded:
            recorded[key]["after"] = value  # keep the value from before the first install
        else:
            recorded[key] = {"file": f, "path": path, "before": current,
                             "after": value, "created": created}
            state["edits"].append(recorded[key])
        if f not in changed:
            changed.append(f)
        print(f"{f}: set {'.'.join(path)}")

    ensure(config_path, ["proxy_plugins", SNAPSHOTTER],
           {"type": "snapshot", "address": socket, "platforms": platforms})

    # Each key goes in config.toml and in the last file that defines its
    # section, which is the one containerd uses. config.toml matters too: the
    # NVIDIA Container Toolkit rebuilds its drop-in from config.toml and
    # containerd's defaults whenever its pod restarts, so a key kept only in
    # the drop-in is lost then.
    def targets(plugin):
        return list(dict.fromkeys([config_path, last_definer(files, docs, plugin)]))

    # containerd 1.7 reads the snapshotter and the annotations switch from
    # the CRI plugin's `containerd` table, and defaults the switch to true,
    # which strips the chain ID label from Prepare: containersnap would then
    # never adopt. containerd 2.x reads both from the images plugin.
    for f in targets(CRI_V1):
        ensure(f, ["plugins", CRI_V1, "containerd", "snapshotter"], SNAPSHOTTER)
        ensure(f, ["plugins", CRI_V1, "containerd", "disable_snapshot_annotations"], False)
    for f in targets(IMAGES_V2):
        ensure(f, ["plugins", IMAGES_V2, "snapshotter"], SNAPSHOTTER)
        ensure(f, ["plugins", IMAGES_V2, "disable_snapshot_annotations"], False)

    # containerd 2.x fails every pull with "no unpack platforms defined"
    # unless the transfer plugin lists a (platform, snapshotter) pair.
    for f in targets(TRANSFER):
        unpack = get(docs[f], ["plugins", TRANSFER, "unpack_config"])
        entries = [] if unpack is MISSING else copy.deepcopy(unpack)
        have = {e.get("platform") for e in entries if e.get("snapshotter") == SNAPSHOTTER}
        entries += [{"platform": p, "snapshotter": SNAPSHOTTER}
                    for p in platforms if p not in have]
        ensure(f, ["plugins", TRANSFER, "unpack_config"], entries)

    if not changed and os.path.exists(state_path):
        print("containerd already configured for containersnap")
        return
    save(root, originals, docs, changed)
    try:
        write_atomic(state_path, json.dumps(state, indent=2) + "\n")
    except Exception:
        # Without the record a revert cannot undo these edits: undo them now.
        for f in changed:
            write_atomic(host(root, f), originals[f])
        raise
    print(f"recorded {len(state['edits'])} edits in {STATE_NAME}")


def revert(root, config_path):
    state_path = state_file(root, config_path)
    if os.path.exists(state_path):
        with open(state_path) as fh:
            state = json.load(fh)
    else:
        # No record of edits. A config.toml.bak is used only to rebuild an
        # earlier editor's edits key by key (legacy_edits); it is never
        # copied over config.toml, since other tools make one too.
        if not os.path.exists(host(root, config_path)):
            print(f"no {config_path} and no recorded edits; nothing to revert")
            return
        with open(host(root, config_path)) as fh:
            text = fh.read()
        state = {"edits": legacy_edits(root, config_path, text)}
        if not state["edits"]:
            if SNAPSHOTTER in text:
                raise SystemExit(f"{config_path} names {SNAPSHOTTER} but no edits are "
                                 f"recorded in {STATE_NAME}; revert it by hand")
            print("no recorded edits; nothing to revert")
            return

    originals, docs, changed = {}, {}, []
    for e in reversed(state["edits"]):
        f, path = e["file"], e["path"]
        if f not in docs:
            if not os.path.exists(host(root, f)):
                print(f"{f}: gone; nothing to restore for {'.'.join(path)}")
                continue
            read(root, f, originals, docs)
        current = get(docs[f], path)
        if current != e["after"] and path[-1] == "unpack_config" and isinstance(current, list):
            # Changed since install: keep the other entries, but drop ours;
            # one naming a snapshotter containerd no longer has breaks it.
            kept = [x for x in current
                    if not (isinstance(x, dict) and x.get("snapshotter") == SNAPSHOTTER)]
            print(f"WARNING: {f}: {'.'.join(path)} changed since install; "
                  f"removed only the {SNAPSHOTTER} entries", file=sys.stderr)
            if kept or e["before"] != MISSING:
                set_key(docs[f], path, kept)
            else:
                delete_key(docs[f], path, e["created"])
            if f not in changed:
                changed.append(f)
            continue
        if current != e["after"]:
            print(f"WARNING: {f}: {'.'.join(path)} changed since install; left as is",
                  file=sys.stderr)
            continue
        if e["before"] == MISSING:
            delete_key(docs[f], path, e["created"])
        else:
            set_key(docs[f], path, e["before"])
        if f not in changed:
            changed.append(f)
        print(f"{f}: restored {'.'.join(path)}")
    save(root, originals, docs, changed)
    if os.path.exists(state_path):
        os.remove(state_path)
    print("containerd configuration reverted")


def check_dump(dump_path, want):
    """Check `containerd config dump` output.

    The dump merges the files on disk; a containerd that has not been
    reloaded since they changed may still run with something else. The
    installer reloads containerd after this check and then checks
    `ctr plugins ls`.
    """
    if dump_path == "-":
        dump = toml.loads(sys.stdin.read())
    else:
        with open(dump_path) as f:
            dump = toml.load(f)
    plugins = dump.get("plugins", {})
    if int(dump.get("version", 2)) >= 3:
        section = plugins.get(IMAGES_V2, {})
    else:
        section = plugins.get(CRI_V1, {}).get("containerd", {})
    snapshotter = section.get("snapshotter")
    annotations_off = section.get("disable_snapshot_annotations")
    proxy = dump.get("proxy_plugins", {}).get(SNAPSHOTTER)
    unpack = plugins.get(TRANSFER, {}).get("unpack_config", [])
    unpack_ours = any(isinstance(e, dict) and e.get("snapshotter") == SNAPSHOTTER
                      for e in unpack)
    print(f"in configuration: snapshotter={snapshotter!r} "
          f"disable_snapshot_annotations={annotations_off!r} "
          f"proxy_plugins.{SNAPSHOTTER}={'present' if proxy else 'absent'} "
          f"unpack_config.{SNAPSHOTTER}={'present' if unpack_ours else 'absent'}")
    if want == SNAPSHOTTER:
        ok = snapshotter == SNAPSHOTTER and annotations_off is False and proxy
    else:
        # Nothing may still name containersnap once it is gone.
        ok = snapshotter != SNAPSHOTTER and not proxy and not unpack_ours
    if not ok:
        raise SystemExit(f"containerd's merged configuration is not as wanted ({want})")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("config", nargs="?", default="/etc/containerd/config.toml")
    ap.add_argument("--root", default="/", help="where the host's root is mounted")
    ap.add_argument("--socket", default="/run/containersnap/snapshotter.sock")
    ap.add_argument("--platforms", default="linux/amd64",
                    help="comma-separated platforms for containerd 2.x unpack_config")
    ap.add_argument("--revert", action="store_true", help="undo the recorded edits")
    ap.add_argument("--check-dump", metavar="FILE",
                    help="check `containerd config dump` output (- for stdin)")
    ap.add_argument("--want", choices=[SNAPSHOTTER, "absent"], default=SNAPSHOTTER)
    args = ap.parse_args()

    if args.check_dump:
        check_dump(args.check_dump, args.want)
    elif args.revert:
        revert(args.root, args.config)
    else:
        platforms = [p.strip() for p in args.platforms.split(",") if p.strip()]
        apply(args.root, args.config, args.socket, platforms)


if __name__ == "__main__":
    main()
