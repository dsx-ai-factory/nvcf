#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""Record running images, then fail if a rendered upgrade moves one to an older version.

  check-upgrade-image-moves.py before KUBECONFIG OUTPUT_FILE
  check-upgrade-image-moves.py compare BEFORE_FILE RENDER_DIR
"""

import json
from pathlib import Path
import re
import subprocess
import sys

IMAGE = re.compile(r"""image:\s*["']?([^\s"']+)""")


def split_image(reference):
    """Return (name, tag) for a reference, or None when it has no comparable tag."""
    reference = reference.split("@", 1)[0]
    name, _, tag = reference.rpartition(":")
    if not name or "/" in tag:
        return None
    return name.rsplit("/", 1)[-1], tag


def version_key(tag):
    numbers = re.findall(r"\d+", tag)
    return tuple(int(number) for number in numbers) if numbers else None


def newest(tags):
    keyed = [(version_key(tag), tag) for tag in tags if version_key(tag) is not None]
    return max(keyed) if keyed else None


def repository(reference):
    """Return the registry and repository path of a reference, normalized."""
    name = reference.split("@", 1)[0].rpartition(":")[0]
    first, _, rest = name.partition("/")
    if not rest:
        return "docker.io/library/" + name
    if "." not in first and ":" not in first and first != "localhost":
        return "docker.io/" + name
    if first in ("docker.io", "index.docker.io"):
        # Docker Hub official images live under library/.
        return "docker.io/" + (rest if "/" in rest else "library/" + rest)
    return name


def collect(references):
    """Map image name -> repository -> tags."""
    found = {}
    for reference in references:
        parts = split_image(reference)
        if parts:
            found.setdefault(parts[0], {}).setdefault(repository(reference), set()).add(parts[1])
    return found


def comparisons(running, target):
    """Pair running and rendered tags for one image name.

    Repositories present on both sides are compared one by one. When the
    sides share no repository but each has exactly one, they are compared to
    each other, so a mirror registry cannot hide a backward move. When the
    sides share a repository, any repository on only one side could be where
    a workload moves: a running repository the render drops, or a rendered
    repository the cluster does not run yet. That and every other case that
    cannot be paired safely is returned as None.
    """
    common = sorted(running.keys() & target.keys())
    if not common:
        if len(running) == 1 and len(target) == 1:
            return [(None, next(iter(running.values())), next(iter(target.values())))]
        return None
    if running.keys() - target.keys() or target.keys() - running.keys():
        return None
    return [(repo, running[repo], target[repo]) for repo in common]


def record(kubeconfig, output):
    result = subprocess.run(
        ["kubectl", "--kubeconfig", kubeconfig, "--request-timeout=60s", "get",
         "deploy,sts,ds", "-A", "-o", "json"],
        text=True, capture_output=True, check=True, timeout=120)
    lines = []
    for item in json.loads(result.stdout)["items"]:
        spec = item["spec"]["template"]["spec"]
        for container in spec.get("initContainers", []) + spec["containers"]:
            where = f'{item["metadata"]["namespace"]}/{item["metadata"]["name"]}/{container["name"]}'
            lines.append(f'{where}\t{container["image"]}')
    Path(output).write_text("\n".join(sorted(lines)) + "\n", encoding="utf-8")
    print(f"Recorded {len(lines)} container images in {output}")


def compare(before_file, render_dir):
    recorded = [line.split("\t", 1)
                for line in Path(before_file).read_text(encoding="utf-8").splitlines()
                if "\t" in line]
    if not recorded:
        raise ValueError(f"{before_file} records no container images")
    if not Path(render_dir).is_dir():
        raise ValueError(f"{render_dir} is not a directory")
    running = collect(image for _, image in recorded)
    references = []
    for path in sorted(Path(render_dir).rglob("*")):
        if path.is_file() and path.suffix in {".yaml", ".yml"}:
            references += IMAGE.findall(path.read_text(encoding="utf-8", errors="replace"))
    target = collect(references)
    if not references:
        raise ValueError(f"{render_dir} has no rendered image references")

    def holders(name, repo, tag=None):
        found = sorted(where for where, image in recorded
                       if split_image(image) is not None
                       and split_image(image)[0] == name
                       and (repo is None or repository(image) == repo)
                       and (tag is None or split_image(image)[1] == tag))
        return ", ".join(found[:5]) + (f", and {len(found) - 5} more" if len(found) > 5 else "")

    backward, ambiguous, compared = [], [], 0
    for name in sorted(running.keys() & target.keys()):
        pairs = comparisons(running[name], target[name])
        if pairs is None:
            ambiguous.append(name)
            continue
        for repo, running_tags, target_tags in pairs:
            current, planned = newest(running_tags), newest(target_tags)
            if current is None or planned is None:
                continue
            compared += 1
            if planned[0] < current[0]:
                backward.append((name, repo, current[1], planned[1]))
    for name, repo, current, planned in backward:
        print(f"BACKWARD {name}: running {current}, the render pulls {planned} "
              f"(running in {holders(name, repo, current)})")
    for name in ambiguous:
        print(f"AMBIGUOUS {name}: running from {', '.join(sorted(running[name]))}; "
              f"the render pulls from {', '.join(sorted(target[name]))} "
              f"(running in {holders(name, None)}); compare these by hand")
    if backward or ambiguous:
        print(f"{len(backward)} image(s) would move to an older version and {len(ambiguous)} "
              "could not be matched; stop and read 'Releases not covered yet' and Step 3",
              file=sys.stderr)
        return 1
    print(f"No image moves to an older version ({compared} compared)")
    return 0


def main(argv):
    if len(argv) == 4 and argv[1] == "before":
        record(argv[2], argv[3])
        return 0
    if len(argv) == 4 and argv[1] == "compare":
        return compare(argv[2], argv[3])
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv))
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
        print("kubectl failed or timed out; stop before continuing", file=sys.stderr)
        sys.exit(1)
    except (OSError, KeyError, ValueError) as error:
        print(f"Image check failed: {error}", file=sys.stderr)
        sys.exit(1)
