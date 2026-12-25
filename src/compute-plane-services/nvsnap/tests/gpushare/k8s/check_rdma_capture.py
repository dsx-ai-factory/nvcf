#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""Verify the pause metadata and marker in a completed test capture, read-only."""

import argparse
import json
from pathlib import Path


def valid_pids(pids):
    return (isinstance(pids, list) and all(type(pid) is int and pid > 0 for pid in pids)
            and len(pids) == len(set(pids)))


def verify(root, mode):
    paused = mode == "nixl"
    plain = root / "pidns-restore.json"
    fenced = root / "pidns-restore-nixl.json"
    expected, forbidden = (fenced, plain) if paused else (plain, fenced)
    if forbidden.exists() or not expected.is_file() or not isinstance(json.loads(expected.read_bytes()), dict):
        raise ValueError(f"expected only the {expected.name} marker")
    metadata = json.loads((root / "metadata.json").read_bytes())
    gs = metadata.get("gpushare") if isinstance(metadata, dict) else None
    if (not isinstance(gs, dict) or gs.get("nixl", False) is not paused
            or gs.get("modelExpress", False) is not (mode == "mx")):
        raise ValueError("unexpected gpushare pause flags")
    pids, released = gs.get("pids"), gs.get("nixlPIDs", [])
    if (not valid_pids(pids) or not pids or not valid_pids(released)
            or bool(released) != paused or not set(released) <= set(pids)):
        raise ValueError("unexpected gpushare or NIXL process list")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("plain", "mx", "nixl"))
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    try:
        verify(args.directory, args.mode)
    except (OSError, ValueError) as err:
        parser.error(str(err))
    print(f"verified {args.mode} capture metadata and PID namespace marker")
