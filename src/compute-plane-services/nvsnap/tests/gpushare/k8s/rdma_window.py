#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""Read a single direction of dedicated RDMA ports during a steady workload."""

import argparse
import json
import math
from pathlib import Path
import re
import statistics
import time


def measure(ports, direction, seconds, bytes_per_unit, minimum):
    if not ports or any(not re.fullmatch(r"[A-Za-z0-9_-]+/[1-9][0-9]*", port) for port in ports):
        raise ValueError("each port must be given as device/port")
    if len(set(ports)) != len(ports):
        raise ValueError("duplicate port")
    if seconds <= 0 or bytes_per_unit <= 0 or minimum < 0 or not math.isfinite(minimum):
        raise ValueError("need positive seconds and units and a finite nonnegative throughput floor")
    paths = []
    for port in ports:
        device, number = port.split("/")
        paths.append(Path("/sys/class/infiniband", device, "ports", number, "counters", "port_" + direction + "_data"))

    def snapshot():
        return [int(path.read_text()) for path in paths], time.monotonic()

    prev, start = snapshot()
    rates, samples = [], []
    for _ in range(3):
        time.sleep(seconds)
        cur, end = snapshot()
        deltas = [b - a for a, b in zip(prev, cur)]
        if end <= start or any(delta <= 0 for delta in deltas):
            raise ValueError("invalid interval or an idle, reset or wrapped port counter")
        samples.append({"seconds": end - start, "deltas": deltas})
        rates.append(sum(deltas) * bytes_per_unit * 8 / (end - start) / 1e9)
        prev, start = cur, end
    median = statistics.median(rates)
    return {"ports": ports, "direction": direction, "bytes_per_unit": bytes_per_unit, "samples": samples,
            "gbps": rates, "median_gbps": median, "minimum_gbps": minimum, "passed": median >= minimum}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ports", nargs="+", metavar="device/port")
    parser.add_argument("--direction", choices=("xmit", "rcv"), required=True)
    parser.add_argument("--bytes-per-unit", type=int, required=True, help="counter unit from the NIC documentation")
    parser.add_argument("--seconds", type=int, default=30, help="duration of each of three consecutive windows")
    parser.add_argument("--minimum-gbps", type=float, default=0, help="required median for the restored workload")
    args = parser.parse_args()
    try:
        result = measure(args.ports, args.direction, args.seconds, args.bytes_per_unit, args.minimum_gbps)
    except (OSError, ValueError) as err:
        parser.error(str(err))
    print(json.dumps(result))
    raise SystemExit(0 if result["passed"] else 1)
