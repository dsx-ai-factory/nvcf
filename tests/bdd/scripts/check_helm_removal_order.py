#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Check that removing a Helm function instance stops its utils pod first.

Runs the removal command given after "--" and watches the instance namespace.
The utils pod runs the worker that sends requests to the chart, so a chart pod
may be asked to stop only after the utils pod has stopped: it is gone, or the
kubelet has deleted it again with grace period 0 because its containers exited.
"""

import argparse
import json
import subprocess
import sys
import time

UTILS_POD = "utils"
# Pods NVCA runs in the instance namespace beside the chart.
NVCA_PODS = {UTILS_POD, "nvcf-smb-server"}
NVCA_INFRA_ANNOTATION = "nvca.nvcf.nvidia.io/nvca-infra-object"


def is_chart_pod(pod):
    metadata = pod["metadata"]
    return metadata["name"] not in NVCA_PODS and not metadata.get("annotations", {}).get(NVCA_INFRA_ANNOTATION)


def has_stopped(pod):
    metadata = pod["metadata"]
    return "deletionTimestamp" in metadata and metadata.get("deletionGracePeriodSeconds") == 0


class RemovalOrder:
    """Follows the pods of one instance namespace across polls."""

    def __init__(self):
        self.chart_pods = set()
        self.utils_stopped_at = None
        self.chart_stopped_at = None
        self.removed = False

    def observe(self, elapsed, pods):
        """Records one poll and returns an error if a chart pod stopped first."""
        utils = next((p for p in pods if p["metadata"]["name"] == UTILS_POD), None)
        charts = {p["metadata"]["name"]: p for p in pods if is_chart_pod(p)}
        stopping = sorted(name for name, pod in charts.items() if "deletionTimestamp" in pod["metadata"])
        stopping += sorted(self.chart_pods - charts.keys())
        self.chart_pods |= charts.keys()
        utils_running = utils is not None and not has_stopped(utils)
        if stopping and utils_running:
            return f"chart pods {', '.join(stopping)} were asked to stop while the utils pod was running"
        if not utils_running and self.utils_stopped_at is None:
            self.utils_stopped_at = elapsed
        if stopping and self.chart_stopped_at is None:
            self.chart_stopped_at = elapsed
        self.removed = utils is None and not charts
        return None


def kubectl_pods(context, *args):
    result = subprocess.run(["kubectl", "--context", context, "get", "pods", *args, "-o", "json"],
                            capture_output=True, text=True, check=False)
    if result.returncode != 0:
        print(f"kubectl get pods failed: {result.stderr.strip()}", file=sys.stderr)
        return None
    return json.loads(result.stdout)["items"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--function-id", required=True)
    parser.add_argument("--timeout", type=float, required=True, help="seconds to wait for the removal")
    parser.add_argument("--interval", type=float, default=0.5, help="seconds between polls")
    parser.add_argument("removal", nargs="+", help="the removal command, after --")
    args = parser.parse_args()

    utils = [p for p in kubectl_pods(args.context, "--all-namespaces", "--selector", f"function-id={args.function_id}") or []
             if p["metadata"]["name"] == UTILS_POD]
    if len(utils) != 1:
        sys.exit(f"want one utils pod for function {args.function_id}, found {len(utils)}")
    namespace = utils[0]["metadata"]["namespace"]
    order = RemovalOrder()
    pods = kubectl_pods(args.context, "--namespace", namespace)
    if pods is None or order.observe(0, pods) or order.utils_stopped_at is not None or not order.chart_pods:
        sys.exit(f"want a running utils pod and chart pods in {namespace} before the removal")

    start = time.monotonic()
    removal = subprocess.run(args.removal, check=False)
    if removal.returncode != 0:
        sys.exit(f"removal command failed with exit code {removal.returncode}")
    while not order.removed:
        elapsed = time.monotonic() - start
        if elapsed > args.timeout:
            sys.exit(f"the instance in {namespace} was not removed within {args.timeout:g}s")
        time.sleep(args.interval)
        pods = kubectl_pods(args.context, "--namespace", namespace)
        error = pods is not None and order.observe(time.monotonic() - start, pods)
        if error:
            sys.exit(error)

    print(f"utils pod in {namespace} stopped by +{order.utils_stopped_at:.1f}s, "
          f"chart pods {', '.join(sorted(order.chart_pods))} from +{order.chart_stopped_at:.1f}s")
    print("removal order: the utils pod stopped before the chart pods")


if __name__ == "__main__":
    main()
