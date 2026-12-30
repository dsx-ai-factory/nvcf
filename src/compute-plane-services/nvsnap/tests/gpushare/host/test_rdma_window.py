#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""Exercise the hardware run's counter checks without an RDMA device."""

from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "k8s"))
import rdma_window as window  # noqa: E402


class RdmaWindow(unittest.TestCase):
    def measure(self, readings, ports=("mlx5_0/1",), minimum=0):
        with patch.object(window.time, "sleep"), patch.object(window.time, "monotonic", side_effect=(0, 1, 3, 4)), \
                patch.object(Path, "read_text", side_effect=map(str, readings)):
            return window.measure(ports, "xmit", 1, 4, minimum)

    def test_aggregate_bytes_over_measured_time(self):
        # Second window took twice as long. Both rails contribute.
        report = self.measure([0, 0, 10**9, 10**9, 2*10**9, 2*10**9, 4*10**9, 4*10**9],
                              ("mlx5_0/1", "mlx5_1/1"), 64)
        self.assertEqual(report["gbps"], [64, 32, 128])
        self.assertEqual(report["median_gbps"], 64)
        self.assertTrue(report["passed"])

    def test_traffic_below_declared_minimum_fails(self):
        self.assertFalse(self.measure([0, 10**9, 2*10**9, 3*10**9], minimum=33)["passed"])

    def test_traffic_on_one_port_cannot_hide_an_idle_or_reset_peer(self):
        for last in (3, 4):
            with self.subTest(last=last), self.assertRaises(ValueError):
                self.measure([0, 2, 1, 3, 2, 4, 3, last], ("mlx5_0/1", "mlx5_1/1"))

    def test_no_double_counting_or_empty_sample(self):
        for ports in ((), ("mlx5_0/1", "mlx5_0/1"), ("../mlx5_0/1",)):
            with self.subTest(ports=ports), self.assertRaises(ValueError):
                self.measure([], ports)


if __name__ == "__main__":
    unittest.main()
