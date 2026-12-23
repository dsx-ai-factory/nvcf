#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""Exercise the RDMA acceptance run's capture checks on temporary markers."""

import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "k8s"))
from check_rdma_capture import verify  # noqa: E402


class RdmaCapture(unittest.TestCase):
    def check(self, mode, markers, **flags):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in markers:
                (root / ("pidns-restore" + name + ".json")).write_text("{}")
            (root / "metadata.json").write_text(json.dumps({"gpushare": {"pids": [12, 34], **flags}}))
            verify(root, mode)

    def test_expected_capture(self):
        self.check("nixl", ["-nixl"], nixl=True, nixlPIDs=[34])
        self.check("mx", [""], modelExpress=True)
        self.check("plain", [""])

    def test_wrong_or_missing_marker(self):
        for markers in ([], [""], ["", "-nixl"]):
            with self.subTest(markers=markers), self.assertRaises(ValueError):
                self.check("nixl", markers, nixl=True, nixlPIDs=[12])
        with self.assertRaises(ValueError):
            self.check("plain", ["-nixl"])

    def test_metadata_must_match_the_expected_pause(self):
        for flags in ({}, {"nixl": True}, {"nixl": True, "nixlPIDs": [99]},
                      {"nixl": True, "nixlPIDs": [12, 12]}, {"nixl": True, "nixlPIDs": [False]},
                      {"nixl": True, "nixlPIDs": [34], "modelExpress": True}):
            with self.subTest(flags=flags), self.assertRaises(ValueError):
                self.check("nixl", ["-nixl"], **flags)
        with self.assertRaises(ValueError):
            self.check("mx", [""])


if __name__ == "__main__":
    unittest.main()
