#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""Tests for envtest_report. Run: python3 scripts/envtest_report_test.py"""

import contextlib
import importlib.machinery
import importlib.util
import io
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
_loader = importlib.machinery.SourceFileLoader("envtest_report", os.path.join(HERE, "envtest_report"))
_spec = importlib.util.spec_from_loader("envtest_report", _loader)
report = importlib.util.module_from_spec(_spec)
_loader.exec_module(report)

PREFLIGHT = "//nvca/internal/envtest:envtest_test"
SUITE = "//nvca/internal/rbacpolicy:rbacpolicy_test"


class EnvtestReportTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()

    def write(self, name, text):
        path = os.path.join(self.dir, name)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            f.write(text)
        return path

    def target(self, label, cases, log=""):
        pkg, _, name = label.lstrip("/").partition(":")
        xml = "".join(f'<testcase name="{c}"/>' for c in cases)
        self.write(os.path.join("testlogs", pkg, name, "test.xml"), f"<testsuites><testsuite>{xml}</testsuite></testsuites>")
        if log:
            self.write(os.path.join("testlogs", pkg, name, "test.log"), log)

    def run_report(self, ran, everything, required):
        argv = ["envtest_report", "--testlogs", os.path.join(self.dir, "testlogs"), "--version", "1.34",
                "--targets-file", self.write("ran.txt", "\n".join(ran)),
                "--all-targets-file", self.write("all.txt", "\n".join(everything)),
                "--preflight", PREFLIGHT]
        for r in required:
            argv += ["--required", r]
        old, sys.argv = sys.argv, argv
        out = io.StringIO()
        try:
            with contextlib.redirect_stdout(out):
                code = report.main()
        finally:
            sys.argv = old
        return code, out.getvalue()

    def test_passes_when_required_targets_ran(self):
        self.target(PREFLIGHT, ["TestPreflight"], "envtest API server version v1.34.1")
        self.target(SUITE, ["TestGuard"])
        code, out = self.run_report([PREFLIGHT, SUITE], [PREFLIGHT, SUITE], [PREFLIGHT, SUITE])
        self.assertEqual(code, 0, out)

    def test_fails_when_a_required_target_did_not_run(self):
        self.target(PREFLIGHT, ["TestPreflight"], "envtest API server version v1.34.1")
        code, out = self.run_report([PREFLIGHT], [PREFLIGHT, SUITE], [PREFLIGHT, SUITE])
        self.assertEqual(code, 1, out)
        self.assertIn(f"{SUITE}: required target was not run", out)


if __name__ == "__main__":
    unittest.main()
