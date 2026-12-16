#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""nvsnap-gpu-suspend checkpoints through the libcuda the workload uses.

An image with CUDA's forward-compatibility libcuda (newer than the driver)
loads that one, while the tool, run with a bare environment, finds the
driver's libcuda.so.1. Asked through the driver's, a checkpoint returns
CUDA_SUCCESS but leaves the process's device mappings, which CRIU cannot
dump, and the process's state reads wrong, so a resume skips the restore
and waits for good (TRT-LLM's image on GB300, driver 610, compat 615).

No GPU: two stub libcudas tell which one answered. A workload process loads
"compat"; the tool's own search path finds "driver". The test checks that

  * the tool asks through the libcuda the pid has mapped (compat);
  * pids that use different libcudas are refused, and so is one pid that
    maps two, or a path that no longer names the file the pid maps;
  * a pid without libcuda leaves the choice to the others, and with none
    the tool loads libcuda.so.1 as before;
  * a libcuda others can write, or in a directory others can write (not
    sticky), is not loaded: the tool runs as root and the workload picks it.

Run: python3 -I tests/gpushare/host/test_pid_libcuda.py
(CUDA_INC names the directory with cuda.h; default /usr/local/cuda/include.)
"""

import os
import shutil
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.normpath(os.path.join(HERE, "../../../docker/agent/gpushare"))
CUDA_INC = os.environ.get("CUDA_INC", "/usr/local/cuda/include")

# STATE is what this stub reports for every pid: 0 RUNNING, 1 LOCKED.
STUB = r"""
typedef int CUresult;
CUresult cuInit(unsigned f) { (void)f; return 0; }
CUresult cuGetErrorName(CUresult r, const char **s) { (void)r; *s = "stub"; return 0; }
CUresult cuCheckpointProcessGetState(int pid, int *s) { (void)pid; *s = STATE; return 0; }
CUresult cuCheckpointProcessGetRestoreThreadId(int pid, int *t) { (void)pid; *t = 0; return 0; }
#define STUB_FN(n) CUresult n(void) { return 0; }
STUB_FN(cuCheckpointProcessLock)
STUB_FN(cuCheckpointProcessCheckpoint)
STUB_FN(cuCheckpointProcessRestore)
STUB_FN(cuCheckpointProcessUnlock)
"""

WORKLOAD = r"""
import ctypes, sys, time
for d in sys.argv[1:]:
    if d != "none":
        ctypes.CDLL(d + "/libcuda.so.1")
print("ready", flush=True)
time.sleep(60)
"""


class PidLibcuda(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not shutil.which("gcc") or not os.path.exists(os.path.join(CUDA_INC, "cuda.h")):
            raise unittest.SkipTest("needs gcc and cuda.h (CUDA_INC)")
        cls.tmp = tempfile.mkdtemp()

        def cc(*args):
            subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-I", SRC, "-I", CUDA_INC, *args], check=True)
        with open(os.path.join(cls.tmp, "stub.c"), "w") as f:
            f.write(STUB)
        for name, state in (("driver", 1), ("compat", 0), ("writable", 0), ("opendir", 0), ("replaced", 0)):
            os.mkdir(os.path.join(cls.tmp, name), 0o755)
            os.chmod(os.path.join(cls.tmp, name), 0o755)  # whatever the umask: the tool loads only what others cannot write
            cc("-DSTATE=%d" % state, "-shared", "-fPIC", "-o", os.path.join(cls.tmp, name, "libcuda.so.1"),
               os.path.join(cls.tmp, "stub.c"))
            os.chmod(os.path.join(cls.tmp, name, "libcuda.so.1"), 0o755)
        os.chmod(os.path.join(cls.tmp, "writable", "libcuda.so.1"), 0o777)
        os.chmod(os.path.join(cls.tmp, "opendir"), 0o777)
        cls.tool = os.path.join(cls.tmp, "nvsnap-gpu-suspend")
        cc("-o", cls.tool, os.path.join(SRC, "nvsnap-gpu-suspend.c"), "-ldl", "-lpthread")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def workload(self, *libs):
        p = subprocess.Popen([sys.executable, "-I", "-c", WORKLOAD,
                              *(os.path.join(self.tmp, lib) if lib != "none" else lib for lib in libs)],
                             stdout=subprocess.PIPE, text=True)
        self.addCleanup(p.stdout.close)
        self.addCleanup(p.wait)
        self.addCleanup(p.kill)
        self.assertEqual(p.stdout.readline().strip(), "ready")
        return p.pid

    def state(self, *pids):
        env = dict(os.environ, LD_LIBRARY_PATH=os.path.join(self.tmp, "driver"))
        return subprocess.run([self.tool, "state", *map(str, pids)], env=env, capture_output=True, text=True,
                              timeout=30)

    def test_asks_through_the_pids_libcuda(self):
        pid = self.workload("compat")
        p = self.state(pid)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("pid=%d state=RUNNING" % pid, p.stdout)

    def test_pids_with_different_libcudas_are_refused(self):
        a, b = self.workload("compat"), self.workload("driver")
        p = self.state(a, b)
        self.assertNotEqual(p.returncode, 0, p.stdout)
        self.assertIn("one checkpoint cannot serve both", p.stderr)
        self.assertNotIn("state=", p.stdout)

    def test_a_pid_that_maps_two_libcudas_is_refused(self):
        pid = self.workload("compat", "driver")
        p = self.state(pid)
        self.assertNotEqual(p.returncode, 0, p.stdout)
        self.assertIn("pid=%d maps two libcudas" % pid, p.stderr)
        self.assertNotIn("state=", p.stdout)

    def test_a_libcuda_replaced_after_it_was_mapped_is_not_loaded(self):
        pid = self.workload("replaced")
        lib = os.path.join(self.tmp, "replaced", "libcuda.so.1")
        shutil.copy(os.path.join(self.tmp, "driver", "libcuda.so.1"), lib + ".new")
        os.rename(lib + ".new", lib)  # the path now names another file
        p = self.state(pid)
        # Renamed over, the mapping reads "(deleted)"; replaced between the
        # maps read and the stat, its device and inode differ. Refused either way.
        self.assertNotEqual(p.returncode, 0, p.stdout)
        self.assertRegex(p.stderr, r"\(deleted\)|is not the file it maps there")
        self.assertNotIn("state=", p.stdout)

    def test_a_libcuda_others_can_write_is_not_loaded(self):
        pid = self.workload("writable")
        p = self.state(pid)
        self.assertNotEqual(p.returncode, 0, p.stdout)
        self.assertIn("can be written by others", p.stderr)
        self.assertNotIn("state=", p.stdout)

    def test_a_libcuda_in_a_directory_others_can_write_is_not_loaded(self):
        pid = self.workload("opendir")
        p = self.state(pid)
        self.assertNotEqual(p.returncode, 0, p.stdout)
        self.assertIn("opendir is not root's or can be written by others", p.stderr)
        self.assertNotIn("state=", p.stdout)

    def test_a_pid_without_libcuda_does_not_choose(self):
        a, b = self.workload("none"), self.workload("compat")
        p = self.state(a, b)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("pid=%d state=RUNNING" % b, p.stdout)

    def test_without_libcuda_in_any_pid_the_search_path_decides(self):
        pid = self.workload("none")
        p = self.state(pid)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("pid=%d state=LOCKED" % pid, p.stdout)


if __name__ == "__main__":
    unittest.main()
