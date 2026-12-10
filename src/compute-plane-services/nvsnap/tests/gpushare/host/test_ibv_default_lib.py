#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""The webhook's default verbs library never replaces the workload's own.

A pod's env replaces a variable its image sets, and admission cannot read
the image's. So the webhook names libnvsnap_ibv.so in NVSNAP_IBV_LIB, and
libnvsnap_gpushare.so (preloaded) makes it NCCL_IBVERBS_LIB before main,
only in a process that has no NCCL_IBVERBS_LIB. A process whose image sets
one keeps it: NCCL keeps its transport, and the capture preflight refuses
a process whose NCCL then holds RDMA outside libnvsnap_ibv.

The test preloads the library into a probe that prints the variable as
main() sees it, and into a shell (an interpreter that copies the
environment at startup, as Python does), and checks that

  * NVSNAP_IBV_LIB becomes NCCL_IBVERBS_LIB where the process has none,
    and a child the process starts inherits it;
  * a value the process has, empty included, is kept;
  * without NVSNAP_IBV_LIB, or with it empty, nothing is set;
  * a library the program links, whose constructor ld.so runs before
    gpushare's, sees the process's own value; it does not see the default
    (a documented limit, docs/design/GPUSHARE.md: the default is set in
    gpushare's constructor), so that case is an expected failure.

Run: python3 -I tests/gpushare/host/test_ibv_default_lib.py
(CUDA_INC names the directory with cuda.h; default /usr/local/cuda/include.)
"""

import os
import shutil
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from test_mx_host import CUDA_INC, SRC  # noqa: E402

PROBE = r"""
#include <stdio.h>
#include <stdlib.h>
int main(void)
{
    const char *v = getenv("NCCL_IBVERBS_LIB");
    printf("%s", v ? (*v ? v : "<empty>") : "<unset>");
    return 0;
}
"""

# A library the program links (DT_NEEDED) whose constructor looks NCCL's
# verbs library up, as a dependency that initializes NCCL's provider lookup
# at load would. ld.so runs it before the constructors of LD_PRELOAD objects
# that do not depend on it, gpushare's included: priorities
# (constructor(101)) order constructors only within one object.
DEP = r"""
#include <stdlib.h>
const char *dep_seen = "<not run>";
__attribute__((constructor)) static void dep_init(void)
{
    const char *v = getenv("NCCL_IBVERBS_LIB");
    dep_seen = v ? (*v ? v : "<empty>") : "<unset>";
}
"""

DEP_PROBE = r"""
#include <stdio.h>
extern const char *dep_seen;
int main(void)
{
    printf("%s", dep_seen);
    return 0;
}
"""

OURS = "/nvsnap/libnvsnap_ibv.so"
IMAGES = "/opt/vendor/lib/libibverbs.so.1"


class IBVDefaultLib(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not shutil.which("gcc") or not os.path.exists(os.path.join(CUDA_INC, "cuda.h")):
            raise unittest.SkipTest("needs gcc and cuda.h (CUDA_INC)")
        cls.tmp = tempfile.mkdtemp()
        t = cls.tmp
        with open(os.path.join(t, "probe.c"), "w") as f:
            f.write(PROBE)
        subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-o", os.path.join(t, "probe"),
                        os.path.join(t, "probe.c")], check=True)
        with open(os.path.join(t, "dep.c"), "w") as f:
            f.write(DEP)
        with open(os.path.join(t, "dep_probe.c"), "w") as f:
            f.write(DEP_PROBE)
        subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-shared", "-fPIC", "-o",
                        os.path.join(t, "libdep.so"), os.path.join(t, "dep.c")], check=True)
        subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-o", os.path.join(t, "dep_probe"),
                        os.path.join(t, "dep_probe.c"), "-L" + t, "-ldep", "-Wl,-rpath," + t], check=True)
        cls.lib = os.path.join(t, "libnvsnap_gpushare.so")
        subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-I", SRC, "-I", CUDA_INC,
                        "-fpatchable-function-entry=4", "-shared", "-fPIC", "-o", cls.lib,
                        os.path.join(SRC, "gpushare.c"), "-ldl", "-lpthread"], check=True)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def run_with(self, argv, **env):
        e = {k: v for k, v in os.environ.items() if k not in ("NCCL_IBVERBS_LIB", "NVSNAP_IBV_LIB")}
        e["LD_PRELOAD"] = self.lib
        e.update(env)
        r = subprocess.run(argv, env=e, capture_output=True, text=True, timeout=30)
        self.assertEqual(r.returncode, 0, r.stderr)
        return r.stdout

    def probe(self, **env):
        return self.run_with([os.path.join(self.tmp, "probe")], **env)

    def shell(self, **env):
        # The shell's own view, then a child's.
        return self.run_with(["/bin/sh", "-c", 'printf "%s|" "${NCCL_IBVERBS_LIB-<unset>}"; exec "$0"',
                              os.path.join(self.tmp, "probe")], **env)

    def test_sets_ours_where_the_process_has_none(self):
        self.assertEqual(self.probe(NVSNAP_IBV_LIB=OURS), OURS)
        self.assertEqual(self.shell(NVSNAP_IBV_LIB=OURS), OURS + "|" + OURS)

    def test_keeps_the_images_own(self):
        self.assertEqual(self.probe(NVSNAP_IBV_LIB=OURS, NCCL_IBVERBS_LIB=IMAGES), IMAGES)
        self.assertEqual(self.shell(NVSNAP_IBV_LIB=OURS, NCCL_IBVERBS_LIB=IMAGES), IMAGES + "|" + IMAGES)
        self.assertEqual(self.probe(NVSNAP_IBV_LIB=OURS, NCCL_IBVERBS_LIB=""), "<empty>")

    def dep_probe(self, **env):
        return self.run_with([os.path.join(self.tmp, "dep_probe")], **env)

    # Documented limit (docs/design/GPUSHARE.md, "Later: the default before
    # every constructor"): ld.so runs a linked library's constructor before
    # gpushare's, where the default is set. Expected to fail until then.
    @unittest.expectedFailure
    def test_a_dependency_constructor_sees_the_default(self):
        # The probe's own dependency reads the variable in its constructor,
        # which ld.so runs before gpushare's: it must already see ours.
        self.assertEqual(self.dep_probe(NVSNAP_IBV_LIB=OURS), OURS)

    def test_a_dependency_constructor_sees_the_images_own(self):
        self.assertEqual(self.dep_probe(NVSNAP_IBV_LIB=OURS, NCCL_IBVERBS_LIB=IMAGES), IMAGES)
        self.assertEqual(self.dep_probe(NVSNAP_IBV_LIB=OURS, NCCL_IBVERBS_LIB=""), "<empty>")
        self.assertEqual(self.dep_probe(), "<unset>")

    def test_nothing_without_ours(self):
        self.assertEqual(self.probe(), "<unset>")
        self.assertEqual(self.probe(NVSNAP_IBV_LIB=""), "<unset>")
        self.assertEqual(self.probe(NCCL_IBVERBS_LIB=IMAGES), IMAGES)


if __name__ == "__main__":
    unittest.main()
