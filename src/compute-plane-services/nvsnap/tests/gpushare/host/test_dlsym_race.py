#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""dlsym never finds the library's real dlsym unset while it is resolved.

The library exports dlsym, which calls the next one (glibc's). It finds
that one with dlvsym: at GLIBC_2.34 first, then at the version older
glibc has. If each first user stored every attempt in the one shared
pointer, then on glibc before 2.34 the first attempt would set it to NULL
for a moment. The first pause is such a first user (its RDMA check looks
for libnvsnap_ibv), and an application thread calling dlsym at that time
would call NULL and crash, with or without ModelExpress or NCCL.

No GPU and no old glibc: a probe includes the library with dlvsym wrapped
to act as glibc before 2.34 (no GLIBC_2.34 version of dlsym), and to wait
2 ms before each other lookup to widen the window. One thread calls dlsym
in a loop while another runs the first pause's RDMA check. The test checks
that

  * with old glibc, every dlsym call in the loop returns the right symbol
    (none crashes or fails), in several runs;
  * the same with the current glibc;
  * dlsym still finds a function the first time it is called during that
    check (the loop's very first call races the resolve too).

Run: python3 -I tests/gpushare/host/test_dlsym_race.py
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
from test_dlsym_next import CUDA_INC, SRC, STUB  # noqa: E402

# Force-included before the library: dlvsym as glibc before 2.34 answers.
OLD_GLIBC = r"""
#define _GNU_SOURCE
#include <dlfcn.h>
#include <string.h>
#include <time.h>

static void *old_glibc_dlvsym(void *h, const char *name, const char *ver)
{
    if (!strcmp(ver, "GLIBC_2.34")) return NULL;
    struct timespec ts = { 0, 2000000 };
    nanosleep(&ts, NULL);
    return dlvsym(h, name, ver);
}
#define dlvsym old_glibc_dlvsym
"""

PROBE = r"""
#include "gpushare.c"

static int done, started;
static long calls, bad;

static void *loop(void *arg)
{
    (void)arg;
    __atomic_store_n(&started, 1, __ATOMIC_SEQ_CST);
    while (!__atomic_load_n(&done, __ATOMIC_SEQ_CST)) {
        if (dlsym(RTLD_DEFAULT, "setenv") != (void *)setenv) bad++;
        calls++;
    }
    return NULL;
}

int main(int argc, char **argv)
{
    /* warm: the loop's dlsym has run once before the pause; cold: the
     * loop's first call races the pause's resolve. */
    int warm = argc > 1 && !strcmp(argv[1], "warm");
    if (warm && dlsym(RTLD_DEFAULT, "setenv") != (void *)setenv) { puts("first dlsym failed"); return 2; }
    pthread_t t;
    pthread_create(&t, NULL, loop, NULL);
    if (warm) while (!__atomic_load_n(&started, __ATOMIC_SEQ_CST)) {}
    int n_open = 0, n_mapped = 0;
    int r = rdma_files(&n_open, &n_mapped, 1);  /* the first pause's RDMA check */
    /* Keep the loop going past the check's resolve. */
    struct timespec ts = { 0, 5000000 };
    nanosleep(&ts, NULL);
    __atomic_store_n(&done, 1, __ATOMIC_SEQ_CST);
    pthread_join(t, NULL);
    printf("check=%d calls_ok=%d bad=%ld\n", r, calls > 0, bad);
    return 0;
}
"""

RUNS = 5


class DlsymRace(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not shutil.which("gcc") or not os.path.exists(os.path.join(CUDA_INC, "cuda.h")):
            raise unittest.SkipTest("needs gcc and cuda.h (CUDA_INC)")
        cls.tmp = t = tempfile.mkdtemp()
        for name, text in (("stub.c", STUB), ("old_glibc.h", OLD_GLIBC), ("probe.c", PROBE)):
            with open(os.path.join(t, name), "w") as f:
                f.write(text)

        def cc(*args):
            subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-I", SRC, "-I", CUDA_INC, *args],
                           check=True)
        cc("-shared", "-fPIC", "-o", os.path.join(t, "libcuda.so.1"), os.path.join(t, "stub.c"))
        for out, extra in (("probe-old", ["-include", os.path.join(t, "old_glibc.h")]), ("probe", [])):
            cc("-Wno-unused-function", *extra, "-o", os.path.join(t, out), os.path.join(t, "probe.c"),
               os.path.join(t, "libcuda.so.1"), "-Wl,-rpath," + t, "-ldl", "-lpthread")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def probe(self, prog, mode):
        p = subprocess.run([os.path.join(self.tmp, prog), mode], capture_output=True, text=True, timeout=60)
        self.assertEqual(p.returncode, 0, "%s %s: exit %d (a dlsym call found it unset): %s"
                         % (prog, mode, p.returncode, p.stdout + p.stderr))
        out = dict(kv.split("=", 1) for kv in p.stdout.split())
        self.assertEqual((out["check"], out["calls_ok"], out["bad"]), ("0", "1", "0"), out)

    def test_old_glibc_dlsym_during_the_first_pause(self):
        for _ in range(RUNS):
            self.probe("probe-old", "warm")

    def test_old_glibc_first_dlsym_during_the_first_pause(self):
        for _ in range(RUNS):
            self.probe("probe-old", "cold")

    def test_current_glibc_dlsym_during_the_first_pause(self):
        for _ in range(RUNS):
            self.probe("probe", "warm")
            self.probe("probe", "cold")


if __name__ == "__main__":
    unittest.main()
