#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""A process using UCX's GPU-device API is refused at "quiesce", and says why.

ucp_device_{local,remote}_mem_list_create hand GPU kernels NIC handles; no
release can take those back, so a capture must refuse while a list is live.
NIXL calls them from its UCX plugin, which it loads RTLD_LOCAL with its own
UCX copy: the library counts the lists and passes each call on to the
caller's UCX.

No GPU and no UCX: a stub libucp defines the three calls, a plugin linked
against it is dlopen'ed RTLD_LOCAL by a worker with the library preloaded,
and the test talks to the worker's control socket. It checks that

  * with a device memory list live, "quiesce" is refused with the reason;
  * once every list is released, "quiesce" passes;
  * the calls reach the plugin's own UCX (the stub counts them).

Run: python3 -I tests/gpushare/host/test_ucx_device.py
(CUDA_INC names the directory with cuda.h; default /usr/local/cuda/include.)
"""

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from test_rdma_nccl import CUDA_INC, SRC, STUB  # noqa: E402

UCP = r"""
#include <stdlib.h>
int stub_live;  /* lists this UCX has handed out and not released */
int ucp_device_local_mem_list_create(const void *params, void **h) { (void)params; *h = malloc(1); stub_live++; return 0; }
int ucp_device_remote_mem_list_create(const void *params, void **h) { (void)params; *h = malloc(1); stub_live++; return 0; }
void ucp_device_mem_list_release(void *h) { free(h); stub_live--; }
"""

PLUGIN = r"""
int ucp_device_local_mem_list_create(const void *params, void **h);
int ucp_device_remote_mem_list_create(const void *params, void **h);
void ucp_device_mem_list_release(void *h);
static void *lists[2];
int plugin_create(void) { return ucp_device_local_mem_list_create(0, &lists[0]) | ucp_device_remote_mem_list_create(0, &lists[1]); }
void plugin_release(void) { ucp_device_mem_list_release(lists[0]); ucp_device_mem_list_release(lists[1]); }
"""

# Loads the plugin RTLD_LOCAL, as NIXL loads its UCX plugin; "c" creates two
# lists, "r" releases them; each answers with the stub UCX's live count.
WORKER = r"""
#include <dlfcn.h>
#include <stdio.h>
int main(int argc, char **argv)
{
    (void)argc;
    void *pl = dlopen(argv[1], RTLD_NOW | RTLD_LOCAL);
    if (!pl) { printf("no plugin: %s\n", dlerror()); return 1; }
    int (*create)(void) = (int (*)(void))dlsym(pl, "plugin_create");
    void (*release)(void) = (void (*)(void))dlsym(pl, "plugin_release");
    void *ucp = dlopen("libucp-stub.so", RTLD_NOW | RTLD_NOLOAD);
    int *live = ucp ? (int *)dlsym(ucp, "stub_live") : NULL;
    printf("ready\n");
    fflush(stdout);
    char c;
    while (scanf(" %c", &c) == 1) {
        int r = 0;
        if (c == 'c') r = create();
        else if (c == 'r') release();
        printf("r=%d live=%d\n", r, live ? *live : -1);
        fflush(stdout);
    }
    return 0;
}
"""


class UcxDevice(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not shutil.which("gcc") or not os.path.exists(os.path.join(CUDA_INC, "cuda.h")):
            raise unittest.SkipTest("needs gcc and cuda.h (CUDA_INC)")
        cls.tmp = t = tempfile.mkdtemp()

        def cc(*args):
            subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-I", SRC, "-I", CUDA_INC, *args], check=True)
        for name, text in (("stub.c", STUB), ("ucp.c", UCP), ("plugin.c", PLUGIN), ("worker.c", WORKER)):
            with open(os.path.join(t, name), "w") as f:
                f.write(text)
        cc("-shared", "-fPIC", "-o", os.path.join(t, "libcuda.so.1"), os.path.join(t, "stub.c"))
        cc("-shared", "-fPIC", "-Wl,-soname,libucp-stub.so", "-o", os.path.join(t, "libucp-stub.so"),
           os.path.join(t, "ucp.c"))
        cc("-shared", "-fPIC", "-o", os.path.join(t, "plugin.so"), os.path.join(t, "plugin.c"),
           "-L" + t, "-l:libucp-stub.so", "-Wl,-rpath," + t)
        cc("-o", os.path.join(t, "worker"), os.path.join(t, "worker.c"), "-ldl")
        cc("-fpatchable-function-entry=4", "-shared", "-fPIC", "-o", os.path.join(t, "libnvsnap_gpushare.so"),
           os.path.join(SRC, "gpushare.c"), "-ldl", "-lpthread")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def setUp(self):
        env = dict(os.environ, LD_LIBRARY_PATH=self.tmp,
                   LD_PRELOAD=os.path.join(self.tmp, "libnvsnap_gpushare.so"))
        self.w = subprocess.Popen([os.path.join(self.tmp, "worker"), os.path.join(self.tmp, "plugin.so")], env=env,
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self.addCleanup(self.w.wait)
        self.addCleanup(self.w.kill)
        self.addCleanup(self.w.stdin.close)
        self.addCleanup(self.w.stdout.close)
        self.assertEqual(self.w.stdout.readline().strip(), "ready")

    def worker(self, c):
        self.w.stdin.write(c + "\n")
        self.w.stdin.flush()
        return self.w.stdout.readline().strip()

    def ctl(self, cmd):
        s = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        s.settimeout(30)
        s.connect("\0nvsnap-gpushare.%d" % self.w.pid)
        s.send(cmd.encode() + b"\0")
        rep = s.recv(4096).rstrip(b"\0").decode()
        s.close()
        return rep

    def test_a_live_device_list_refuses_quiesce(self):
        self.assertEqual(self.worker("c"), "r=0 live=2")  # reached the plugin's own UCX
        rep = self.ctl("quiesce")
        self.assertEqual(rep, "err UCX's GPU-device API is in use (2 device memory list(s)): GPU kernels hold NIC "
                              "handles that no release can take back")

    def test_released_lists_let_quiesce_pass(self):
        self.assertEqual(self.worker("c"), "r=0 live=2")
        self.assertEqual(self.worker("r"), "r=0 live=0")
        self.assertEqual(self.ctl("quiesce"), "ok quiesced")
        self.assertTrue(self.ctl("resume").startswith("ok"))


if __name__ == "__main__":
    unittest.main()
