#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""NCCL net plugins that link libibverbs open their devices through
libnvsnap_ibv; RDMA left outside it is refused by name.

An NCCL net plugin (an object exporting ncclNetPlugin_v*, ncclCollNetPlugin_v*
or ncclGinPlugin_v*) that links libibverbs gets the system's verbs from
ld.so, not libnvsnap_ibv: its devices stay open and "quiesce" refused the
capture without saying whose they were.

No NIC and no root: a fake libibverbs opens IBDIR/uverbsN (a plain file
standing for /dev/infiniband's) as a context's command file and a timerfd
as its event file; the real libnvsnap_ibv (nvsnap_ibv.c) loads it as the
real verbs (NVSNAP_IBV_REAL_LIB). A fake NCCL dlopens a plugin and looks up
its entry with dlsym, then the plugin's init opens N devices. A probe
program built around gpushare.c (exported with -rdynamic, as the preloaded
library is) then runs "quiesce". The test checks that

  * a plugin linking libibverbs, lazily bound or with full RELRO (calls,
    and a function address in read-only data), opens its devices through
    libnvsnap_ibv: "quiesce" passes, and closing them closes them there;
    so does one that also imports ibv_create_ah and ibv_destroy_ah;
  * so does a plugin found as ncclGinPlugin_v* or ncclCollNetPlugin_v*;
  * 40 devices (80 files, more than the 64 the check used to hold) are
    still all left out as NCCL's;
  * a plugin importing a verbs function libnvsnap_ibv does not provide, or
    anything from another library linking libibverbs (a provider's direct
    verbs), is left on the system's verbs, and the refusal names it and
    the function;
  * so is any plugin when NCCL_IBVERBS_LIB does not name libnvsnap_ibv;
  * an object that links libibverbs but is no net plugin is left alone,
    and the refusal names it as the files' opener.

Run: python3 -I tests/gpushare/host/test_net_plugin.py
(IBV_INC names the directory with infiniband/verbs.h; default /usr/include.
CUDA_INC names the one with cuda.h; default /usr/local/cuda/include.)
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
from test_rdma_nccl import STUB, rdma_defines  # noqa: E402

IBV_INC = os.environ.get("IBV_INC", "/usr/include")
NDEVS = 48

FAKE = r"""
#include <fcntl.h>
#include <infiniband/verbs.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/timerfd.h>
#include <unistd.h>

static struct ibv_device devs[%(n)d];
static struct ibv_device *list[%(n)d + 1];
struct ibv_device **(ibv_get_device_list)(int *n)
{
    for (int i = 0; i < %(n)d; i++) {
        snprintf(devs[i].name, sizeof(devs[i].name), "fake%%d", i);
        list[i] = &devs[i];
    }
    if (n) *n = %(n)d;
    return list;
}
void ibv_free_device_list(struct ibv_device **l) { (void)l; }
const char *ibv_get_device_name(struct ibv_device *d) { return d->name; }
struct ibv_context *ibv_open_device(struct ibv_device *d)
{
    char p[512];
    struct ibv_context *c = calloc(1, sizeof(*c));
    snprintf(p, sizeof(p), "%%s/uverbs%%d", getenv("IBDIR"), (int)(d - devs));
    c->device = d;
    c->cmd_fd = open(p, O_RDWR | O_CLOEXEC);
    c->async_fd = timerfd_create(CLOCK_MONOTONIC, TFD_CLOEXEC);
    c->num_comp_vectors = 1;
    return c;
}
int ibv_close_device(struct ibv_context *c)
{
    close(c->cmd_fd);
    close(c->async_fd);
    free(c);
    return 0;
}
struct ibv_comp_channel *ibv_create_comp_channel(struct ibv_context *c) { (void)c; return NULL; }
struct ibv_ah *ibv_create_ah(struct ibv_pd *pd, struct ibv_ah_attr *a) { (void)pd; (void)a; return NULL; }
int ibv_destroy_ah(struct ibv_ah *h) { (void)h; return 0; }
""" % {"n": NDEVS}

# A provider's direct verbs (as libmlx5's mlx5dv_*): a library of its own
# that links libibverbs.
PROVIDER = r"""
#include <infiniband/verbs.h>
int fakedv_query_device(struct ibv_context *c) { return c ? ibv_close_device(c) : 0; }
"""
PROVIDER_MAP = "FAKEDV_1.0 { global: fakedv_query_device; local: *; };\n"

FAKE_MAP = r"""
IBVERBS_1.1 {
  global:
    ibv_get_device_list; ibv_free_device_list; ibv_get_device_name; ibv_open_device;
    ibv_close_device; ibv_create_comp_channel; ibv_create_ah; ibv_destroy_ah;
  local: *;
};
"""

# A net plugin (or, with another ENTRY, any object) linking libibverbs.
# Its close goes through a function address kept in read-only data, as a
# table of operations would.
PLUGIN = r"""
#include <infiniband/verbs.h>
#include <stdlib.h>

static struct ibv_context *ctx[128];
static int nctx;
static int (*const closer)(struct ibv_context *) = ibv_close_device;

static int init(int ndev)
{
    int n;
    struct ibv_device **l = ibv_get_device_list(&n);
    if (!l) return -1;
    for (int i = 0; i < n && i < ndev; i++)
        if (!(ctx[nctx++] = ibv_open_device(l[i]))) return -2;
    ibv_free_device_list(l);
#ifdef UNSUPPORTED
    if (getenv("NEVER_SET_HERE")) ibv_create_comp_channel(ctx[0]);
#endif
#ifdef AH
    if (getenv("NEVER_SET_HERE")) ibv_destroy_ah(ibv_create_ah(NULL, NULL));
#endif
#ifdef PROVIDER
    int fakedv_query_device(struct ibv_context *);
    if (getenv("NEVER_SET_HERE")) fakedv_query_device(ctx[0]);
#endif
    return nctx;
}
static int fini(void)
{
    while (nctx) closer(ctx[--nctx]);
    return 0;
}
struct plugin { const char *name; int (*init)(int); int (*fini)(void); };
const struct plugin ENTRY = { "fake", init, fini };
"""

# NCCL's loading of a plugin: dlopen, then dlsym of its entry.
NCCL = r"""
#include <dlfcn.h>
#include <stddef.h>
int ncclGetVersion(int *v) { *v = 23000; return 0; }
void *nccl_load(const char *path, const char *sym)
{
    void *h = dlopen(path, RTLD_NOW | RTLD_LOCAL);
    return h ? dlsym(h, sym) : NULL;
}
"""

PROBE = r"""
#include "gpushare.c"

struct plugin { const char *name; int (*init)(int); int (*fini)(void); };

int main(int argc, char **argv)
{
    if (argc != 5) return 2;
    void *nccl = dlopen(argv[1], RTLD_NOW | RTLD_LOCAL);
    void *(*load)(const char *, const char *) = nccl ? (void *(*)(const char *, const char *))dlsym(nccl, "nccl_load") : NULL;
    if (!load) { printf("error=%s\n", dlerror()); return 3; }
    const struct plugin *p = load(argv[2], argv[3]);
    if (!p) { printf("error=%s\n", dlerror()); return 4; }
    printf("opened=%d\n", p->init(atoi(argv[4])));
    void *ib = dlopen("libnvsnap_ibv.so", RTLD_NOW | RTLD_NOLOAD);
    int (*count)(void) = ib ? (int (*)(void))dlsym(ib, "nvsnap_ibv_count") : NULL;
    printf("ibv_count=%d\n", count ? count() : -1);
    int o = -1, m = -1;
    int scanned = rdma_files(&o, &m, 1) == 0;
    printf("scanned=%d\nopen=%d\n", scanned, o);
    char rep[GPUSHARE_REPLY_MAX];
    do_quiesce(rep, sizeof(rep));
    printf("quiesce_ok=%d\nreply=%s\n", !strcmp(rep, "ok quiesced"), rep);
    gate_open();
    ibv_unfence();
    p->fini();
    printf("ibv_count_after=%d\n", count ? count() : -1);
    scanned = rdma_files(&o, &m, 1) == 0;
    printf("scanned_after=%d\nopen_after=%d\n", scanned, o);
    return 0;
}
"""


class NetPlugin(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not shutil.which("gcc") or not os.path.exists(os.path.join(IBV_INC, "infiniband/verbs.h")) or \
                not os.path.exists(os.path.join(CUDA_INC, "cuda.h")):
            raise unittest.SkipTest("needs gcc, infiniband/verbs.h (IBV_INC) and cuda.h (CUDA_INC)")
        cls.tmp = t = tempfile.mkdtemp()
        cls.ib = os.path.join(t, "ib")
        os.mkdir(cls.ib)
        for i in range(NDEVS):
            with open(os.path.join(cls.ib, "uverbs%d" % i), "wb") as f:
                f.write(b"\0" * 4096)
        for name, text in (("fake.c", FAKE), ("fake.map", FAKE_MAP), ("plugin.c", PLUGIN), ("nccl.c", NCCL),
                           ("probe.c", PROBE), ("stub.c", STUB), ("dv.c", PROVIDER), ("dv.map", PROVIDER_MAP)):
            with open(os.path.join(t, name), "w") as f:
                f.write(text)
        fake_dir = os.path.join(t, "verbs")
        os.mkdir(fake_dir)

        def cc(*args):
            subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-I", IBV_INC, "-I", SRC, "-I", CUDA_INC,
                            *args], check=True)
        cls.fake = os.path.join(fake_dir, "libibverbs.so.1")
        cc("-shared", "-fPIC", "-Wl,-soname,libibverbs.so.1", "-Wl,--version-script=" + os.path.join(t, "fake.map"),
           "-o", cls.fake, os.path.join(t, "fake.c"))
        cls.ibv = os.path.join(t, "libnvsnap_ibv.so")
        cc("-fPIC", "-shared", "-fvisibility=hidden", "-Wl,--version-script=" + os.path.join(SRC, "nvsnap_ibv.map"),
           "-Wl,-soname,libnvsnap_ibv.so", "-o", cls.ibv, os.path.join(SRC, "nvsnap_ibv.c"), "-ldl", "-lpthread")
        cls.nccl = os.path.join(t, "libnccl.so")
        cc("-shared", "-fPIC", "-o", cls.nccl, os.path.join(t, "nccl.c"), "-ldl")
        link = ["-L" + fake_dir, "-l:libibverbs.so.1", "-Wl,-rpath," + fake_dir]
        cc("-shared", "-fPIC", "-Wl,-soname,libfakedv.so.1", "-Wl,--version-script=" + os.path.join(t, "dv.map"),
           "-o", os.path.join(fake_dir, "libfakedv.so.1"), os.path.join(t, "dv.c"), *link)
        cls.plugins = {}
        for name, flags in (("now", ["-DENTRY=ncclNetPlugin_v12", "-Wl,-z,relro", "-Wl,-z,now"]),
                            ("lazy", ["-DENTRY=ncclNetPlugin_v12", "-Wl,-z,lazy"]),
                            ("ah", ["-DENTRY=ncclNetPlugin_v12", "-DAH", "-Wl,-z,relro", "-Wl,-z,now"]),
                            ("gin", ["-DENTRY=ncclGinPlugin_v14", "-Wl,-z,relro", "-Wl,-z,now"]),
                            ("collnet", ["-DENTRY=ncclCollNetPlugin_v10"]),
                            ("unsupported", ["-DENTRY=ncclNetPlugin_v12", "-DUNSUPPORTED"]),
                            ("provider", ["-DENTRY=ncclNetPlugin_v12", "-DPROVIDER", "-l:libfakedv.so.1"]),
                            ("user", ["-DENTRY=verbsUserApi"])):
            out = os.path.join(t, "libnccl-net-%s.so" % name)
            libs = [f for f in flags if f.startswith("-l")]
            cc("-shared", "-fPIC", *[f for f in flags if f not in libs], "-o", out, os.path.join(t, "plugin.c"),
               *libs, *link)
            cls.plugins[name] = out
        cc("-shared", "-fPIC", "-o", os.path.join(t, "libcuda.so.1"), os.path.join(t, "stub.c"))
        cc("-Wno-unused-function", "-rdynamic", *rdma_defines(cls.ib), "-o", os.path.join(t, "probe"),
           os.path.join(t, "probe.c"), os.path.join(t, "libcuda.so.1"), "-Wl,-rpath," + t, "-ldl", "-lpthread")
        cls.env = dict(os.environ, LD_LIBRARY_PATH=t, IBDIR=cls.ib, NCCL_IBVERBS_LIB=cls.ibv,
                       NVSNAP_IBV_REAL_LIB=cls.fake)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def probe(self, plugin, entry="ncclNetPlugin_v12", ndev=4, unset=()):
        env = {k: v for k, v in self.env.items() if k not in unset}
        p = subprocess.run([os.path.join(self.tmp, "probe"), self.nccl, self.plugins[plugin], entry, str(ndev)],
                           capture_output=True, text=True, timeout=120, env=env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        out = dict(l.split("=", 1) for l in p.stdout.splitlines() if "=" in l)
        out["stderr"] = p.stderr
        return out

    def assert_adopted(self, out, ndev):
        self.assertEqual(out["opened"], str(ndev), out)
        self.assertEqual(out["ibv_count"], str(ndev), "the plugin's devices are not libnvsnap_ibv's: %s" % out)
        self.assertEqual((out["scanned"], out["open"]), ("1", "0"), out)
        self.assertEqual(out["quiesce_ok"], "1", out)
        self.assertEqual((out["ibv_count_after"], out["scanned_after"], out["open_after"]), ("0", "1", "0"), out)

    def test_plugin_with_full_relro_opens_through_libnvsnap_ibv(self):
        self.assert_adopted(self.probe("now"), 4)

    def test_lazily_bound_plugin_opens_through_libnvsnap_ibv(self):
        self.assert_adopted(self.probe("lazy"), 4)

    def test_plugin_importing_address_handles_opens_through_libnvsnap_ibv(self):
        # ibv_create_ah and ibv_destroy_ah, as the HPC-X Spectrum-X plugin
        # imports them: libnvsnap_ibv provides both.
        out = self.probe("ah")
        self.assert_adopted(out, 4)
        self.assertIn("6 verbs slot(s) through libnvsnap_ibv", out["stderr"])

    def test_gin_and_collnet_entries_are_plugins(self):
        self.assert_adopted(self.probe("gin", entry="ncclGinPlugin_v14", ndev=2), 2)
        self.assert_adopted(self.probe("collnet", entry="ncclCollNetPlugin_v10", ndev=2), 2)

    def test_tens_of_nics_are_all_left_out(self):
        self.assert_adopted(self.probe("now", ndev=40), 40)

    def test_plugin_importing_what_libnvsnap_ibv_lacks_is_refused_by_name(self):
        out = self.probe("unsupported", ndev=4)
        self.assertEqual(out["opened"], "4", out)
        self.assertEqual(out["ibv_count"], "-1", "a plugin libnvsnap_ibv cannot serve was adopted: %s" % out)
        self.assertEqual((out["open"], out["quiesce_ok"]), ("8", "0"), out)
        self.assertIn("8 opened by %s" % self.plugins["unsupported"], out["reply"])
        self.assertIn("ibv_create_comp_channel@IBVERBS_1.1, which libnvsnap_ibv does not provide", out["reply"])
        self.assertEqual(out["open_after"], "0", "closing through the system's verbs failed: %s" % out)

    def test_plugin_using_a_providers_direct_verbs_is_refused_by_name(self):
        out = self.probe("provider", ndev=2)
        self.assertEqual((out["opened"], out["ibv_count"], out["open"], out["quiesce_ok"]), ("2", "-1", "4", "0"), out)
        self.assertIn("4 opened by %s, an NCCL net plugin left on the system's verbs: it imports fakedv_query_device "
                      "from libfakedv.so.1" % self.plugins["provider"], out["reply"])

    def test_plugin_without_nvsnap_ibv_is_refused_by_name(self):
        out = self.probe("now", unset=("NCCL_IBVERBS_LIB",))
        self.assertEqual((out["opened"], out["open"], out["quiesce_ok"]), ("4", "8", "0"), out)
        self.assertIn("8 opened by %s, an NCCL net plugin left on the system's verbs: NCCL_IBVERBS_LIB does not "
                      "name libnvsnap_ibv.so" % self.plugins["now"], out["reply"])

    def test_object_that_is_no_plugin_is_left_alone_and_named(self):
        out = self.probe("user", entry="verbsUserApi", ndev=3)
        self.assertEqual((out["opened"], out["ibv_count"], out["open"]), ("3", "-1", "6"), out)
        self.assertEqual(out["quiesce_ok"], "0", out)
        self.assertIn("outside NCCL's verbs library (6 opened by %s)" % self.plugins["user"], out["reply"])
        self.assertNotIn("net plugin", out["reply"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
