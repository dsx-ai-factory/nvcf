#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""RDMA left outside libnvsnap_ibv, NCCL's GIN and a net plugin holding RDMA
are refused by name, before anything stops; and the library's recording of
who opens devices changes nothing for the caller.

An NCCL net plugin (an object exporting ncclNetPlugin_v*) that links
libibverbs gets the system's verbs from ld.so, not libnvsnap_ibv: its
devices stay open, and "quiesce" refused the capture without saying whose
they were.

No NIC and no root: a fake libibverbs opens IBDIR/uverbsN (a plain file
standing for /dev/infiniband's) as a context's command file and a timerfd
as its event file. A fake NCCL dlopens a plugin and looks up its entry with
dlsym, then the plugin's init opens N devices. A probe program built around
gpushare.c (exported with -rdynamic, as the preloaded library is) then runs
"quiesce". The test checks that

  * a plugin's devices refuse "quiesce", which names the plugin, and the
    workload's devices still work and close afterwards;
  * an object that is no plugin is named as their opener;
  * a context closed through a function pointer from dlsym (which the
    library does not see) leaves a record that is not matched to a later
    file with the same number;
  * tens of NICs of NCCL's own (libnvsnap_ibv; more files than the 64 the
    check used to hold) are all left out;
  * a program that is not NCCL, preloaded with the library, gets the same
    files and contexts as without it, at IBVERBS_1.1 and at 1.0.

Phase 0 of GIN capture (class Phase0): a stub plugin "SPCX" exporting
ncclNetPlugin_v12 and ncclGinPlugin_v14 ("SPCX_GIN", GDAKI contexts) holds
devices and DEVX-style files (signalfds stand for them), and the fake NCCL
has ncclDevCommCreate/Destroy. "quiesce" refuses GIN contexts, then a net
plugin holding RDMA, with the design's text, and never closes a gate: a
worker thread keeps running through it. A plugin with no GIN context gets
only the net message, destroyed contexts count 0, and a device
communicator without GIN connections is not refused.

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
static struct ibv_context *open_dev(struct ibv_device *d)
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
struct ibv_context *ibv_open_device(struct ibv_device *d) { return open_dev(d); }
/* IBVERBS_1.0's function, as libibverbs keeps one for old callers: marked
 * by its vector count. */
struct ibv_context *open_device_1_0(struct ibv_device *d)
{
    struct ibv_context *c = open_dev(d);
    c->num_comp_vectors = 10;
    return c;
}
__asm__(".symver open_device_1_0, ibv_open_device@IBVERBS_1.0");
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

FAKE_MAP = r"""
IBVERBS_1.0 { };
IBVERBS_1.1 {
  global:
    ibv_get_device_list; ibv_free_device_list; ibv_get_device_name; ibv_open_device;
    ibv_close_device; ibv_create_comp_channel; ibv_create_ah; ibv_destroy_ah;
  local: *;
} IBVERBS_1.0;
"""

# Not NCCL: a program linking libibverbs that opens devices at both
# versions and prints what it got, run with and without the library
# preloaded (the output must not change).
USER = r"""
#include <infiniband/verbs.h>
#include <stdio.h>
struct ibv_context *open_old(struct ibv_device *d);
__asm__(".symver open_old, ibv_open_device@IBVERBS_1.0");
int main(void)
{
    int n;
    struct ibv_device **l = ibv_get_device_list(&n);
    struct ibv_context *a = ibv_open_device(l[0]), *b = ibv_open_device(l[1]), *o = open_old(l[2]);
    printf("a=%d,%d,%d b=%d,%d,%d old=%d,%d,%d\n", a->cmd_fd, a->async_fd, a->num_comp_vectors, b->cmd_fd,
           b->async_fd, b->num_comp_vectors, o->cmd_fd, o->async_fd, o->num_comp_vectors);
    printf("close=%d,%d,%d\n", ibv_close_device(a), ibv_close_device(b), ibv_close_device(o));
    return 0;
}
"""

# A net plugin (or, with another ENTRY, any object) linking libibverbs.
# Its close goes through a function address kept in read-only data, as a
# table of operations would. STALE: it closes its first device through
# libibverbs's own function (from dlvsym: not seen), then opens another
# the same way, whose files may take the first one's numbers.
PLUGIN = r"""
#define _GNU_SOURCE
#include <dlfcn.h>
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
#ifdef STALE
    void *h = dlopen("libibverbs.so.1", RTLD_NOW | RTLD_NOLOAD);
    int (*cl)(struct ibv_context *) = h ? dlvsym(h, "ibv_close_device", "IBVERBS_1.1") : NULL;
    struct ibv_context *(*op)(struct ibv_device *) = h ? dlvsym(h, "ibv_open_device", "IBVERBS_1.1") : NULL;
    if (!cl || !op) return -3;
    cl(ctx[0]);
    if (!(ctx[0] = op(l[n - 1]))) return -4;
#endif
    ibv_free_device_list(l);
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
#include <string.h>
int ncclGetVersion(int *v) { *v = 23100; return 0; }
/* A 2.31 device communicator: NCCL_API_MAGIC, version, a number of its
 * own, its GIN connection count (reqs) at 96 and their type at 98. */
static int dc_live, dc_seq;
int ncclDevCommCreate(void *comm, const void *reqs, void *out)
{
    (void)comm;
    unsigned char *b = out;
    unsigned m = 0xcafebeefu, v = 23102;
    memset(b, 0, 248);
    memcpy(b, &m, 4);
    memcpy(b + 4, &v, 4);
    dc_seq++;
    memcpy(b + 8, &dc_seq, 4);
    b[96] = (unsigned char)*(const int *)reqs;
    b[98] = 3;
    dc_live++;
    return 0;
}
int ncclDevCommDestroy(void *comm, const void *d) { (void)comm; (void)d; dc_live--; return 0; }
int nccl_dc_live(void) { return dc_live; }
void *nccl_load(const char *path, const char *sym)
{
    void *h = dlopen(path, RTLD_NOW | RTLD_LOCAL);
    return h ? dlsym(h, sym) : NULL;
}
"""

PROBE = r"""
#include "gpushare.c"

struct plugin { const char *name; int (*init)(int); int (*fini)(void); };

static void quiesce(void)
{
    int o = -1, m = -1;
    int scanned = rdma_files(&o, &m, NULL, 1) == 0;
    printf("scanned=%d\nopen=%d\n", scanned, o);
    char rep[GPUSHARE_REPLY_MAX];
    do_quiesce(rep, sizeof(rep));
    printf("quiesce_ok=%d\nreply=%s\n", !strcmp(rep, "ok quiesced"), rep);
    gate_open();
    ibv_unfence();
}

int main(int argc, char **argv)
{
    void *ib = NULL;
    int (*count)(void) = NULL;
    if (argc == 3 && !strcmp(argv[1], "nccl")) {
        /* NCCL's own devices, through libnvsnap_ibv. */
        ib = dlopen(getenv("NCCL_IBVERBS_LIB"), RTLD_NOW | RTLD_LOCAL);
        struct ibv_device **(*list)(int *) = ib ? dlvsym(ib, "ibv_get_device_list", "IBVERBS_1.1") : NULL;
        struct ibv_context *(*op)(struct ibv_device *) = ib ? dlvsym(ib, "ibv_open_device", "IBVERBS_1.1") : NULL;
        if (!list || !op) { printf("error=%s\n", dlerror()); return 3; }
        int nd, k = 0;
        struct ibv_device **l = list(&nd);
        for (int i = 0; i < nd && i < atoi(argv[2]); i++) k += op(l[i]) != NULL;
        count = (int (*)(void))dlsym(ib, "nvsnap_ibv_count");
        printf("opened=%d\nibv_count=%d\n", k, count ? count() : -1);
        quiesce();
        return 0;
    }
    if (argc != 5) return 2;
    void *nccl = dlopen(argv[1], RTLD_NOW | RTLD_LOCAL);
    void *(*load)(const char *, const char *) = nccl ? (void *(*)(const char *, const char *))dlsym(nccl, "nccl_load") : NULL;
    if (!load) { printf("error=%s\n", dlerror()); return 3; }
    const struct plugin *p = load(argv[2], argv[3]);
    if (!p) { printf("error=%s\n", dlerror()); return 4; }
    printf("opened=%d\n", p->init(atoi(argv[4])));
    quiesce();
    printf("fini=%d\n", p->fini());
    int o = -1, m = -1;
    int scanned = rdma_files(&o, &m, NULL, 1) == 0;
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
                           ("probe.c", PROBE), ("stub.c", STUB), ("user.c", USER)):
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
        cls.nccl = os.path.join(t, "libnccl.so.2")
        cc("-shared", "-fPIC", "-Wl,-soname,libnccl.so.2", "-o", cls.nccl, os.path.join(t, "nccl.c"), "-ldl")
        link = ["-L" + fake_dir, "-l:libibverbs.so.1", "-Wl,-rpath," + fake_dir]
        cls.plugins = {}
        for name, flags in (("now", ["-DENTRY=ncclNetPlugin_v12", "-Wl,-z,relro", "-Wl,-z,now"]),
                            ("stale", ["-DENTRY=verbsUserApi", "-DSTALE"]),
                            ("user", ["-DENTRY=verbsUserApi"])):
            out = os.path.join(t, "libnccl-net-%s.so" % name)
            cc("-shared", "-fPIC", *flags, "-o", out, os.path.join(t, "plugin.c"), *link, "-ldl")
            cls.plugins[name] = out
        cc("-shared", "-fPIC", "-o", os.path.join(t, "libcuda.so.1"), os.path.join(t, "stub.c"))
        cc("-Wno-unused-function", "-rdynamic", *rdma_defines(cls.ib), "-o", os.path.join(t, "probe"),
           os.path.join(t, "probe.c"), os.path.join(t, "libcuda.so.1"), "-Wl,-rpath," + t, "-ldl", "-lpthread")
        cls.env = dict(os.environ, LD_LIBRARY_PATH=t, IBDIR=cls.ib, NCCL_IBVERBS_LIB=cls.ibv,
                       NVSNAP_IBV_REAL_LIB=cls.fake)
        cls.user = os.path.join(t, "user")
        cc("-o", cls.user, os.path.join(t, "user.c"), *link)
        # The library as the Makefile builds it (its version script).
        cls.shim = os.path.join(t, "libnvsnap_gpushare.so")
        cc("-fpatchable-function-entry=4", "-fPIC", "-shared", "-Wl,--version-script=" + os.path.join(SRC, "gpushare.map"),
           "-o", cls.shim, os.path.join(SRC, "gpushare.c"), "-ldl", "-lpthread")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def run_probe(self, *args):
        p = subprocess.run([os.path.join(self.tmp, "probe"), *args], capture_output=True, text=True, timeout=120,
                           env=self.env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        out = dict(l.split("=", 1) for l in p.stdout.splitlines() if "=" in l)
        out["stderr"] = p.stderr
        return out

    def probe(self, plugin, entry="ncclNetPlugin_v12", ndev=4):
        return self.run_probe(self.nccl, self.plugins[plugin], entry, str(ndev))

    def test_plugin_devices_are_refused_naming_the_plugin(self):
        out = self.probe("now")
        self.assertEqual((out["opened"], out["open"], out["quiesce_ok"]), ("4", "8", "0"), out)
        self.assertEqual("err NCCL net plugin fake holds RDMA (8 device file(s), 0 DEVX event file(s)): not "
                         "releasable yet", out["reply"])
        # It runs on: its devices close through the system's verbs.
        self.assertEqual((out["fini"], out["scanned_after"], out["open_after"]), ("0", "1", "0"), out)

    def test_object_that_is_no_plugin_is_named(self):
        out = self.probe("user", entry="verbsUserApi", ndev=3)
        self.assertEqual((out["opened"], out["open"], out["quiesce_ok"]), ("3", "6", "0"), out)
        self.assertIn("outside NCCL's verbs library (6 opened by %s)" % self.plugins["user"], out["reply"])

    def test_context_closed_unseen_leaves_no_wrong_name(self):
        # 4 devices opened as seen, the first closed and another opened
        # through libibverbs's own functions: its 2 files are no one's the
        # library saw, even where they took the closed one's numbers.
        out = self.probe("stale", entry="verbsUserApi")
        self.assertEqual((out["opened"], out["open"], out["quiesce_ok"]), ("4", "8", "0"), out)
        self.assertIn("(6 opened by %s; 2 by an opener this library did not see)" % self.plugins["stale"], out["reply"])

    def test_tens_of_nics_of_nccl_are_all_left_out(self):
        out = self.run_probe("nccl", "40")
        self.assertEqual((out["opened"], out["ibv_count"]), ("40", "40"), out)
        self.assertEqual((out["scanned"], out["open"], out["quiesce_ok"]), ("1", "0", "1"), out)

    def test_a_program_not_nccl_sees_the_same_verbs_with_the_library(self):
        plain = subprocess.run([self.user], capture_output=True, text=True, timeout=60, env=self.env)
        shim = subprocess.run([self.user], capture_output=True, text=True, timeout=60,
                              env=dict(self.env, LD_PRELOAD=self.shim))
        self.assertEqual(plain.returncode, 0, plain.stdout + plain.stderr)
        self.assertEqual(shim.returncode, 0, shim.stdout + shim.stderr)
        self.assertRegex(plain.stdout, r"old=\d+,\d+,10\b", "the 1.0 caller did not reach the 1.0 function")
        self.assertEqual(shim.stdout, plain.stdout, "the library changed what a caller of the verbs got")
        syms = subprocess.run(["nm", "-D", "--defined-only", self.shim], capture_output=True, text=True).stdout
        for name in ("ibv_open_device", "ibv_close_device"):
            self.assertIn("%s@@IBVERBS_1.1" % name, syms)

# Phase 0: a net plugin that is also a GIN plugin, as SPCX is. DLSYM_VERBS:
# it looks ibv_open_device up in libibverbs itself, as NCCL's IB transport
# does. Signalfds stand for its DEVX channels.
SPCX = r"""
#define _GNU_SOURCE
#include <dlfcn.h>
#include <infiniband/verbs.h>
#include <signal.h>
#include <stdlib.h>
#include <sys/signalfd.h>
#include <unistd.h>

static struct ibv_context *ctx[64];
static int nctx, devx[256], ndevx;
static int init(int ndev, int nx)
{
    struct ibv_context *(*op)(struct ibv_device *) = ibv_open_device;
#ifdef DLSYM_VERBS
    void *h = dlopen("libibverbs.so.1", RTLD_NOW | RTLD_LOCAL);
    op = h ? (struct ibv_context *(*)(struct ibv_device *))dlsym(h, "ibv_open_device") : NULL;
    if (!op) return -3;
#endif
    int n;
    struct ibv_device **l = ibv_get_device_list(&n);
    for (int i = 0; i < n && i < ndev; i++)
        if (!(ctx[nctx++] = op(l[i]))) return -2;
    sigset_t ss;
    sigemptyset(&ss);
    for (int i = 0; i < nx; i++)
        if ((devx[ndevx++] = signalfd(-1, &ss, SFD_CLOEXEC)) < 0) return -4;
    return nctx;
}
static int fini(void)
{
    while (nctx) ibv_close_device(ctx[--nctx]);
    while (ndevx) close(devx[--ndevx]);
    return 0;
}
struct net { const char *name; int (*init)(int, int); int (*fini)(void); };
const struct net ncclNetPlugin_v12 = { "SPCX", init, fini };

/* ncclNetDeviceHandle_v11_t of a GDAKI context. */
struct handle { int type, version; void *h; size_t size; int needs_proxy; };
static struct handle gdaki = { 3, 1, NULL, 0, 0 };
static int live;
static int create(void *coll, void *cfg, void **x, struct handle **dh)
{
    (void)coll;
    (void)cfg;
    *x = malloc(1);
    *dh = &gdaki;
    live++;
    return 0;
}
static int destroy(void *x)
{
    free(x);
    live--;
    return 0;
}
int spcx_live(void) { return live; }
/* ncclGin_v14_t: 17 pointers, createContext 7th, destroyContext 11th. */
const void *const ncclGinPlugin_v14[17] = { "SPCX_GIN", 0, 0, 0, 0, 0, 0, (void *)create, 0, 0, 0, (void *)destroy };
"""

# argv: nccl plugin ndev ndevx gin_contexts gin_destroyed devcomm_gin
# (-1: no device communicator) devcomm_destroyed
PROBE0 = r"""
#include "gpushare.c"

struct net { const char *name; int (*init)(int, int); int (*fini)(void); };
static long ticks;
static void *worker(void *a)
{
    (void)a;
    for (;;) {
        __atomic_add_fetch(&ticks, 1, __ATOMIC_RELAXED);
        usleep(1000);
    }
    return NULL;
}

int main(int argc, char **argv)
{
    if (argc != 9) return 2;
    void *nccl = dlopen(argv[1], RTLD_NOW | RTLD_LOCAL);
    void *(*load)(const char *, const char *) = nccl ? (void *(*)(const char *, const char *))dlsym(nccl, "nccl_load") : NULL;
    if (!load) { printf("error=%s\n", dlerror()); return 3; }
    const struct net *net = load(argv[2], "ncclNetPlugin_v12");
    void *const *gin = load(argv[2], "ncclGinPlugin_v14");
    void *ph = dlopen(argv[2], RTLD_NOW | RTLD_NOLOAD);
    int (*plugin_live)(void) = ph ? (int (*)(void))dlsym(ph, "spcx_live") : NULL;
    if (!net || !gin || !plugin_live) { printf("error=lookup\n"); return 4; }
    printf("opened=%d\n", net->init(atoi(argv[3]), atoi(argv[4])));
    int (*create)(void *, void *, void **, void **) = (int (*)(void *, void *, void **, void **))gin[7];
    int (*destroy)(void *) = (int (*)(void *))gin[11];
    void *ctx[16], *dh = NULL;
    int nc = atoi(argv[5]), nd = atoi(argv[6]), dc = atoi(argv[7]);
    for (int i = 0; i < nc; i++) if (create(NULL, NULL, &ctx[i], &dh)) return 5;
    for (int i = 0; i < nd; i++) if (destroy(ctx[i])) return 6;
    unsigned char comm[248];
    if (dc >= 0 && ncclDevCommCreate(NULL, &dc, comm)) return 7;
    if (dc >= 0 && atoi(argv[8])) {
        unsigned char copy[248];  /* destroyed through a copy, as a value type is */
        memcpy(copy, comm, sizeof(copy));
        if (ncclDevCommDestroy(NULL, copy)) return 8;
    }
    int (*dc_live)(void) = (int (*)(void))dlsym(nccl, "nccl_dc_live");
    printf("gin_table_copied=%d\nplugin_live=%d\ncounted_live=%ld\ndc_real=%d\ndc_counted=%d\n",
           (const void *)gin != real_dlsym(ph, "ncclGinPlugin_v14"), plugin_live(), gins[0].live, dc_live ? dc_live() : -1,
           n_devcomms);
    pthread_t t;
    pthread_create(&t, NULL, worker, NULL);
    usleep(50000);
    long t0 = __atomic_load_n(&ticks, __ATOMIC_RELAXED);
    char rep[GPUSHARE_REPLY_MAX];
    do_quiesce(rep, sizeof(rep));
    int closed = __atomic_load_n(&lgate.closed, __ATOMIC_SEQ_CST) || __atomic_load_n(&mgate.closed, __ATOMIC_SEQ_CST);
    usleep(50000);
    long t1 = __atomic_load_n(&ticks, __ATOMIC_RELAXED);
    printf("quiesce_ok=%d\nreply=%s\ngate_closed=%d\nprogressed=%d\n", !strcmp(rep, "ok quiesced"), rep, closed, t1 > t0);
    gate_open();
    ibv_unfence();
    printf("fini=%d\n", net->fini());
    return 0;
}
"""

GIN_TEXT = ("err NCCL GIN is in use (%d device context(s), plugin %s, type GDAKI): GPU kernels hold NIC queues and "
            "doorbells that no release can take back")
NET_TEXT = "err NCCL net plugin SPCX holds RDMA (%d device file(s), %d DEVX event file(s)): not releasable yet"


class Phase0(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        NetPlugin.setUpClass.__func__(cls)
        t = cls.tmp
        for name, text in (("spcx.c", SPCX), ("probe0.c", PROBE0)):
            with open(os.path.join(t, name), "w") as f:
                f.write(text)

        def cc(*args):
            subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-I", IBV_INC, "-I", SRC, "-I", CUDA_INC,
                            *args], check=True)
        fake_dir = os.path.dirname(cls.fake)
        link = ["-L" + fake_dir, "-l:libibverbs.so.1", "-Wl,-rpath," + fake_dir]
        cls.spcx = {}
        for name, flags in (("link", []), ("dlsym", ["-DDLSYM_VERBS"])):
            out = os.path.join(t, "libnccl-net-spcx-%s.so" % name)
            cc("-shared", "-fPIC", "-Wno-cast-function-type", *flags, "-o", out, os.path.join(t, "spcx.c"), *link,
               "-ldl")
            cls.spcx[name] = out
        cc("-Wno-unused-function", "-rdynamic", *rdma_defines(cls.ib),
           "-DGPUSHARE_DEVX_EVENT=\"anon_inode:[signalfd]\"", "-o", os.path.join(t, "probe0"),
           os.path.join(t, "probe0.c"), os.path.join(t, "libcuda.so.1"), "-Wl,-rpath," + t, "-ldl", "-lpthread")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def run0(self, ndev, ndevx, nctx, ndestroy, devcomm=-1, dc_destroyed=0, plugin="link"):
        p = subprocess.run([os.path.join(self.tmp, "probe0"), self.nccl, self.spcx[plugin], str(ndev), str(ndevx),
                            str(nctx), str(ndestroy), str(devcomm), str(dc_destroyed)],
                           capture_output=True, text=True, timeout=120, env=self.env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        out = dict(l.split("=", 1) for l in p.stdout.splitlines() if "=" in l)
        # A refusal stopped nothing: no gate closed. Either way the worker
        # ran on, and the plugin's devices close as before.
        self.assertEqual((out["progressed"], out["fini"]), ("1", "0"), out)
        if out["quiesce_ok"] == "0":
            self.assertEqual(out["gate_closed"], "0", out)
        return out

    def test_gin_contexts_are_refused_naming_the_plugin(self):
        out = self.run0(ndev=4, ndevx=3, nctx=2, ndestroy=0)
        self.assertEqual((out["opened"], out["gin_table_copied"], out["plugin_live"], out["counted_live"]),
                         ("4", "1", "2", "2"), out)
        self.assertEqual((out["quiesce_ok"], out["reply"]), ("0", GIN_TEXT % (2, "SPCX_GIN")), out)

    def test_plugin_without_gin_context_gets_only_the_net_message(self):
        out = self.run0(ndev=4, ndevx=3, nctx=0, ndestroy=0)
        self.assertEqual((out["quiesce_ok"], out["reply"]), ("0", NET_TEXT % (8, 3)), out)

    def test_plugin_looking_up_verbs_itself_is_named(self):
        out = self.run0(ndev=2, ndevx=5, nctx=0, ndestroy=0, plugin="dlsym")
        self.assertEqual((out["opened"], out["reply"]), ("2", NET_TEXT % (4, 5)), out)

    def test_destroyed_contexts_count_zero(self):
        out = self.run0(ndev=0, ndevx=0, nctx=3, ndestroy=3)
        self.assertEqual((out["plugin_live"], out["counted_live"]), ("0", "0"), out)
        self.assertEqual(out["quiesce_ok"], "1", out)

    def test_devcomm_with_gin_is_refused_and_destroy_through_a_copy_forgets_it(self):
        out = self.run0(ndev=0, ndevx=0, nctx=0, ndestroy=0, devcomm=2)
        self.assertEqual((out["dc_real"], out["dc_counted"]), ("1", "1"), out)
        self.assertEqual(out["reply"], GIN_TEXT % (1, "NCCL built-in"), out)
        out = self.run0(ndev=0, ndevx=0, nctx=0, ndestroy=0, devcomm=2, dc_destroyed=1)
        self.assertEqual((out["dc_real"], out["dc_counted"], out["quiesce_ok"]), ("0", "0", "1"), out)

    def test_devcomm_without_gin_connections_is_not_refused(self):
        out = self.run0(ndev=0, ndevx=0, nctx=0, ndestroy=0, devcomm=0)
        self.assertEqual((out["dc_real"], out["dc_counted"], out["quiesce_ok"]), ("1", "0", "1"), out)


if __name__ == "__main__":
    unittest.main(verbosity=2)
