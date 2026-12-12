#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""The RDMA files UCX opened are exactly the ones "quiesce" leaves out for it.

"quiesce" refuses RDMA files a dump cannot save, except NCCL's (through
libnvsnap_ibv) and UCX's, which "release" closes. UCX's are the RDMA files
that appear while UCX opens devices (ucp_init, ucp_worker_create) and that
it has not closed since (ucp_cleanup, ucp_worker_destroy).

No NIC, no UCX and no root: the library is built with GPUSHARE_RDMA_DIR
naming a temporary directory whose file stands for an RDMA device. A fake
libnvsnap_ibv opens NFDS files on it, as NCCL's contexts would, and lists
them (nvsnap_ibv_fds). A stub libucp opens UCX_N files at ucp_init and
closes them at ucp_cleanup. A probe built around gpushare.c calls ucp_init
through the library and then checks the RDMA count and "quiesce". It checks
that

  * with 80 RDMA files another user opened before ucp_init (more than any
    fixed window), UCX's files opened after them are UCX's: the other
    user's files count, and UCX's do not;
  * so are UCX's files when UCX opens 70 of them;
  * NCCL closing one of its files while UCX opens its own does not make a
    file another user opened before (above the old 64-file window) UCX's:
    that file counts, and UCX's do not;
  * after ucp_cleanup closed UCX's files, files another user opens under
    the same numbers count;
  * a ucp_cleanup after which the file table cannot be listed (no file
    number left) removes nothing from UCX's files: a prune only removes.

Run: python3 -I tests/gpushare/host/test_ucx_fds.py
(CUDA_INC names the directory with cuda.h, default /usr/local/cuda/include;
UCX's headers come from the compiler's path: CPATH, or /usr/include.)
"""

import os
import shutil
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from test_rdma_nccl import CUDA_INC, SRC, STUB  # noqa: E402

# A fake libnvsnap_ibv: at load, NFDS files open on IBDIR/uverbs0.
# shim_close_lowest closes its lowest one (NCCL closing a context).
SHIM = r"""
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
static int fds[512], n;
__attribute__((constructor)) static void init(void)
{
    char p[512];
    snprintf(p, sizeof(p), "%s/uverbs0", getenv("IBDIR"));
    for (int k = getenv("NFDS") ? atoi(getenv("NFDS")) : 0; n < k && n < 512; n++)
        if ((fds[n] = open(p, O_RDWR)) < 0) exit(9);
}
void shim_close_lowest(void)
{
    if (!n) return;
    close(fds[0]);
    for (int i = 1; i < n; i++) fds[i - 1] = fds[i];
    n--;
}
int nvsnap_ibv_fence(char *r, size_t m) { snprintf(r, m, "ok"); return 0; }
int nvsnap_ibv_suspend(char *r, size_t m) { snprintf(r, m, "ok"); return 0; }
int nvsnap_ibv_restore(char *r, size_t m) { snprintf(r, m, "ok"); return 0; }
int nvsnap_ibv_map(FILE *fp) { (void)fp; return 0; }
int nvsnap_ibv_connect(const char *p, char *r, size_t m) { (void)p; snprintf(r, m, "ok"); return 0; }
void nvsnap_ibv_open(void) {}
int nvsnap_ibv_count(void) { return n > 0; }
int nvsnap_ibv_doomed(void) { return 0; }
int nvsnap_ibv_doom_if_fenced(void) { return 1; }
int nvsnap_ibv_fds(int *out, int max)
{
    for (int i = 0; i < n && i < max; i++) out[i] = fds[i];
    return n;
}
"""

# A stub libucp: ucp_init opens UCX_N files on IBDIR/uverbs0 (and, SHIFT
# set, then has NCCL close its lowest file, as another thread may meanwhile);
# ucp_cleanup closes them, then (FILL set) takes every file number left, so
# the library cannot list the file table; stub_unfill gives them back.
# stub_fds lists the files it holds.
UCP = r"""
#include <dlfcn.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
int stub_fds[512], stub_n;
static int fill[4096], n_fill;
void stub_unfill(void)
{
    while (n_fill) close(fill[--n_fill]);
}
int8_t ucp_init_version(unsigned a, unsigned b, const void *params, const void *config, void **ctx)
{
    char p[512];
    (void)a; (void)b; (void)params; (void)config;
    snprintf(p, sizeof(p), "%s/uverbs0", getenv("IBDIR"));
    for (int k = getenv("UCX_N") ? atoi(getenv("UCX_N")) : 0; stub_n < k && stub_n < 512; stub_n++)
        if ((stub_fds[stub_n] = open(p, O_RDWR)) < 0) return -3;
    if (getenv("SHIFT")) {
        void *h = dlopen("libnvsnap_ibv.so", RTLD_NOW | RTLD_NOLOAD);
        void (*f)(void) = h ? (void (*)(void))dlsym(h, "shim_close_lowest") : NULL;
        if (!f) return -4;
        f();
    }
    *ctx = malloc(1);
    return 0;
}
void ucp_cleanup(void *ctx)
{
    for (int i = 0; i < stub_n; i++) close(stub_fds[i]);
    stub_n = 0;
    free(ctx);
    if (getenv("FILL"))
        while (n_fill < 4096 && (fill[n_fill] = dup(0)) >= 0) n_fill++;
}
"""

# argv: the shim. FOREIGN: files another user opens before ucp_init;
# CLEANUP set: ucp_cleanup (FILL set: with the file limit lowered to 64, so
# the stub can take every number left), then REOPEN files another user
# opens after it. ucx_own_before: UCX's files as the library had them
# before the cleanup.
# Prints UCX's files as the library has them and as the stub does, the
# RDMA check's count, and whether "quiesce" passed.
PROBE = r"""
#include "gpushare.c"
#include <sys/resource.h>

static int cmp_int(const void *a, const void *b) { return *(const int *)a - *(const int *)b; }
static void print_list(const char *k, int *v, int n)
{
    qsort(v, n, sizeof(int), cmp_int);
    printf("%s=", k);
    for (int i = 0; i < n; i++) printf("%s%d", i ? "," : "", v[i]);
    printf("%s ", n ? "" : "-");
}
static int open_foreign(int k)
{
    char p[512];
    snprintf(p, sizeof(p), "%s/uverbs0", getenv("IBDIR"));
    for (int i = 0; i < k; i++)
        if (open(p, O_RDWR) < 0) return -1;
    return 0;
}

int main(int argc, char **argv)
{
    (void)argc;
    if (!dlopen(argv[1], RTLD_NOW | RTLD_LOCAL)) { puts(dlerror()); return 3; }
    if (open_foreign(getenv("FOREIGN") ? atoi(getenv("FOREIGN")) : 0) < 0) return 4;
    void *u = dlopen("libucp-x.so", RTLD_NOW | RTLD_LOCAL);
    if (!u) { puts(dlerror()); return 5; }
    ucp_params_t params = { .field_mask = 0 };
    ucp_context_h ctx;
    ucs_status_t s = ucp_init_version(1, 0, &params, NULL, &ctx);
    if (s != UCS_OK) { printf("init=%d\n", (int)s); return 6; }
    static int own[4096];
    int n;
    if (getenv("CLEANUP")) {
        n = nvsnap_ucx_fds(own, 4096);
        print_list("ucx_own_before", own, n < 4096 ? n : 4096);
        struct rlimit was, low;
        getrlimit(RLIMIT_NOFILE, &was);
        low = was;
        low.rlim_cur = 64;
        if (getenv("FILL") && setrlimit(RLIMIT_NOFILE, &low)) return 8;
        ucp_cleanup(ctx);
        if (getenv("FILL")) {
            void (*unfill)(void) = (void (*)(void))dlsym(u, "stub_unfill");
            unfill();
            setrlimit(RLIMIT_NOFILE, &was);
        }
        if (open_foreign(getenv("REOPEN") ? atoi(getenv("REOPEN")) : 0) < 0) return 7;
    }
    n = nvsnap_ucx_fds(own, 4096);
    print_list("ucx_own", own, n < 4096 ? n : 4096);
    int *sf = dlsym(u, "stub_fds"), *sn = dlsym(u, "stub_n");
    print_list("ucx_stub", sf, *sn);
    int o, m;
    int scanned = rdma_files(&o, &m, NULL, 1) == 0;
    printf("scanned=%d pause_open=%d ", scanned, o);
    char rep[GPUSHARE_REPLY_MAX];
    do_quiesce(rep, sizeof(rep));
    printf("quiesce_ok=%d\n", !strcmp(rep, "ok quiesced"));
    if (strcmp(rep, "ok quiesced")) fprintf(stderr, "quiesce: %s\n", rep);
    return 0;
}
"""


class UcxFds(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not shutil.which("gcc") or not os.path.exists(os.path.join(CUDA_INC, "cuda.h")):
            raise unittest.SkipTest("needs gcc and cuda.h (CUDA_INC)")
        cls.tmp = t = tempfile.mkdtemp()
        cls.ib = os.path.join(t, "ib")
        os.mkdir(cls.ib)
        open(os.path.join(cls.ib, "uverbs0"), "w").close()

        def cc(*args):
            subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-I", SRC, "-I", CUDA_INC,
                            "-DGPUSHARE_RDMA_DIR=\"%s/\"" % cls.ib, *args], check=True)
        for name, text in (("stub.c", STUB), ("shim.c", SHIM), ("ucp.c", UCP), ("probe.c", PROBE)):
            with open(os.path.join(t, name), "w") as f:
                f.write(text)
        cc("-shared", "-fPIC", "-o", os.path.join(t, "libcuda.so.1"), os.path.join(t, "stub.c"))
        cc("-shared", "-fPIC", "-Wl,-soname,libnvsnap_ibv.so", "-o", os.path.join(t, "libnvsnap_ibv.so"),
           os.path.join(t, "shim.c"))
        cc("-shared", "-fPIC", "-Wl,-soname,libucp-x.so", "-o", os.path.join(t, "libucp-x.so"),
           os.path.join(t, "ucp.c"), "-ldl")
        cc("-Wno-unused-function", "-o", os.path.join(t, "probe"), os.path.join(t, "probe.c"),
           os.path.join(t, "libcuda.so.1"), "-Wl,-rpath," + t, "-ldl", "-lpthread")
        cls.env = dict(os.environ, LD_LIBRARY_PATH=t, IBDIR=cls.ib)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def probe(self, **env):
        p = subprocess.run([os.path.join(self.tmp, "probe"), os.path.join(self.tmp, "libnvsnap_ibv.so")],
                           capture_output=True, text=True, timeout=60,
                           env=dict(self.env, **{k: str(v) for k, v in env.items()}))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        return dict(kv.split("=", 1) for kv in p.stdout.split())

    def test_ucx_files_above_80_other_files_are_ucxs(self):
        # 80 RDMA files another user opened, then UCX's 2: the 80 count,
        # UCX's do not.
        out = self.probe(NFDS=2, FOREIGN=80, UCX_N=2)
        self.assertEqual(out["ucx_own"], out["ucx_stub"], "UCX's files were not taken for UCX's: %s" % out)
        self.assertEqual((out["scanned"], out["pause_open"], out["quiesce_ok"]), ("1", "80", "0"),
                         "UCX's own files counted, or the other user's did not: %s" % out)

    def test_ucx_opening_70_files_has_them_all(self):
        out = self.probe(NFDS=2, UCX_N=70)
        self.assertEqual(out["ucx_own"], out["ucx_stub"], out)
        self.assertEqual((out["pause_open"], out["quiesce_ok"]), ("0", "1"), out)

    def test_nccl_closing_a_file_meanwhile_makes_no_other_file_ucxs(self):
        # NCCL's 64 files, then another user's, then UCX's 2; NCCL closes
        # its lowest while UCX opens its own. The other user's file must
        # count; UCX's must not.
        out = self.probe(NFDS=64, FOREIGN=1, UCX_N=2, SHIFT=1)
        self.assertEqual(out["ucx_own"], out["ucx_stub"], "another user's file was taken for UCX's: %s" % out)
        self.assertEqual((out["pause_open"], out["quiesce_ok"]), ("1", "0"), out)

    def test_files_ucx_closed_at_cleanup_are_not_ucxs(self):
        # ucp_cleanup closed UCX's 2 files; another user's 2 take their numbers.
        out = self.probe(NFDS=2, UCX_N=2, CLEANUP=1, REOPEN=2)
        self.assertEqual((out["ucx_own"], out["ucx_stub"]), ("-", "-"), "UCX's closed files are still UCX's: %s" % out)
        self.assertEqual((out["pause_open"], out["quiesce_ok"]), ("2", "0"),
                         "another user's files under UCX's old numbers were left out: %s" % out)

    def test_a_cleanup_whose_listing_fails_removes_nothing(self):
        # The file table cannot be listed after ucp_cleanup: what UCX
        # closed is not known, so UCX's files stay as they were.
        out = self.probe(NFDS=2, UCX_N=2, CLEANUP=1, FILL=1)
        self.assertNotEqual(out["ucx_own_before"], "-", out)
        self.assertEqual(out["ucx_own"], out["ucx_own_before"],
                         "a prune that could not list the file table changed UCX's files: %s" % out)


if __name__ == "__main__":
    unittest.main(verbosity=2)
