#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""libnvsnap_ibv: address handles, destroyed before a checkpoint and created
again after it, with their peer's new address.

No NIC: test_ibv.py's fake libibverbs, with address handles that keep the
attributes they were made with. A probe built around nvsnap_ibv.c opens a
device, reads GID index 3 (an IPv4 RoCE v2 entry) and makes an address
handle to it, as a peer's address. The test checks that

  * an address handle is created through the library and destroyed;
  * one the provider refuses to destroy stays tracked, and its destroy
    can be retried;
  * across a suspend, a move to "another node" (new GIDs and LIDs), a
    restore and a connect through the exchange file, the app's pointer
    stays the same while the real handle is made again on the new
    protection domain, with the peer's new GID and LID; one the app makes
    after the restore is used as given (the old address is not translated,
    as for queue pairs);
  * NCCL's calls stay held while an address handle waits for "connect";
  * an address handle using a GID entry the app never read through the
    library is refused at the fence (quiesce), named, before anything stops;
  * a send on a UD queue pair hands the provider the real address handle.

Run: python3 -I tests/gpushare/host/test_ibv_ah.py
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
from test_ibv import CUDA_INC, FAKE, FAKE_MAP, IBV_INC, SRC  # noqa: E402

# Address handles in the fake: each keeps its attributes and whether it
# is live; a UD send records the address handle it was given.
FAKE_AH = FAKE.replace("static int epoch,", "static void *last_ud_ah;\nstatic int epoch,", 1).replace(
    "    for (; wr; wr = wr->next) {\n        if (wr->wr_id == 0x6e76736e61706962ULL",
    "    for (; wr; wr = wr->next) {\n        if (qp->qp_type == IBV_QPT_UD) last_ud_ah = wr->wr.ud.ah;\n"
    "        if (wr->wr_id == 0x6e76736e61706962ULL", 1) + r"""
struct fah { struct ibv_ah a; struct ibv_ah_attr attr; int live; };
static int fail_destroy_ah;
void fake_fail_destroy_ah(int n) { fail_destroy_ah = n; }
void *fake_last_ud_ah(void) { return last_ud_ah; }
int fake_ah_live(struct ibv_ah *h) { return ((struct fah *)h)->live; }
struct ibv_ah_attr *fake_ah_attr(struct ibv_ah *h) { return &((struct fah *)h)->attr; }
struct ibv_ah *ibv_create_ah(struct ibv_pd *pd, struct ibv_ah_attr *a)
{
    struct fah *h = calloc(1, sizeof(*h));
    h->a.context = pd->context; h->a.pd = pd; h->a.handle = 500 + epoch; h->attr = *a; h->live = 1;
    return &h->a;
}
/* Kept, not freed: the test reads a destroyed one. */
int ibv_destroy_ah(struct ibv_ah *h)
{
    if (fail_destroy_ah && fail_destroy_ah--) return EBUSY;
    ((struct fah *)h)->live = 0;
    return 0;
}
"""
assert "last_ud_ah = wr->wr.ud.ah" in FAKE_AH and "static void *last_ud_ah;" in FAKE_AH
FAKE_AH_MAP = FAKE_MAP.replace("ibv_event_type_str;", "ibv_event_type_str; ibv_create_ah; ibv_destroy_ah;", 1)
assert "ibv_create_ah" in FAKE_AH_MAP

PROBE = r"""
#define _GNU_SOURCE
#include "nvsnap_ibv.c"

static void (*fake_move)(void), (*fake_fail_destroy_ah)(int);
static void *(*fake_last_ud_ah)(void);
static int (*fake_ah_live)(struct ibv_ah *);
static struct ibv_ah_attr *(*fake_ah_attr)(struct ibv_ah *);

static int gid_is(const union ibv_gid *a, const union ibv_gid *b) { return !memcmp(a->raw, b->raw, 16); }

int main(int argc, char **argv)
{
    const char *c = argc > 1 ? argv[1] : "";
    int nd;
    struct ibv_device **l = ibv_get_device_list(&nd);
    if (!l || !real_lib) { puts("noreal=1"); return 2; }
#define G(name) *(void **)&name = dlsym(real_lib, #name); if (!name) { printf("no_%s=1\n", #name); return 2; }
    G(fake_move); G(fake_fail_destroy_ah); G(fake_last_ud_ah); G(fake_ah_live); G(fake_ah_attr);
#undef G
    struct ibv_context *ctx = ibv_open_device(l[0]);
    struct ibv_pd *pd = ibv_alloc_pd(ctx);
    union ibv_gid gid;
    ibv_query_gid(ctx, 1, 3, &gid);
    struct ibv_port_attr pa;
    (ibv_query_port)(ctx, 1, (struct _compat_ibv_port_attr *)&pa);
    /* The unread case: GID index 5, which the app never read. */
    int sgid = !strcmp(c, "unread") ? 5 : 3;
    struct ibv_ah_attr at = { .is_global = 1, .dlid = pa.lid, .port_num = 1, .grh = { .dgid = gid, .sgid_index = sgid } };
    struct ibv_ah *ah = ibv_create_ah(pd, &at);
    if (!ah) { puts("created=0"); return 1; }
    struct vah *h = (struct vah *)ah;
    struct ibv_ah *real0 = h->real;
    printf("created=1 tracked=%d pd_ok=%d real_live=%d\n", n_ahs, ah->pd == pd && ah->context == ctx, fake_ah_live(real0));
    char rep[512];
    if (!strcmp(c, "basic")) {
        int r = ibv_destroy_ah(ah);
        printf("destroy=%d tracked=%d real_live=%d\n", r, n_ahs, fake_ah_live(real0));
        return 0;
    }
    if (!strcmp(c, "refused")) {
        fake_fail_destroy_ah(1);
        int r = ibv_destroy_ah(ah);
        printf("destroy1=%d tracked1=%d live1=%d\n", r, n_ahs, fake_ah_live(real0));
        r = ibv_destroy_ah(ah);
        printf("destroy2=%d tracked2=%d live2=%d\n", r, n_ahs, fake_ah_live(real0));
        return 0;
    }
    if (!strcmp(c, "unread")) {
        int r = nvsnap_ibv_fence(rep, sizeof(rep));
        printf("fence=%d\nreply=%s\n", r, rep);
        return 0;
    }
    if (!strcmp(c, "ud")) {
        struct ibv_cq *cq = ibv_create_cq(ctx, 16, NULL, NULL, 0);
        struct ibv_qp_init_attr ia = { .send_cq = cq, .recv_cq = cq, .qp_type = IBV_QPT_UD,
                                       .cap = { .max_send_wr = 4, .max_recv_wr = 4, .max_send_sge = 1, .max_recv_sge = 1 } };
        struct ibv_qp *qp = ibv_create_qp(pd, &ia);
        struct ibv_send_wr w = { .wr_id = 1, .opcode = IBV_WR_SEND, .wr = { .ud = { .ah = ah, .remote_qpn = 1 } } }, *b;
        int r = qp->context->ops.post_send(qp, &w, &b);
        printf("post=%d ud_ah_real=%d\n", r, fake_last_ud_ah() == (void *)real0);
        return 0;
    }
    /* restore */
    if (nvsnap_ibv_fence(rep, sizeof(rep))) { printf("fence=%s\n", rep); return 1; }
    if (nvsnap_ibv_suspend(rep, sizeof(rep))) { printf("suspend=%s\n", rep); return 1; }
    printf("suspended_real_null=%d old_live=%d\n", h->real == NULL, fake_ah_live(real0));
    fake_move();
    if (nvsnap_ibv_restore(rep, sizeof(rep))) { printf("restore=%s\n", rep); return 1; }
    printf("after_restore_real_null=%d\n", h->real == NULL);
    nvsnap_ibv_open();  /* the address handle is not back: NCCL's calls stay held */
    printf("held_before_connect=%d\n", !!(__atomic_load_n(&suspended, __ATOMIC_SEQ_CST) & G_HELD));
    char path[] = "/tmp/ibvahXXXXXX";
    int fd = mkstemp(path);
    FILE *f = fdopen(fd, "w");
    int lines = nvsnap_ibv_map(f);
    fclose(f);
    int r = nvsnap_ibv_connect(path, rep, sizeof(rep));
    unlink(path);
    printf("lines=%d connect=%d\nconnect_reply=%s\n", lines, r, rep);
    if (r) return 0;
    nvsnap_ibv_open();
    union ibv_gid now;
    R.query_gid(((struct vctx *)ctx)->real, 1, 3, &now);
    struct ibv_port_attr np;
    R.query_port(((struct vctx *)ctx)->real, 1, (struct _compat_ibv_port_attr *)&np);
    struct ibv_ah_attr *ra = h->real ? fake_ah_attr(h->real) : NULL;
    printf("held_after_connect=%d same_ptr=%d new_real=%d real_live=%d moved=%d dgid_new=%d dlid_new=%d sgid=%d "
           "real_pd_new=%d\n", !!(__atomic_load_n(&suspended, __ATOMIC_SEQ_CST) & G_HELD),
           n_ahs == 1 && ahs[0] == h && ah->pd == pd, h->real && h->real != real0, h->real ? fake_ah_live(h->real) : 0,
           !gid_is(&now, &gid), ra && gid_is(&ra->grh.dgid, &now), ra && ra->dlid == np.lid,
           ra ? ra->grh.sgid_index : -1, h->real && h->real->pd == ((struct vpd *)pd)->real);
    /* Made after the restore with the peer's old address. */
    struct ibv_ah *ah2 = ibv_create_ah(pd, &at);
    struct ibv_ah_attr *ra2 = ah2 ? fake_ah_attr(((struct vah *)ah2)->real) : NULL;
    printf("late_translated=%d late_dlid=%d\n", ra2 && gid_is(&ra2->grh.dgid, &now), ra2 && ra2->dlid == np.lid);
    int d1 = ibv_destroy_ah(ah), d2 = ah2 ? ibv_destroy_ah(ah2) : -1;
    printf("destroy=%d,%d tracked_end=%d\n", d1, d2, n_ahs);
    return 0;
}
"""


class IbvAh(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not shutil.which("gcc") or not os.path.exists(os.path.join(IBV_INC, "infiniband/verbs.h")) or \
                not os.path.exists(os.path.join(CUDA_INC, "cuda.h")):
            raise unittest.SkipTest("needs gcc, infiniband/verbs.h (IBV_INC) and cuda.h (CUDA_INC)")
        cls.tmp = t = tempfile.mkdtemp()
        for name, text in (("fake.c", FAKE_AH), ("fake.map", FAKE_AH_MAP), ("probe.c", PROBE)):
            with open(os.path.join(t, name), "w") as f:
                f.write(text)
        inc = ["-I", IBV_INC]
        cls.fake = os.path.join(t, "libibverbs.so.1")
        subprocess.run(["gcc", "-shared", "-fPIC", *inc, "-Wl,--version-script=" + os.path.join(t, "fake.map"),
                        "-o", cls.fake, os.path.join(t, "fake.c")], check=True)
        subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-Wno-unused-function", *inc, "-I", CUDA_INC,
                        "-I", SRC, "-rdynamic", "-o", os.path.join(t, "probe"), os.path.join(t, "probe.c"), "-ldl",
                        "-lpthread"], check=True)
        # The library as the agent image builds it: the new functions are
        # exported at the version NCCL and its plugins import.
        lib = os.path.join(t, "libnvsnap_ibv.so")
        subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-fPIC", "-shared", "-fvisibility=hidden", *inc,
                        "-I", CUDA_INC, "-Wl,--version-script=" + os.path.join(SRC, "nvsnap_ibv.map"), "-o", lib,
                        os.path.join(SRC, "nvsnap_ibv.c"), "-ldl", "-lpthread"], check=True)
        cls.syms = subprocess.run(["nm", "-D", "--defined-only", lib], capture_output=True, text=True, check=True).stdout

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def probe(self, case):
        p = subprocess.run([os.path.join(self.tmp, "probe"), case], capture_output=True, text=True, timeout=60,
                           env=dict(os.environ, LD_LIBRARY_PATH=self.tmp, NVSNAP_IBV_REAL_LIB=self.fake))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        out = {}
        for line in p.stdout.splitlines():
            if line.startswith(("reply=", "connect_reply=")):
                k, v = line.split("=", 1)
                out[k] = v
            else:
                out.update(kv.split("=", 1) for kv in line.split() if "=" in kv)
        return out

    def test_exported_at_ibverbs_1_1(self):
        for name in ("ibv_create_ah", "ibv_destroy_ah"):
            self.assertIn("%s@@IBVERBS_1.1" % name, self.syms)

    def test_create_and_destroy(self):
        out = self.probe("basic")
        self.assertEqual((out["created"], out["pd_ok"]), ("1", "1"), out)
        self.assertEqual((out["destroy"], out["tracked"], out["real_live"]), ("0", "0", "0"), out)

    def test_destroy_the_provider_refuses_stays_tracked(self):
        out = self.probe("refused")
        self.assertNotEqual(out["destroy1"], "0", out)
        self.assertEqual((out["tracked1"], out["live1"]), ("1", "1"), "a refused destroy dropped the handle: %s" % out)
        self.assertEqual((out["destroy2"], out["tracked2"], out["live2"]), ("0", "0", "0"), out)

    def test_survives_release_and_restore_with_the_peers_new_address(self):
        out = self.probe("restore")
        self.assertEqual((out["suspended_real_null"], out["old_live"]), ("1", "0"), out)
        self.assertEqual((out["after_restore_real_null"], out["held_before_connect"]), ("1", "1"),
                         "NCCL's calls ran before the address handle was back: %s" % out)
        self.assertEqual(out["connect"], "0", out)
        self.assertIn("re-created 1 address handle(s)", out["connect_reply"])
        self.assertEqual(out["moved"], "1", "the fake did not move: %s" % out)
        for k in ("same_ptr", "new_real", "real_live", "dgid_new", "dlid_new", "real_pd_new"):
            self.assertEqual(out[k], "1", "%s: %s" % (k, out))
        self.assertEqual((out["held_after_connect"], out["sgid"]), ("0", "3"), out)
        self.assertEqual((out["late_translated"], out["late_dlid"]), ("0", "0"),
                         "an address handle made after the restore was silently redirected: %s" % out)
        self.assertEqual((out["destroy"], out["tracked_end"]), ("0,0", "0"), out)

    def test_unmatchable_gid_entry_is_refused_at_quiesce(self):
        out = self.probe("unread")
        self.assertEqual(out["fence"], "-1", out)
        self.assertIn("address handle on fake0 uses GID index 5 of port 1, which was never read through this library",
                      out["reply"])

    def test_ud_send_gives_the_provider_the_real_handle(self):
        out = self.probe("ud")
        self.assertEqual((out["post"], out["ud_ah_real"]), ("0", "1"), out)


if __name__ == "__main__":
    unittest.main(verbosity=2)
