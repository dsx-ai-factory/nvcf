#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""Invariant 9 for imports: the shim's copy of an import's fd (review of #4189, pass 23).

An import whose exporter is not found when it is made keeps a copy of the
fd (ufd), looked up again at "quiesce". That copy is a number in the fd
table the app shares: an app that closes a number it does not own (a
double close, a close_range) and reuses it puts its own file there. The
shim then must not close the app's file or send it to its peers as the
import. It records the file's identity when it makes the copy (st_dev and
st_ino, and the keeper's reference to it, compared with kcmp, where kcmp
works), and checks it before every close of that number and every "whose"
with it. On a mismatch it does neither, forgets the number, and counts
it: "quiesce" and "release" refuse (fd-identity), and the tool rolls back.

No GPU: a probe includes gpushare.c against a stub driver (see
test_fd_identity.py). The test checks that (each fails on the code before):

  * the app's file at a reused number survives the import's release, and
    the process is refused;
  * a reused number holding another export (every export is one open
    device file, as /dev/nvidiactl is: st_dev and st_ino are the same) is
    never sent as the import, so the import is not taken for that export;
  * with kcmp denied, st_dev and st_ino still tell the app's file apart,
    and a copy whose st_dev and st_ino match (another open of the same
    device, or the copy itself) is unproven: never closed, and refused;
  * the keeper's reference to a copy is dropped when the copy is closed
    (the import released), without a request to wake the keeper for it.

Run: python3 -I tests/gpushare/host/test_import_ufd.py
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
import test_fd_identity as F  # noqa: E402

# Exports are memfds (each its own inode), or with EXPORT_DEVNULL opens of
# /dev/null (one inode for all, as the driver's /dev/nvidiactl fds are).
MEMFD = 'int fd = memfd_create("nvexp", MFD_CLOEXEC);'
assert F.STUB.count(MEMFD) == 1
assert F.STUB.startswith("#define _GNU_SOURCE\n")
STUB = ("#define _GNU_SOURCE\n#include <fcntl.h>\n#include <stdlib.h>\n" + F.STUB[len("#define _GNU_SOURCE\n"):].replace(
    MEMFD, 'int fd = getenv("EXPORT_DEVNULL") ? open("/dev/null", O_RDWR | O_CLOEXEC) : memfd_create("nvexp", '
    'MFD_CLOEXEC);'))

PROBE = r'''
#define _GNU_SOURCE
#include "gpushare.c"
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <linux/filter.h>
#include <linux/seccomp.h>
#include <stddef.h>
static int is(int fd, const char *prefix)
{
    char p[64], r[256];
    snprintf(p, sizeof(p), "/proc/self/fd/%d", fd);
    ssize_t n = readlink(p, r, sizeof(r) - 1);
    r[n < 0 ? 0 : n] = 0;
    return n > 0 && !strncmp(r, prefix, strlen(prefix));
}
static void sp(char *s) { for (; *s; s++) if (*s == ' ') *s = '_'; }
static int deny_kcmp(void)
{
    struct sock_filter f[] = {
        BPF_STMT(BPF_LD | BPF_W | BPF_ABS, offsetof(struct seccomp_data, nr)),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, SYS_kcmp, 0, 1),
        BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ERRNO | EPERM),
        BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ALLOW),
    };
    struct sock_fprog p = { 4, f };
    if (prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0)) return -1;
    return (int)syscall(SYS_seccomp, SECCOMP_SET_MODE_FILTER, SECCOMP_FILTER_FLAG_TSYNC, &p);
}
/* The keeper's references to imports' copies. */
static int urefs(void)
{
    int k = 0;
    pthread_mutex_lock(&klmu);
    for (int i = 0; i < n_krefs; i++) k += krefs[i].kind == 'u';
    pthread_mutex_unlock(&klmu);
    return k;
}
/* What "quiesce" and "release" would refuse on (see shared_refusal). */
static void refusal(char *rep, size_t n)
{
    rep[0] = 0;
    pthread_mutex_lock(&mu);
    shared_refusal(rep, n);
    pthread_mutex_unlock(&mu);
    if (!rep[0]) snprintf(rep, n, "none");
    sp(rep);
}

int main(int argc, char **argv)
{
    const char *c = argc > 1 ? argv[1] : "";
    char rep[512];
    if ((!strcmp(c, "nokcmp") || !strcmp(c, "nokcmpsame")) && deny_kcmp()) return 3;
    start_ctl();
    if (!strcmp(c, "reuse") || !strcmp(c, "nokcmp")) {
        /* An fd from an exporter no shim on this node knows (another pod,
         * or a peer that answered busy): the shim keeps a dup (ufd) in the
         * app's table. */
        int x = memfd_create("peer-export", MFD_CLOEXEC);
        CUmemGenericAllocationHandle h = 0;
        if (x < 0 || w_import(&h, (void *)(uintptr_t)x, CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR)) return 3;
        close(x);  /* as NCCL does after the import */
        int u = n_imps ? imps[n_imps - 1].ufd : 0;
        if (u <= 0) { printf("ufd=0\n"); return 0; }
        /* The app closes a number it does not own (a double close), and its
         * next open gets that number. */
        close(u);
        int z = open("/dev/zero", O_RDONLY | O_CLOEXEC);
        if (z != u) { if (dup2(z, u) != u) return 4; close(z); }
        w_release(h);  /* the app is done with the import: imps_forget */
        refusal(rep, sizeof(rep));
        printf("ufd=%d app_file_kept=%d refusal=%s\n", u, is(u, "/dev/zero"), rep);
        return 0;
    }
    if (!strcmp(c, "nokcmpsame")) {
        /* kcmp denied; the import's fd and the app's next open are both
         * /dev/null (as two driver exports are both /dev/nvidiactl). */
        int x = open("/dev/null", O_RDWR | O_CLOEXEC);
        CUmemGenericAllocationHandle h = 0;
        if (x < 0 || w_import(&h, (void *)(uintptr_t)x, CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR)) return 3;
        close(x);
        int u = n_imps ? imps[n_imps - 1].ufd : 0;
        if (u <= 0) { printf("ufd=0\n"); return 0; }
        close(u);
        int z = open("/dev/null", O_RDWR | O_CLOEXEC);
        if (z != u) { if (dup2(z, u) != u) return 4; close(z); }
        w_release(h);
        refusal(rep, sizeof(rep));
        printf("ufd=%d app_file_kept=%d refusal=%s\n", u, fcntl(u, F_GETFD) >= 0, rep);
        return 0;
    }
    if (!strcmp(c, "drop")) {
        int x = memfd_create("peer-export", MFD_CLOEXEC);
        CUmemGenericAllocationHandle h = 0;
        if (x < 0 || w_import(&h, (void *)(uintptr_t)x, CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR)) return 3;
        close(x);
        int u = n_imps ? imps[n_imps - 1].ufd : 0, held = urefs(), after = -1;
        w_release(h);
        for (int i = 0; i < 200 && (after = urefs()) != 0; i++) usleep(10000);
        printf("ufd=%d held=%d after=%d app_ufd_closed=%d\n", u, held, after, u > 0 && fcntl(u, F_GETFD) < 0);
        return 0;
    }
    if (!strcmp(c, "wrong")) {
        /* This process (the parent) exports e2, id 202: it answers "whose"
         * for it. e1 is an export of a process no shim knows. Both are
         * /dev/null opens: the same st_dev and st_ino. */
        int e1 = open("/dev/null", O_RDWR | O_CLOEXEC), e2 = -1, p[2];
        if (e1 < 0 || w_export(&e2, 8, CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR, 0) || e2 < 0 || pipe(p)) return 3;
        pthread_mutex_lock(&mu);
        if (n_exps) exps[n_exps - 1].id = 202;
        pthread_mutex_unlock(&mu);
        pid_t k = fork();
        if (k < 0) return 3;
        if (!k) {
            start_ctl();
            char o[640], w[512];
            CUmemGenericAllocationHandle h = 0;
            if (w_import(&h, (void *)(uintptr_t)e1, CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR)) _exit(3);
            int i = n_imps - 1, u = imps[i].ufd, peer0 = imps[i].peer;
            /* The app closes the shim's copy (a double close) and puts the
             * parent's export at that number. */
            if (u > 0) { close(u); if (dup2(e2, u) != u) _exit(4); }
            pthread_mutex_lock(&mu);
            resolve_import(&imps[i]);  /* as "quiesce" does */
            int peer = imps[i].peer;
            unsigned long long key = imps[i].key;
            pthread_mutex_unlock(&mu);
            int kept = u > 0 && syscall(SYS_kcmp, getpid(), getpid(), KCMP_FILE, u, e2) == 0;
            refusal(w, sizeof(w));
            snprintf(o, sizeof(o), "ufd=%d first_peer=%d credited=%d key=%llu app_file_kept=%d refusal=%s", u, peer0,
                     peer == getppid(), key, kept, w);
            if (write(p[1], o, strlen(o) + 1) < 0) _exit(4);
            _exit(0);
        }
        close(p[1]);
        int st = 0;
        waitpid(k, &st, 0);
        char o[640] = "";
        if (read(p[0], o, sizeof(o) - 1) < 0) return 4;
        printf("%s child_status=%d\n", o, st);
        return 0;
    }
    return 2;
}
'''


class ImportUfd(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not shutil.which("gcc") or not os.path.exists(os.path.join(F.CUDA_INC, "cuda.h")):
            raise unittest.SkipTest("needs gcc and cuda.h (CUDA_INC)")
        cls.tmp = tempfile.mkdtemp()
        t = cls.tmp
        for name, text in (("stub.c", STUB), ("probe.c", PROBE)):
            with open(os.path.join(t, name), "w") as f:
                f.write(text)
        subprocess.run(["gcc", "-shared", "-fPIC", "-o", os.path.join(t, "libcuda.so.1"), os.path.join(t, "stub.c")],
                       check=True)
        subprocess.run(["gcc", "-O2", "-rdynamic", "-I", F.SRC, "-I", F.CUDA_INC, "-o", os.path.join(t, "probe"),
                        os.path.join(t, "probe.c"), os.path.join(t, "libcuda.so.1"), "-Wl,-rpath," + t, "-ldl",
                        "-lpthread"], check=True)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def probe(self, case, **env):
        p = subprocess.run([os.path.join(self.tmp, "probe"), case], capture_output=True, text=True, timeout=60,
                           env=dict(os.environ, **env))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        out = dict(kv.split("=", 1) for kv in p.stdout.split() if "=" in kv)
        out["stderr"] = p.stderr
        return out

    def test_import_ufd_number_reused_by_the_app_is_never_closed_by_the_shim(self):
        out = self.probe("reuse")
        self.assertNotEqual(out.get("ufd"), "0", "no ufd kept: gap not reachable here")
        self.assertEqual(out["app_file_kept"], "1", "the shim closed the app's file at its old ufd number: %s" % out)
        self.assertTrue(out["refusal"].startswith("err_fd-identity"), out)

    def test_reused_number_holding_another_export_is_never_taken_for_the_import(self):
        out = self.probe("wrong", EXPORT_DEVNULL="1")
        self.assertEqual(out["child_status"], "0", out)
        self.assertNotEqual(out["ufd"], "0", "no ufd kept: gap not reachable here: %s" % out)
        self.assertEqual(out["first_peer"], "0", "the import's own exporter was found: %s" % out)
        self.assertEqual(out["credited"], "0", "the import was taken for the export at the reused number: %s" % out)
        self.assertEqual(out["key"], "0", out)
        self.assertEqual(out["app_file_kept"], "1", out)
        self.assertTrue(out["refusal"].startswith("err_fd-identity"), out)

    def test_the_keepers_reference_goes_with_the_copy(self):
        out = self.probe("drop")
        self.assertNotEqual(out["ufd"], "0", out)
        self.assertEqual(out["held"], "1", out)
        self.assertEqual(out["after"], "0", out)
        self.assertEqual(out["app_ufd_closed"], "1", out)

    def test_kcmp_denied_never_closes_a_copy_it_cannot_prove(self):
        out = self.probe("nokcmpsame")
        self.assertNotEqual(out.get("ufd"), "0", "no ufd kept: gap not reachable here")
        self.assertEqual(out["app_file_kept"], "1", "the shim closed a number it could not prove its own: %s" % out)
        self.assertTrue(out["refusal"].startswith("err_fd-identity-unproven"), out)

    def test_kcmp_denied_still_tells_another_file_by_device_and_inode(self):
        out = self.probe("nokcmp")
        self.assertNotEqual(out.get("ufd"), "0", "no ufd kept: gap not reachable here")
        self.assertEqual(out["app_file_kept"], "1", out)
        self.assertTrue(out["refusal"].startswith("err_fd-identity"), out)


if __name__ == "__main__":
    unittest.main(verbosity=2)
