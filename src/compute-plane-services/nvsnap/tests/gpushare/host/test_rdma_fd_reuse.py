#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""A number NCCL's verbs file had, reused by another verbs file, still counts.

The pauses (mx-pause, nixl-pause) and "quiesce" leave NCCL's RDMA files to
"release", which closes them: libnvsnap_ibv lists them (nvsnap_ibv_fds).
A file number is not a file. If NCCL's file is closed behind the library's
back and another verbs file is opened at the same number, the number alone
makes that file look like NCCL's: the check passes, "release" closes only
what the library holds, and CRIU fails on the other file after the
workload has stopped. The library lists a number only while it still holds
the file it opened there, so the check counts the other file and the
capture is refused before anything is released.

No NIC and no root: the real libnvsnap_ibv runs over test_ibv.py's fake
libibverbs, whose device file is a file in a temporary directory that
stands for /dev/infiniband's (FAKE_UVERBS), with a timerfd for its event
file (test_rdma_nccl.py's rdma_defines). The test checks that

  * NCCL's files alone pass the check, mx-pause and "quiesce";
  * NCCL's device file closed behind the library and its number reused by
    another verbs file counts, and mx-pause and "quiesce" refuse, with
    NCCL's device still open (nothing released);
  * the same through the library (ibv_close_device, then the number
    reused) counts;
  * another file on NCCL's file (a dup) counts;
  * "release" leaves no file of NCCL's device open (the library's copies
    of NCCL's files close with them);
  * with kcmp denied (a seccomp filter, as RuntimeDefault denies it),
    mx-pause and "quiesce" refuse before anything is released, named
    "fd-identity-unavailable", and the export checks (this process's own
    export, a peer's "whose", the copies "release" voids, "quiesce") fail
    closed with the same name instead of taking "different file";
  * end to end, nixl-pause in a vLLM worker refuses the reused number and
    passes with NCCL's files alone.

Run: python3 -I tests/gpushare/host/test_rdma_fd_reuse.py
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
from test_nixl_host import WORKER as NIXL_WORKER  # noqa: E402
from test_rdma_nccl import STUB, rdma_defines  # noqa: E402

# argv: CASE LIBNVSNAP_IBV FAKE_LIBIBVERBS. Opens one device through the
# library, as NCCL does, then, as CASE says:
#   owned    nothing else
#   reuse    closes NCCL's device file behind the library, and opens
#            another file on the device at the same number
#   closed   closes NCCL's device (ibv_close_device), and opens another
#            file on the device at the number its file had
#   dup      another file on NCCL's file (dup), at another number
#   suspend  "release" (nvsnap_ibv_suspend), then counts every RDMA file
#            left, NCCL's included
#   denied   kcmp denied (a seccomp filter), as a RuntimeDefault profile does
# or, without opening a device, the export checks (exps), with kcmp
# allowed ("export") or denied ("export-denied").
# then prints the pause's count, whether mx-pause and "quiesce" passed,
# and how many devices are still open in the fake verbs.
PROBE = r"""
#include "gpushare.c"
#include <linux/filter.h>
#include <linux/seccomp.h>
#include <stddef.h>
#include <sys/prctl.h>

/* As a seccomp profile that denies kcmp (RuntimeDefault without
 * CAP_SYS_PTRACE): EPERM. */
static void deny_kcmp(void)
{
    struct sock_filter f[] = {
        BPF_STMT(BPF_LD | BPF_W | BPF_ABS, offsetof(struct seccomp_data, nr)),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, SYS_kcmp, 0, 1),
        BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ERRNO | EPERM),
        BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ALLOW),
    };
    struct sock_fprog prog = { sizeof(f) / sizeof(f[0]), f };
    if (prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) || prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER, &prog)) exit(9);
}

/* The export checks (exps): one exported fd, and the app's own copy of it.
 * Prints whether this process finds its own export, what a peer asking
 * "whose" is told, how many copies "release" points at /dev/null, and
 * whether "quiesce" passed (and named the refusal). */
static int exports(int deny)
{
    int fd = open("/dev/null", O_RDONLY | O_CLOEXEC), app = dup(fd), sv[2];
    if (fd < 0 || app < 0 || socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv)) return 6;
    PUSH(exps, ((struct exp){ fd, 1, 0, 0 }));
    if (deny) deny_kcmp();
    unsigned long long key = 0;
    int mc = 0, self = self_export((void *)(uintptr_t)app, 0, &key, &mc) != 0;
    char who[64] = "";
    do_whose(app, sv[0]);
    if (recv(sv[1], who, sizeof(who) - 1, 0) < 0) return 6;
    pthread_mutex_lock(&mu);
    int voided = void_export_copies();
    pthread_mutex_unlock(&mu);
    char rep[GPUSHARE_REPLY_MAX];
    do_quiesce(rep, sizeof(rep));
    printf("self=%d whose_ok=%d whose_named=%d voided=%d quiesce_ok=%d quiesce_named=%d\n", self,
           !strncmp(who, "ok ", 3), !!strstr(who, FD_IDENTITY_TEXT), voided, !strcmp(rep, "ok quiesced"),
           !!strstr(rep, FD_IDENTITY_TEXT));
    return 0;
}

/* Only the library's commands (do_py, do_quiesce) and their replies: not
 * its internal scan, whose shape other changes may move. */
enum { MAX_FDS = 256 };

static int nccl_dev_fd(int (*fds)(int *, int))
{
    int v[MAX_FDS], n = fds(v, MAX_FDS);
    char p[64], l[512], want[512];
    snprintf(want, sizeof(want), "%s/uverbs0", getenv("IBDIR"));
    for (int i = 0; i < n && i < MAX_FDS; i++) {
        snprintf(p, sizeof(p), "/proc/self/fd/%d", v[i]);
        ssize_t k = readlink(p, l, sizeof(l) - 1);
        if (k > 0 && (l[k] = 0, !strcmp(l, want))) return v[i];
    }
    return -1;
}

/* Every RDMA file open (device files and event files), NCCL's included. */
static int rdma_open(void)
{
    char p[300], l[512];
    int n = 0;
    DIR *d = opendir("/proc/self/fd");
    if (!d) exit(8);
    for (struct dirent *e; (e = readdir(d));) {
        snprintf(p, sizeof(p), "/proc/self/fd/%s", e->d_name);
        ssize_t k = readlink(p, l, sizeof(l) - 1);
        if (k <= 0) continue;
        l[k] = 0;
        n += !strncmp(l, GPUSHARE_RDMA_DIR, strlen(GPUSHARE_RDMA_DIR)) || !strcmp(l, GPUSHARE_RDMA_EVENT);
    }
    closedir(d);
    return n;
}

static void open_at(int fd)
{
    char p[512];
    snprintf(p, sizeof(p), "%s/uverbs0", getenv("IBDIR"));
    int f = open(p, O_RDWR);
    if (f < 0) exit(6);
    if (f != fd && (dup2(f, fd) != fd || close(f))) exit(6);
}

int main(int argc, char **argv)
{
    if (argc < 4) return 2;
    const char *c = argv[1];
    void *h = dlopen(argv[2], RTLD_NOW | RTLD_LOCAL);
    if (!h) { puts(dlerror()); return 3; }
    void **(*list)(int *) = (void **(*)(int *))dlsym(h, "ibv_get_device_list");
    void *(*opendev)(void *) = (void *(*)(void *))dlsym(h, "ibv_open_device");
    int (*closedev)(void *) = (int (*)(void *))dlsym(h, "ibv_close_device");
    int (*fds)(int *, int) = (int (*)(int *, int))dlsym(h, "nvsnap_ibv_fds");
    if (!list || !opendev || !closedev || !fds) return 4;
    if (!strcmp(c, "export")) return exports(0);
    if (!strcmp(c, "export-denied")) return exports(1);
    void **l = list(NULL), *ctx = l ? opendev(l[0]) : NULL;
    if (!ctx) return 5;
    /* Loaded by the library's first call. */
    void *fk = dlopen(argv[3], RTLD_NOW | RTLD_NOLOAD);
    int (*live)(void) = fk ? (int (*)(void))dlsym(fk, "fake_open_contexts") : NULL;
    if (!live) return 4;
    int nccl = nccl_dev_fd(fds);
    if (nccl < 0) return 5;
    if (!strcmp(c, "reuse")) {
        close(nccl);  /* behind the library's back */
        open_at(nccl);
    } else if (!strcmp(c, "closed")) {
        closedev(ctx);
        open_at(nccl);
    } else if (!strcmp(c, "dup")) {
        if (dup(nccl) < 0) return 6;
    } else if (!strcmp(c, "denied")) {
        deny_kcmp();
    } else if (!strcmp(c, "suspend")) {
        /* "release": every file of NCCL's device closes, copies too. */
        int (*suspend)(char *, size_t) = (int (*)(char *, size_t))dlsym(h, "nvsnap_ibv_suspend");
        char r[256];
        int ok = suspend && suspend(r, sizeof(r)) == 0;
        printf("suspend_ok=%d left_open=%d devices_open=%d\n", ok, rdma_open(), live());
        return 0;
    }
    /* Without Python, mx-pause is the pause's RDMA check alone: "ok no
     * Python; N RDMA device file(s) open, M mapped", or "err N RDMA device
     * file(s) still open, M mapped (...)". */
    char rep[GPUSHARE_REPLY_MAX];
    do_py(rep, sizeof(rep), mx_py, sizeof(mx_py), "mx", "pause", "");
    int o = -1, m = -1;
    const char *s = strstr(rep, "; ");
    if (!strncmp(rep, "ok", 2) ? !s || sscanf(s, "; %d RDMA device file(s) open, %d mapped", &o, &m) != 2
                               : sscanf(rep, "err %d RDMA device file(s) still open, %d mapped", &o, &m) != 2)
        fprintf(stderr, "mx-pause: %s\n", rep);
    printf("pause_open=%d pause_mapped=%d mx_pause_ok=%d mx_named=%d\n", o, m, !strncmp(rep, "ok", 2),
           !!strstr(rep, FD_IDENTITY_TEXT));
    do_quiesce(rep, sizeof(rep));
    printf("quiesce_ok=%d quiesce_rdma=%d quiesce_named=%d\n", !strcmp(rep, "ok quiesced"),
           !!strstr(rep, "outside NCCL's verbs library"), !!strstr(rep, FD_IDENTITY_TEXT));
    printf("devices_open=%d\n", live());
    return 0;
}
"""

# nixl-pause's worker (test_nixl_host.py) runs this once libnvsnap_ibv is
# loaded: NCCL's device, opened through it, and, with REUSE, its file
# closed behind the library and the number reused by another verbs file.
NIXL_PRE = r"""
lib = ctypes.CDLL(os.environ["SHIM"], mode=os.RTLD_NOLOAD)
lib.ibv_get_device_list.restype = ctypes.POINTER(ctypes.c_void_p)
lib.ibv_open_device.restype = ctypes.c_void_p
lib.ibv_open_device.argtypes = [ctypes.c_void_p]
ctx = lib.ibv_open_device(lib.ibv_get_device_list(None)[0])
assert ctx
dev = os.path.join(os.environ["IBDIR"], "uverbs0")
a = (ctypes.c_int * 128)()
k = lib.nvsnap_ibv_fds(a, 128)
nccl = [f for f in a[:k] if os.readlink("/proc/self/fd/%d" % f) == dev][0]
if os.environ.get("REUSE"):
    os.close(nccl)
    f = os.open(dev, os.O_RDWR)
    if f != nccl:
        os.dup2(f, nccl)
        os.close(f)
"""


class RdmaFdReuse(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not shutil.which("gcc") or not os.path.exists(os.path.join(IBV_INC, "infiniband/verbs.h")) or \
                not os.path.exists(os.path.join(CUDA_INC, "cuda.h")):
            raise unittest.SkipTest("needs gcc, infiniband/verbs.h (IBV_INC) and cuda.h (CUDA_INC)")
        cls.tmp = t = tempfile.mkdtemp()
        cls.ib = os.path.join(t, "ib")
        os.mkdir(cls.ib)
        with open(os.path.join(cls.ib, "uverbs0"), "wb") as f:
            f.write(b"\0" * 4096)
        os.mkdir(os.path.join(t, "fake"))
        cls.fake = os.path.join(t, "fake", "libibverbs.so.1")
        cls.shim = os.path.join(t, "libnvsnap_ibv.so")
        for name, text in (("fake.c", FAKE), ("fake.map", FAKE_MAP), ("stub.c", STUB), ("probe.c", PROBE)):
            with open(os.path.join(t, name), "w") as f:
                f.write(text)

        def cc(*args):
            subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-I", IBV_INC, "-I", SRC, "-I", CUDA_INC,
                            *rdma_defines(cls.ib), *args], check=True)
        subprocess.run(["gcc", "-shared", "-fPIC", "-I", IBV_INC,
                        "-Wl,--version-script=" + os.path.join(t, "fake.map"), "-o", cls.fake,
                        os.path.join(t, "fake.c")], check=True)
        cc("-fPIC", "-shared", "-fvisibility=hidden", "-Wl,-soname,libnvsnap_ibv.so",
           "-Wl,--version-script=" + os.path.join(SRC, "nvsnap_ibv.map"), "-o", cls.shim,
           os.path.join(SRC, "nvsnap_ibv.c"), "-ldl", "-lpthread")
        cc("-shared", "-fPIC", "-o", os.path.join(t, "libcuda.so.1"), os.path.join(t, "stub.c"))
        cc("-fpatchable-function-entry=4", "-shared", "-fPIC", "-o", os.path.join(t, "libnvsnap_gpushare.so"),
           os.path.join(SRC, "gpushare.c"), "-ldl", "-lpthread")
        cc("-o", os.path.join(t, "nvsnap-gpu-suspend"), os.path.join(SRC, "nvsnap-gpu-suspend.c"), "-ldl", "-lpthread")
        cc("-Wno-unused-function", "-o", os.path.join(t, "probe"), os.path.join(t, "probe.c"),
           os.path.join(t, "libcuda.so.1"), "-Wl,-rpath," + t, "-ldl", "-lpthread")
        cls.env = dict(os.environ, LD_LIBRARY_PATH=t, IBDIR=cls.ib, NVSNAP_IBV_REAL_LIB=cls.fake,
                       FAKE_UVERBS=os.path.join(cls.ib, "uverbs0"))

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def probe(self, case):
        p = subprocess.run([os.path.join(self.tmp, "probe"), case, self.shim, self.fake],
                           capture_output=True, text=True, timeout=60, env=self.env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        return dict(kv.split("=", 1) for kv in p.stdout.split())

    def test_nccls_files_alone_pass(self):
        out = self.probe("owned")
        self.assertEqual((out["pause_open"], out["pause_mapped"]), ("0", "0"), out)
        self.assertEqual((out["mx_pause_ok"], out["quiesce_ok"]), ("1", "1"), out)

    def test_release_closes_every_file_of_nccls_device(self):
        out = self.probe("suspend")
        self.assertEqual((out["suspend_ok"], out["left_open"], out["devices_open"]), ("1", "0", "0"),
                         "RDMA files left after the release: %s" % out)

    def test_kcmp_denied_refuses_named_before_release(self):
        # A seccomp profile that denies kcmp: NCCL's files cannot be told
        # from another's at the same number. mx-pause refuses before it
        # pauses anything, quiesce refuses, both with the named reason the
        # agent classes (metrics.FDIdentityText); NCCL's device stays open.
        out = self.probe("denied")
        self.assertEqual((out["mx_pause_ok"], out["mx_named"]), ("0", "1"), out)
        self.assertEqual((out["quiesce_ok"], out["quiesce_named"]), ("0", "1"), out)
        self.assertEqual(out["devices_open"], "1", "something was released: %s" % out)

    def test_export_checks_find_the_exported_file(self):
        out = self.probe("export")
        self.assertEqual((out["self"], out["whose_ok"], out["voided"], out["quiesce_ok"]), ("1", "1", "1", "1"), out)

    def test_export_checks_fail_closed_when_kcmp_is_denied(self):
        # Before: a denied kcmp read as "another file": not our export, a
        # peer told "not ours", the app's copy left open, and quiesce passed.
        out = self.probe("export-denied")
        self.assertEqual((out["self"], out["whose_ok"], out["whose_named"]), ("0", "0", "1"), out)
        self.assertEqual(out["voided"], "-1", "release would leave the app's copy of its export open: %s" % out)
        self.assertEqual((out["quiesce_ok"], out["quiesce_named"]), ("0", "1"), out)

    def test_reused_number_counts_and_refuses_before_release(self):
        out = self.probe("reuse")
        self.assertGreaterEqual(int(out["pause_open"]), 1,
                                "another verbs file at NCCL's old number was taken for NCCL's: %s" % out)
        self.assertEqual(out["mx_pause_ok"], "0", "mx-pause passed with another verbs file open: %s" % out)
        self.assertEqual((out["quiesce_ok"], out["quiesce_rdma"]), ("0", "1"),
                         "quiesce did not refuse on the RDMA file: %s" % out)
        self.assertEqual(out["devices_open"], "1", "something was released: %s" % out)

    def test_number_reused_after_the_library_closed_it_counts(self):
        out = self.probe("closed")
        self.assertEqual((out["pause_open"], out["mx_pause_ok"], out["quiesce_ok"]), ("1", "0", "0"), out)

    def test_another_file_on_nccls_file_counts(self):
        out = self.probe("dup")
        self.assertEqual((out["pause_open"], out["mx_pause_ok"], out["quiesce_ok"]), ("1", "0", "0"), out)

    def nixl_pause(self, **env):
        env = dict(self.env, LD_PRELOAD=os.path.join(self.tmp, "libnvsnap_gpushare.so"), SHIM=self.shim,
                   PRE=NIXL_PRE, **env)
        env.pop("VLLM_NIXL_SIDE_CHANNEL_HOST", None)
        log = os.path.join(self.tmp, "log.%s" % self._testMethodName)
        w = subprocess.Popen([sys.executable, "-I", "-c", NIXL_WORKER, log, "ok"], env=env,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.addCleanup(w.stderr.close)
        self.addCleanup(w.stdout.close)
        self.addCleanup(w.wait)
        self.addCleanup(w.kill)
        line = w.stdout.readline().strip()
        if line != "ready":
            w.kill()
            self.fail("worker did not start: %r %s" % (line, w.stderr.read()))
        return subprocess.run([os.path.join(self.tmp, "nvsnap-gpu-suspend"), "nixl-pause", str(w.pid)],
                              env=self.env, capture_output=True, text=True, timeout=150)

    def test_nixl_pause_passes_with_nccls_files_alone(self):
        p = self.nixl_pause()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("released on 1 worker(s)", p.stdout)

    def test_nixl_pause_refuses_a_reused_number(self):
        p = self.nixl_pause(REUSE="1")
        self.assertNotEqual(p.returncode, 0, p.stdout)
        self.assertIn("RDMA device files still open after the release", p.stdout + p.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
