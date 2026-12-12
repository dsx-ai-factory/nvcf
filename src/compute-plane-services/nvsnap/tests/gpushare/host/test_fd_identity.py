#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""Invariant 9: the identity of an exported fd is one the app cannot change.

The shim tells "this fd is that export" with kcmp(KCMP_FILE) against a
reference to the export. That reference must not be a number in the fd
table the app shares: the app can close it and put any file there. It is
held by a keeper thread with a fd table of its own (nvsnap-gs-keep), and
every fd the shim points at /dev/null is pointed there in "void", which
runs only with the app's threads frozen.

No GPU: a probe includes gpushare.c against a stub driver whose exports
are memfds, and the real nvsnap-gpu-suspend runs against a stub driver and
a fake rank. The test checks that (each fails on the code before):

  * T1: the app closes its copy of an export and the shim's reference, and
    puts one pipe at both numbers: nothing of it is voided;
  * T2: the app reuses only the reference's number for another file: that
    file survives, the real copy is voided;
  * T3, T4: an export whose reference number went to a later export is
    never answered (whose) or recorded (self-import) as the earlier one;
  * T5: cuMemRelease of an exported, never mapped handle closes no number
    in the app's table;
  * T7: with kcmp denied from the start, nothing is voided and nothing new
    refuses; the void reply says fd-identity-unverified;
  * T7b: kcmp that worked when the keeper started and is denied later
    refuses (fd-identity-unproven);
  * T8: "void" with app threads running is refused;
  * T9: the tool refuses to checkpoint a process with a keeper thread;
  * T10: a lock that fails after a release voids frozen before the undo,
    and a freeze that fails there is a failed rollback;
  * T11: a fork child never answers with the parent's identities;
  * the keeper blocks every signal, a process signal never lands on it,
    and a handoff stopped half way does not hold "void" up.
(T6, NCCL's verbs files, is in test_rdma_nccl.py.)

Run: python3 -I tests/gpushare/host/test_fd_identity.py
(CUDA_INC names the directory with cuda.h; default /usr/local/cuda/include.)
"""

import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from test_gate_sync import STUB as GS_STUB  # noqa: E402
from test_sync_open import STUB as TOOL_STUB  # noqa: E402

SRC = os.path.normpath(os.path.join(HERE, "../../../docker/agent/gpushare"))
CUDA_INC = os.environ.get("CUDA_INC", "/usr/local/cuda/include")

REFUSED_EXPORT = ("CUresult cuMemExportToShareableHandle(void *sh, unsigned long long h, int t, unsigned long long f)\n"
                  "{ (void)sh; (void)h; (void)t; (void)f; __atomic_add_fetch(&stub_exports, 1, __ATOMIC_SEQ_CST); "
                  "return 801; }")
# Each export is a new open file (a memfd), as the driver's fd is.
MEMFD_EXPORT = r"""
#define _GNU_SOURCE
#include <sys/mman.h>
CUresult cuMemExportToShareableHandle(void *sh, unsigned long long h, int t, unsigned long long f)
{
    (void)h; (void)t; (void)f;
    __atomic_add_fetch(&stub_exports, 1, __ATOMIC_SEQ_CST);
    int fd = memfd_create("nvexp", MFD_CLOEXEC);
    *(int *)sh = fd;
    return fd < 0;
}
static int stub_imports;
CUresult cuMemImportFromShareableHandle(unsigned long long *h, void *os, int t)
{ (void)os; (void)t; *h = 300 + __atomic_fetch_add(&stub_imports, 1, __ATOMIC_SEQ_CST); return 0; }
"""
assert GS_STUB.count(REFUSED_EXPORT) == 1
STUB = "#define _GNU_SOURCE\n" + GS_STUB.replace(REFUSED_EXPORT, MEMFD_EXPORT.replace("#define _GNU_SOURCE\n", ""))

PROBE = r"""
#define _GNU_SOURCE
#include "gpushare.c"
#include <linux/filter.h>
#include <linux/seccomp.h>
#include <sys/ptrace.h>
#include <sys/wait.h>

#ifndef GPUSHARE_KEEPER_THREAD
#define GPUSHARE_KEEPER_THREAD "nvsnap-gs-keep"
#endif

static const char *link_of(int fd)
{
    static char b[4][256];
    static int k;
    char p[64], *r = b[k++ % 4];
    snprintf(p, sizeof(p), "/proc/self/fd/%d", fd);
    ssize_t n = readlink(p, r, 255);
    r[n < 0 ? 0 : n] = 0;
    return r;
}
static int is(int fd, const char *prefix) { return !strncmp(link_of(fd), prefix, strlen(prefix)); }

/* An export of handle h: the app's fd. */
static int exp_fd(CUmemGenericAllocationHandle h)
{
    int fd = -1;
    return w_export(&fd, h, CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR, 0) == CUDA_SUCCESS ? fd : -1;
}
/* A number in this process's table, other than fd, open on the same file:
 * the shim's own reference, if it keeps one there. */
static int shim_dup(int fd)
{
    for (int i = 0; i < 1024; i++)
        if (i != fd && fcntl(i, F_GETFD) >= 0 && syscall(SYS_kcmp, getpid(), getpid(), KCMP_FILE, fd, i) == 0) return i;
    return -1;
}
static void set_last_id(unsigned long long id) { pthread_mutex_lock(&mu); exps[n_exps - 1].id = id; pthread_mutex_unlock(&mu); }

static int threads_named(const char *comm)
{
    DIR *d = opendir("/proc/self/task");
    int k = 0;
    for (struct dirent *e; d && (e = readdir(d));) {
        char p[64], c[32] = "";
        snprintf(p, sizeof(p), "/proc/self/task/%s/comm", e->d_name);
        FILE *f = e->d_name[0] == '.' ? NULL : fopen(p, "r");
        if (f && fgets(c, sizeof(c), f)) c[strcspn(c, "\n")] = 0, k += !strcmp(c, comm);
        if (f) fclose(f);
    }
    if (d) closedir(d);
    return k;
}
static int keeper_tid(void)
{
    DIR *d = opendir("/proc/self/task");
    int t = 0;
    for (struct dirent *e; d && !t && (e = readdir(d));) {
        char p[64], c[32] = "";
        snprintf(p, sizeof(p), "/proc/self/task/%s/comm", e->d_name);
        FILE *f = e->d_name[0] == '.' ? NULL : fopen(p, "r");
        if (f && fgets(c, sizeof(c), f) && !strcmp(c, GPUSHARE_KEEPER_THREAD "\n")) t = atoi(e->d_name);
        if (f) fclose(f);
    }
    if (d) closedir(d);
    return t;
}

/* kcmp fails with EPERM from now on, in every thread (as a seccomp
 * profile without it). */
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

/* cmd to this process's control thread with every app thread frozen (as
 * the tool does: not the library's threads), from a child. */
static int frozen_request(const char *cmd, char *rep, size_t n)
{
    int p[2];
    if (pipe(p)) return -1;
    prctl(PR_SET_PTRACER, PR_SET_PTRACER_ANY, 0, 0, 0);
    pid_t parent = getpid(), k = fork();
    if (k < 0) return -1;
    if (!k) {
        int tids[64], nt = 0;
        char path[64], r[512] = "";
        snprintf(path, sizeof(path), "/proc/%d/task", parent);
        DIR *d = opendir(path);
        for (struct dirent *e; d && (e = readdir(d));) {
            int tid = atoi(e->d_name);
            char cp[96], c[32] = "";
            snprintf(cp, sizeof(cp), "/proc/%d/task/%d/comm", parent, tid);
            FILE *f = tid > 0 ? fopen(cp, "r") : NULL;
            if (f && fgets(c, sizeof(c), f)) c[strcspn(c, "\n")] = 0;
            if (f) fclose(f);
            if (tid <= 0 || !strcmp(c, GPUSHARE_THREAD) || !strcmp(c, GPUSHARE_KEEPER_THREAD) || nt == 64) continue;
            if (ptrace(PTRACE_SEIZE, tid, 0, 0) || ptrace(PTRACE_INTERRUPT, tid, 0, 0)) _exit(3);
            int st;
            waitpid(tid, &st, __WALL);
            tids[nt++] = tid;
        }
        if (d) closedir(d);
        double t0 = secs();
        request(parent, cmd, -1, r, sizeof(r), NULL);
        snprintf(r + strlen(r), sizeof(r) - strlen(r), "|%.1f", secs() - t0);
        for (int i = 0; i < nt; i++) ptrace(PTRACE_DETACH, tids[i], 0, 0);
        if (write(p[1], r, strlen(r) + 1) < 0) _exit(4);
        _exit(0);
    }
    close(p[1]);
    int st;
    waitpid(k, &st, 0);
    ssize_t got = read(p[0], rep, n - 1);
    close(p[0]);
    rep[got < 0 ? 0 : got] = 0;
    return WIFEXITED(st) && !WEXITSTATUS(st) ? 0 : -1;
}

/* "void" as the tool sends it after a release (frozen); before invariant
 * 9, release voided (void_export_copies, mu held). */
static void void_now(char *rep, size_t n)
{
#ifdef GPUSHARE_FD_KEEPER
    __atomic_store_n(&void_armed, 1, __ATOMIC_SEQ_CST);
    if (frozen_request("void 0", rep, n)) snprintf(rep, n, "err frozen request failed");
#else
    pthread_mutex_lock(&mu);
    int nv = void_export_copies();
    pthread_mutex_unlock(&mu);
    snprintf(rep, n, "ok %d (release)", nv);
#endif
}
static void sp(char *s) { for (; *s; s++) if (*s == ' ') *s = '_'; }

/* SigBlk of a thread that blocks every signal it can. */
static char full_blk[64];
static void *block_all(void *a)
{
    sigset_t s;
    char l[256];
    sigfillset(&s);
    pthread_sigmask(SIG_BLOCK, &s, NULL);
    FILE *f = fopen("/proc/thread-self/status", "r");
    while (f && fgets(l, sizeof(l), f))
        if (!strncmp(l, "SigBlk:", 7)) sscanf(l + 7, "%63s", full_blk);
    if (f) fclose(f);
    return a;
}
static volatile int usr1_tid;
static void on_usr1(int s) { (void)s; usr1_tid = gettid(); }
static void *sleeper(void *a) { for (;;) pause(); return a; }
#ifdef GPUSHARE_FD_KEEPER
static void *hold_kmu(void *a) { pthread_mutex_lock(&kmu); __atomic_store_n((int *)a, 1, __ATOMIC_SEQ_CST); pause(); return NULL; }
#endif

int main(int argc, char **argv)
{
    const char *c = argc > 1 ? argv[1] : "";
    char rep[512] = "", r2[512] = "";
    start_ctl();
    if (!strcmp(c, "t7") && deny_kcmp()) return 3;
    if (!strcmp(c, "t1")) {
        int a = exp_fd(7), d = shim_dup(a), p[2];
        if (a < 0 || pipe(p)) return 3;
        close(a);
        if (d >= 0) close(d);
        dup2(p[0], a);
        if (d >= 0) dup2(p[0], d);
        close(p[0]);
        void_now(rep, sizeof(rep));
        sp(rep);
        printf("shim_dups=%d pipe_kept=%d void=%s keepers_left=%d\n", d >= 0, is(a, "pipe:") && (d < 0 || is(d, "pipe:")),
               rep, threads_named(GPUSHARE_KEEPER_THREAD));
        return 0;
    }
    if (!strcmp(c, "t2")) {
        int a = exp_fd(7), d = shim_dup(a), f = open("/dev/zero", O_RDONLY);
        if (a < 0 || f < 0) return 3;
        if (d >= 0) { close(d); dup2(f, d); }
        int n2 = dup(f);
        void_now(rep, sizeof(rep));
        /* The keeper exits at "void" (CRIU records one fd table per
         * process); no thread of it may stay for the checkpoint. */
        int keepers = 0;
        for (int i = 0; i < 300 && (keepers = threads_named(GPUSHARE_KEEPER_THREAD)); i++) usleep(10000);
        printf("unrelated_kept=%d real_voided=%d keepers_after_void=%d\n",
               is(f, "/dev/zero") && is(n2, "/dev/zero") && (d < 0 || is(d, "/dev/zero")), is(a, "/dev/null"),
               keepers);
        return 0;
    }
    if (!strcmp(c, "t3") || !strcmp(c, "t4")) {
        int a = exp_fd(7);
        set_last_id(101);
        int d = shim_dup(a);
        if (d >= 0) close(d);
        int b = exp_fd(8);
        set_last_id(102);
        if (!strcmp(c, "t3")) {
            request(getpid(), "whose", b, rep, sizeof(rep), NULL);
            sp(rep);
            printf("whose=%s\n", rep);
        } else {
            CUmemGenericAllocationHandle h = 0;
            if (w_import(&h, (void *)(uintptr_t)b, CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR)) return 3;
            printf("key=%llu\n", n_imps ? imps[n_imps - 1].key : 0ULL);
        }
        return 0;
    }
    if (!strcmp(c, "t5")) {
        int a = exp_fd(9), d = shim_dup(a), own = open("/dev/zero", O_RDONLY);
        if (a < 0 || own < 0) return 3;
        if (d >= 0) { close(d); dup2(own, d); close(own); own = d; }
        w_release(9);
        printf("own_kept=%d\n", is(own, "/dev/zero"));
        return 0;
    }
    if (!strcmp(c, "t7") || !strcmp(c, "t7b")) {
        int a = exp_fd(7);
        set_last_id(101);
        if (!strcmp(c, "t7b") && deny_kcmp()) return 3;
        request(getpid(), "whose", a, r2, sizeof(r2), NULL);
        CUmemGenericAllocationHandle h = 0;
        int b = dup(a);
        if (w_import(&h, (void *)(uintptr_t)b, CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR)) return 3;
        unsigned long long key = n_imps ? imps[n_imps - 1].key : 0ULL;
        void_now(rep, sizeof(rep));
        sp(rep); sp(r2);
        printf("copy_voided=%d whose=%s key=%llu void=%s\n", is(a, "/dev/null"), r2, key, rep);
        return 0;
    }
    if (!strcmp(c, "t8")) {
        if (exp_fd(7) < 0) return 3;
#ifdef GPUSHARE_FD_KEEPER
        __atomic_store_n(&void_armed, 1, __ATOMIC_SEQ_CST);  /* as after a release */
#endif
        request(getpid(), "void 0", -1, rep, sizeof(rep), NULL);
        sp(rep);
        printf("void=%s\n", rep);
        return 0;
    }
    if (!strcmp(c, "t11")) {
        int a = exp_fd(7);
        set_last_id(101);
        int p[2];
        if (a < 0 || pipe(p)) return 3;
        pid_t k = fork();
        if (!k) {
            start_ctl();
            char w[128] = "", o[256];
            request(getpid(), "whose", a, w, sizeof(w), NULL);
            CUmemGenericAllocationHandle h = 0;
            int b = dup(a);
            /* The parent is the exporter (it answers "whose"); the child
             * must never take the export for its own. */
            int self = 9;
            if (!w_import(&h, (void *)(uintptr_t)b, CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR))
                self = n_imps && imps[n_imps - 1].peer == getpid();
            /* Its own new export: its own keeper (not the parent's tid,
             * which does not exist here), so "whose" answers it. */
            char w2[128] = "";
            int c = exp_fd(9);
            if (c >= 0) set_last_id(202);
            request(getpid(), "whose", c, w2, sizeof(w2), NULL);
            sp(w); sp(w2);
            snprintf(o, sizeof(o), "child_whose=%s child_self=%d child_own=%s", w, self, w2);
            if (write(p[1], o, strlen(o) + 1) < 0) _exit(4);
            _exit(0);
        }
        close(p[1]);
        waitpid(k, NULL, 0);
        char o[256] = "";
        if (read(p[0], o, sizeof(o) - 1) < 0) return 4;
        request(getpid(), "whose", a, rep, sizeof(rep), NULL);
        sp(rep);
        printf("%s parent_whose=%s\n", o, rep);
        return 0;
    }
    if (!strcmp(c, "hygiene")) {
        if (exp_fd(7) < 0) return 3;
        int kt = keeper_tid();
        char p[64], l[256], blk[64] = "";
        snprintf(p, sizeof(p), "/proc/self/task/%d/status", kt);
        FILE *f = kt ? fopen(p, "r") : NULL;
        while (f && fgets(l, sizeof(l), f))
            if (!strncmp(l, "SigBlk:", 7)) sscanf(l + 7, "%63s", blk);
        if (f) fclose(f);
        pthread_t bt;
        pthread_create(&bt, NULL, block_all, NULL);
        pthread_join(bt, NULL);
        /* The app handles SIGUSR1 on its threads; the main thread blocks it,
         * so the kernel picks another thread that does not. */
        signal(SIGUSR1, on_usr1);
        pthread_t st;
        pthread_create(&st, NULL, sleeper, NULL);  /* an app thread that takes it */
        sigset_t s;
        sigemptyset(&s);
        sigaddset(&s, SIGUSR1);
        pthread_sigmask(SIG_BLOCK, &s, NULL);
        int on_keeper = 0, landed = 0;
        for (int i = 0; i < 20; i++) {
            usr1_tid = 0;
            kill(getpid(), SIGUSR1);
            for (int t = 0; t < 200 && !usr1_tid; t++) usleep(1000);
            landed += usr1_tid != 0;
            on_keeper += kt && usr1_tid == kt;
        }
        printf("keeper=%d sigblk=%s full=%s landed=%d on_keeper=%d\n", kt != 0, blk[0] ? blk : "none", full_blk, landed,
               on_keeper);
        return 0;
    }
    if (!strcmp(c, "midhandoff")) {
        if (exp_fd(7) < 0) return 3;
#ifdef GPUSHARE_FD_KEEPER
        int held = 0;
        pthread_t t;
        pthread_create(&t, NULL, hold_kmu, &held);
        while (!__atomic_load_n(&held, __ATOMIC_SEQ_CST)) usleep(1000);
#endif
        void_now(rep, sizeof(rep));
        char *bar = strrchr(rep, '|');
        printf("void_ok=%d void_secs=%s\n", !strncmp(rep, "ok", 2), bar ? bar + 1 : "none");
        return 0;
    }
    return 2;
}
"""

# A fake rank for the tool: answers its control socket from a thread named
# as the library's (left running by the freeze); "void" records whether its
# main thread was frozen. argv: LOG [keeper] [noptrace].
RANK = r"""
import ctypes, os, socket, sys, threading, time
log = open(sys.argv[1], "a")
opts = sys.argv[2:]
libc = ctypes.CDLL(None, use_errno=True)
if "noptrace" not in opts:
    libc.prctl(0x59616d61, ctypes.c_ulong(-1 & 0xffffffffffffffff), 0, 0, 0)  # PR_SET_PTRACER, any
if "keeper" in opts:
    def keep():
        libc.prctl(15, b"nvsnap-gs-keep", 0, 0, 0)
        while True:
            time.sleep(1)
    threading.Thread(target=keep, daemon=True).start()
s = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
s.bind("\0nvsnap-gpushare.%d" % os.getpid())
s.listen(16)
def state():
    with open("/proc/self/task/%d/stat" % os.getpid()) as f:
        return f.read().rsplit(")", 1)[1].split()[0]
released = False
def serve():
    global released
    libc.prctl(15, b"nvsnap-gpushare", 0, 0, 0)
    while True:
        c, _ = s.accept()
        cmd = c.recv(4096).rstrip(b"\0").decode()
        verb = cmd.split(" ")[0]
        extra = ""
        if verb == "void" and "novoid" in opts:  # a library without "void"
            rep = "err unknown command"
        elif verb == "void":
            frozen = state() == "t"
            extra = " frozen=%d" % frozen
            # As the shim: with no release since the last "void" it changes
            # nothing; after one it refuses to void unfrozen.
            rep = "ok 0 fd(s) pointed at /dev/null" if frozen else "err not frozen (thread %d is in state S)" % os.getpid()
            if not frozen and ("notreleased" in opts or not released):
                rep = "ok not released"
            elif frozen:
                released = False
        elif cmd == "quiesce":
            rep = "ok quiesced"
        elif cmd == "poll":
            rep = "ok idle 0"
        elif verb in ("release", "load", "fabmap", "remap", "resume", "open", "hold"):
            rep = "ok"
            released = released or verb == "release"
        else:
            rep = "err unknown command"
        log.write("%s%s\n" % (cmd, extra)); log.flush()
        c.send(rep.encode() + b"\0")
        c.close()
threading.Thread(target=serve, daemon=True).start()
print("ready", flush=True)
while True:
    time.sleep(0.05)
"""

LOCK_OK = "    state = LOCKED;\n    return 0;\n}"
assert TOOL_STUB.count(LOCK_OK) == 1
LOCK_STUB = TOOL_STUB.replace(LOCK_OK, "    if (getenv(\"STUB_LOCK_FAIL\")) return 1;\n" + LOCK_OK)


class FdIdentity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not shutil.which("gcc") or not os.path.exists(os.path.join(CUDA_INC, "cuda.h")):
            raise unittest.SkipTest("needs gcc and cuda.h (CUDA_INC)")
        try:
            with open("/proc/sys/kernel/yama/ptrace_scope") as f:
                if int(f.read()) > 1:
                    raise unittest.SkipTest("Yama ptrace_scope above 1: the probe cannot freeze itself")
        except OSError:
            pass
        cls.tmp = tempfile.mkdtemp()
        t = cls.tmp
        for name, text in (("stub.c", STUB), ("probe.c", PROBE), ("tstub.c", LOCK_STUB)):
            with open(os.path.join(t, name), "w") as f:
                f.write(text)
        subprocess.run(["gcc", "-shared", "-fPIC", "-o", os.path.join(t, "libcuda.so.1"), os.path.join(t, "stub.c")],
                       check=True)
        subprocess.run(["gcc", "-O2", "-rdynamic", "-I", SRC, "-I", CUDA_INC, "-o", os.path.join(t, "probe"),
                        os.path.join(t, "probe.c"), os.path.join(t, "libcuda.so.1"), "-Wl,-rpath," + t, "-ldl",
                        "-lpthread"], check=True)
        os.mkdir(os.path.join(t, "tool"))
        subprocess.run(["gcc", "-shared", "-fPIC", "-o", os.path.join(t, "tool", "libcuda.so.1"),
                        os.path.join(t, "tstub.c")], check=True)
        cls.tool = os.path.join(t, "nvsnap-gpu-suspend")
        subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-I", SRC, "-I", CUDA_INC, "-o", cls.tool,
                        os.path.join(SRC, "nvsnap-gpu-suspend.c"), "-ldl", "-lpthread"], check=True)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def probe(self, case):
        p = subprocess.run([os.path.join(self.tmp, "probe"), case], capture_output=True, text=True, timeout=60)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        out = dict(kv.split("=", 1) for kv in p.stdout.split() if "=" in kv)
        out["stderr"] = p.stderr
        return out

    def test_t1_closed_reference_and_copy_reused_by_one_file_voids_nothing(self):
        out = self.probe("t1")
        self.assertEqual(out["shim_dups"], "0", "the shim keeps its reference in the app's fd table: %s" % out)
        self.assertEqual(out["pipe_kept"], "1", "a file the app put at the export's numbers was voided: %s" % out)
        self.assertTrue(out["void"].startswith("ok"), out)
        self.assertEqual(out["keepers_left"], "0", "the keeper outlived void: %s" % out)

    def test_t2_reused_reference_number_keeps_the_other_file_and_voids_the_copy(self):
        out = self.probe("t2")
        self.assertEqual(out["unrelated_kept"], "1", out)
        self.assertEqual(out["real_voided"], "1", out)
        self.assertEqual(out["keepers_after_void"], "0", out)

    def test_t3_whose_answers_the_export_it_is(self):
        out = self.probe("t3")
        self.assertEqual(out["whose"], "ok_102", out)

    def test_t4_self_import_records_the_export_it_is(self):
        out = self.probe("t4")
        self.assertEqual(out["key"], "102", out)

    def test_t5_release_of_an_unmapped_export_closes_no_app_number(self):
        out = self.probe("t5")
        self.assertEqual(out["own_kept"], "1", out)

    def test_t7_kcmp_denied_from_the_start_keeps_mains_behaviour(self):
        out = self.probe("t7")
        self.assertEqual(out["copy_voided"], "0", out)        # site 1: nothing voided, no refusal
        self.assertEqual(out["whose"], "err_not_ours", out)   # site 2: unresolved, refused at the importer's quiesce
        self.assertEqual(out["key"], "0", out)                # site 3: no id
        self.assertTrue(out["void"].startswith("ok"), out)
        self.assertIn("fd-identity-unverified", out["void"], out)

    def test_t7b_kcmp_denied_after_it_worked_refuses(self):
        out = self.probe("t7b")
        self.assertEqual(out["copy_voided"], "0", out)
        self.assertTrue(out["void"].startswith("err_fd-identity-unproven"), out)
        self.assertEqual(out["whose"], "err_unproven", out)
        self.assertEqual(out["key"], "0", out)

    def test_t8_void_with_app_threads_running_is_refused(self):
        out = self.probe("t8")
        self.assertTrue(out["void"].startswith("err_not_frozen"), out)

    def test_t11_fork_child_never_answers_with_the_parents_identities(self):
        out = self.probe("t11")
        self.assertEqual(out["child_whose"], "err_not_ours", out)
        self.assertEqual(out["child_self"], "0", out)
        self.assertEqual(out["child_own"], "ok_202", out)
        self.assertEqual(out["parent_whose"], "ok_101", out)

    def test_keeper_blocks_signals_and_never_takes_the_apps(self):
        out = self.probe("hygiene")
        self.assertEqual(out["keeper"], "1", out)
        self.assertEqual(out["sigblk"], out["full"], "the keeper does not block every signal: %s" % out)
        self.assertEqual(out["landed"], "20", out)
        self.assertEqual(out["on_keeper"], "0", out)

    def test_handoff_stopped_half_way_does_not_hold_void(self):
        out = self.probe("midhandoff")
        self.assertEqual(out["void_ok"], "1", out)
        self.assertLess(float(out["void_secs"]), 2.0, out)

    # The tool.

    def rank(self, *opts):
        d = tempfile.mkdtemp(dir=self.tmp)
        log = os.path.join(d, "rank.log")
        p = subprocess.Popen([sys.executable, "-I", "-c", RANK, log, *opts], stdout=subprocess.PIPE, text=True)
        if p.stdout.readline().strip() != "ready":
            p.kill()
            raise RuntimeError("fake rank did not start")
        self.addCleanup(p.stdout.close)
        self.addCleanup(p.wait)
        self.addCleanup(p.kill)
        return p.pid, log

    def suspend(self, pid, **env):
        p = subprocess.run([self.tool, "--timeout-ms", "10000", "suspend", str(pid)], capture_output=True, text=True,
                           timeout=60, env=dict(os.environ, LD_LIBRARY_PATH=os.path.join(self.tmp, "tool"), **env))
        if "holder pid=" in p.stdout:
            holder = int(p.stdout.split("holder pid=")[1].split()[0])
            self.addCleanup(self.kill_holder, holder)
        return p

    def kill_holder(self, pid):
        try:
            with open("/proc/%d/cmdline" % pid, "rb") as f:
                if f.read().split(b"\0")[0] != self.tool.encode():
                    return
            os.kill(pid, 9)
        except OSError:
            pass

    def cmds(self, log):
        with open(log) as f:
            return [l.rstrip("\n") for l in f]

    def after_release(self, cmds):
        rel = [i for i, c in enumerate(cmds) if c.startswith("release")]
        self.assertTrue(rel, cmds)
        return [c for c in cmds[rel[0]:] if c.startswith("void")]

    def test_t9_tool_refuses_to_checkpoint_a_process_with_a_keeper(self):
        pid, log = self.rank("keeper")
        p = self.suspend(pid)
        out = p.stdout + p.stderr
        self.assertNotEqual(p.returncode, 0, out)
        self.assertIn("nvsnap-gs-keep", out)
        self.assertNotIn("suspended; holder pid=", out)

    def test_t9_tool_voids_frozen_after_release_and_checkpoints(self):
        pid, log = self.rank()
        p = self.suspend(pid)
        out = p.stdout + p.stderr
        self.assertEqual(p.returncode, 0, out)
        cmds = self.cmds(log)
        voids = self.after_release(cmds)
        self.assertEqual(voids, [voids[0]], cmds)
        self.assertTrue(voids[0].endswith("frozen=1"), cmds)
        # Before the release: the probe that the library knows "void".
        self.assertIn("void 0 frozen=0", cmds[:cmds.index(voids[0])], cmds)

    def test_t10_lock_failure_after_release_voids_frozen_before_the_undo(self):
        pid, log = self.rank()
        p = self.suspend(pid, STUB_LOCK_FAIL="1")
        out = p.stdout + p.stderr
        self.assertNotEqual(p.returncode, 0, out)
        cmds = self.cmds(log)
        rel = [i for i, c in enumerate(cmds) if c.startswith("release")]
        voids = [i for i, c in enumerate(cmds) if c.startswith("void") and rel and i > rel[0]]
        self.assertEqual(len(voids), 1, cmds)
        self.assertTrue(cmds[voids[0]].endswith("frozen=1"), cmds)
        undo = [i for i, c in enumerate(cmds) if c.split(" ")[0] in ("remap", "resume", "load")]
        self.assertTrue(undo and voids[0] < undo[0], cmds)
        self.assertIn("rolled back, the workload runs as before", out)

    def test_t10_unfrozen_void_of_an_unreleased_pid_rolls_back(self):
        pid, log = self.rank("noptrace", "notreleased")
        p = self.suspend(pid, STUB_LOCK_FAIL="1")
        out = p.stdout + p.stderr
        self.assertNotEqual(p.returncode, 0, out)
        self.assertIn("rolled back, the workload runs as before", out)
        self.assertNotIn("suspend failed and so did the rollback", out)

    def test_t10_library_without_void_is_refused_before_any_release(self):
        # A library that does not know "void" cannot make the app's copies
        # of its exported fds safe: refused while quiesced, so nothing is
        # released, and the workload resumes (the capture falls back).
        pid, log = self.rank("novoid")
        p = self.suspend(pid)
        out = p.stdout + p.stderr
        self.assertNotEqual(p.returncode, 0, out)
        self.assertIn('refused: pid=%d\'s libnvsnap_gpushare does not know "void"' % pid, out)
        cmds = self.cmds(log)
        self.assertFalse([c for c in cmds if c.startswith("release")], cmds)
        self.assertTrue([c for c in cmds if c.startswith("resume")], cmds)
        self.assertNotIn("suspended; holder pid=", out)
        self.assertNotIn("suspend failed and so did the rollback", out)

    def test_t10_freeze_failure_there_is_a_failed_rollback(self):
        pid, log = self.rank("noptrace")
        p = self.suspend(pid, STUB_LOCK_FAIL="1")
        out = p.stdout + p.stderr
        self.assertNotEqual(p.returncode, 0, out)
        self.assertIn("suspend failed and so did the rollback", out)
        # Asked unfrozen at most (the shim refuses that after a release).
        # A pid whose own release failed answers "ok not released" unfrozen:
        # that, and only that, lets the rollback run.
        self.assertFalse([c for c in self.cmds(log) if c.startswith("void") and not c.endswith("frozen=0")], out)


if __name__ == "__main__":
    unittest.main(verbosity=2)
