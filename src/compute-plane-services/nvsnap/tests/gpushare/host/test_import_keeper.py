#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""R1: the shim holds no long-lived fd in the app's table.

The shim must never act on a number in the app's fd table that it did not
get from the kernel in the same call on the same thread. A number it keeps
there past the call can be closed and reused by the app (a double close, a
close_range), and the shim then closes, reads, writes or accepts on the
app's file. Long-lived references live in the keeper's private table;
only "void", with the app's threads frozen, acts on app numbers.

No GPU: a probe includes gpushare.c against a stub driver (see
test_fd_identity.py). The test checks that:

  * an import whose exporter is not found keeps nothing in the app's
    table: 1000 import/release cycles under a 96-fd limit (kcmp working
    and denied) leave the app's next pipe2 its fds; the fd count is the
    same during an import as before it; an app thread that closes and
    reuses every number the shim added (before the release, and at the
    drop itself, through a test hook) never loses its file; an exporter
    that registers after the import is still found, through the
    keeper's copy; with no keeper, nothing is kept and "quiesce"
    refuses; the keeper's reference goes with the import;
  * 1000 export, lease and fork cycles, under the same limit, leave the
    app's fd count as it was, and a fork child keeps every number it
    inherited;
  * at every other place the shim keeps a number in the app's table, an
    app that closes the number and reuses it keeps its file: the lease
    pidfd ("hold", then "resume"), the control socket's listening socket
    (the app's own listener put at its number), a peer request socket
    while the peer has not answered;
  * a fork child's inherited control socket and lease pidfd are closed
    before fork returns (the atfork handler), so the child's own file at
    one of those numbers survives its first use of the shim, and the
    child's own control socket answers.

The import cases fail on 599db5d0d, which kept a dup in the app's table.
The lease, listening socket, peer socket and fork child cases fail there
too; they pass only once those references leave the app's table.

Run: python3 -I tests/gpushare/host/test_import_keeper.py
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

PROBE = r'''
#define _GNU_SOURCE
#include <dirent.h>
static void drop_hook(void);
#define GPUSHARE_IMPORT_DROP_HOOK() drop_hook()
#include "gpushare.c"
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <linux/filter.h>
#include <linux/seccomp.h>
#include <stddef.h>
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
/* The numbers open in this process's (the app's) table, but the
 * directory's own: in fds[] (1 each), and how many. */
#define NFD 4096
static int fdlist(char *fds)
{
    if (fds) memset(fds, 0, NFD);
    DIR *d = opendir("/proc/self/fd");
    if (!d) return -1;
    int n = 0, me = dirfd(d);
    struct dirent *e;
    while ((e = readdir(d)))
        if (e->d_name[0] != '.' && atoi(e->d_name) != me) {
            n++;
            if (fds && atoi(e->d_name) < NFD) fds[atoi(e->d_name)] = 1;
        }
    closedir(d);
    return n;
}
static int link_is(int fd, const char *prefix)
{
    char p[64], r[128];
    snprintf(p, sizeof(p), "/proc/self/fd/%d", fd);
    ssize_t n = readlink(p, r, sizeof(r) - 1);
    r[n < 0 ? 0 : n] = 0;
    return n > 0 && !strncmp(r, prefix, strlen(prefix));
}
static int is_pipe(int fd) { return link_is(fd, "pipe:"); }
/* The keeper's references to imports' fds. */
static int urefs(void)
{
    int k = 0;
    pthread_mutex_lock(&klmu);
    for (int i = 0; i < n_krefs; i++) k += krefs[i].kind == 'u';
    pthread_mutex_unlock(&klmu);
    return k;
}
static int urefs_settle(int want)  /* 1 s at most */
{
    int k = -1;
    for (int i = 0; i < 100 && (k = urefs()) != want; i++) usleep(10000);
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
/* An fd from an exporter no shim on this node knows (another pod, or a
 * peer that answered busy), imported then closed, as NCCL does. */
static int imp_one(CUmemGenericAllocationHandle *h)
{
    int x = memfd_create("peer-export", MFD_CLOEXEC);
    if (x < 0 || w_import(h, (void *)(uintptr_t)x, CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR)) return -1;
    close(x);
    return 0;
}
/* One request to this process's own control thread, as the tool sends it. */
static int ctl(const char *cmd, char *rep, size_t n)
{
    return request(getpid(), cmd, -1, rep, n, NULL);
}

/* The hostile app thread: it closes every number added to the app's table
 * since base and reuses it for a pipe (read end; the write end is closed,
 * so a read there ends at once), as a double close then a pipe2 would.
 * Each number reused is recorded, and later checked to be a pipe still. */
static char base[NFD];
static int reuse_armed, hook_ran, reused[64], n_reused;
static pthread_mutex_t reuse_mu = PTHREAD_MUTEX_INITIALIZER;
static void reuse_now(void)
{
    char now[NFD];
    if (fdlist(now) < 0) return;
    pthread_mutex_lock(&reuse_mu);
    for (int f = 3; f < NFD && n_reused < 64; f++) {
        if (!now[f] || base[f]) continue;
        int p[2];
        close(f);
        if (pipe2(p, O_CLOEXEC)) continue;
        close(p[1]);
        if (p[0] != f) { dup2(p[0], f); close(p[0]); }
        base[f] = 1;
        reused[n_reused++] = f;
    }
    pthread_mutex_unlock(&reuse_mu);
}
static int reused_lost(void)
{
    int lost = 0;
    for (int i = 0; i < n_reused; i++) lost += !is_pipe(reused[i]);
    return lost;
}
/* At the shim's drop of an import's fd (reuse armed). */
static void drop_hook(void)
{
    hook_ran++;
    if (reuse_armed) reuse_now();
}

/* N cycles of one kind under a 96-fd limit: the app's fd count after
 * them, and whether its pipe2 then works. */
static void limit96(void)
{
    struct rlimit rl = { 96, 96 };
    if (setrlimit(RLIMIT_NOFILE, &rl)) exit(3);
}
/* The app's fd count once no thread of the shim's is starting up (the
 * control thread's first backtrace loads the unwinder: a short-lived fd). */
static int settled_count(void)
{
    int a = fdlist(NULL), b;
    for (int i = 0; i < 100; i++, a = b) {
        usleep(20000);
        if ((b = fdlist(NULL)) == a) return a;
    }
    return a;
}
static void cycles_result(int n0, int bad)
{
    int p[2], ok = pipe2(p, O_CLOEXEC) == 0, e = ok ? 0 : errno;
    int after = settled_count() - 2 * ok;
    printf("failed_at=%d pipe2=%d errno=%d before=%d after=%d\n", bad, ok, e, n0, after);
}

/* A fake peer: a process listening on a control socket name of its own,
 * which answers its first request only once told to (go), as a peer
 * whose control thread is busy would. */
static pid_t fake_peer(int *accepted_r, int *go_w)
{
    int acc[2], go[2], up[2];
    if (pipe(acc) || pipe(go) || pipe(up)) return -1;
    pid_t k = fork();
    if (k < 0) return -1;
    if (!k) {
        struct sockaddr_un a;
        socklen_t len = sock_addr(getpid(), &a);
        int ls = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0);
        if (ls < 0 || bind(ls, (struct sockaddr *)&a, len) || listen(ls, 4)) _exit(3);
        char b = 'u';
        if (write(up[1], &b, 1) != 1) _exit(3);
        int s = accept4(ls, NULL, NULL, SOCK_CLOEXEC);
        char m[256];
        if (s < 0 || recv(s, m, sizeof(m), 0) < 0) _exit(3);
        if (write(acc[1], "a", 1) != 1 || read(go[0], &b, 1) != 1) _exit(3);
        msg_send(s, "err not ours", -1);
        usleep(100000);
        _exit(0);
    }
    char b;
    close(acc[1]), close(go[0]), close(up[1]);
    if (read(up[0], &b, 1) != 1) return -1;
    close(up[0]);
    *accepted_r = acc[0], *go_w = go[1];
    return k;
}
static void *importer(void *arg)
{
    CUmemGenericAllocationHandle h = 0;
    *(int *)arg = imp_one(&h);
    return NULL;
}

int main(int argc, char **argv)
{
    const char *c = argc > 1 ? argv[1] : "";
    int nokcmp = argc > 2 && !strcmp(argv[2], "nokcmp");
    char rep[512];
    if (nokcmp && deny_kcmp()) return 3;
    if (!strcmp(c, "emfile")) {
        /* The review's probe, at 1000 cycles: 96 fds, then the app's pipe2. */
        limit96();
        start_ctl();
        int n0 = settled_count(), bad = 0;
        for (int i = 0; i < 1000 && !bad; i++) {
            CUmemGenericAllocationHandle h = 0;
            if (imp_one(&h)) bad = i + 1;
            else w_release(h);
        }
        cycles_result(n0, bad);
        return 0;
    }
    if (!strcmp(c, "count")) {
        /* The app's fd count after each import (while it is held) and
         * after its release, N times. */
        start_ctl();
        CUmemGenericAllocationHandle h0 = 0;
        if (imp_one(&h0)) return 3;  /* the keeper is up from here on */
        w_release(h0);
        urefs_settle(0);
        int n0 = fdlist(NULL), held_max = n0, held_min = n0, kept = 0;
        for (int i = 0; i < 40; i++) {
            CUmemGenericAllocationHandle h = 0;
            if (imp_one(&h)) return 3;
            int k = fdlist(NULL);
            if (k > held_max) held_max = k;
            if (k < held_min) held_min = k;
            kept += urefs() == 1;
            w_release(h);
            urefs_settle(0);
        }
        printf("before=%d held_max=%d held_min=%d after=%d keeper_held=%d urefs=%d\n", n0, held_max, held_min,
               fdlist(NULL), kept, urefs());
        return 0;
    }
    if (!strcmp(c, "race")) {
        /* The app reuses every number the shim added: once between the
         * import and its release, and again at the drop itself. */
        start_ctl();
        CUmemGenericAllocationHandle h = 0;
        settled_count();  /* no number of a starting thread of the shim in base */
        fdlist(base);
        if (imp_one(&h)) return 3;
        reuse_now();
        reuse_armed = 1;
        w_release(h);  /* the app is done with the import: imps_forget drops it */
        reuse_armed = 0;
        printf("hook_ran=%d reused=%d app_files_lost=%d\n", hook_ran, n_reused, reused_lost());
        return 0;
    }
    if (!strcmp(c, "nokeeper")) {
        start_ctl();
        kset(KS_BROKEN, "test: no keeper");
        int n0 = fdlist(NULL);
        CUmemGenericAllocationHandle h = 0;
        if (imp_one(&h)) return 3;
        int n1 = fdlist(NULL);
        refusal(rep, sizeof(rep));
        printf("before=%d held=%d urefs=%d refusal=%s\n", n0, n1, urefs(), rep);
        return 0;
    }
    if (!strcmp(c, "drop")) {
        start_ctl();
        CUmemGenericAllocationHandle h = 0;
        if (imp_one(&h)) return 3;
        int held = urefs();
        w_release(h);
        printf("held=%d after=%d\n", held, urefs_settle(0));
        return 0;
    }
    if (!strcmp(c, "late")) {
        /* This process (the parent) exports e, unregistered (id 0) when
         * the child imports it: the child's "whose" finds no exporter.
         * Then the parent registers it (id 202) and the child's "quiesce"
         * lookup finds it, through the keeper's copy. argv[3] "nokcmp":
         * kcmp denied in the child (the importer) only. */
        start_ctl();
        int e = -1, go[2], back[2], res[2];
        if (w_export(&e, 8, CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR, 0) || e < 0 || pipe(go) || pipe(back) ||
            pipe(res))
            return 3;
        pthread_mutex_lock(&mu);
        if (n_exps) exps[n_exps - 1].id = 0;
        pthread_mutex_unlock(&mu);
        int child_nokcmp = argc > 3 && !strcmp(argv[3], "nokcmp");
        pid_t k = fork();
        if (k < 0) return 3;
        if (!k) {
            if (child_nokcmp && deny_kcmp()) _exit(3);
            start_ctl();
            char o[640], w[512], b;
            int n0 = fdlist(NULL);
            CUmemGenericAllocationHandle h = 0;
            if (w_import(&h, (void *)(uintptr_t)e, CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR)) _exit(3);
            int i = n_imps - 1, peer0 = imps[i].peer, n1 = fdlist(NULL);
            if (write(go[1], "r", 1) != 1 || read(back[0], &b, 1) != 1) _exit(4);
            pthread_mutex_lock(&mu);
            resolve_import(&imps[i]);  /* as "quiesce" does */
            int peer = imps[i].peer;
            unsigned long long key = imps[i].key;
            pthread_mutex_unlock(&mu);
            refusal(w, sizeof(w));
            snprintf(o, sizeof(o), "first_peer=%d found=%d key=%llu before=%d held=%d after=%d urefs=%d refusal=%s",
                     peer0, peer == getppid(), key, n0, n1, fdlist(NULL), urefs_settle(0), w);
            if (write(res[1], o, strlen(o) + 1) < 0) _exit(4);
            _exit(0);
        }
        char b, o[640] = "";
        if (read(go[0], &b, 1) != 1) return 4;
        pthread_mutex_lock(&mu);
        if (n_exps) exps[n_exps - 1].id = 202;
        pthread_mutex_unlock(&mu);
        if (write(back[1], "g", 1) != 1) return 4;
        close(res[1]);
        int st = 0;
        waitpid(k, &st, 0);
        if (read(res[0], o, sizeof(o) - 1) < 0) return 4;
        printf("%s child_status=%d\n", o, st);
        return 0;
    }
    if (!strcmp(c, "expcycles")) {
        /* cuMemCreate, export (the app closes its fd), cuMemRelease. */
        limit96();
        start_ctl();
        CUmemAllocationProp pr = { .type = CU_MEM_ALLOCATION_TYPE_PINNED,
                                   .requestedHandleTypes = CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR,
                                   .location = { .type = CU_MEM_LOCATION_TYPE_DEVICE, .id = 0 } };
        int n0 = settled_count(), bad = 0;
        for (int i = 0; i < 1000 && !bad; i++) {
            CUmemGenericAllocationHandle h = 0;
            int fd = -1;
            if (w_mem_create(&h, 2 << 20, &pr, 0) || w_export(&fd, h, CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR, 0) ||
                fd < 0)
                bad = i + 1;
            if (fd >= 0) close(fd);
            if (h) w_release(h);
        }
        cycles_result(n0, bad);
        return 0;
    }
    if (!strcmp(c, "leasecycles")) {
        /* "hold" takes a lease on the sender (this process), "resume"
         * ends it. */
        limit96();
        start_ctl();
        int n0 = settled_count(), bad = 0;
        for (int i = 0; i < 1000 && !bad; i++) {
            if (ctl("hold", rep, sizeof(rep)) || strcmp(rep, "ok held")) bad = i + 1;
            else if (ctl("resume", rep, sizeof(rep)) || strncmp(rep, "ok", 2)) bad = i + 1;
        }
        cycles_result(n0, bad);
        return 0;
    }
    if (!strcmp(c, "forkcycles")) {
        /* A fork child's first use starts its own control thread. The
         * parent's count stays; each child keeps every number it was
         * born with. */
        limit96();
        start_ctl();
        int n0 = settled_count(), bad = 0, kept_bad = 0;
        for (int i = 0; i < 1000 && !bad; i++) {
            pid_t k = fork();
            if (k < 0) { bad = i + 1; break; }
            if (!k) {
                char was[NFD], now[NFD];
                fdlist(was);
                start_ctl();
                fdlist(now);
                for (int f = 0; f < NFD; f++) if (was[f] && !now[f]) _exit(5);
                _exit(0);
            }
            int st = 0;
            if (waitpid(k, &st, 0) != k || !WIFEXITED(st)) bad = i + 1;
            else if (WEXITSTATUS(st) == 5) kept_bad++;
            else if (WEXITSTATUS(st)) bad = i + 1;
        }
        printf("inherited_closed=%d ", kept_bad);
        cycles_result(n0, bad);
        return 0;
    }
    if (!strcmp(c, "leasereuse")) {
        /* "hold": the lease on this process. The app closes the number the
         * shim's lease took in its table and reuses it; "resume" ends the
         * lease. */
        start_ctl();
        settled_count();  /* no number of a starting thread of the shim in base */
        fdlist(base);
        if (ctl("hold", rep, sizeof(rep)) || strcmp(rep, "ok held")) { printf("hold=%s\n", rep); return 3; }
        int seen = 0;
        char now[NFD];
        fdlist(now);
        for (int f = 3; f < NFD; f++) seen += now[f] && !base[f] && link_is(f, "anon_inode:[pidfd]");
        reuse_now();
        int r = ctl("resume", rep, sizeof(rep));
        printf("lease_in_app_table=%d reused=%d resume=%d app_files_lost=%d\n", seen, n_reused, r, reused_lost());
        return 0;
    }
    if (!strcmp(c, "listenreuse")) {
        /* The app closes the number of the shim's listening socket and puts
         * its own listener there; its own client connects to it. Then the
         * control socket's name gets a connection (the tool's). The app's
         * client must still be the app's to accept. */
        start_ctl();
        usleep(100000);  /* the control thread waits for connections */
        int n = -1;
        struct sockaddr_un me;
        socklen_t ml = sock_addr(getpid(), &me);
        for (int f = 3; n < 0 && f < NFD; f++) {
            struct sockaddr_un a;
            socklen_t al = sizeof(a);
            if (fcntl(f, F_GETFD) >= 0 && !getsockname(f, (struct sockaddr *)&a, &al) && al == ml &&
                !memcmp(&a, &me, ml))
                n = f;
        }
        if (n < 0) { printf("listen_in_app_table=0 app_conn_kept=1\n"); return 0; }
        struct sockaddr_un aa = { .sun_family = AF_UNIX };
        int an = snprintf(aa.sun_path + 1, sizeof(aa.sun_path) - 1, "probe-app.%d", (int)getpid());
        socklen_t al = (socklen_t)(offsetof(struct sockaddr_un, sun_path) + 1 + an);
        int a = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0);
        if (a < 0 || bind(a, (struct sockaddr *)&aa, al) || listen(a, 4)) return 3;
        close(n);
        if (dup2(a, n) != n) return 3;
        close(a);
        int cl = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0);
        if (cl < 0 || connect(cl, (struct sockaddr *)&aa, al)) return 3;
        int k = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
        int poked = k >= 0 && connect(k, (struct sockaddr *)&me, ml) == 0;
        usleep(300000);
        fcntl(n, F_SETFL, O_NONBLOCK);
        int got = accept4(n, NULL, NULL, SOCK_CLOEXEC) >= 0;
        printf("listen_in_app_table=1 poked=%d app_conn_kept=%d\n", poked, got);
        fflush(stdout);
        _exit(0);
    }
    if (!strcmp(c, "peerreuse")) {
        /* An app thread imports an fd; a peer on this node is asked
         * ("whose") and answers late. Meanwhile another app thread closes
         * every number the shim added and reuses it. */
        start_ctl();
        int acc = -1, go = -1;
        pid_t k = fake_peer(&acc, &go);
        if (k < 0) return 3;
        settled_count();  /* no number of a starting thread of the shim in base */
        fdlist(base);
        int ir = -9;
        pthread_t t;
        pthread_create(&t, NULL, importer, &ir);
        char b;
        int asked = read(acc, &b, 1) == 1;
        usleep(50000);  /* the importer waits for the answer */
        if (asked) reuse_now();
        if (write(go, "g", 1) != 1) return 4;
        pthread_join(t, NULL);
        int st = 0;
        waitpid(k, &st, 0);
        printf("asked=%d import=%d reused=%d app_files_lost=%d\n", asked, ir, n_reused, reused_lost());
        return 0;
    }
    if (!strcmp(c, "forkchild")) {
        /* The parent holds its control socket and a lease. In the fork
         * child, both numbers are free as fork returns (closed in the
         * atfork handler, before any app code). The child puts its own
         * pipe at the control socket's old number, then its first use of
         * the shim starts its own control thread: the pipe stays, and the
         * child's control socket answers. */
        start_ctl();
        settled_count();
        fdlist(base);
        if (ctl("hold", rep, sizeof(rep)) || strcmp(rep, "ok held")) { printf("hold=%s\n", rep); return 3; }
        int lf = listen_fd, lp = -1, res[2];
        char now[NFD];
        fdlist(now);
        for (int f = 3; f < NFD; f++) if (now[f] && !base[f] && link_is(f, "anon_inode:[pidfd]")) lp = f;
        if (lf < 0 || lp < 0 || pipe(res)) return 3;
        pid_t k = fork();
        if (k < 0) return 3;
        if (!k) {
            /* first thing in the child: are the inherited numbers free? */
            int lf_open = fcntl(lf, F_GETFD) >= 0, lp_open = fcntl(lp, F_GETFD) >= 0;
            int p[2];
            if (pipe2(p, O_CLOEXEC)) _exit(3);
            if (p[0] != lf) { dup2(p[0], lf); close(p[0]); }
            start_ctl();
            char r2[128] = "";
            int answered = ctl("tids", r2, sizeof(r2)) == 0 && !strncmp(r2, "ok tids", 7);
            char o[128];
            snprintf(o, sizeof(o), "child_listen_open=%d child_lease_open=%d child_pipe_kept=%d child_ctl=%d",
                     lf_open, lp_open, is_pipe(lf), answered);
            if (write(res[1], o, strlen(o) + 1) < 0) _exit(4);
            _exit(0);
        }
        char o[128] = "";
        int st = 0;
        waitpid(k, &st, 0);
        close(res[1]);
        if (read(res[0], o, sizeof(o) - 1) < 0) return 4;
        int r = ctl("resume", rep, sizeof(rep));
        printf("%s child_status=%d parent_ctl=%d\n", o, st, r == 0 && !strncmp(rep, "ok", 2));
        return 0;
    }
    return 2;
}
'''


class ImportKeeper(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not shutil.which("gcc") or not os.path.exists(os.path.join(F.CUDA_INC, "cuda.h")):
            raise unittest.SkipTest("needs gcc and cuda.h (CUDA_INC)")
        cls.tmp = tempfile.mkdtemp()
        t = cls.tmp
        for name, text in (("stub.c", F.STUB), ("probe.c", PROBE)):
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

    def probe(self, *args):
        p = subprocess.run([os.path.join(self.tmp, "probe")] + list(args), capture_output=True, text=True,
                           timeout=300)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        out = dict(kv.split("=", 1) for kv in p.stdout.split() if "=" in kv)
        out["stderr"] = p.stderr
        return out

    def check_cycles(self, *args):
        out = self.probe(*args)
        self.assertEqual(out["failed_at"], "0", out)
        self.assertEqual(out["pipe2"], "1", "the app's pipe2 failed after the cycles: %s" % out)
        self.assertEqual(out["after"], out["before"], "the shim left fds in the app's table: %s" % out)
        return out

    # Imports.

    def test_1000_import_release_cycles_under_96_fds_leave_the_app_its_fds(self):
        self.check_cycles("emfile")

    def test_1000_import_release_cycles_under_96_fds_leave_the_app_its_fds_kcmp_denied(self):
        self.check_cycles("emfile", "nokcmp")

    def check_count(self, *mode):
        out = self.probe("count", *mode)
        self.assertEqual((out["held_max"], out["held_min"]), (out["before"], out["before"]),
                         "an import changed the app's fd count: %s" % out)
        self.assertEqual(out["after"], out["before"], out)
        self.assertEqual(out["keeper_held"], "40", "the keeper did not hold each import's fd: %s" % out)
        self.assertEqual(out["urefs"], "0", out)

    def test_app_fd_count_unchanged_across_import_release_cycles(self):
        self.check_count()

    def test_app_fd_count_unchanged_across_import_release_cycles_kcmp_denied(self):
        self.check_count("nokcmp")

    def test_app_reusing_the_shims_numbers_around_an_imports_drop_keeps_its_files(self):
        out = self.probe("race")
        self.assertEqual(out["reused"], "0", "the shim held a number in the app's table for the import: %s" % out)
        self.assertEqual(out["app_files_lost"], "0", "the shim closed the app's file: %s" % out)
        self.assertNotEqual(out["hook_ran"], "0", "the drop hook never ran: %s" % out)

    def check_late(self, *mode):
        out = self.probe("late", "", *mode)
        self.assertEqual(out["child_status"], "0", out)
        self.assertEqual(out["first_peer"], "0", "the exporter was found at the import: %s" % out)
        self.assertEqual(out["held"], out["before"], "the import left an fd in the app's table: %s" % out)
        self.assertEqual((out["found"], out["key"]), ("1", "202"),
                         "the exporter that registered later was not found: %s" % out)
        self.assertEqual(out["after"], out["before"], out)
        self.assertEqual(out["urefs"], "0", "the keeper's reference stayed after the lookup found it: %s" % out)
        self.assertEqual(out["refusal"], "none", out)

    def test_late_exporter_found_through_the_keepers_copy(self):
        self.check_late()

    def test_late_exporter_found_through_the_keepers_copy_importer_kcmp_denied(self):
        self.check_late("nokcmp")

    def test_no_keeper_keeps_nothing_and_quiesce_refuses(self):
        out = self.probe("nokeeper")
        self.assertEqual(out["held"], out["before"], "an fd was kept in the app's table: %s" % out)
        self.assertEqual(out["urefs"], "0", out)
        self.assertTrue(out["refusal"].startswith("err_import_of_handle"), out)
        self.assertIn("no_known_exporter", out["refusal"], out)

    def test_the_keepers_reference_goes_with_the_import(self):
        out = self.probe("drop")
        self.assertEqual(out["held"], "1", out)
        self.assertEqual(out["after"], "0", out)

    # Exports, leases and forks: N cycles.

    def test_1000_export_cycles_under_96_fds(self):
        self.check_cycles("expcycles")

    def test_1000_export_cycles_under_96_fds_kcmp_denied(self):
        self.check_cycles("expcycles", "nokcmp")

    def test_1000_lease_cycles_under_96_fds(self):
        self.check_cycles("leasecycles")

    def test_1000_lease_cycles_under_96_fds_kcmp_denied(self):
        self.check_cycles("leasecycles", "nokcmp")

    def test_1000_fork_cycles_under_96_fds(self):
        out = self.check_cycles("forkcycles")
        self.assertEqual(out["inherited_closed"], "0", "a fork child closed a number it inherited: %s" % out)

    def test_1000_fork_cycles_under_96_fds_kcmp_denied(self):
        out = self.check_cycles("forkcycles", "nokcmp")
        self.assertEqual(out["inherited_closed"], "0", "a fork child closed a number it inherited: %s" % out)

    # The control plane's numbers, reused by the app.

    def test_app_reusing_the_lease_pidfds_number_keeps_its_file(self):
        out = self.probe("leasereuse")
        self.assertEqual(out["resume"], "0", out)
        self.assertEqual(out["app_files_lost"], "0", "ending the lease closed the app's file: %s" % out)
        self.assertEqual(out["lease_in_app_table"], "0", "the lease pidfd is a number in the app's table: %s" % out)

    def test_app_listener_at_the_control_sockets_number_keeps_its_connection(self):
        out = self.probe("listenreuse")
        self.assertEqual(out["app_conn_kept"], "1", "the control thread accepted the app's connection: %s" % out)
        self.assertEqual(out["listen_in_app_table"], "0",
                         "the control socket's listener is a number in the app's table: %s" % out)

    def test_app_reusing_a_peer_request_sockets_number_keeps_its_file(self):
        out = self.probe("peerreuse")
        self.assertEqual(out["asked"], "1", "the peer was never asked: %s" % out)
        self.assertEqual(out["import"], "0", out)
        self.assertEqual(out["app_files_lost"], "0", "the shim closed the app's file: %s" % out)
        self.assertEqual(out["reused"], "0", "the shim held numbers in the app's table during the request: %s" % out)

    def test_fork_child_frees_the_inherited_control_fds_before_app_code(self):
        out = self.probe("forkchild")
        self.assertEqual(out["child_status"], "0", out)
        self.assertEqual((out["child_listen_open"], out["child_lease_open"]), ("0", "0"),
                         "the child's inherited control socket or lease was open when fork returned: %s" % out)
        self.assertEqual(out["child_pipe_kept"], "1", "the child's first use closed its file: %s" % out)
        self.assertEqual(out["child_ctl"], "1", "the child's own control socket did not answer: %s" % out)
        self.assertEqual(out["parent_ctl"], "1", out)


if __name__ == "__main__":
    unittest.main(verbosity=2)
