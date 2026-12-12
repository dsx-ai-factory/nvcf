#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""nvsnap-gpu-suspend ends every run with one machine-readable result line
on stderr, and its exit status follows that line's outcome.

The line is `nvsnap-result v1 {"verb":…,"outcome":…,"source":…,"class":…}`
(docs/design/GPUSHARE.md, "Result line"). The exit status is 0 for "ok",
10 for "refused", 20 for "failed" with the source "resumed", and 30 for
"failed" with the source in any other state. The agent reads the line
instead of the tool's text (internal/agent/gpushare_result.go); the text
lines stay, for agents that predate the line.

No GPU: the tool is built against a stub libcuda.so.1 whose checkpoint
calls fail on demand (STUB_FAIL lists the steps that fail), and the fake
rank of test_sync_open answers its control socket. The test checks, for
every outcome, the line and the exit status:

  * ok: a suspend (source suspended), a stop (suspended), a resume through
    the holder and a resume after stop (resumed);
  * refused: a usage error, an unknown action, a second suspend of a
    suspended pid, a run on a pid another run is suspending (busy), a
    stop with no holder, a pid that does not exist (source exited);
  * ok for `state`: the state it saw (resumed, locked or suspended);
  * failed, source resumed: a lock that fails and is rolled back, a
    quiesce that fails and every rank resumed;
  * failed, source suspended: a lock that fails and whose rollback fails
    too, and a resume after stop whose CUDA restore fails;
  * failed, source unknown: a quiesce that fails and a rank that does not
    resume (its launches stay held);

and that the line is the last line of stderr, printed once, valid JSON,
and that the text an older agent matches is still printed.

Run: python3 -I tests/gpushare/host/test_result_line.py
(CUDA_INC names the directory with cuda.h; default /usr/local/cuda/include.)
"""

import fcntl
import json
import os
import resource
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from test_sync_open import CUDA_INC, RANK, SRC  # noqa: E402

PREFIX = "nvsnap-result "

# One process's checkpoint state, kept by the process that drives it and
# starting at STUB_STATE (default RUNNING; a resume after stop starts
# CHECKPOINTED); a step named in STUB_FAIL fails (a failed lock still
# leaves the process LOCKED, as a lock that timed out on one rank can).
STUB = r"""
#include <stdlib.h>
#include <string.h>
typedef int CUresult;
enum { RUNNING = 0, LOCKED = 1, CHECKPOINTED = 2, FAILED = 3 };  /* CUprocessState */
static int state = RUNNING;
__attribute__((constructor)) static void init(void) { const char *s = getenv("STUB_STATE"); if (s) state = atoi(s); }
static int fails(const char *step) { const char *f = getenv("STUB_FAIL"); return f && strstr(f, step); }
#include <unistd.h>
/* STUB_FAIL "holderdies": the suspend holder (the only caller of cuInit
 * in a suspend) dies before it reports. */
CUresult cuInit(unsigned f) { (void)f; if (fails("holderdies")) _exit(9); return 0; }
CUresult cuGetErrorName(CUresult r, const char **s) { *s = r ? "stub error" : "CUDA_SUCCESS"; return 0; }
/* STUB_LOCK_MARK: the lock creates this file, then waits until it is
 * removed (at most 20 s): a run held in its lock. */
#include <stdio.h>
static void lock_wait(void)
{
    const char *m = getenv("STUB_LOCK_MARK");
    FILE *f = m ? fopen(m, "w") : NULL;
    if (!f) return;
    fclose(f);
    for (int i = 0; i < 2000 && access(m, F_OK) == 0; i++) usleep(10000);
}
CUresult cuCheckpointProcessLock(int pid, void *a)
{
    (void)pid; (void)a; lock_wait();
    if (fails("lockdead")) { state = FAILED; return 1; }
    state = LOCKED; return fails("lock") ? 1 : 0;
}
CUresult cuCheckpointProcessCheckpoint(int pid, void *a)
{ (void)pid; (void)a; if (fails("checkpoint")) return 1; state = CHECKPOINTED; return 0; }
CUresult cuCheckpointProcessRestore(int pid, void *a)
{ (void)pid; (void)a; if (fails("restore")) return 1; state = LOCKED; return 0; }
CUresult cuCheckpointProcessUnlock(int pid, void *a)
{ (void)pid; (void)a; if (fails("unlock")) return 1; state = RUNNING; return 0; }
CUresult cuCheckpointProcessGetState(int pid, int *s) { (void)pid; if (fails("getstate")) return 1; *s = state; return 0; }
/* STUB_TID_SELF: the restore thread is the main thread, so a SIGSTOPped
 * process reads as stopped. */
CUresult cuCheckpointProcessGetRestoreThreadId(int pid, int *tid) { *tid = getenv("STUB_TID_SELF") ? pid : 0; return 0; }
"""

# A rank whose library cannot quiesce ("err ..."), and whose "resume"
# works or not (argv[1] "resumes" / "stuck"). No "hold": the tool quiesces
# one rank at a time, as with an older library.
RANK_NO_QUIESCE = r"""
import os, socket, sys
resumes = sys.argv[1] == "resumes"
s = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
s.bind("\0nvsnap-gpushare.%d" % os.getpid())
s.listen(16)
print("ready", flush=True)
while True:
    c, _ = s.accept()
    cmd = c.recv(4096).rstrip(b"\0").decode()
    if cmd == "quiesce":
        rep = "err cannot release an IPC export"
    elif cmd == "resume":
        rep = "ok resumed" if resumes else "err state lock held"
    else:
        rep = "err unknown command"
    c.send(rep.encode() + b"\0")
    c.close()
"""

def start_time(pid):
    """pid's start time (/proc/PID/stat field 22, clock ticks since boot)."""
    with open("/proc/%d/stat" % pid) as f:
        return int(f.read().rsplit(")", 1)[1].split()[19])


EXIT = {("ok", None): 0, ("refused", None): 10, ("failed", "resumed"): 20, ("failed", "other"): 30}


def want_exit(outcome, source):
    if outcome == "failed":
        return EXIT[("failed", "resumed" if source == "resumed" else "other")]
    return EXIT[(outcome, None)]


# TOOL_HOOK for the tests: at the point named $HOOK_AT, write $HOOK_TEXT
# to $HOOK_FILE (a marker or a result in the tool's state directory), then
# sleep $HOOK_SLEEP_MS.
HOOK_H = r"""
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/stat.h>
static void test_hook(const char *at, int pid)
{
    const char *w = getenv("HOOK_AT"), *f = getenv("HOOK_FILE"), *t = getenv("HOOK_TEXT");
    const char *ms = getenv("HOOK_SLEEP_MS");
    (void)pid;
    if (!w || strcmp(w, at)) return;
    if (f && t) {
        FILE *o = fopen(f, "w");
        if (o) fputs(t, o), fclose(o);
    }
    if (ms) usleep((useconds_t)atoi(ms) * 1000);
    /* $HOOK_DIRIFY: that file becomes a directory with an entry, which
     * unlink cannot remove. */
    /* $HOOK_UNLINK: that file is gone (someone else removed it). */
    const char *ul = getenv("HOOK_UNLINK");
    if (ul) unlink(ul);
    const char *dz = getenv("HOOK_DIRIFY");
    if (dz) {
        char e[4096];
        unlink(dz);
        mkdir(dz, 0700);
        snprintf(e, sizeof(e), "%s/x", dz);
        FILE *o = fopen(e, "w");
        if (o) fclose(o);
    }
}
"""


class ResultLine(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not shutil.which("gcc") or not os.path.exists(os.path.join(CUDA_INC, "cuda.h")):
            raise unittest.SkipTest("needs gcc and cuda.h (CUDA_INC)")
        try:
            with open("/proc/sys/kernel/yama/ptrace_scope") as f:
                if int(f.read()) > 1:
                    raise unittest.SkipTest("Yama ptrace_scope above 1: the holder cannot freeze the fake rank")
        except OSError:
            pass
        cls.tmp = tempfile.mkdtemp()
        with open(os.path.join(cls.tmp, "stub.c"), "w") as f:
            f.write(STUB)
        subprocess.run(["gcc", "-shared", "-fPIC", "-o", os.path.join(cls.tmp, "libcuda.so.1"),
                        os.path.join(cls.tmp, "stub.c")], check=True)
        cls.tool = os.path.join(cls.tmp, "nvsnap-gpu-suspend")
        subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-I", SRC, "-I", CUDA_INC, "-o", cls.tool,
                        os.path.join(SRC, "nvsnap-gpu-suspend.c"), "-ldl", "-lpthread"], check=True)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def setUp(self):
        d = tempfile.mkdtemp(dir=self.tmp)
        self.log = os.path.join(d, "rank.log")
        p = subprocess.Popen([sys.executable, "-I", "-c", RANK, self.log], stdout=subprocess.PIPE, text=True)
        if p.stdout.readline().strip() != "ready":
            p.kill()
            raise RuntimeError("fake rank did not start")
        self.addCleanup(p.stdout.close)
        self.addCleanup(p.wait)
        self.addCleanup(p.kill)
        self.pid = p.pid

    def good_rank(self):
        """Another fake rank like setUp's (its log beside it)."""
        p = subprocess.Popen([sys.executable, "-I", "-c", RANK, self.log + ".2"], stdout=subprocess.PIPE, text=True)
        self.addCleanup(p.stdout.close)
        self.addCleanup(p.wait)
        self.addCleanup(p.kill)
        self.assertEqual(p.stdout.readline().strip(), "ready")
        return p.pid

    def other_rank(self, *argv):
        p = subprocess.Popen([sys.executable, "-I", "-c", RANK_NO_QUIESCE, *argv], stdout=subprocess.PIPE, text=True)
        self.addCleanup(p.stdout.close)
        self.addCleanup(p.wait)
        self.addCleanup(p.kill)
        self.assertEqual(p.stdout.readline().strip(), "ready")
        return p.pid

    def tool_run(self, *args, fail="", state=0, env=None):
        env = {**os.environ, "LD_LIBRARY_PATH": self.tmp, "STUB_FAIL": fail, "STUB_STATE": str(state), **(env or {})}
        return subprocess.run([self.tool, *args], env=env, capture_output=True, text=True, timeout=60)

    def result(self, p, verb, outcome, source, cls=None):
        """Check p's result line and exit status; return the line's fields."""
        out = p.stdout + p.stderr
        err = [l for l in p.stderr.split("\n") if l]
        self.assertTrue(err, "no stderr at all:\n" + out)
        self.assertTrue(err[-1].startswith(PREFIX), "the last line of stderr is not the result line:\n" + out)
        self.assertEqual(sum(l.startswith(PREFIX) for l in out.split("\n")), 1, "not exactly one result line:\n" + out)
        version, _, body = err[-1][len(PREFIX):].partition(" ")
        self.assertEqual(version, "v1", out)
        fields = json.loads(body)
        self.assertEqual(sorted(fields), ["class", "outcome", "source", "verb"], out)
        self.assertEqual((fields["verb"], fields["outcome"], fields["source"]), (verb, outcome, source), out)
        if cls is not None:
            self.assertEqual(fields["class"], cls, out)
        self.assertEqual(p.returncode, want_exit(outcome, source), out)
        return fields

    def suspend(self):
        s = self.tool_run("suspend", str(self.pid))
        self.addCleanup(self.tool_run, "resume", str(self.pid))
        return s

    # ok

    def test_suspend_then_resume_through_the_holder(self):
        s = self.suspend()
        self.result(s, "suspend", "ok", "suspended", "none")
        self.result(self.tool_run("resume", str(self.pid)), "resume", "ok", "resumed", "none")

    def test_suspend_stop_then_resume(self):
        self.result(self.suspend(), "suspend", "ok", "suspended")
        self.result(self.tool_run("stop", str(self.pid)), "stop", "ok", "suspended", "none")
        self.result(self.tool_run("resume", str(self.pid), state=2), "resume", "ok", "resumed", "none")

    def test_state_reports_what_it_saw(self):
        for state, source in ((0, "resumed"), (1, "locked"), (2, "suspended")):
            self.result(self.tool_run("state", str(self.pid), state=state), "state", "ok", source, "none")

    # refused

    def test_usage_error_is_refused(self):
        # Review of #3985 (P1-b): a usage refusal touches nothing, but it
        # says where the workload is only for a verb that never leaves it
        # elsewhere; a suspend's pid may already be suspended.
        p = self.tool_run("--sync-open", "5", "suspend", str(self.pid))
        self.result(p, "suspend", "refused", "unknown", "usage")
        self.assertIn("--sync-open goes with --fabric-map", p.stderr)
        if os.path.exists(self.log):
            with open(self.log) as f:
                self.assertEqual(f.read(), "", "the rank was asked something")

    def test_usage_error_says_where_the_verb_leaves_the_workload(self):
        # Review of #3985 (P1-b): every usage refusal said "resumed", so a
        # resume refused for its options (after stop: SIGSTOPped and
        # CHECKPOINTED) told the agent the workload served.
        want = {"resume": "suspended", "open": "suspended", "stop": "suspended", "full-restore": "suspended",
                "mx-resume": "suspended", "nixl-resume": "suspended", "unlock": "unknown", "state": "unknown",
                "lock": "unknown", "mx-pause": "resumed", "nixl-pause": "resumed"}
        for verb, source in want.items():
            p = self.tool_run("--sync-open", "5", verb, str(self.pid))
            self.result(p, verb, "refused", source, "usage")
            p = self.tool_run(verb, "not-a-pid")
            self.result(p, verb, "refused", source, "usage")
            # Refused while the options are still being read.
            p = self.tool_run("--memory-vote", "x", verb, str(self.pid))
            self.result(p, verb, "refused", source, "usage")
        if os.path.exists(self.log):
            with open(self.log) as f:
                self.assertEqual(f.read(), "", "the rank was asked something")

    def test_unknown_action_is_refused(self):
        self.result(self.tool_run("frobnicate", str(self.pid)), "", "refused", "resumed", "usage")

    def test_suspend_of_a_pid_that_is_not_running_is_refused(self):
        # Review of #3985 (P1-a): the holder never read the CUDA state, so
        # a CHECKPOINTED pid (after full-save, no marker) whose quiesce
        # failed was reported failed/resumed/quiesce. Checked first now,
        # before anything is asked.
        pid = self.other_rank("resumes")
        self.result(self.tool_run("suspend", str(pid), state=2), "suspend", "refused", "suspended",
                    "already-suspended")
        self.result(self.tool_run("suspend", str(self.pid), state=1), "suspend", "refused", "locked",
                    "already-suspended")
        self.result(self.tool_run("suspend", str(self.pid), state=3), "suspend", "refused", "unknown", "cuda")
        self.result(self.tool_run("suspend", str(self.pid), fail="getstate"), "suspend", "refused", "unknown", "cuda")
        # SIGSTOPped, CUDA RUNNING, no marker (after stop): it serves nothing.
        os.kill(self.pid, signal.SIGSTOP)
        try:
            p = self.tool_run("suspend", str(self.pid))
        finally:
            os.kill(self.pid, signal.SIGCONT)
        self.result(p, "suspend", "refused", "suspended", "already-suspended")
        if os.path.exists(self.log):
            with open(self.log) as f:
                self.assertEqual(f.read(), "", "the rank was asked something")

    def test_state_of_a_frozen_or_held_running_pid_is_suspended(self):
        # Review of #3985 (P2-b): CUDA RUNNING but SIGSTOPped (the restore
        # thread runs) or with a holder marker: it serves nothing.
        os.kill(self.pid, signal.SIGSTOP)
        try:
            p = self.tool_run("state", str(self.pid))
        finally:
            os.kill(self.pid, signal.SIGCONT)
        self.result(p, "state", "ok", "suspended", "none")
        tool, d = self.own_state_dir_tool()
        self.stale_holder(d)
        self.result(self.run_tool(tool, "state", str(self.pid)), "state", "ok", "suspended", "none")

    def test_second_suspend_is_refused(self):
        self.result(self.suspend(), "suspend", "ok", "suspended")
        p = self.tool_run("suspend", str(self.pid))
        self.result(p, "suspend", "refused", "suspended", "already-suspended")
        self.assertIn("already suspended", p.stderr)

    def test_stop_without_a_holder_is_refused(self):
        p = self.tool_run("stop", str(self.pid))
        self.result(p, "stop", "refused", "unknown", "holder")
        self.assertIn("is not suspended", p.stderr)

    def test_a_pid_that_does_not_exist_has_exited(self):
        gone = subprocess.Popen(["true"])
        gone.wait()
        self.result(self.tool_run("suspend", str(gone.pid)), "suspend", "refused", "exited")

    # failed, source resumed

    def test_failed_lock_rolled_back(self):
        p = self.tool_run("suspend", str(self.pid), fail="lock")
        self.result(p, "suspend", "failed", "resumed", "lock")
        # The text an agent without the line reads.
        self.assertIn("suspend failed; rolled back, the workload runs as before", p.stdout + p.stderr)

    def test_failed_quiesce_resumed(self):
        pid = self.other_rank("resumes")
        p = self.tool_run("suspend", str(pid))
        self.result(p, "suspend", "failed", "resumed", "quiesce")

    # failed, source suspended (or another state that is not "resumed")

    def test_failed_quiesce_whose_resume_fails(self):
        # The rank's launches stay held: the source does not run as before.
        pid = self.other_rank("stuck")
        p = self.tool_run("suspend", str(pid))
        self.result(p, "suspend", "failed", "unknown", "quiesce")
        self.assertIn("did not resume", p.stdout + p.stderr)  # the holder logs to stdout

    def test_lock_that_leaves_cuda_failed_is_never_resumed(self):
        # 13th review: the lock left the process's CUDA state FAILED (an
        # uncorrectable error); the rollback found nothing LOCKED or
        # CHECKPOINTED to undo and labelled the source "resumed".
        p = self.tool_run("suspend", str(self.pid), fail="lockdead")
        fields = self.result(p, "suspend", "failed", "suspended", "rollback")
        self.assertNotEqual(fields["source"], "resumed", p.stdout + p.stderr)
        self.assertIn("suspend failed and so did the rollback", p.stdout + p.stderr)

    def test_state_of_a_failed_cuda_process_is_a_failure(self):
        # 13th review: "state" printed FAILED and exited 0 with "ok".
        p = self.tool_run("state", str(self.pid), state=3)
        self.assertIn("state=FAILED", p.stdout)
        self.result(p, "state", "failed", "unknown", "cuda")

    def test_state_that_cannot_be_read_is_never_resumed(self):
        # 14th review: a "state" whose query failed reported
        # failed/resumed/error, saying the workload runs as before.
        p = self.tool_run("state", str(self.pid), fail="getstate")
        self.assertIn("get_state failed", p.stderr)
        self.result(p, "state", "failed", "unknown", "cuda")

    def test_state_of_a_stopped_pid_is_never_resumed(self):
        # 14th review: a pid left SIGSTOPped (after stop or a CRIU restore)
        # serves nothing, yet "state" reported failed/resumed/error.
        os.kill(self.pid, signal.SIGSTOP)
        try:
            p = self.tool_run("state", str(self.pid), env={"STUB_TID_SELF": "1"})
        finally:
            os.kill(self.pid, signal.SIGCONT)
        self.assertIn("is SIGSTOPped", p.stderr)
        self.result(p, "state", "failed", "suspended", "state")

    def test_state_whose_cuda_cannot_load_is_never_resumed(self):
        # Review: a "state" whose CUDA checkpoint API failed to load
        # reported refused/resumed/cuda, though the pid may be stopped.
        old = tempfile.mkdtemp(dir=self.tmp)  # a driver without the checkpoint API
        with open(os.path.join(old, "stub.c"), "w") as f:
            f.write("int cuInit(unsigned f) { (void)f; return 0; }\n")
        subprocess.run(["gcc", "-shared", "-fPIC", "-o", os.path.join(old, "libcuda.so.1"),
                        os.path.join(old, "stub.c")], check=True)
        os.kill(self.pid, signal.SIGSTOP)
        try:
            p = self.tool_run("state", str(self.pid), env={"LD_LIBRARY_PATH": old, "STUB_TID_SELF": "1"})
        finally:
            os.kill(self.pid, signal.SIGCONT)
        self.assertIn("CUDA Checkpoint API not available", p.stderr)
        self.result(p, "state", "refused", "unknown", "cuda")

    def no_checkpoint_api(self):
        """A libcuda directory whose driver has no checkpoint API."""
        old = tempfile.mkdtemp(dir=self.tmp)
        with open(os.path.join(old, "stub.c"), "w") as f:
            f.write("int cuInit(unsigned f) { (void)f; return 0; }\n")
        subprocess.run(["gcc", "-shared", "-fPIC", "-o", os.path.join(old, "libcuda.so.1"),
                        os.path.join(old, "stub.c")], check=True)
        return old

    def test_suspend_of_a_stopped_pid_whose_cuda_cannot_load_is_unknown(self):
        # CodeRabbit (#3985, DLwZv): after "stop" the pid stays SIGSTOPped
        # and its marker is gone; a suspend whose CUDA could not load said
        # refused/resumed/cuda, so the agent kept a pod that serves nothing.
        old = self.no_checkpoint_api()
        os.kill(self.pid, signal.SIGSTOP)
        try:
            p = self.tool_run("suspend", str(self.pid), env={"LD_LIBRARY_PATH": old})
        finally:
            os.kill(self.pid, signal.SIGCONT)
        self.result(p, "suspend", "refused", "unknown", "cuda")
        # Running is no proof either: CUDA state cannot be read (CodeRabbit,
        # DMzNe: a pid can be CHECKPOINTED with no marker, after full-save).
        self.result(self.tool_run("suspend", str(self.pid), env={"LD_LIBRARY_PATH": old}), "suspend", "refused",
                    "unknown", "cuda")

    def test_suspend_after_full_save_that_cannot_fork_its_holder_is_unknown(self):
        # CodeRabbit (#3985, DMzNe): full-save leaves the pid CHECKPOINTED and
        # running, with no marker; a suspend whose pipe failed said resumed.
        # fork() fails (this user's process limit), with fds to spare: the
        # pid's /proc state reads "running".
        if os.geteuid() == 0:
            self.skipTest("root is not held to RLIMIT_NPROC")
        self.result(self.tool_run("full-save", str(self.pid)), "full-save", "ok", "suspended")
        def no_fork():
            resource.setrlimit(resource.RLIMIT_NPROC, (1, 1))
        env = {**os.environ, "LD_LIBRARY_PATH": self.tmp, "STUB_FAIL": "", "STUB_STATE": "2"}
        p = subprocess.run([self.tool, "suspend", str(self.pid)], env=env, capture_output=True, text=True,
                           timeout=60, preexec_fn=no_fork)
        self.result(p, "suspend", "refused", "unknown", "internal")

    def test_suspend_of_a_stopped_pid_that_cannot_fork_its_holder_is_unknown(self):
        # CodeRabbit (#3985, DLwZw): a suspend that failed before its holder
        # (no pipe: the fd limit) said refused/resumed/internal whatever the
        # pid's state.
        def few_fds():
            resource.setrlimit(resource.RLIMIT_NOFILE, (4, 4))
        os.kill(self.pid, signal.SIGSTOP)
        try:
            env = {**os.environ, "LD_LIBRARY_PATH": self.tmp, "STUB_FAIL": "", "STUB_STATE": "0"}
            p = subprocess.run([self.tool, "suspend", str(self.pid)], env=env, capture_output=True, text=True,
                               timeout=60, preexec_fn=few_fds)
        finally:
            os.kill(self.pid, signal.SIGCONT)
        self.result(p, "suspend", "refused", "unknown", "internal")

    def test_suspend_with_a_rejected_state_directory_is_unknown(self):
        # Review: a state directory that fails its check (mode 0755) hides
        # any holder record, so whether the pid is suspended is not known;
        # the suspend reported refused/resumed/state.
        d = os.path.join(tempfile.mkdtemp(dir=self.tmp), "sd")
        tool = os.path.join(os.path.dirname(d), "nvsnap-gpu-suspend")
        subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-I", SRC, "-I", CUDA_INC, '-DSTATE_DIR="%s"' % d,
                        "-o", tool, os.path.join(SRC, "nvsnap-gpu-suspend.c"), "-ldl", "-lpthread"], check=True)
        os.mkdir(d, 0o700)
        os.chmod(d, 0o755)
        env = dict(os.environ, LD_LIBRARY_PATH=self.tmp, STUB_FAIL="", STUB_STATE="0")
        p = subprocess.run([tool, "suspend", str(self.pid)], env=env, capture_output=True, text=True, timeout=60)
        self.assertIn("refusing to use it", p.stderr)
        self.result(p, "suspend", "refused", "unknown", "state")

    def own_state_dir_tool(self, hook=False):
        """A tool built with its own state directory (mode 0700), and it.
        hook: with TOOL_HOOK writing $HOOK_TEXT to $HOOK_FILE at $HOOK_AT."""
        d = os.path.join(tempfile.mkdtemp(dir=self.tmp), "sd")
        os.mkdir(d, 0o700)
        tool = os.path.join(os.path.dirname(d), "nvsnap-gpu-suspend")
        extra = []
        if hook:
            h = os.path.join(os.path.dirname(d), "hook.h")
            with open(h, "w") as f:
                f.write(HOOK_H)
            extra = ["-include", h, "-DTOOL_HOOK(n,p)=test_hook(n,p)"]
        subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-I", SRC, "-I", CUDA_INC, '-DSTATE_DIR="%s"' % d,
                        *extra, "-o", tool, os.path.join(SRC, "nvsnap-gpu-suspend.c"), "-ldl", "-lpthread"],
                       check=True)
        # Runs before setUp's cleanups: a holder a failing test leaves
        # behind traces the rank, which its parent could then never reap.
        self.addCleanup(self.kill_holders, tool, d)
        return tool, d

    def kill_holders(self, tool, d):
        for name in os.listdir(d):
            if not name.endswith(".holder"):
                continue
            try:
                with open(os.path.join(d, name)) as f:
                    pid = int(f.read().split()[0])
                with open("/proc/%d/cmdline" % pid, "rb") as f:
                    if f.read().split(b"\0")[0] == tool.encode():
                        os.kill(pid, signal.SIGKILL)
            except (OSError, ValueError, IndexError):
                pass

    def hook_run(self, tool, at, path, text, *args, state=0, sleep_ms=None):
        env = dict(os.environ, LD_LIBRARY_PATH=self.tmp, STUB_FAIL="", STUB_STATE=str(state), HOOK_AT=at)
        if path is not None:
            env.update(HOOK_FILE=path, HOOK_TEXT=text)
        if sleep_ms is not None:
            env["HOOK_SLEEP_MS"] = str(sleep_ms)
        # Files, not pipes: a holder the run leaves behind keeps its copies
        # open, and a timeout must end the test, not wait for them.
        with tempfile.TemporaryFile("w+") as o, tempfile.TemporaryFile("w+") as e:
            r = subprocess.run([tool, *args], env=env, stdout=o, stderr=e, text=True, timeout=30)
            o.seek(0)
            e.seek(0)
            return subprocess.CompletedProcess(r.args, r.returncode, o.read(), e.read())

    def run_tool(self, tool, *args, state=0):
        env = dict(os.environ, LD_LIBRARY_PATH=self.tmp, STUB_FAIL="", STUB_STATE=str(state))
        return subprocess.run([tool, *args], env=env, capture_output=True, text=True, timeout=60)

    def stale_holder(self, d, holder=None, holder_start=1, target_start=None):
        """A marker for self.pid: its holder pid (default: one that is gone)
        and start time, and the target's start time (default: self.pid's)."""
        if holder is None:
            gone = subprocess.Popen(["true"])
            gone.wait()
            holder = gone.pid
        if target_start is None:
            target_start = start_time(self.pid)
        with open(os.path.join(d, "%d.holder" % self.pid), "w") as f:
            f.write("%d %d %d\n" % (holder, holder_start, target_start))

    def marker(self, d):
        return os.path.exists(os.path.join(d, "%d.holder" % self.pid))

    def test_holder_marker_whose_holder_is_gone_refuses_a_suspend(self):
        # Review of #3985: a marker is removed only by its holder after a
        # completed resume, so one still there means the resume did not
        # complete (the holder may have died between full_restore and
        # remap_all), even with the pid running and CUDA RUNNING. Never
        # cleared: refused, and the marker kept.
        for state in (0, 2):  # RUNNING; CHECKPOINTED (killed while holding)
            tool, d = self.own_state_dir_tool()
            self.stale_holder(d)
            p = self.run_tool(tool, "suspend", str(self.pid), state=state)
            self.result(p, "suspend", "refused", "suspended", "already-suspended")
            self.assertTrue(self.marker(d), state)

    def test_suspend_of_any_pid_with_a_marker_is_refused(self):
        # Review of #3985 (P2-a): only pids[0]'s marker was checked.
        tool, d = self.own_state_dir_tool()
        other = self.other_rank("resumes")
        self.stale_holder(d)  # self.pid, second in the list
        p = self.run_tool(tool, "suspend", str(other), str(self.pid))
        self.result(p, "suspend", "refused", "suspended", "already-suspended")
        self.assertTrue(self.marker(d))

    def test_marker_of_an_earlier_incarnation_is_not_ours(self):
        # Review of #3985 (P2-c, invariant 2): the marker survives a
        # container restart in its /tmp; a pid of the new container with
        # the same number is another process (its start time differs), so
        # nothing of it is suspended.
        tool, d = self.own_state_dir_tool()
        self.stale_holder(d, target_start=start_time(self.pid) + 1)
        p = self.run_tool(tool, "suspend", str(self.pid))
        self.addCleanup(self.run_tool, tool, "resume", str(self.pid))
        self.result(p, "suspend", "ok", "suspended", "none")

    def test_resume_never_signals_a_reused_holder_pid(self):
        # Review of #3985 (P2-c): the holder is gone and its pid now names
        # another process (start time differs); kill() would signal it.
        tool, d = self.own_state_dir_tool()
        other = subprocess.Popen(["sleep", "60"])
        self.addCleanup(other.wait)
        self.addCleanup(other.kill)
        self.stale_holder(d, holder=other.pid, holder_start=start_time(other.pid) + 1)
        p = self.run_tool(tool, "resume", str(self.pid))
        self.result(p, "resume", "failed", "unknown", "holder")
        self.assertIsNone(other.poll(), "the process at the holder's old pid was signalled")
        self.assertTrue(self.marker(d))

    def test_holder_marker_of_a_stopped_pid_stays_suspended(self):
        tool, d = self.own_state_dir_tool()
        self.stale_holder(d)
        os.kill(self.pid, signal.SIGSTOP)
        try:
            p = self.run_tool(tool, "suspend", str(self.pid))
        finally:
            os.kill(self.pid, signal.SIGCONT)
        self.result(p, "suspend", "refused", "suspended", "already-suspended")
        self.assertTrue(self.marker(d))

    def test_resume_whose_holder_is_gone_is_unknown_and_keeps_the_marker(self):
        # Review of #3985 (m11): the holder is gone, so what it left the
        # pid in is not known. Before, the marker was removed, and the
        # next suspend went on as if the pid had resumed.
        tool, d = self.own_state_dir_tool()
        self.stale_holder(d)
        p = self.run_tool(tool, "resume", str(self.pid))
        self.result(p, "resume", "failed", "unknown", "holder")
        self.assertTrue(self.marker(d))
        p = self.run_tool(tool, "suspend", str(self.pid))
        self.result(p, "suspend", "refused", "suspended", "already-suspended")

    def wait_for(self, path, secs=10):
        for _ in range(secs * 100):
            if os.path.exists(path):
                return
            time.sleep(0.01)
        self.fail("%s never appeared" % path)

    def lock_free(self, d, pid):
        """Whether pid's run lock in state directory d is free now."""
        with open(os.path.join(d, "%d.lock" % pid), "a") as f:
            try:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return False
            fcntl.flock(f, fcntl.LOCK_UN)
            return True

    def test_second_suspend_while_the_first_runs_is_refused(self):
        # Review of #3985 (P2): the marker is written only once a suspend
        # succeeded, so a second suspend started while the first one's
        # holder still worked found none; its failure path then unlocked
        # what the first had locked. One run per pid now (STATE_DIR/<pid>.lock).
        tool, d = self.own_state_dir_tool()
        mark = os.path.join(d, "..", "in-lock")
        env = dict(os.environ, LD_LIBRARY_PATH=self.tmp, STUB_FAIL="", STUB_STATE="0", STUB_LOCK_MARK=mark)
        a = subprocess.Popen([tool, "suspend", str(self.pid)], env=env, stdout=subprocess.PIPE,
                             stderr=subprocess.PIPE, text=True)
        self.addCleanup(self.run_tool, tool, "resume", str(self.pid))
        try:
            self.wait_for(mark)  # the first suspend's holder is in its CUDA lock
            with open(self.log) as f:
                asked = f.read()
            for verb in ("suspend", "resume", "lock", "unlock"):
                b = self.run_tool(tool, verb, str(self.pid))
                self.result(b, verb, "refused", "unknown", "busy")
            with open(self.log) as f:
                self.assertEqual(f.read(), asked, "a refused run asked the rank something")
            self.assertFalse(self.lock_free(d, self.pid))
        finally:
            if os.path.exists(mark):
                os.unlink(mark)
        out, err = a.communicate(timeout=60)
        self.result(subprocess.CompletedProcess(a.args, a.returncode, out, err), "suspend", "ok", "suspended", "none")
        # The holder keeps the lock while it holds; a resume goes through it.
        self.assertFalse(self.lock_free(d, self.pid))
        self.result(self.run_tool(tool, "resume", str(self.pid)), "resume", "ok", "resumed", "none")
        # The holder lets the lock go before it writes its result (bounded
        # poll all the same: the holder exits just after).
        for _ in range(500):
            if self.lock_free(d, self.pid):
                break
            time.sleep(0.01)
        self.assertTrue(self.lock_free(d, self.pid))

    def test_run_lock_goes_with_a_holder_that_is_killed(self):
        # flock: released when the last process holding it exits, however.
        tool, d = self.own_state_dir_tool()
        p = self.run_tool(tool, "suspend", str(self.pid))
        self.result(p, "suspend", "ok", "suspended", "none")
        holder = int(p.stdout.split("holder pid=")[1].split()[0])
        self.assertFalse(self.lock_free(d, self.pid))
        os.kill(holder, signal.SIGKILL)
        for _ in range(500):
            if self.lock_free(d, self.pid):
                break
            time.sleep(0.01)
        self.assertTrue(self.lock_free(d, self.pid))
        os.kill(self.pid, signal.SIGCONT)  # the freeze went with the holder; the marker stays
        self.result(self.run_tool(tool, "suspend", str(self.pid)), "suspend", "refused", "suspended",
                    "already-suspended")

    def test_held_pid_refuses_every_verb_that_changes_it_as_busy(self):
        # Review of #3985 (L4a, L4c): the holder keeps the run lock for the
        # whole hold; full-save and restore are refused too, not only lock
        # and unlock.
        tool, d = self.own_state_dir_tool()
        self.result(self.run_tool(tool, "suspend", str(self.pid)), "suspend", "ok", "suspended", "none")
        self.addCleanup(self.run_tool, tool, "resume", str(self.pid))
        for verb in ("full-save", "full-restore", "lock", "checkpoint", "restore", "unlock"):
            self.result(self.run_tool(tool, verb, str(self.pid)), verb, "refused", "unknown", "busy")
        self.result(self.run_tool(tool, "resume", str(self.pid)), "resume", "ok", "resumed", "none")

    def test_marker_written_while_suspend_takes_the_lock_refuses(self):
        # Review of #3985 (L6): the markers are checked again under the run
        # lock: one written between the first check and the lock (another
        # holder's) refuses the suspend, and the rank is asked nothing.
        tool, d = self.own_state_dir_tool(hook=True)
        path = os.path.join(d, "%d.holder" % self.pid)
        p = self.hook_run(tool, "locked", path, "1 1 0\n", "suspend", str(self.pid))
        self.result(p, "suspend", "refused", "suspended", "already-suspended")
        if os.path.exists(self.log):
            with open(self.log) as f:
                self.assertEqual(f.read(), "", "the rank was asked something")

    def test_resume_never_signals_a_holder_other_than_the_one_it_checked(self):
        # CodeRabbit (#3985, DPisN): between the group's check and the
        # signal, pids[0]'s marker names another holder (here a sleeper,
        # which SIGUSR1 or SIGUSR2 would kill): refused, and it is not
        # signalled. Both resume and stop.
        tool, d = self.own_state_dir_tool(hook=True)
        self.result(self.run_tool(tool, "suspend", str(self.pid)), "suspend", "ok", "suspended", "none")
        self.addCleanup(self.run_tool, tool, "resume", str(self.pid))
        path = os.path.join(d, "%d.holder" % self.pid)
        with open(path) as f:
            mine = f.read()
        other = subprocess.Popen(["sleep", "60"])
        self.addCleanup(other.wait)
        self.addCleanup(other.kill)
        text = "%d %d %d\n" % (other.pid, start_time(other.pid), start_time(self.pid))
        for verb in ("resume", "stop"):
            try:
                p = self.hook_run(tool, "checked", path, text, verb, str(self.pid))
            finally:
                with open(path, "w") as f:
                    f.write(mine)
            self.assertIsNone(other.poll(), "the other holder was signalled")
            self.result(p, verb, "refused", "unknown", "holder")
            self.assertIn("holder changed since its group was checked", p.stderr)
        self.result(self.run_tool(tool, "resume", str(self.pid)), "resume", "ok", "resumed", "none")

    def test_marker_that_cannot_be_removed_is_never_reported_ok(self):
        # Pass 15/16 (#3985): the holder resumed or stopped the pids, but
        # its marker stays: a later run would take a running rank for a
        # suspended one. The state is unknown, never "ok".
        tool, d = self.own_state_dir_tool(hook=True)
        marker = os.path.join(d, "%d.holder" % self.pid)
        for verb in ("resume", "stop"):
            env = dict(os.environ, LD_LIBRARY_PATH=self.tmp, STUB_FAIL="", STUB_STATE="0", HOOK_AT="unlink",
                       HOOK_DIRIFY=marker)
            s = subprocess.run([tool, "suspend", str(self.pid)], env=env, stdout=subprocess.DEVNULL,
                               stderr=subprocess.PIPE, text=True, timeout=30)
            self.assertEqual(s.returncode, 0, s.stderr)
            try:
                p = self.run_tool(tool, verb, str(self.pid))
                if verb == "resume":
                    self.result(p, verb, "failed", "unknown", "holder")
                    self.assertIn("its marker could not be removed: state unknown", p.stderr)
                else:
                    self.assertNotEqual(p.returncode, 0, p.stdout + p.stderr)
            finally:
                if verb == "stop":
                    os.kill(self.pid, signal.SIGCONT)
                shutil.rmtree(marker, ignore_errors=True)
                for _ in range(100):
                    if self.lock_free(d, self.pid):
                        break
                    time.sleep(0.1)

    def test_marker_already_gone_at_resume_is_ok(self):
        # Pass 16 (#3985): a marker that is already gone when the holder
        # removes it is removed (ENOENT): the resume is ok, never unknown.
        tool, d = self.own_state_dir_tool(hook=True)
        marker = os.path.join(d, "%d.holder" % self.pid)
        env = dict(os.environ, LD_LIBRARY_PATH=self.tmp, STUB_FAIL="", STUB_STATE="0", HOOK_AT="unlink",
                   HOOK_UNLINK=marker)
        s = subprocess.run([tool, "suspend", str(self.pid)], env=env, stdout=subprocess.DEVNULL,
                           stderr=subprocess.PIPE, text=True, timeout=30)
        self.assertEqual(s.returncode, 0, s.stderr)
        p = self.run_tool(tool, "resume", str(self.pid))
        self.result(p, "resume", "ok", "resumed", "none")
        self.assertFalse(self.marker(d))

    def test_earlier_processs_marker_that_cannot_be_removed_still_counts(self):
        # Pass 16 (#3985): a marker an earlier process left is removed; one
        # that cannot be removed is never taken for gone. It counts, as a
        # marker that cannot be read.
        tool, d = self.own_state_dir_tool(hook=True)
        self.stale_holder(d, target_start=start_time(self.pid) + 1)
        marker = os.path.join(d, "%d.holder" % self.pid)
        self.addCleanup(shutil.rmtree, marker, True)
        env = dict(os.environ, LD_LIBRARY_PATH=self.tmp, STUB_FAIL="", STUB_STATE="0", HOOK_AT="stale",
                   HOOK_DIRIFY=marker)
        p = subprocess.run([tool, "suspend", str(self.pid)], env=env, capture_output=True, text=True, timeout=60)
        self.result(p, "suspend", "refused", "suspended", "already-suspended")
        self.assertIn("kept, as a marker that cannot be read", p.stderr)
        # suspend checks the markers twice, and its second check finds the
        # directory; "state" reads the marker once: that one verdict counts.
        shutil.rmtree(marker, True)
        self.stale_holder(d, target_start=start_time(self.pid) + 1)
        p = subprocess.run([tool, "state", str(self.pid)], env=env, capture_output=True, text=True, timeout=60)
        self.result(p, "state", "ok", "suspended", "none")
        self.assertIn("kept, as a marker that cannot be read", p.stderr)

    def test_resume_takes_only_its_own_requests_result(self):
        # Review of #3985: a late result of another request (a stop's "ok",
        # or here a "fail") in the result file is not this resume's: the
        # holder writes the request's id back, and only that one counts.
        tool, d = self.own_state_dir_tool(hook=True)
        self.result(self.run_tool(tool, "suspend", str(self.pid)), "suspend", "ok", "suspended", "none")
        self.addCleanup(self.run_tool, tool, "resume", str(self.pid))
        result = os.path.join(d, "%d.result" % self.pid)
        p = self.hook_run(tool, "send", result, "fail 1\n", "resume", str(self.pid))
        self.result(p, "resume", "ok", "resumed", "none")

    def test_holder_lets_the_run_lock_go_before_it_reports(self):
        # CodeRabbit (#3985, DPisO): once resume or stop has its result, the
        # pid's run lock is free, so the agent's next verb is not refused as
        # busy. The holder (it inherits the suspend's environment) sleeps
        # after its report: had it reported first, the lock would still be
        # held when the verb returns.
        tool, d = self.own_state_dir_tool(hook=True)
        for verb, source in (("resume", "resumed"), ("stop", "suspended")):
            p = self.hook_run(tool, "reported", None, None, "suspend", str(self.pid), sleep_ms=3000)
            self.result(p, "suspend", "ok", "suspended", "none")
            try:
                self.result(self.run_tool(tool, verb, str(self.pid)), verb, "ok", source)
                self.assertTrue(self.lock_free(d, self.pid), "%s returned with the run lock held" % verb)
            finally:
                if verb == "stop":
                    os.kill(self.pid, signal.SIGCONT)
            time.sleep(3.5)

    def test_a_failed_suspend_lets_the_run_lock_go_before_its_result(self):
        # Umbrella E (#4189): whatever the rollback, the run lock is released
        # before the result line is written, so a caller acting on the line
        # is never refused as busy. The hook sleeps between the two: had the
        # line come first, the lock would still be held here.
        tool, d = self.own_state_dir_tool(hook=True)
        mark = os.path.join(d, "..", "at-result")
        env = dict(os.environ, LD_LIBRARY_PATH=self.tmp, STUB_FAIL="lock", STUB_STATE="0", HOOK_AT="result",
                   HOOK_FILE=mark, HOOK_TEXT="x", HOOK_SLEEP_MS="3000")
        a = subprocess.Popen([tool, "suspend", str(self.pid)], env=env, stdout=subprocess.PIPE,
                             stderr=subprocess.PIPE, text=True)
        try:
            self.wait_for(mark)
            self.assertIsNone(a.poll(), "the run ended before its result line")
            self.assertTrue(self.lock_free(d, self.pid), "the run lock was held at the result line")
        finally:
            out, err = a.communicate(timeout=30)
        self.result(subprocess.CompletedProcess(a.args, a.returncode, out, err), "suspend", "failed", "resumed",
                    "lock")

    def test_a_pid_given_twice_is_refused(self):
        # Review of #3985 (L8): one run lock and one marker per pid; a pid
        # twice would be acted on twice.
        p = self.tool_run("suspend", str(self.pid), str(self.pid))
        self.result(p, "suspend", "refused", "unknown", "usage")
        self.assertIn("is given twice", p.stderr)

    def test_run_lock_goes_with_a_holder_that_dies_before_its_report(self):
        tool, d = self.own_state_dir_tool()
        env = dict(os.environ, LD_LIBRARY_PATH=self.tmp, STUB_FAIL="holderdies", STUB_STATE="0")
        p = subprocess.run([tool, "suspend", str(self.pid)], env=env, capture_output=True, text=True, timeout=60)
        self.result(p, "suspend", "failed", "unknown", "holder")
        self.assertTrue(self.lock_free(d, self.pid))

    def test_marker_with_an_unknown_target_start_counts(self):
        # Review of #3985 (N1): a start time that was not known (0) proves
        # nothing, so the marker is not an earlier process's.
        tool, d = self.own_state_dir_tool()
        self.stale_holder(d, target_start=0)
        p = self.run_tool(tool, "suspend", str(self.pid))
        self.result(p, "suspend", "refused", "suspended", "already-suspended")
        self.assertTrue(self.marker(d))

    def test_marker_whose_target_start_cannot_be_read_stays(self):
        # Review of #3985 (N2): the pid's start time cannot be read (it is
        # gone): that does not prove the marker an earlier process's.
        tool, d = self.own_state_dir_tool()
        gone = subprocess.Popen(["true"])
        gone.wait()
        path = os.path.join(d, "%d.holder" % gone.pid)
        with open(path, "w") as f:
            f.write("%d 1 1\n" % gone.pid)
        self.run_tool(tool, "state", str(gone.pid))
        self.run_tool(tool, "suspend", str(gone.pid))
        self.assertTrue(os.path.exists(path))

    def test_resume_with_a_marker_on_another_pid_only_is_refused(self):
        # Review of #3985 (N10): the holder is found through the first
        # pid's marker; a marker on another pid alone is not a group this
        # run may resume, nor one it may take for unheld.
        tool, d = self.own_state_dir_tool()
        other = self.other_rank("resumes")
        self.stale_holder(d)  # self.pid, second in the list
        p = self.run_tool(tool, "resume", str(other), str(self.pid), state=2)
        self.result(p, "resume", "refused", "unknown", "holder")
        self.assertIn("not the group its holder froze", p.stderr)
        self.assertTrue(self.marker(d))
        if os.path.exists(self.log):
            with open(self.log) as f:
                self.assertEqual(f.read(), "", "the rank was asked something")

    def test_resume_of_pids_of_two_holders_is_refused(self):
        # CodeRabbit (#3985, DOSAV): only pids[0]'s holder is signalled, so
        # a resume of pids two holders froze (or one never suspended)
        # reported resumed while the other's stayed frozen.
        tool, d = self.own_state_dir_tool()
        other = self.good_rank()
        for pid in (self.pid, other):
            self.result(self.run_tool(tool, "suspend", str(pid)), "suspend", "ok", "suspended", "none")
            self.addCleanup(self.run_tool, tool, "resume", str(pid))
        p = self.run_tool(tool, "resume", str(self.pid), str(other))
        self.result(p, "resume", "refused", "unknown", "holder")
        self.assertIn("is not held by pid=%d's holder" % self.pid, p.stderr)
        self.assertTrue(self.marker(d))
        self.assertTrue(os.path.exists(os.path.join(d, "%d.holder" % other)))
        # One suspended, one never: refused too.
        third = self.other_rank("resumes")
        p = self.run_tool(tool, "resume", str(self.pid), str(third))
        self.result(p, "resume", "refused", "unknown", "holder")
        self.result(self.run_tool(tool, "resume", str(other)), "resume", "ok", "resumed", "none")
        self.result(self.run_tool(tool, "resume", str(self.pid)), "resume", "ok", "resumed", "none")

    def test_marker_names_the_holder_and_the_target_by_start_time(self):
        # Review of #3985 (N12, N13): written with a zero start time, the
        # marker proves nothing (target), or resume can never signal its
        # holder (holder).
        tool, d = self.own_state_dir_tool()
        p = self.run_tool(tool, "suspend", str(self.pid))
        self.addCleanup(self.run_tool, tool, "resume", str(self.pid))
        self.result(p, "suspend", "ok", "suspended", "none")
        holder = int(p.stdout.split("holder pid=")[1].split()[0])
        with open(os.path.join(d, "%d.holder" % self.pid)) as f:
            h, hs, ts = (int(x) for x in f.read().split())
        self.assertEqual((h, hs, ts), (holder, start_time(holder), start_time(self.pid)))

    def test_holder_that_dies_before_its_report_is_unknown(self):
        # Review of #3985 (m2): no report from the holder leaves the pid in
        # a state no one knows; never "resumed".
        p = self.tool_run("suspend", str(self.pid), fail="holderdies")
        self.result(p, "suspend", "failed", "unknown", "holder")

    def test_failed_lock_whose_rollback_fails(self):
        p = self.tool_run("suspend", str(self.pid), fail="lock,unlock")
        self.result(p, "suspend", "failed", "suspended", "rollback")
        self.assertIn("suspend failed and so did the rollback", p.stdout + p.stderr)

    def test_resume_after_stop_whose_restore_fails(self):
        self.result(self.suspend(), "suspend", "ok", "suspended")
        self.result(self.tool_run("stop", str(self.pid)), "stop", "ok", "suspended")
        p = self.tool_run("resume", str(self.pid), fail="restore", state=2)  # CHECKPOINTED, as CRIU restored it
        self.result(p, "resume", "failed", "suspended", "restore")
        self.assertIn("pids left SIGSTOPped", p.stderr)


if __name__ == "__main__":
    unittest.main()
