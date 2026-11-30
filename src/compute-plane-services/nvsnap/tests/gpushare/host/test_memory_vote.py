#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""suspend --memory-vote: one node's host-memory refusal stops every node.

In a --fabric-map session every node releases before any checkpoints, so a
node whose checkpoint would not fit in its container's memory cannot roll
back alone: its peers would wait for its handles. With --memory-vote each
node writes its measured figures to DIR/m and waits for DIR/md from the
driver: "go" if no node refused, else "abort", and then every node rolls
back with its launches held until every node has resumed (sync-open).

No GPU: a fake rank per node answers the control socket (as in
test_sync_open), a stub libnvidia-ml.so.1 reports its GPU memory, the tool
reads its cgroup files from a directory the test writes, and a thread here
drives the nodes as the agent does: the quiesce vote, the memory vote, the
handle exchange (DIR/out to DIR/in) and sync-open (DIR/resumed to DIR/o).
The test checks that

  * with two nodes that fit, both vote "fit" and both checkpoint;
  * when one node refuses, both roll back: no lock, every rank held at its
    resume and opened only once both nodes resumed, and each node says
    "refused:", the one over the limit with its figures;
  * a node that gets no verdict by its deadline takes its "fit" back
    (DIR/m reads "refuse") but does not roll back on its own: it goes on on
    a "go" the driver had decided before, rolls back on "abort", and gives
    up only when the driver stays silent (gone);
  * usage over the limit (cgroup v2 allows it for a while) is no headroom,
    not "no limit";
  * --memory-vote goes only with --fabric-map and suspend.

Run: python3 -I tests/gpushare/host/test_memory_vote.py
(CUDA_INC names the directory with cuda.h and nvml.h; default /usr/local/cuda/include.)
"""

import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from test_memory_guard import NVML  # noqa: E402
from test_sync_open import CUDA_INC, RANK, SRC, STUB, write_atomic  # noqa: E402

GIB = 1 << 30


class Driver(threading.Thread):
    """The agent's side of a session across the nodes' directories. memory:
    answer the memory vote (False: never answer it). A verdict, once
    written for an attempt, is final."""

    def __init__(self, dirs, memory=True, late=None):
        """late: decide the memory vote only once a node has taken its vote
        back: "go" (a driver that had decided before), "abort" (one that
        decides now and sees the "refuse")."""
        super().__init__(daemon=True)
        self.dirs, self.memory, self.late = dirs, memory, late
        self.stop = threading.Event()
        self.done = {}  # (file, attempt) -> verdict
        self.opened_at = None

    def read(self, d, name):
        try:
            with open(os.path.join(d, name)) as f:
                return f.read()
        except OSError:
            return None

    def vote(self, ask, answer, decide):
        votes = [self.read(d, ask) for d in self.dirs]
        if not all(votes):
            return
        attempts = {v.split()[0] for v in votes}
        if len(attempts) != 1:
            return
        a = attempts.pop()
        if (answer, a) not in self.done:
            self.done[(answer, a)] = decide([v.split()[1] for v in votes])
        for d in self.dirs:
            if self.read(d, answer) != "%s %s\n" % (a, self.done[(answer, a)]):
                write_atomic(os.path.join(d, answer), "%s %s\n" % (a, self.done[(answer, a)]))

    def run(self):
        while not self.stop.is_set():
            self.vote("q", "d", lambda v: "go" if all(x == "ok" for x in v) else "retry")
            if self.memory and not self.late:
                self.vote("m", "md", lambda v: "abort" if "refuse" in v else "go")
            if self.late and any((self.read(d, "m") or "").split()[1:2] == ["refuse"] for d in self.dirs):
                self.vote("m", "md", lambda v: self.late)
            outs = [self.read(d, "out") for d in self.dirs]
            if all(o is not None for o in outs) and any(self.read(d, "in") is None for d in self.dirs):
                for d in self.dirs:
                    write_atomic(os.path.join(d, "in"), "".join(outs))
            resumed = [self.read(d, "resumed") for d in self.dirs]
            if all(resumed):
                for d, r in zip(self.dirs, resumed):
                    if self.read(d, "o") != "%s open\n" % r.strip():
                        write_atomic(os.path.join(d, "o"), "%s open\n" % r.strip())
                        self.opened_at = self.opened_at or time.monotonic()
            time.sleep(0.02)


class MemoryVote(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not shutil.which("gcc") or not os.path.exists(os.path.join(CUDA_INC, "nvml.h")):
            raise unittest.SkipTest("needs gcc, cuda.h and nvml.h (CUDA_INC)")
        try:
            with open("/proc/sys/kernel/yama/ptrace_scope") as f:
                if int(f.read()) > 1:
                    raise unittest.SkipTest("Yama ptrace_scope above 1: the holder cannot freeze the fake ranks")
        except OSError:
            pass
        cls.tmp = tempfile.mkdtemp()
        cls.cg = os.path.join(cls.tmp, "cg")
        for name, text, inc in (("libcuda.so.1", STUB, []), ("libnvidia-ml.so.1", NVML, ["-I", CUDA_INC])):
            with open(os.path.join(cls.tmp, name + ".c"), "w") as f:
                f.write(text)
            subprocess.run(["gcc", "-shared", "-fPIC", *inc, "-o", os.path.join(cls.tmp, name),
                            os.path.join(cls.tmp, name + ".c")], check=True)
        cls.tool = os.path.join(cls.tmp, "nvsnap-gpu-suspend")
        subprocess.run(["gcc", "-O2", "-Wall", "-Wextra", "-Werror", '-DGPUSHARE_CGROUP_ROOT="%s"' % cls.cg,
                        "-I", SRC, "-I", CUDA_INC, "-o", cls.tool, os.path.join(SRC, "nvsnap-gpu-suspend.c"),
                        "-ldl", "-lpthread"], check=True)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def node(self, current=1 * GIB):
        """A fake rank and its session directory: (pid, rank log, dir)."""
        d = tempfile.mkdtemp(dir=self.tmp)
        log, fabric = os.path.join(d, "rank.log"), os.path.join(d, "fabric")
        os.mkdir(fabric)
        p = subprocess.Popen([sys.executable, "-I", "-c", RANK, log], stdout=subprocess.PIPE, text=True)
        self.addCleanup(p.stdout.close)
        self.addCleanup(p.wait)
        self.addCleanup(p.kill)
        self.assertEqual(p.stdout.readline().strip(), "ready")
        with open("/proc/%d/cgroup" % p.pid) as f:
            cg = self.cg + [l.strip()[3:] for l in f if l.startswith("0::")][0]
        os.makedirs(cg, exist_ok=True)
        for name, v in (("memory.max", 8 * GIB), ("memory.current", current)):  # 7 GiB headroom by default
            with open(os.path.join(cg, name), "w") as f:
                f.write("%d\n" % v)
        with open(os.path.join(cg, "memory.stat"), "w") as f:
            f.write("anon %d\nfile 0\nactive_file 0\ninactive_file 0\n" % GIB)
        return p.pid, log, fabric

    def suspend(self, node, mib, timeout_ms=10000, vote_ms=30000):
        pid, _, fabric = node
        env = dict(os.environ, LD_LIBRARY_PATH=self.tmp, NVML_STUB_PID=str(pid), NVML_STUB_MIB=str(mib))
        return subprocess.Popen([self.tool, "--timeout-ms", str(timeout_ms), "--fabric-map", fabric,
                                 "--memory-vote", str(vote_ms), "suspend", str(pid)],
                                env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    def finish(self, procs, timeout=90):
        outs = []
        for p in procs:
            out, err = p.communicate(timeout=timeout)
            outs.append((p.returncode, out, err))
        return outs

    def resume(self, *nodes):
        """Resume the nodes together, as the agent does: each one's handle
        exchange waits for the others'."""
        procs = [subprocess.Popen([self.tool, "resume", str(n[0])], env=dict(os.environ, LD_LIBRARY_PATH=self.tmp),
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for n in nodes]
        for r, out, err in self.finish(procs):
            self.assertEqual(r, 0, out + err)

    def commands(self, log):
        with open(log) as f:
            return [l.rstrip("\n").split(" ", 1) for l in f]

    def drive(self, nodes, memory=True, late=None):
        driver = Driver([n[2] for n in nodes], memory, late)
        driver.start()
        self.addCleanup(driver.stop.set)
        return driver

    def test_nodes_that_fit_go_on(self):
        a, b = self.node(), self.node()
        self.drive([a, b])
        (ra, oa, ea), (rb, ob, eb) = self.finish([self.suspend(a, 1024), self.suspend(b, 2048)])
        self.assertEqual(ra, 0, oa + ea)
        self.assertEqual(rb, 0, ob + eb)
        self.assertIn("memory guard: checkpoint copies 1024 MiB into host memory; 7168 MiB headroom "
                      "(0 MiB of it page cache); voting fit", oa)
        self.assertIn("voting fit", ob)
        for out in (oa, ob):
            self.assertIn("checkpoint=", out)
            self.assertNotIn("refused:", out)
        with open(os.path.join(a[2], "m")) as f:
            self.assertEqual(f.read().split()[1:], ["fit", "1024", "7168"])
        self.resume(a, b)

    def test_one_refusal_rolls_back_every_node(self):
        a, b = self.node(), self.node()
        driver = self.drive([a, b])
        t0 = time.monotonic()
        (ra, oa, ea), (rb, ob, eb) = self.finish([self.suspend(a, 1024), self.suspend(b, 10240)])
        took = time.monotonic() - t0
        self.assertNotEqual(ra, 0, oa)
        self.assertNotEqual(rb, 0, ob)
        self.assertIn("refused: another node's checkpoint would not fit in its host memory (memory vote aborted)", oa)
        self.assertIn("refused: the checkpoint would copy 10240 MiB of GPU memory into host memory, over the "
                      "container's 7168 MiB headroom (less a 2048 MiB margin)", ob)
        with open(os.path.join(b[2], "m")) as f:
            self.assertEqual(f.read().split()[1:], ["refuse", "10240", "7168"])
        for out in (oa, ob):  # (the holder's stderr goes to its log)
            self.assertNotIn("lock=", out)
            self.assertIn("sync-open: every node resumed: launches let through", out)
        # Each rank was held at its resume and opened only after both nodes resumed.
        self.assertIsNotNone(driver.opened_at)
        held, opened = [], []
        for node in (a, b):
            cmds = self.commands(node[1])
            verbs = [c[1].split(" ")[0] for c in cmds]
            after = verbs[verbs.index("release"):]
            self.assertIn("load", after)
            self.assertIn("remap", after)
            held.append(next(float(t) for t, c in cmds if c.startswith("resume hold")))
            opened.append(next(float(t) for t, c in cmds if c == "open"))
        # No rank opens before every node's ranks are held at their resume
        # (multicast bound everywhere): the ranks log one monotonic clock.
        self.assertLess(max(held), min(opened))
        self.assertLess(took, 60, "a refusal must not wait out a timeout")

    def test_go_decided_before_a_late_withdrawal_goes_on(self):
        a = self.node()
        self.drive([a], late="go")
        (r, out, err), = self.finish([self.suspend(a, 1024, timeout_ms=2000)])
        self.assertEqual(r, 0, out + err)
        self.assertIn("vote taken back", out)
        self.assertIn('"go" for attempt', out)
        self.assertIn("checkpoint=", out)
        self.resume(a)

    def test_abort_after_a_late_withdrawal_rolls_back(self):
        a = self.node()
        self.drive([a], late="abort")
        (r, out, err), = self.finish([self.suspend(a, 1024, timeout_ms=2000)])
        self.assertNotEqual(r, 0, out)
        self.assertIn("refused: the memory vote was aborted after this node took its vote back", out)
        self.assertNotIn("lock=", out)

    def test_usage_over_the_limit_is_no_headroom(self):
        a = self.node(current=9 * GIB)
        self.drive([a])
        (r, out, err), = self.finish([self.suspend(a, 1024)])
        self.assertNotEqual(r, 0, out)
        with open(os.path.join(a[2], "m")) as f:
            self.assertEqual(f.read().split()[1:], ["refuse", "1024", "0"])
        self.assertIn("over the container's 0 MiB headroom", out)

    def test_no_verdict_takes_a_fit_back_and_gives_up_only_when_the_driver_is_gone(self):
        a = self.node()
        self.drive([a], memory=False)
        t0 = time.monotonic()
        (r, out, err), = self.finish([self.suspend(a, 1024, timeout_ms=2000, vote_ms=3000)])
        self.assertGreater(time.monotonic() - t0, 4.5, "waited past its deadline for the verdict")
        self.assertNotEqual(r, 0, out)
        self.assertIn("refused: no memory vote verdict (the driver is gone)", out)
        with open(os.path.join(a[2], "m")) as f:
            self.assertEqual(f.read().split()[1:], ["refuse", "1024", "7168"])  # taken back
        self.assertNotIn("lock=", out)
        self.assertIn("sync-open: every node resumed: launches let through", out)

    def test_unknown_memory_votes_unknown(self):
        a = self.node()
        self.drive([a])
        (r, out, err), = self.finish([self.suspend(a, "na")])
        self.assertEqual(r, 0, out + err)
        self.assertIn("voting unknown", out)
        with open(os.path.join(a[2], "m")) as f:
            self.assertEqual(f.read().split()[1:], ["unknown", "-1", "-2"])
        self.resume(a)

    def test_usage(self):
        for args in (["--memory-vote", "1000", "suspend", "1"],
                     ["--timeout-ms", "1000", "--fabric-map", self.tmp, "--memory-vote", "1000", "resume", "1"],
                     ["--timeout-ms", "1000", "--fabric-map", self.tmp, "--memory-vote", "0", "suspend", "1"]):
            r = subprocess.run([self.tool, *args], capture_output=True, text=True, timeout=30)
            self.assertNotEqual(r.returncode, 0, args)
            self.assertIn("--memory-vote", r.stderr)


if __name__ == "__main__":
    unittest.main()
