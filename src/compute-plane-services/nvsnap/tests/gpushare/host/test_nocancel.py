#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""No app thread is cancelled inside the shim (review of #4189, pass 22).

An app thread can be cancelled (pthread_cancel) at any cancellation point:
a condition wait, a sleep, a write. Inside the shim it would leave with a
lock held, a gate entered, or a record half made (a vop range, a pend), and
every later call would wait for good. Three review passes found such holes
one at a time (kmu, the gate's wait, vop_begin). The rule is structural:
every function an app thread can enter the shim through starts with
NOCANCEL, which disables cancellation for the call and restores the
caller's state on every return. A cancel requested meanwhile acts at the
app's next cancellation point.

This test checks the rule from the source, so a new entry point cannot
miss it:

  * the source is preprocessed (macros such as GATED and EXPORT expanded),
    and every function is parsed with the calls it makes;
  * a function "locks" if it takes a mutex, waits on a condition variable,
    sleeps, or enters a gate, or calls one that does;
  * an entry point is a function nothing in the library calls but that is
    exported, or whose address is taken (the hook table, cuGetProcAddress's
    wrappers, callbacks);
  * every entry point that locks starts with NOCANCEL, or only forwards to
    one that does (return g(args);), except the threads the library starts
    itself and its fork and signal handlers, and the blocking calls that
    stay cancellable where the real call is (SHELLS), listed below with the
    reason; a SHELL takes no lock itself and calls only lockers that start
    with NOCANCEL.

It also checks that the scan can fail: the same scan of a copy with NOCANCEL
taken out of one wrapper must name that wrapper. The behaviour (a cancelled
thread leaves nothing held; the caller's cancel state and a deferred cancel
survive the call) is tested in test_fd_identity.py.

Run: python3 -I tests/gpushare/host/test_nocancel.py
(CUDA_INC: the directory with cuda.h; IBV_INC: the one with
infiniband/verbs.h.)
"""

import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.normpath(os.path.join(HERE, "../../../docker/agent/gpushare"))
CUDA_INC = os.environ.get("CUDA_INC", "/usr/local/cuda/include")
IBV_INC = os.environ.get("IBV_INC", "/usr/include")

# The library's own threads and handlers: no app code holds a handle to
# them (pthread_create's thread id stays in the library), so none is
# cancelled by the app; fork and signal handlers run where no cancel acts.
OWN = {
    "gpushare.c": {
        "ctl_main": "the control thread (its own)",
        "keeper_main": "the keeper thread (its own)",
        "ksend_main": "a handoff's sender thread (its own, detached)",
        "sync_main": "the sync thread (its own)",
        "prefault_main": "a prefault thread (its own, joined)",
        "keep_atfork_child": "atfork child handler: one thread, no cancel",
        "on_fault": "fault signal handler",
    },
    "nvsnap_ibv.c": {},
}

# Entry points that stay cancellable where the real call is (a blocking
# wait that holds nothing): each takes no lock itself, and every function
# it calls that locks starts with NOCANCEL.
SHELLS = {
    "gpushare.c": {},
    "nvsnap_ibv.c": {
        "ibv_get_async_event": "waits in poll as the real call waits in read; its gate work is in "
                               "async_arm and async_take",
    },
}

LOCKS = re.compile(r"\b(pthread_mutex_lock|pthread_mutex_trylock|pthread_mutex_timedlock|pthread_cond_wait|"
                   r"pthread_cond_timedwait|pthread_rwlock_\w*lock|lock_within|kmu_lock|gate_enter|usleep|"
                   r"nanosleep|sleep|pthread_join|pthread_timedjoin_np)\s*\(")
GUARD = "nocancel_restore"  # what NOCANCEL expands to (cleanup attribute)


def preprocess(path, extra):
    p = subprocess.run(["gcc", "-E", "-I", SRC, "-I", CUDA_INC, "-I", IBV_INC] + extra + [path],
                       capture_output=True, text=True)
    if p.returncode:
        raise RuntimeError(p.stderr[-2000:])
    # Keep only the text from the library's own files (line markers).
    keep, out, own = False, [], (os.path.basename(path), "nvsnap_rdma_users.c")
    for ln in p.stdout.splitlines():
        m = re.match(r'# \d+ "([^"]+)"', ln)
        if m:
            keep = os.path.basename(m.group(1)) in own
            continue
        if keep:
            out.append(ln)
    text = "\n".join(out)
    text = re.sub(r'"(\\.|[^"\\])*"', '""', text)
    text = re.sub(r"'(\\.|[^'\\])*'", "''", text)
    return text


def functions(text):
    """name -> body text, for every function defined at file scope."""
    funcs, depth, start, last = {}, 0, 0, 0
    i, n = 0, len(text)
    while i < n:
        c = text[i]
        if c == "{":
            if depth == 0:
                head = text[last:i]
                # name(params), or (name)(params): a parenthesized declarator
                m = re.search(r"\(?\s*(\w+)\s*\)?\s*\(((?:[^()]|\([^()]*(?:\([^()]*\)[^()]*)*\))*)\)\s*"
                              r"(?:__attribute__\s*\(\(.*\)\)\s*)?$", head, re.S)
                is_fn = m and "=" not in head[head.rfind(";") + 1:] and m.group(1) not in (
                    "if", "for", "while", "switch", "sizeof", "__attribute__", "__typeof__", "typeof")
                start = i
                fname = m.group(1) if is_fn else None
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                if fname:
                    funcs[fname] = text[start + 1:i]
                last = i + 1
        elif c == ";" and depth == 0:
            last = i + 1
        i += 1
    return funcs


def analyse(text):
    """Returns (functions, the ones that lock, entry points, guarded ones)."""
    funcs = functions(text)
    names = set(funcs)
    calls = {f: {m.group(1) for m in re.finditer(r"\b(\w+)\s*\(", body) if m.group(1) in names}
             for f, body in funcs.items()}
    called = set().union(*[calls[f] - {f} for f in names])
    # Address taken: named, not called, inside a body or outside every body
    # (the hook table, initializers).
    addr = set()
    outside = text
    for f, body in funcs.items():
        outside = outside.replace(body, " ")
        addr |= {m.group(1) for m in re.finditer(r"\b(\w+)\b(?!\s*\()", body) if m.group(1) in names - {f}}
    addr |= {m.group(1) for m in re.finditer(r"\b(\w+)\b(?!\s*\()", outside) if m.group(1) in names}
    exported = set(re.findall(r"\b(\w+)\s*\([^;{}]*\)\s*__asm__", text))
    locks = {f for f, body in funcs.items() if LOCKS.search(body)}
    changed = True
    while changed:
        changed = False
        for f in names - locks:
            if calls[f] & locks:
                locks.add(f)
                changed = True
    roots = {f for f in names if f in addr or f in exported or f not in called}
    guarded = {f for f, body in funcs.items() if GUARD in body.split(";", 1)[0]}
    # A forwarder, whose whole body is "return g(args);" with g guarded and
    # args that lock nothing, is guarded by g.
    for f, body in funcs.items():
        m = re.fullmatch(r"\s*return\s+(\w+)\s*\((.*)\)\s*;\s*", body, re.S)
        if m and m.group(1) in guarded and not (calls[f] - {m.group(1)}) & locks:
            guarded.add(f)
    return funcs, calls, locks, roots, guarded


def unguarded(path, extra, own, shells):
    """The entry points that lock without NOCANCEL (a SHELL: one that locks
    itself, or calls a locker without it)."""
    text = preprocess(path, extra)
    funcs, calls, locks, roots, guarded = analyse(text)
    bad = set()
    for f in roots & locks:
        if f in guarded or f in own:
            continue
        if f in shells and not LOCKS.search(funcs[f]) and calls[f] & locks <= guarded:
            continue
        bad.add(f)
    missing = [f for f in list(own) + list(shells) if f not in funcs]
    return sorted(bad), funcs, missing


# Copies of the source with NOCANCEL taken out of one function, and the
# entry point the scan must then name.
CUTS = (
    ("gpushare.c", r"(static CUresult w_map\([^)]*\)\s*\{\s*)NOCANCEL;\s*", "w_map"),
    ("gpushare.c", r"(\{ )NOCANCEL; (gate_enter\(&g\); CUresult r_ = REAL\(r_##name, #name\))", "w_cuLaunchKernel"),
    ("gpushare.c", r"(\{ )NOCANCEL; (gate_enter\(&mgate\); CUresult r_ = REAL\(r_##name, #name\))", "w_cuMemcpy"),
    # a forwarder is guarded only by what it forwards to
    ("gpushare.c", r"(static CUresult w_export\([^)]*\)\s*\{\s*)NOCANCEL;\s*", "cuMemExportToShareableHandle_export"),
    ("nvsnap_ibv.c", r"(static int w_poll_cq\([^)]*\)\s*\{\s*)NOCANCEL;\s*", "w_poll_cq"),
    # a parenthesized declarator: int (ibv_query_port)(...)
    ("nvsnap_ibv.c", r"(EXPORT int \(ibv_query_port\)\([^)]*\)\s*\{\s*)NOCANCEL;\s*", "ibv_query_port"),
    # a SHELL is fine only while every locker it calls is guarded
    ("nvsnap_ibv.c", r"(static int async_take\([^)]*\)\s*\{\s*)NOCANCEL;\s*", "ibv_get_async_event"),
)


class NoCancel(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not shutil.which("gcc") or not os.path.exists(os.path.join(CUDA_INC, "cuda.h")):
            raise unittest.SkipTest("needs gcc and cuda.h (CUDA_INC)")
        if not os.path.exists(os.path.join(IBV_INC, "infiniband", "verbs.h")):
            raise unittest.SkipTest("needs infiniband/verbs.h (IBV_INC)")

    def test_every_entry_point_that_locks_starts_with_nocancel(self):
        for lib in ("gpushare.c", "nvsnap_ibv.c"):
            with self.subTest(lib=lib):
                bad, funcs, missing = unguarded(os.path.join(SRC, lib), [], OWN[lib], SHELLS[lib])
                self.assertGreater(len(funcs), 100, "the parser found too few functions in %s" % lib)
                self.assertEqual(missing, [], "%s: listed exceptions that are not functions there" % lib)
                self.assertEqual(bad, [], "%s: entry points that lock without NOCANCEL" % lib)

    def test_the_scan_names_an_entry_point_without_nocancel(self):
        tmp = tempfile.mkdtemp()
        try:
            for lib, pat, name in CUTS:
                with self.subTest(name=name):
                    with open(os.path.join(SRC, lib)) as f:
                        cut, k = re.subn(pat, r"\1\2" if r"(gate_enter" in pat else r"\1", f.read(), count=1)
                    self.assertEqual(k, 1, "pattern for %s not found" % name)
                    for fn in os.listdir(SRC):
                        if fn.endswith((".c", ".h")):
                            shutil.copy(os.path.join(SRC, fn), tmp)
                    with open(os.path.join(tmp, lib), "w") as f:
                        f.write(cut)
                    bad, _, _ = unguarded(os.path.join(tmp, lib), ["-I", tmp], OWN[lib], SHELLS[lib])
                    self.assertIn(name, bad)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
