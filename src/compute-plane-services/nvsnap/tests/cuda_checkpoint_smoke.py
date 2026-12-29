#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Check a local NVIDIA/cuda-checkpoint checkout. Only --gpu runs a binary."""

import argparse
import ctypes as ct
import hashlib
import os
from pathlib import Path
import platform
import re
import select
import shutil
import signal
import subprocess
import sys
import tempfile

# NVIDIA/cuda-checkpoint ffac063f7b71b9a8c7208432ef9a5ef76eef0004, bin/<arch>_Linux.
# These pins cover only this probe. The image still builds its own CLI.
SHA256 = {
    "x86_64": "707fa7f54136824d6c1d6dd724b9b1717610f831033c00d06da474de363a06db",
    "aarch64": "4636b2615135b87e5ff524d2e80ecc0d4a4e599f1e61fab07374747e3b3c8414",
}


def verify(checkout, arch):
    path = checkout / "bin" / (arch + "_Linux") / "cuda-checkpoint"
    try:
        data = path.read_bytes()
    except OSError as exc:
        raise SystemExit(str(exc)) from exc
    if hashlib.sha256(data).hexdigest() != SHA256[arch]:
        raise SystemExit(f"{path} SHA-256 mismatch")
    # Report the symbol versions embedded in the two exact pinned ELFs.
    versions = sorted(set(re.findall(rb"GLIBC_[0-9.]+", data)))
    print(arch, "SHA-256 verified", b" ".join(versions).decode(), flush=True)
    return data


def gpu_child():
    driver = ct.CDLL("libcuda.so.1")

    def call(fn, *args):
        rc = getattr(driver, fn)(*args)
        if rc:
            raise SystemExit(f"{fn} failed with CUDA error {rc}")

    dev, ctx, ptr = ct.c_int(), ct.c_void_p(), ct.c_uint64()
    data = ct.create_string_buffer(4096)
    size = ct.c_size_t(len(data))
    call("cuInit", 0)
    call("cuDeviceGet", ct.byref(dev), 0)
    call("cuDevicePrimaryCtxRetain", ct.byref(ctx), dev)
    call("cuCtxSetCurrent", ctx)
    call("cuMemAlloc_v2", ct.byref(ptr), size)
    call("cuMemsetD8_v2", ptr, 0x55, size)
    call("cuCtxSynchronize")
    print("ready", flush=True)
    if sys.stdin.read(1) != "v":
        raise SystemExit("probe cancelled")
    call("cuMemcpyDtoH_v2", data, ptr, size)
    call("cuMemFree_v2", ptr)
    if data.raw != b"\x55" * len(data):
        raise SystemExit("device memory changed after restore")


def exercise(cli, env):
    # Keep the child waitable until the last command returns. Even an
    # unexpected exit cannot hand its PID to a different process.
    signal.signal(signal.SIGCHLD, signal.SIG_DFL)
    child = subprocess.Popen(
        [sys.executable, __file__, "--child"], stdin=subprocess.PIPE, stdout=subprocess.PIPE
    )

    def invoke(*args, optional=False):
        if child.poll() is not None:
            raise SystemExit("CUDA child exited early")
        result = subprocess.run(
            [cli, *args, "--pid", str(child.pid)],
            env=env,
            timeout=30,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        if result.returncode and (not optional or result.returncode < 0):
            raise SystemExit(f"{args} failed ({result.returncode}) {result.stdout[:200]}")
        return result

    def state(expected):
        got = invoke("--get-state").stdout.strip()
        if got != expected:
            raise SystemExit(f"expected {expected}, got {got!r}")

    try:
        if (
            not select.select([child.stdout], [], [], 30)[0]
            or os.read(child.stdout.fileno(), 6) != b"ready\n"
        ):
            raise SystemExit("CUDA child did not initialize")
        state("running")
        invoke("--action", "lock", "--timeout", "5000")
        state("locked")
        invoke("--action", "checkpoint")
        state("checkpointed")
        tid = invoke("--get-restore-tid").stdout.strip()
        if not tid.isdecimal() or not Path(f"/proc/{child.pid}/task/{tid}").is_dir():
            raise SystemExit(f"invalid child restore thread {tid!r}")
        # Mirror CRIU's optional resume probe. Only a still-checkpointed
        # process can safely run the two-command fallback.
        if invoke("--action", "resume", optional=True).returncode:
            state("checkpointed")
            print("resume refused, using restore then unlock", flush=True)
            invoke("--action", "restore")
            state("locked")
            invoke("--action", "unlock")
        state("running")
        child.communicate(b"v", timeout=15)
        if child.returncode:
            raise SystemExit("CUDA child failed memory verification")
        print(f"{cli.name} passed state, restore thread and memory checks")
    finally:
        if child.poll() is None:
            child.kill()
        child.wait(timeout=10)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkout", type=Path)
    parser.add_argument(
        "--gpu", action="store_true", help="exercise the native CLI on a new CUDA child"
    )
    parser.add_argument(
        "--wrapper", action="store_true", help="also test the agent wrapper with --gpu"
    )
    args = parser.parse_args()
    if args.wrapper and not args.gpu:
        parser.error("--wrapper requires --gpu")
    binaries = {arch: verify(args.checkout, arch) for arch in SHA256}
    if not args.gpu:
        return
    arch = platform.machine()
    if arch not in binaries:
        parser.error(f"unsupported architecture {arch}")
    with tempfile.TemporaryDirectory() as tmp:
        # Execute the exact bytes checked above, even if the checkout changes.
        cli = Path(tmp) / "cuda-checkpoint.real"
        cli.write_bytes(binaries[arch])
        cli.chmod(0o700)
        help_text = subprocess.check_output([cli, "--help"], stderr=subprocess.STDOUT, timeout=30)
        print("CLI advertises --device-map:", b"--device-map" in help_text, flush=True)
        exercise(cli, os.environ)
        if args.wrapper:
            if Path("/etc/ld.so.preload").exists():
                parser.error("wrapper test needs an image without /etc/ld.so.preload")
            wrapper = cli.with_name("cuda-checkpoint")
            source = Path(__file__).resolve().parents[1] / "docker/agent/cuda-checkpoint-wrapper.sh"
            wrapper.write_bytes(source.read_bytes())
            wrapper.chmod(0o700)
            # Never let the wrapper move a system preload file, even if it appears mid-test.
            for name in ("uname", "readlink", "dirname"):
                tool = shutil.which(name)
                if not tool:
                    parser.error(f"wrapper requires {name}")
                (Path(tmp) / name).symlink_to(Path(tool).absolute())
            exercise(wrapper, dict(os.environ, PATH=tmp))


if __name__ == "__main__":
    if sys.argv[1:] == ["--child"]:
        gpu_child()
    else:
        main()
