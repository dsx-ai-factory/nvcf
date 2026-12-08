// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Loop device attach/detach for file-backed erofs mounts.
//!
//! Why this exists: on kernels older than 6.5 (notably 5.15 on
//! AKS-azure, which is what we're trying to ship to), the legacy
//! `mount(2)` syscall refuses to accept a regular file as its source
//! argument and returns `ENOTBLK`. The erofs driver supports
//! file-backed mounts via the new mount API (`fsopen`/`fsconfig`/
//! `fsmount`) starting in 5.13, but the new API is verbose to wire
//! up correctly through `libc`/`nix` and only saves us a single
//! intermediate loop device.
//!
//! Loop devices are universally supported (kernel 3.x+) and low-
//! overhead (the kernel just adds a buffered-IO indirection layer).
//!
//! Cleanup model: explicit detach on `Remove`, no `LO_FLAGS_AUTOCLEAR`.
//! AUTOCLEAR detaches the backing file when the last open fd on
//! `/dev/loopN` closes. That sounds convenient, but it's wrong for
//! us: if containersnapd holds the fd alive to keep the loop attached,
//! a containersnapd crash would close the fd and AUTOCLEAR-trigger a
//! detach while the loop is *still mounted* — which would
//! invalidate the mount and break running pods. So we attach,
//! mount, drop our fd (the kernel keeps the attachment via the
//! backing-file reference, independent of /dev/loopN open count),
//! and explicitly `LOOP_CLR_FD` on Remove. Loops attached at
//! crash time persist until reboot or manual `losetup -d`; that's
//! the right trade-off — we leak a few loop slots in exchange
//! for crash-safe mounts.
//!
//! All ioctl numbers are from `include/uapi/linux/loop.h` in the
//! upstream kernel tree, verified against Linux 5.15 and 6.x.

use anyhow::{anyhow, Context, Result};
use nix::{ioctl_none_bad, ioctl_write_int_bad, ioctl_write_ptr_bad};
use std::fs::{File, OpenOptions};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};

const LOOP_CONTROL: &str = "/dev/loop-control";

// LOOP_CTL_GET_FREE — _IO(0x4C, 0x82). No arg; return value is the
// free loop device number.
ioctl_none_bad!(loop_ctl_get_free, 0x4C82);

/// How many times `attach` asks for another free device when the one it
/// was given is taken first.
const ATTACH_TRIES: usize = 32;

// LOOP_SET_FD — _IO(0x4C, 0x00). Arg is the backing file fd, passed
// through ioctl as an int.
ioctl_write_int_bad!(loop_set_fd, 0x4C00);

// LOOP_CLR_FD — _IO(0x4C, 0x01). Detach the backing file.
ioctl_none_bad!(loop_clr_fd, 0x4C01);

// LOOP_SET_STATUS64 — sets per-device flags + a 64-byte file_name
// label. We use it to enable LO_FLAGS_READ_ONLY (the mount is RO,
// no reason to allow writes through the loop device) and to stamp
// the backing file path into lo_file_name so external tooling and
// our own diagnostics can identify the loop's owner.
ioctl_write_ptr_bad!(loop_set_status64, 0x4C04, LoopInfo64);

const LO_FLAGS_READ_ONLY: u32 = 0x1;

/// Matches `struct loop_info64` from `<linux/loop.h>`. Layout-stable
/// across kernel versions we care about (5.4+). We only set lo_flags
/// and lo_file_name; everything else is zero-padded by default.
#[repr(C)]
struct LoopInfo64 {
    lo_device: u64,
    lo_inode: u64,
    lo_rdevice: u64,
    lo_offset: u64,
    lo_sizelimit: u64,
    lo_number: u32,
    lo_encrypt_type: u32,
    lo_encrypt_key_size: u32,
    lo_flags: u32,
    lo_file_name: [u8; 64],
    lo_crypt_name: [u8; 64],
    lo_encrypt_key: [u8; 32],
    lo_init: [u64; 2],
}

impl Default for LoopInfo64 {
    fn default() -> Self {
        // The struct is large enough that derive(Default) would need a
        // wrapper for the 64-byte arrays. Easier to write the constants
        // ourselves and zero-init explicitly.
        Self {
            lo_device: 0,
            lo_inode: 0,
            lo_rdevice: 0,
            lo_offset: 0,
            lo_sizelimit: 0,
            lo_number: 0,
            lo_encrypt_type: 0,
            lo_encrypt_key_size: 0,
            lo_flags: 0,
            lo_file_name: [0; 64],
            lo_crypt_name: [0; 64],
            lo_encrypt_key: [0; 32],
            lo_init: [0; 2],
        }
    }
}

/// A loop device with a backing file attached.
///
/// Just a path — no held fd. Once attached, the kernel keeps the
/// backing-file reference independent of /dev/loopN's open count.
/// Caller responsibilities:
///   - Mount /dev/loopN somewhere readable (typical: read-only erofs).
///   - Persist the path alongside the mount (so cleanup knows
///     which loop to detach).
///   - On Remove (or setup error after attach): call `detach()`.
pub struct LoopDevice {
    /// e.g. `/dev/loop3`.
    pub path: PathBuf,
}

impl LoopDevice {
    /// Allocate a free loop device and attach `backing_file` (read-only).
    pub fn attach(backing_file: &Path) -> Result<Self> {
        let backing = OpenOptions::new()
            .read(true)
            .open(backing_file)
            .with_context(|| format!("open backing file {}", backing_file.display()))?;

        let ctl = File::open(LOOP_CONTROL).with_context(|| format!("open {}", LOOP_CONTROL))?;

        // GET_FREE only names a free device; another attach (ours, from a
        // concurrent pull, or any other process) can take it before our
        // SET_FD, which then fails with EBUSY. Ask again, as losetup does.
        let mut tries = 0;
        let (path, dev) = loop {
            // SAFETY: ioctl on /dev/loop-control, no buffers involved.
            let num = unsafe { loop_ctl_get_free(ctl.as_raw_fd()) }.context("LOOP_CTL_GET_FREE")?;
            if num < 0 {
                return Err(anyhow!("LOOP_CTL_GET_FREE returned negative: {}", num));
            }
            let path = PathBuf::from(format!("/dev/loop{}", num));
            let dev = OpenOptions::new()
                .read(true)
                .open(&path)
                .with_context(|| format!("open {}", path.display()))?;
            // SAFETY: passing an integer (fd) — `loop_set_fd` is the
            // _bad_ variant that takes the raw value, not a pointer.
            match unsafe { loop_set_fd(dev.as_raw_fd(), backing.as_raw_fd()) } {
                Ok(_) => break (path, dev),
                Err(nix::errno::Errno::EBUSY) if tries < ATTACH_TRIES => tries += 1,
                Err(e) => {
                    return Err(e).with_context(|| format!("LOOP_SET_FD on {}", path.display()))
                }
            }
        };

        // RO flag + name stamp. No AUTOCLEAR — see the module docstring
        // for why we want explicit cleanup instead.
        let mut info = LoopInfo64 {
            lo_flags: LO_FLAGS_READ_ONLY,
            ..Default::default()
        };
        // Record the backing path in lo_file_name so external tooling
        // (losetup -a) and our own `find_orphans_for` scan can identify
        // who owns this loop device. Truncates silently at 64 chars,
        // which is fine — we only need a prefix match.
        let bytes = backing_file.as_os_str().as_encoded_bytes();
        let n = bytes.len().min(info.lo_file_name.len());
        info.lo_file_name[..n].copy_from_slice(&bytes[..n]);

        // SAFETY: ioctl with a pointer to a properly-sized LoopInfo64.
        if let Err(e) = unsafe { loop_set_status64(dev.as_raw_fd(), &info as *const LoopInfo64) } {
            // SET_STATUS64 failed — release the SET_FD attachment so
            // we don't leak the loop device. Best-effort.
            // SAFETY: ioctl on a fd we own.
            let _ = unsafe { loop_clr_fd(dev.as_raw_fd()) };
            return Err(anyhow!("LOOP_SET_STATUS64: {}", e));
        }

        Ok(LoopDevice { path })
    }

    /// Force-detach the backing file. Normally not needed because
    /// AUTOCLEAR handles it — call this only on setup-failed-after-
    /// attach paths or restart cleanup.
    pub fn detach(&self) -> Result<()> {
        let dev = OpenOptions::new()
            .read(true)
            .open(&self.path)
            .with_context(|| format!("open {}", self.path.display()))?;
        // SAFETY: ioctl on a fd we own.
        unsafe { loop_clr_fd(dev.as_raw_fd()) }
            .with_context(|| format!("LOOP_CLR_FD on {}", self.path.display()))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    // The attach/detach path requires CAP_SYS_ADMIN and /dev/loop-control,
    // neither of which we have in unit-test sandboxes. The functional
    // behavior is exercised by the snapshotter integration tests; for
    // unit-testable behavior we'd want to mock the syscall layer, which
    // is more harness than payoff. Leaving an `#[ignore]` placeholder
    // so an operator with privilege can run it manually:
    //   cargo test --release -- --ignored loopdev::tests::roundtrip
    use super::*;

    #[test]
    #[ignore]
    fn roundtrip() {
        // Pick any small file as the backing source.
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), b"hello").unwrap();

        let loop_dev = LoopDevice::attach(tmp.path()).expect("attach");
        assert!(loop_dev.path.to_string_lossy().starts_with("/dev/loop"));
        loop_dev.detach().expect("detach");
    }

    /// Concurrent attaches race between GET_FREE and SET_FD; each must
    /// still get its own device (found on a node: two pulls injecting at
    /// once, one failed with EBUSY). Needs root:
    ///   cargo test --release -- --ignored loopdev::tests::concurrent
    #[test]
    #[ignore]
    fn concurrent_attaches_all_succeed() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), vec![0u8; 4096]).unwrap();
        let path = tmp.path().to_path_buf();
        let threads: Vec<_> = (0..16)
            .map(|_| {
                let p = path.clone();
                std::thread::spawn(move || LoopDevice::attach(&p))
            })
            .collect();
        let devs: Vec<LoopDevice> = threads
            .into_iter()
            .map(|t| t.join().unwrap().expect("attach"))
            .collect();
        let mut names: Vec<_> = devs.iter().map(|d| d.path.clone()).collect();
        names.sort();
        names.dedup();
        assert_eq!(names.len(), devs.len(), "each attach has its own device");
        for d in devs {
            d.detach().expect("detach");
        }
    }
}
