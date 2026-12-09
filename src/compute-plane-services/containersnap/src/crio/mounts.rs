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

//! Questions about mounts.
//!
//! Reading `/proc/self/mountinfo` is O(mounts) in the kernel, and slow on
//! busy hosts: 3.3 s of system time for 33,371 mounts on a busy
//! node. Per-layer checks therefore use `statfs`/`stat` on the path
//! ([`erofs_loop_device`]) and never read the mount table.

use anyhow::Result;
use std::path::Path;

/// erofs `f_type` (linux/magic.h EROFS_SUPER_MAGIC_V1).
const EROFS_SUPER_MAGIC: i64 = 0xE0F5_E1E2;
/// Block major number of loop devices.
const LOOP_MAJOR: u32 = 7;

/// If an erofs filesystem is mounted at `path` (it is the root of an erofs
/// mount), the loop device it sits on, if any: `Some(None)` for an erofs
/// mount not on a loop device. Never reads the mount table.
pub fn erofs_loop_device(path: &Path) -> Result<Option<Option<std::path::PathBuf>>> {
    use std::os::unix::fs::MetadataExt;
    let st = match nix::sys::statfs::statfs(path) {
        Ok(st) => st,
        Err(nix::errno::Errno::ENOENT) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    if st.filesystem_type().0 as i64 != EROFS_SUPER_MAGIC {
        return Ok(None);
    }
    // The root of the mount, not a dir inside one: its parent is on another fs.
    let here = std::fs::metadata(path)?.dev();
    let parent = std::fs::metadata(path.join(".."))?.dev();
    if here == parent {
        return Ok(None);
    }
    let (major, minor) = (libc::major(here), libc::minor(here));
    Ok(Some((major == LOOP_MAJOR).then(|| {
        std::path::PathBuf::from(format!("/dev/loop{minor}"))
    })))
}
