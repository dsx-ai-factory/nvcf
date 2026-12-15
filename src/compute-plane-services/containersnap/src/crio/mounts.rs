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
//! ([`erofs_loop_device`]); the mount table is read only once at start-up.

use anyhow::Result;
use std::path::Path;

/// One mount, topmost last when several are stacked on the same point.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mount {
    pub mount_point: String,
    pub fstype: String,
    pub source: String,
}

/// Undo the octal escapes mountinfo uses for space, tab, newline and backslash.
fn unescape(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'\\'
            && i + 3 < b.len()
            && b[i + 1..i + 4].iter().all(|c| (b'0'..=b'7').contains(c))
        {
            out.push((b[i + 1] - b'0') * 64 + (b[i + 2] - b'0') * 8 + (b[i + 3] - b'0'));
            i += 4;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Parse mountinfo text (see proc(5)).
pub fn parse(text: &str) -> Vec<Mount> {
    text.lines()
        .filter_map(|line| {
            let (pre, post) = line.split_once(" - ")?;
            let mount_point = unescape(pre.split(' ').nth(4)?);
            let mut post = post.split(' ');
            let fstype = post.next()?.to_string();
            let source = unescape(post.next()?);
            Some(Mount {
                mount_point,
                fstype,
                source,
            })
        })
        .collect()
}

pub fn all() -> Result<Vec<Mount>> {
    Ok(parse(&std::fs::read_to_string("/proc/self/mountinfo")?))
}

/// The topmost mount at exactly `path`, if `path` is a mount point.
pub fn at(path: &Path) -> Result<Option<Mount>> {
    let p = path.to_string_lossy();
    Ok(all()?.into_iter().rev().find(|m| m.mount_point == p))
}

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

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = "\
22 1 8:1 / / rw,relatime shared:1 - ext4 /dev/sda1 rw
900 22 0:77 / /var/lib/containersnap/crio/store rw,relatime shared:19717 - autofs containersnap rw,fd=4,pgrp=1,timeout=0,minproto=5,maxproto=5,indirect
901 22 7:3 / /var/lib/containersnap/crio/layers/sha256:aa/diff ro,relatime - erofs /dev/loop3 ro
902 22 8:1 /x /with\\040space rw - ext4 /dev/sda1 rw
903 22 8:1 / / rw - overlay overlay rw
";

    #[test]
    fn parses_fields_and_optional_tags() {
        let m = parse(SAMPLE);
        assert_eq!(m.len(), 5);
        assert_eq!(m[1].mount_point, "/var/lib/containersnap/crio/store");
        assert_eq!(m[1].fstype, "autofs");
        assert_eq!(m[2].fstype, "erofs");
        assert_eq!(m[2].source, "/dev/loop3");
    }

    #[test]
    fn unescapes_octal() {
        let m = parse(SAMPLE);
        assert_eq!(m[3].mount_point, "/with space");
    }

    #[test]
    fn topmost_mount_wins() {
        let m = parse(SAMPLE);
        let top = m.iter().rev().find(|x| x.mount_point == "/").unwrap();
        assert_eq!(top.fstype, "overlay");
    }
}
