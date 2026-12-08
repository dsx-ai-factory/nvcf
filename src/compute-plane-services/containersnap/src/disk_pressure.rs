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

//! The free-space floor kept on the filesystem under containersnap's data
//! root. Nothing is written there (erofs builds, peer downloads) when it
//! would leave less free than the floor: see `erofs_budget`.

/// The floor: at least `min_free_bytes` AND at least `min_free_pct` of the
/// filesystem must stay free.
#[derive(Debug, Clone)]
pub struct DiskPressureConfig {
    /// Absolute minimum free bytes on the data-root filesystem.
    pub min_free_bytes: u64,
    /// Minimum fraction (0.0–1.0) of total bytes that must be free.
    pub min_free_pct: f64,
}

impl Default for DiskPressureConfig {
    fn default() -> Self {
        // 1 GiB and 5%: on a 100 GiB disk the 5% binds, on a 5 TiB disk
        // the 5% binds long before the 1 GiB does.
        Self {
            min_free_bytes: 1024 * 1024 * 1024,
            min_free_pct: 0.05,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_thresholds_are_1gib_and_5pct() {
        let cfg = DiskPressureConfig::default();
        assert_eq!(cfg.min_free_bytes, 1024 * 1024 * 1024);
        assert!((cfg.min_free_pct - 0.05).abs() < 1e-9);
    }
}
