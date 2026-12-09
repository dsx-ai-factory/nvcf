// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package service

import "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/segment"

// families lists the spool's segment families: the configured prefixes,
// whose highest index the writer may still append to, then the
// extension's side prefixes, whose files are complete when they appear.
// Intake and the disk guard scan them all, so a side file is read, shipped,
// cleaned up and evicted as a closed segment is.
func (u *Uploader) families() []segment.Family {
	families := segment.Ordinary(u.cfg.Prefixes())
	for _, prefix := range u.ext.SidePrefixes {
		families = append(families, segment.Family{Prefix: prefix, AllClosed: true})
	}
	return families
}
