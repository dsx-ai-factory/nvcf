// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package modelcache

import (
	"os"
	"path/filepath"
	"testing"
)

// A key whose copy is in view already has its family recorded: otherwise,
// for a moment, the copy is no sibling of anything, and a link decided
// then sees one sibling fewer (two siblings that disagree look like one).
// Harvest, Fetch and Link each record Limits.Family before the rename.
func TestPublishRecordsTheFamilyBeforeTheCopyIsInView(t *testing.T) {
	s := &Store{Root: t.TempDir()}
	family := Family("namespace:ns", "ngc://org/team/model:1")
	seen := map[string]string{}
	afterPublish = func(gen string) {
		key := filepath.Base(filepath.Dir(gen))
		seen[key] = s.FamilyOf(key)
	}
	defer func() { afterPublish = nil }()

	src := modelTree(t)
	hgen, err := s.Harvest("kharvest", src, Limits{Family: family})
	must(t, err)
	m, err := ReadManifest(hgen)
	must(t, err)
	open := func(rel string) (ReadCloser, error) {
		return os.Open(filepath.Join(hgen, TreeDir, filepath.FromSlash(rel)))
	}
	_, err = s.Fetch("kfetch", m, open, Limits{Family: family})
	must(t, err)
	_, err = s.Link("klink", hgen, m, Limits{Family: family})
	must(t, err)
	for _, key := range []string{"kharvest", "kfetch", "klink"} {
		if seen[key] != family {
			t.Errorf("%s: family when its copy came into view %q, want %q", key, seen[key], family)
		}
	}
}
