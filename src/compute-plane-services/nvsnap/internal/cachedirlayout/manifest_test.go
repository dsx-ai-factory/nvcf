// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cachedirlayout

import (
	"strings"
	"testing"
)

// A link resolves the same in a generation only when it stays in the
// tree: inside the compile caches at its end, through no other link, never
// above the cachedir, and only through places the tree holds.
func TestLinkStaysInCaches(t *testing.T) {
	links := map[string]bool{"cache/.triton/cache/d": true, "cache/.triton/cache/up": true}
	isLink := func(p string) bool { return links[p] }
	for _, tc := range []struct {
		link, target string
		ok           bool
	}{
		{"cache/.triton/cache/x/plugin.py", "../y/plugin.py", true},
		{"cache/.triton/cache/x/plugin.py", "../../cache/y.py", true},           // up to the cache root and back in
		{"cache/torchinductor/a/k.py", "../../.triton/cache/k.so", true},        // into another compile cache, through cache/
		{"cache/.triton/cache/x/plugin.py", "/usr/lib/python3/plugin.py", true}, // absolute: the same anywhere
		{"cache/.triton/cache/x/self", ".", true},
		{"cache/.triton/cache/x/plugin.py", "../../runtime/plugin.py", false}, // a sibling of the cache the tree lacks
		{"cache/.triton/cache/x/plugin.py", "../../../runtime/plugin.py", false},
		{"cache/torchinductor/k.py", "../../../../etc/passwd", false},   // above the cachedir
		{"cache/torchinductor/k.py", "../../model/w.bin", false},        // outside the caches
		{"cache/torchinductor/k.py", "..", false},                       // ends at cache/, not in a cache
		{"cache/.triton/cache/x/k", "../d/../../runtime", false},        // through a link
		{"cache/.triton/cache/x/k", "../d/inner.py", false},             // through a link, though it looks inside
		{"cache/.triton/cache/x/k", "../d", true},                       // to a link: its own target is judged
		{"cache/.triton/cache/x/k", "../runtime/../y", true},            // through cache/.triton/cache/runtime: in the cache
		{"cache/torchinductor/k", "../other/../torchinductor/y", false}, // through cache/other, which the tree lacks
	} {
		if got := LinkStaysInCaches(tc.link, tc.target, Consumers(), isLink); got != tc.ok {
			t.Errorf("%s -> %s: %v; want %v", tc.link, tc.target, got, tc.ok)
		}
	}
}

// The manifest check refuses what a seed cannot install, a compile cache
// that is itself a link included; a link that leaves the caches is
// accepted (the seed rewrites it, SeedLinkTarget).
func TestCheckManifest(t *testing.T) {
	ok := Manifest{Format: ManifestFormat, Files: []ManifestFile{{Path: "cache/torchinductor/a.py", Size: 1}},
		Dirs: []string{"cache", "cache/torchinductor"}, Links: map[string]string{"cache/torchinductor/l": "a.py"}}
	if err := CheckManifest(ok, Consumers()); err != nil {
		t.Fatalf("a good manifest is refused: %v", err)
	}
	for name, tc := range map[string]struct {
		m    func(Manifest) Manifest
		want string
	}{
		"other format": {func(m Manifest) Manifest { m.Format = "home"; return m }, "not of the compile caches"},
		"a compile cache that is a link": {func(m Manifest) Manifest {
			m.Files, m.Dirs = nil, []string{"cache"}
			m.Links = map[string]string{"cache/torchinductor": ".triton/cache"}
			return m
		}, "not inside a compile cache"},
		"file outside": {func(m Manifest) Manifest {
			m.Files = append(m.Files, ManifestFile{Path: "model/w.bin", Size: 1})
			return m
		}, "outside the compile caches"},
		"unclean path": {func(m Manifest) Manifest {
			m.Files = append(m.Files, ManifestFile{Path: "cache/torchinductor/../x", Size: 1})
			return m
		}, "not a path in the cachedir"},
		"under a link": {func(m Manifest) Manifest {
			m.Files = append(m.Files, ManifestFile{Path: "cache/torchinductor/l/x", Size: 1})
			return m
		}, "under the link"},
		"long name": {func(m Manifest) Manifest {
			m.Files = append(m.Files, ManifestFile{Path: "cache/torchinductor/" + strings.Repeat("n", NameMax+1), Size: 1})
			return m
		}, "longer than"},
	} {
		m := ok
		m.Files = append([]ManifestFile(nil), ok.Files...)
		m.Dirs = append([]string(nil), ok.Dirs...)
		if err := CheckManifest(tc.m(m), Consumers()); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v; want %q", name, err, tc.want)
		}
	}
}

// A link keeps the meaning it had in the cachedir: one that stays in the
// tree is written as it is, an absolute one too, and a relative one that
// leaves it is written as the absolute path it named from its place.
func TestSeedLinkTarget(t *testing.T) {
	m := Manifest{Links: map[string]string{"cache/.triton/cache/d": "x"}}
	for _, tc := range []struct{ link, target, want string }{
		{"cache/.triton/cache/x/plugin.py", "../y/plugin.py", "../y/plugin.py"},
		{"cache/.triton/cache/x/plugin.py", "/usr/lib/p.py", "/usr/lib/p.py"},
		{"cache/.triton/cache/x/plugin.py", "../../runtime/plugin.py", "/opt/nvsnap/cache/.triton/runtime/plugin.py"},
		{"cache/torchinductor/k.py", "../../model/w.bin", "/opt/nvsnap/model/w.bin"},
		{"cache/.triton/cache/x/k", "../d/inner.py", "/opt/nvsnap/cache/.triton/cache/d/inner.py"},
	} {
		if got := SeedLinkTarget(tc.link, tc.target, "/opt/nvsnap", m, Consumers()); got != tc.want {
			t.Errorf("%s -> %s: %q, want %q", tc.link, tc.target, got, tc.want)
		}
	}
	if err := CheckManifest(Manifest{Format: ManifestFormat, Dirs: []string{"cache", "cache/.triton", "cache/.triton/cache", "cache/.triton/cache/x"},
		Links: map[string]string{"cache/.triton/cache/x/plugin.py": "../../runtime/plugin.py"}}, Consumers()); err != nil {
		t.Errorf("a link that leaves the caches is refused: %v", err)
	}
}
