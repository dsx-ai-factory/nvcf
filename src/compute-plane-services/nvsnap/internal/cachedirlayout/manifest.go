// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cachedirlayout

import (
	"errors"
	"fmt"
	"path"
	"path/filepath"
	"strings"
)

// ManifestFormat is the format of a cachedir capture's manifest.
const ManifestFormat = "compile-caches"

// NameMax is NAME_MAX; PathMax keeps a generation's tree/<path> under
// PATH_MAX.
const (
	NameMax = 255
	PathMax = 3800
)

// ManifestFile is a regular file of a capture, by its path under the
// cachedir.
type ManifestFile struct {
	Path string `json:"path"`
	Size int64  `json:"size"`
}

// Manifest is what CheckManifest judges of a cachedir capture's manifest:
// its format, files, directories and symbolic links (path: target).
type Manifest struct {
	Format string            `json:"format"`
	Files  []ManifestFile    `json:"files"`
	Dirs   []string          `json:"dirs"`
	Links  map[string]string `json:"links"`
}

// CheckManifest is the one judgment of what a seed may install: the agent
// asks it before it marks a capture ready, and the seed before it copies
// one, so the agent never publishes what the seed would refuse. It refuses
// a manifest of another format (a capture from when the cachedir was HOME
// may hold credentials), a path that is not clean and under the cachedir,
// a name longer than NameMax, a file or link outside the compile caches
// (consumers), a link at or above a compile cache's own path, two entries
// of one path, and an entry under a link or a file. A relative link that
// leaves its cache tree is not refused: the seed writes it as the absolute
// path it named from its place in the cachedir (SeedLinkTarget).
func CheckManifest(m Manifest, consumers []string) error {
	if m.Format != ManifestFormat {
		return errors.New("the capture is not of the compile caches only")
	}
	under := func(p string, strict bool) bool {
		for _, c := range consumers {
			if strings.HasPrefix(p, c+"/") || !strict && p == c {
				return true
			}
		}
		return false
	}
	above := func(p string) bool {
		for _, c := range consumers {
			if strings.HasPrefix(c, p+"/") {
				return true
			}
		}
		return false
	}
	seen := map[string]string{}
	add := func(p, kind string) error {
		if err := ValidPath(p); err != nil {
			return err
		}
		if k, dup := seen[p]; dup {
			return fmt.Errorf("%s is both a %s and a %s in the manifest", p, k, kind)
		}
		seen[p] = kind
		return nil
	}
	for _, f := range m.Files {
		if err := add(f.Path, "file"); err != nil {
			return err
		}
		if !under(f.Path, true) || f.Size < 0 {
			return fmt.Errorf("file %s is outside the compile caches", f.Path)
		}
	}
	for _, d := range m.Dirs {
		if err := add(d, "directory"); err != nil {
			return err
		}
		if !under(d, false) && !above(d) {
			return fmt.Errorf("directory %s is outside the compile caches", d)
		}
	}
	for l, target := range m.Links {
		if err := add(l, "link"); err != nil {
			return err
		}
		if !under(l, true) {
			return fmt.Errorf("link %s is not inside a compile cache", l)
		}
		if target == "" || len(target) > PathMax || strings.ContainsRune(target, 0) {
			return fmt.Errorf("link %s has no usable target", l)
		}
	}
	for p := range seen {
		for d := path.Dir(p); d != "."; d = path.Dir(d) {
			if seen[d] == "link" || seen[d] == "file" {
				return fmt.Errorf("%s is under the %s %s", p, seen[d], d)
			}
		}
	}
	return nil
}

// SeedLinkTarget is the target a seed writes for the captured link l (a
// path under the cachedir) with target, in a generation of the cachedir
// root (the absolute path the engine mounts it at). An absolute target,
// or a relative one that stays in the tree a generation holds
// (LinkStaysInCaches), is written as it is. Any other relative target is
// written as the absolute path it named from l's place in the cachedir:
// what the link resolved to before the generation moved the compile
// caches behind a link of their own. A target that is not there at run
// time stays a dangling link, as it was then.
func SeedLinkTarget(l, target, root string, m Manifest, consumers []string) string {
	if strings.HasPrefix(target, "/") || LinkStaysInCaches(l, target, consumers, func(p string) bool { _, ok := m.Links[p]; return ok }) {
		return target
	}
	return path.Join(root, path.Dir(l), target)
}

// LinkStaysInCaches reports whether the link at l (a path under the
// cachedir) with target resolves the same in a seed's generation, where
// the compile caches are reached through a link into a private tree that
// holds the compile caches and the directories above them, and nothing
// else of the cachedir. An absolute target resolves the same anywhere. A
// relative one is followed name by name from l's directory: every place
// on the way must be in the tree (a compile cache, inside one, or a
// directory above one), it must not go above the cachedir, and it must not
// pass through another link (isLink: a link of the capture, whose own
// target the kernel would follow); it must end inside a compile cache.
// Anything else (a link to a sibling of the caches, such as
// ../../runtime/plugin.py supplied by an earlier initializer) would be a
// broken link in the generation as it is, so the seed writes it as the
// absolute path it named (SeedLinkTarget).
func LinkStaysInCaches(l, target string, consumers []string, isLink func(string) bool) bool {
	if strings.HasPrefix(target, "/") {
		return true
	}
	inTree := func(p string, end bool) bool {
		for _, c := range consumers {
			if p == c || strings.HasPrefix(p, c+"/") || !end && (p == "." || strings.HasPrefix(c, p+"/")) {
				return true
			}
		}
		return false
	}
	cur := path.Dir(l)
	names := strings.Split(target, "/")
	for i, n := range names {
		switch n {
		case "", ".":
			continue
		case "..":
			if cur == "." {
				return false // above the cachedir
			}
			cur = path.Dir(cur)
		default:
			if !filepath.IsLocal(n) {
				return false
			}
			cur = path.Join(cur, n)
		}
		last := true
		for _, rest := range names[i+1:] {
			if rest != "" && rest != "." {
				last = false
				break
			}
		}
		if !last && isLink(cur) {
			return false // through a link the kernel would follow
		}
		if !inTree(cur, last) {
			return false
		}
	}
	return inTree(cur, true)
}

// ValidPath refuses a manifest path that is not clean, slash-separated and
// under the cachedir, or with a name past NameMax.
func ValidPath(p string) error {
	if p == "" || len(p) > PathMax || strings.ContainsRune(p, 0) || !filepath.IsLocal(p) || path.Clean(p) != p || strings.Contains(p, "\\") {
		return fmt.Errorf("%q is not a path in the cachedir", p)
	}
	for _, c := range strings.Split(p, "/") {
		if len(c) > NameMax {
			return fmt.Errorf("%q has a name longer than %d bytes", p, NameMax)
		}
	}
	return nil
}
