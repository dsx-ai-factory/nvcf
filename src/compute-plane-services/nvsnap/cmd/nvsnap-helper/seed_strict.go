// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

// seed --strict: the seed of a cold namespace pod (internal/webhook
// nscold.go). The capture comes from another namespace, so the copy is
// given to the identity the pod's engine runs as (the target) and holds
// only what that identity could read in the source pod, with a posture
// under which nobody reads it who could not read the original
// (internal/fsaccess). Each compile-cache root is staged and renamed into
// place whole, or left out: a failed root compiles cold. It never fails
// the pod.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/fsaccess"
)

// strictManifest is what the seed reads of a cold namespace capture's
// manifest.
type strictManifest struct {
	Roots   []string         `json:"roots"`
	Entries []fsaccess.Entry `json:"entries"`
}

// strictStagePrefix names a root being placed under the destination.
const strictStagePrefix = ".nvsnap-stage-"

// parseGroups parses a comma-separated group list.
func parseGroups(s string) ([]int, error) {
	var out []int
	for _, f := range strings.Split(s, ",") {
		if f = strings.TrimSpace(f); f == "" {
			continue
		}
		n, err := strconv.Atoi(f)
		if err != nil || n < 0 {
			return nil, fmt.Errorf("group %q", f)
		}
		out = append(out, n)
	}
	return out, nil
}

// clearDir removes everything under dir, keeping dir.
func clearDir(dir string) error {
	ents, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var first error
	for _, e := range ents {
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// strictSeed seeds to from the capture tree from, its manifest at
// manifest (which must hash to gen), for target, the copy's group gid. It
// returns how many files it placed and skipped.
func strictSeed(from, to, manifest, gen string, target fsaccess.Principal, gid int) (placed, skipped int, err error) {
	b, err := os.ReadFile(manifest) //nolint:gosec // the capture's manifest, mounted read-only
	if err != nil {
		return 0, 0, err
	}
	sum := sha256.Sum256(b)
	if hex.EncodeToString(sum[:])[:32] != gen {
		return 0, 0, fmt.Errorf("the manifest is not generation %s", gen)
	}
	var man strictManifest
	if err := json.Unmarshal(b, &man); err != nil {
		return 0, 0, err
	}
	byPath := make(map[string]fsaccess.Entry, len(man.Entries))
	for _, e := range man.Entries {
		if path.Clean(e.Path) != e.Path || strings.HasPrefix(e.Path, "../") || e.Path == ".." || path.IsAbs(e.Path) {
			return 0, 0, fmt.Errorf("the manifest names %q", e.Path)
		}
		byPath[e.Path] = e
	}
	src, err := os.OpenRoot(from)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = src.Close() }()
	for i, root := range man.Roots {
		if path.Clean(root) != root || root == "." || strings.HasPrefix(root, "..") || path.IsAbs(root) {
			continue
		}
		if _, ok := byPath[root]; !ok {
			continue // nothing captured under it
		}
		stage := filepath.Join(to, strictStagePrefix+strconv.Itoa(i))
		p, s, err := seedRoot(src, to, stage, root, byPath, target, gid)
		skipped += s
		if err != nil {
			_ = os.RemoveAll(stage)
			fmt.Fprintf(os.Stderr, "nvsnap: seed: %s left out, it compiles cold: %v\n", root, err)
			continue
		}
		placed += p
	}
	return placed, skipped, nil
}

// chainOf is the directories of byPath from "." down to rel's parent; ok
// is false when one is missing.
func chainOf(byPath map[string]fsaccess.Entry, rel string) ([]fsaccess.Entry, bool) {
	var dirs []string
	for d := path.Dir(rel); ; d = path.Dir(d) {
		dirs = append(dirs, d)
		if d == "." {
			break
		}
	}
	out := make([]fsaccess.Entry, 0, len(dirs))
	for i := len(dirs) - 1; i >= 0; i-- {
		e, ok := byPath[dirs[i]]
		if !ok || e.Type != fsaccess.TypeDir {
			return nil, false
		}
		out = append(out, e)
	}
	return out, true
}

// errNotGiven: the copy could not be given to the target; it is left out.
var errNotGiven = errors.New("cannot give the copy to the target")

// give makes p mode m, then the target's (a link gets the owner only). A
// directory that cannot be given keeps its mode: the engine, whoever it
// runs as, still creates its own entries there.
func give(p string, uid, gid int, m os.FileMode, link bool) error {
	if !link {
		if err := os.Chmod(p, m); err != nil {
			return err
		}
	}
	if err := os.Lchown(p, uid, gid); err != nil {
		return errors.Join(errNotGiven, err)
	}
	return nil
}

// seedRoot places root's entries into stage, then renames stage to
// to/root. A file the target could not read, a link out of the root or to
// what is not placed, and a copy that cannot be given to the target are
// left out (skipped); any other failure fails the root.
func seedRoot(src *os.Root, to, stage, root string, byPath map[string]fsaccess.Entry, t fsaccess.Principal, gid int) (placed, skipped int, err error) {
	var rels []string
	for p := range byPath {
		if p == root || strings.HasPrefix(p, root+"/") {
			rels = append(rels, p)
		}
	}
	sort.Strings(rels)
	if err := os.Mkdir(stage, 0o700); err != nil {
		return 0, 0, err
	}
	dst := func(rel string) string {
		return filepath.Join(stage, filepath.FromSlash(strings.TrimPrefix(strings.TrimPrefix(rel, root), "/")))
	}
	written := map[string]bool{}
	var dirs, links []string
	for _, rel := range rels {
		e := byPath[rel]
		chain, ok := chainOf(byPath, rel)
		if !ok {
			skipped++
			continue
		}
		switch e.Type {
		case fsaccess.TypeDir:
			if rel != root {
				// A directory the target could not enter is left out with
				// all under it: nothing there was readable to it, and the
				// copy would show it the names.
				if !written[path.Dir(rel)] || !fsaccess.Searchable(chain, e, t) {
					skipped++
					continue
				}
				if err := os.Mkdir(dst(rel), 0o700); err != nil {
					return 0, skipped, err
				}
			}
			dirs = append(dirs, rel)
			written[rel] = true
		case fsaccess.TypeFile:
			if !fsaccess.Readable(chain, e, t) {
				skipped++
				continue
			}
			if err := copyVerified(src, rel, dst(rel), e); err != nil {
				return 0, skipped, err
			}
			if err := give(dst(rel), t.UID, gid, fsaccess.Posture(chain, e, gid), false); err != nil {
				_ = os.Remove(dst(rel))
				if errors.Is(err, errNotGiven) {
					skipped++
					continue
				}
				return 0, skipped, err
			}
			written[rel] = true
			placed++
		case fsaccess.TypeLink:
			links = append(links, rel)
		}
	}
	for _, rel := range links {
		e := byPath[rel]
		target := path.Join(path.Dir(rel), e.Target)
		if path.IsAbs(e.Target) || (target != root && !strings.HasPrefix(target, root+"/")) || !written[target] || !written[path.Dir(rel)] {
			skipped++
			continue
		}
		if err := os.Symlink(e.Target, dst(rel)); err != nil {
			return 0, skipped, err
		}
		if err := give(dst(rel), t.UID, gid, 0, true); err != nil {
			_ = os.Remove(dst(rel))
			skipped++
		}
	}
	// Directories last, deepest first: until now they were root's to fill.
	slices.Reverse(dirs)
	for _, rel := range dirs {
		chain, _ := chainOf(byPath, rel)
		if err := give(dst(rel), t.UID, gid, fsaccess.Posture(chain, byPath[rel], gid), false); err != nil && !errors.Is(err, errNotGiven) {
			return 0, skipped, err
		}
	}
	// The directories on the way to the root, then the root itself.
	var parents []string
	for d := path.Dir(root); d != "."; d = path.Dir(d) {
		parents = append(parents, d)
	}
	slices.Reverse(parents)
	for _, rel := range parents {
		p := filepath.Join(to, filepath.FromSlash(rel))
		if err := os.Mkdir(p, 0o700); err != nil && !os.IsExist(err) {
			return 0, skipped, err
		}
		chain, ok := chainOf(byPath, rel)
		e, known := byPath[rel]
		if !ok || !known {
			return 0, skipped, fmt.Errorf("the manifest does not list %s", rel)
		}
		if err := give(p, t.UID, gid, fsaccess.Posture(chain, e, gid), false); err != nil && !errors.Is(err, errNotGiven) {
			return 0, skipped, err
		}
	}
	return placed, skipped, os.Rename(stage, filepath.Join(to, filepath.FromSlash(root)))
}

// copyVerified copies rel from src to dst, which it creates, and checks
// the copy's size and sha256 against e: a short write or a changed source
// fails it.
func copyVerified(src *os.Root, rel, dst string, e fsaccess.Entry) error {
	in, err := src.OpenFile(filepath.FromSlash(rel), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	if st, err := in.Stat(); err != nil || !st.Mode().IsRegular() {
		return errors.Join(fmt.Errorf("%s is not a regular file", rel), err)
	}
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // under the stage
	if err != nil {
		return err
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(out, h), io.LimitReader(in, e.Size+1))
	if serr := out.Sync(); err == nil {
		err = serr
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if n != e.Size || hex.EncodeToString(h.Sum(nil)) != e.Sha256 {
		return fmt.Errorf("%s: the copy does not match the capture", rel)
	}
	return nil
}

// strictSeedCmd is seed --strict: clear the destination (an earlier
// attempt's leftovers), wait for the capture, seed what the target may
// have. It always returns, so the init exits 0.
func strictSeedCmd(from, to, manifest, gen, label, marker string, deadline, uid, gid int, groups string, privileged bool) {
	if err := clearDir(to); err != nil {
		fmt.Fprintln(os.Stderr, "nvsnap: seed: cannot clear the cache; the engine starts without it:", err)
		return
	}
	gs, err := parseGroups(groups)
	if err != nil || uid < 0 || gid < 0 || from == "" || manifest == "" {
		fmt.Fprintf(os.Stderr, "nvsnap: seed: no target identity or capture (%v); the engine starts without %s\n", err, label)
		return
	}
	if marker != "" && !awaitMarker(marker, time.Duration(deadline)*time.Second, 2*time.Second) {
		fmt.Printf("nvsnap: %s not ready after %ds; the engine starts without it\n", label, deadline)
		return
	}
	placed, skipped, err := strictSeed(from, to, manifest, gen, fsaccess.Principal{UID: uid, Groups: gs, Privileged: privileged}, gid)
	if err != nil {
		_ = clearDir(to)
		fmt.Fprintf(os.Stderr, "nvsnap: seed: %s: %v; the engine starts without it\n", label, err)
		return
	}
	fmt.Printf("nvsnap: seeded %s, %d files (%d left out: the engine compiles them)\n", label, placed, skipped)
}
