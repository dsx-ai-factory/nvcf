// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// nvsnap-helper runs the small steps nvsnap adds to a workload's pod: wait
// for a shared model, write it, seed a cache, sweep a volume into the page
// cache. (Holding a container idle is cmd/nvsnap-idle, which must be
// single-threaded.) It is static and comes from the node's nvsnap bundle
// (the agent stages /criu-bundle there), mounted read-only, so a step runs
// in the workload's own image, needing no extra pull, yet depends on
// nothing in it: no shell, no coreutils, no particular architecture.
//
// Where a step runs a program of the workload (a chart's own download, the
// image's Hugging Face downloader), the helper executes it directly,
// without a shell, and finds it on the image's own PATH.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	code := 0
	switch cmd {
	case "skip":
		skipCmd(args)
		return
	case "wait":
		code, err = waitCmd(args)
	case "write":
		code, err = writeCmd(args)
	case "seed":
		seedCmd(args)
	case "model-cache":
		code, err = modelCacheCmd(args)
	case "prewarm":
		prewarmCmd(args)
	case "await-pid-floor":
		awaitPIDFloorCmd(args, "/proc/sys/kernel/ns_last_pid")
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "nvsnap:", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: nvsnap-helper skip | wait | write | seed | model-cache | prewarm | await-pid-floor [flags] [-- command...]")
	os.Exit(2)
}

// tryFlags collects repeated --try values: alternative program names, the
// first found on PATH runs.
type tryFlags []string

func (t *tryFlags) String() string     { return strings.Join(*t, ",") }
func (t *tryFlags) Set(v string) error { *t = append(*t, v); return nil }

// command resolves the program to run: the first --try found on PATH with
// args, else args as given. It returns nil when there is nothing to run.
func command(try []string, args []string) ([]string, error) {
	if len(try) == 0 {
		if len(args) == 0 {
			return nil, nil
		}
		return args, nil
	}
	for _, name := range try {
		if p, err := exec.LookPath(name); err == nil {
			return append([]string{p}, args...), nil
		}
	}
	return nil, fmt.Errorf("none of %s is on PATH", strings.Join(try, ", "))
}

// run executes argv with the helper's stdio and returns its exit code.
func run(argv []string) (int, error) {
	c := exec.Command(argv[0], argv[1:]...)
	c.Stdin, c.Stdout, c.Stderr = os.Stdin, os.Stdout, os.Stderr
	err := c.Run()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return exit.ExitCode(), fmt.Errorf("%s exited %d", argv[0], exit.ExitCode())
	}
	if err != nil {
		return 127, err
	}
	return 0, nil
}

// idle holds a restore placeholder until the restored process takes over:
// it reaps whatever is reparented to it, and every two seconds runs a
// short child, so a pid the agent reserves in the namespace shows up in
// it. SIGTERM ends it cleanly.
// skipCmd stands in for a step that does not run: it says why and exits 0.
func skipCmd(args []string) {
	fs := flag.NewFlagSet("skip", flag.ExitOnError)
	reason := fs.String("reason", "", "why the step does not run")
	_ = fs.Parse(args)
	fmt.Println("nvsnap: skipped:", *reason)
}

// waitCmd waits for a shared model's completion marker. On a recorded
// failure, or past the deadline, it falls back: with --in-place it runs
// the given download (none: it lets the engine download), else the
// landing is read-only here and it fails, so the pod is recreated on its
// own download.
func waitCmd(args []string) (int, error) {
	fs := flag.NewFlagSet("wait", flag.ExitOnError)
	marker := fs.String("marker", "", "completion marker")
	failed := fs.String("failed", "", "failure marker")
	deadline := fs.Int("deadline", 1800, "seconds")
	inPlace := fs.Bool("in-place", false, "the landing is writable: fall back to the download here")
	var try tryFlags
	fs.Var(&try, "try", "program to run the fallback with, first found on PATH")
	_ = fs.Parse(args)
	if *marker == "" {
		return 2, errors.New("wait: --marker is required")
	}
	start := time.Now()
	reason := ""
	for {
		if exists(*marker) {
			fmt.Println("nvsnap: model complete, skipping download")
			return 0, nil
		}
		if *failed != "" && exists(*failed) {
			b, _ := os.ReadFile(*failed)
			reason = "shared download failed: " + strings.TrimSpace(string(b))
			break
		}
		if time.Since(start) >= time.Duration(*deadline)*time.Second {
			reason = "marker deadline passed"
			break
		}
		time.Sleep(5 * time.Second)
	}
	fmt.Println("nvsnap:", reason)
	if !*inPlace {
		fmt.Println("nvsnap: the shared model volume is read-only here; the pod is recreated on its own download")
		return 1, nil
	}
	argv, err := command(try, fs.Args())
	if err != nil || argv == nil {
		fmt.Println("nvsnap: no download step to fall back to; the engine downloads the model itself")
		return 0, nil
	}
	fmt.Println("nvsnap: downloading locally")
	return run(argv)
}

// writeCmd runs a download into dir, then records completion: the marker
// holds the bytes written, also reported as the termination message.
func writeCmd(args []string) (int, error) {
	fs := flag.NewFlagSet("write", flag.ExitOnError)
	marker := fs.String("marker", "", "completion marker")
	failed := fs.String("failed", "", "failure marker to clear")
	dir := fs.String("dir", "", "landing directory")
	writable := fs.Int("writable-wait", 0, "seconds to wait for the landing to become writable")
	var try tryFlags
	fs.Var(&try, "try", "program to run, first found on PATH")
	_ = fs.Parse(args)
	if *marker == "" || *dir == "" {
		return 2, errors.New("write: --marker and --dir are required")
	}
	if exists(*marker) {
		fmt.Println("nvsnap: model already complete")
		return 0, nil
	}
	for waited := 0; syscall.Access(*dir, 2) != nil; waited += 2 { // W_OK
		if waited >= *writable {
			fmt.Fprintf(os.Stderr, "nvsnap: landing %s is not writable\n", *dir)
			break
		}
		time.Sleep(2 * time.Second)
	}
	if *failed != "" {
		_ = os.Remove(*failed)
	}
	argv, err := command(try, fs.Args())
	if err != nil {
		return 127, err
	}
	if argv == nil {
		return 2, errors.New("write: no command to run")
	}
	if code, err := run(argv); err != nil {
		return code, err
	}
	syscall.Sync()
	n := treeBytes(*dir)
	size := strconv.FormatInt(n, 10)
	if err := os.WriteFile(*marker, []byte(size), 0o644); err != nil {
		return 1, fmt.Errorf("write marker: %w", err)
	}
	_ = os.WriteFile("/dev/termination-log", []byte(size), 0o644)
	return 0, nil
}

// treeBytes is the apparent size of the files under dir.
func treeBytes(dir string) int64 {
	var n int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			if fi, err := d.Info(); err == nil {
				n += fi.Size()
			}
		}
		return nil
	})
	return n
}

// seedCmd copies a cache set into the pod's cachedir, then lists what it
// placed. With --keep-owners every entry, the cachedir included, gets the
// owner and full mode it has in the set, as the engine left it: a
// restored engine reopens these files, and CRIU refuses any whose mode
// differs from the dump. Without, for a set whose copies were made
// root's, the copy is opened to any user (it is the pod's scratch, not the
// shared volume). With --marker it first waits for the source to be
// brought to the node, and past --deadline copies nothing. It never fails
// the pod: a missing or broken source leaves the cache empty and the
// engine compiles as it would have anyway.
//
// A cachedir capture (--marker or --links) is seeded only whole and
// current. It is copied into a staging directory under --to, on the same
// filesystem, and checked there: the marker and the manifest are the same
// after the copy as before it (every change to a capture withdraws its
// marker first), the copy read every entry, and every file the manifest
// lists is in it, regular and at its size. Only then are its entries
// renamed into place; otherwise the staging directory is removed, --to is
// left as it was, and the engine starts cold.
func seedCmd(args []string) {
	fs := flag.NewFlagSet("seed", flag.ExitOnError)
	from := fs.String("from", "", "source directory")
	to := fs.String("to", "", "destination directory")
	label := fs.String("label", "", "what is seeded, for the log")
	index := fs.String("index", "", "file under --to listing the seeded paths")
	keepOwners := fs.Bool("keep-owners", false, "give every entry its owner and full mode in --from instead of opening the copy to any user")
	marker := fs.String("marker", "", "wait for this file before copying: --from is being brought to the node")
	links := fs.String("links", "", "JSON manifest whose \"links\" (path under --to: target) are made after the copy")
	deadline := fs.Int("deadline", 900, "seconds to wait for --marker; past them nothing is copied")
	_ = fs.Parse(args)
	if *marker != "" && !awaitMarker(*marker, time.Duration(*deadline)*time.Second, 2*time.Second) {
		fmt.Printf("nvsnap: %s not ready after %ds; the engine starts without it\n", *label, *deadline)
		*from = ""
	}
	if *from != "" && *links != "" && !compileCachesOnly(*links) {
		// A cachedir capture from when the cachedir was the pod's HOME:
		// it may hold credentials.
		fmt.Printf("nvsnap: %s is not of the compile caches only; the engine starts without it\n", *label)
		*from = ""
	}
	verify := *marker != "" || *links != ""
	// A staging directory a seed left when its init container died, and
	// a promotion it left part made, undone first.
	if err := removeSeedStaging(*to); err != nil {
		fmt.Printf("nvsnap: %s: %v; nothing is seeded or removed\n", *label, err)
		*from = ""
		verify = true // refused: what the destination holds is left as it is
	}
	var before seedSource
	if *from != "" && verify {
		var err error
		if before, err = readSeedSource(*marker, *links); err != nil {
			fmt.Printf("nvsnap: %s cannot be read (%v); the engine starts without it\n", *label, err)
			*from = ""
		}
	}
	if *from != "" {
		fi, err := os.Stat(*from)
		switch {
		case err != nil || !fi.IsDir():
			if verify {
				// Nothing was checked or promoted: the destination is
				// left as it is (no links, no opening).
				fmt.Printf("nvsnap: %s is not a directory (%v); the engine starts without it\n", *label, err)
				*from = ""
			}
		case verify:
			if reason := seedStaged(before, *from, *to, *marker, *links, *keepOwners); reason != "" {
				fmt.Printf("nvsnap: %s is not seeded (%s); the engine starts without it\n", *label, reason)
				*from = ""
			}
		default:
			if err := copyTree(*from, *to, *keepOwners); err != nil {
				fmt.Fprintln(os.Stderr, "nvsnap: seed:", err)
			}
		}
	}
	if verify && *from == "" {
		// Refused: the destination is left exactly as it is (its root's
		// mode, its index, what it holds) and the engine starts cold. One
		// that is not there is made, empty and open, as an empty one is.
		if _, err := os.Lstat(*to); errors.Is(err, os.ErrNotExist) {
			if err := os.MkdirAll(*to, 0o777); err == nil {
				_ = os.Chmod(*to, 0o777)
			}
		}
		fmt.Printf("nvsnap: %s is not seeded; the destination is left as it was and the engine starts without it\n", *label)
		return
	}
	_ = os.MkdirAll(*to, 0o777)
	if *from != "" && *links != "" {
		afterSeedCheck()
		// The links of the manifest the copy was checked against, not
		// of one a recapture wrote since.
		if err := makeLinksFrom(before.manifest, *to); err != nil {
			fmt.Fprintln(os.Stderr, "nvsnap: seed links:", err)
		}
	}
	if !*keepOwners {
		openToAll(*to)
	}
	files := listFiles(*to, *index)
	if *index != "" {
		_ = os.WriteFile(filepath.Join(*to, *index), []byte(strings.Join(files, "\n")+"\n"), 0o666)
	}
	fmt.Printf("nvsnap: seeded %s, %d files\n", *label, len(files))
}

// seedSource is what identifies the capture a seed copies: its ready
// marker's identity and its manifest's bytes.
type seedSource struct {
	marker   markerID
	manifest []byte
}

// markerID is a file's identity and last change: a marker withdrawn and
// written again is another file, or the same one changed later.
type markerID struct {
	dev, ino uint64
	mtime    int64
}

func readMarkerID(p string) (markerID, error) {
	fi, err := os.Stat(p)
	if err != nil {
		return markerID{}, err
	}
	id := markerID{mtime: fi.ModTime().UnixNano()}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		id.dev, id.ino = uint64(st.Dev), st.Ino //nolint:unconvert // Dev is not uint64 on every platform
	}
	return id, nil
}

// readSeedSource reads the identity of the capture behind marker and
// manifest; either may be unset.
func readSeedSource(marker, manifest string) (seedSource, error) {
	var s seedSource
	var err error
	if marker != "" {
		if s.marker, err = readMarkerID(marker); err != nil {
			return s, err
		}
	}
	if manifest != "" {
		if s.manifest, err = os.ReadFile(manifest); err != nil { //nolint:gosec // the init container's own read-only mount
			return s, err
		}
	}
	return s, nil
}

// seedProblem is why the copy at dst is not the whole, current capture
// read as before; "" when it is.
func seedProblem(before seedSource, marker, manifest, dst string, copyErr error) string {
	if copyErr != nil {
		return "the copy did not read every entry: " + copyErr.Error()
	}
	after, err := readSeedSource(marker, manifest)
	if err != nil {
		return "the capture was withdrawn during the copy: " + err.Error()
	}
	if after.marker != before.marker || !bytes.Equal(after.manifest, before.manifest) {
		return "the capture changed during the copy"
	}
	if manifest == "" {
		return ""
	}
	var m struct {
		Files []struct {
			Path string `json:"path"`
			Size int64  `json:"size"`
		} `json:"files"`
	}
	if err := json.Unmarshal(after.manifest, &m); err != nil {
		return "the manifest cannot be read: " + err.Error()
	}
	for _, f := range m.Files {
		if !filepath.IsLocal(filepath.FromSlash(f.Path)) {
			return fmt.Sprintf("%q is outside the cache", f.Path)
		}
		fi, err := os.Lstat(filepath.Join(dst, filepath.FromSlash(f.Path)))
		switch {
		case err != nil:
			return fmt.Sprintf("%s is missing", f.Path)
		case !fi.Mode().IsRegular():
			return fmt.Sprintf("%s is not a regular file", f.Path)
		case fi.Size() != f.Size:
			return fmt.Sprintf("%s is %d bytes, the manifest lists %d", f.Path, fi.Size(), f.Size)
		}
	}
	return ""
}

// seedStagingPrefix names the staging directories of seedStaged under
// the destination, and seedStagingOwner the file in each that marks it
// as this helper's, with seedStagingToken its content: cleanup removes
// only directories that carry it, never an entry of the destination
// that merely shares the prefix.
const (
	seedStagingPrefix = ".nvsnap-seed-"
	seedStagingOwner  = ".nvsnap-seed-owner"
	seedStagingToken  = "nvsnap-helper seed staging\n"
)

// isSeedStaging reports a directory name of a seed's staging
// (makeSeedStaging): listed, captured and promoted never.
func isSeedStaging(name string) bool { return strings.HasPrefix(name, seedStagingPrefix) }

// makeSeedStaging makes a staging directory under dst, marked as this
// helper's.
func makeSeedStaging(dst string) (string, error) {
	dir, err := os.MkdirTemp(dst, seedStagingPrefix)
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(dir, seedStagingOwner), []byte(seedStagingToken), 0o600); err != nil {
		_ = os.RemoveAll(dir)
		return "", err
	}
	return dir, nil
}

// removeSeedStaging puts back a promotion a seed left unfinished (its
// helper was killed, or its undo failed) and then removes the staging
// directories a seed left under dst: those makeSeedStaging made, and
// nothing else. A directory holding a journal (seedJournalFile) is
// removed only once its promotion is undone; if any cannot be, nothing
// is removed and the error is returned.
func removeSeedStaging(dst string) error {
	ents, err := os.ReadDir(dst)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("cannot list %s for an unfinished promotion: %w", dst, err)
	}
	var ours []string
	for _, e := range ents {
		if !strings.HasPrefix(e.Name(), seedStagingPrefix) {
			continue
		}
		p := filepath.Join(dst, e.Name())
		if fi, err := os.Lstat(p); err != nil {
			return fmt.Errorf("cannot inspect %s: %w", p, err)
		} else if !fi.IsDir() {
			continue
		}
		// Missing or another's: not ours. Anything else that keeps the
		// owner file from being read stops the cleanup: a journal may
		// be behind it.
		owner := filepath.Join(p, seedStagingOwner)
		fi, err := os.Lstat(owner)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		} else if err != nil {
			return fmt.Errorf("cannot inspect %s: %w", owner, err)
		} else if !fi.Mode().IsRegular() {
			continue
		}
		b, err := os.ReadFile(owner)
		if err != nil {
			return fmt.Errorf("cannot read %s: %w", owner, err)
		}
		if string(b) != seedStagingToken {
			continue
		}
		ours = append(ours, p)
	}
	// Journals first: undoing one moves entries back into its staging
	// directory, which must still be there.
	for _, p := range ours {
		if _, err := os.Lstat(filepath.Join(p, seedJournalFile)); errors.Is(err, fs.ErrNotExist) {
			continue
		}
		j, err := readSeedJournal(p)
		if errors.Is(err, errJournalIncomplete) {
			// Steps start only after the journal is written whole and
			// synced: one that does not parse was never acted on.
			fmt.Fprintf(os.Stderr, "nvsnap: seed: %v; no step of it was made\n", err)
			j, err = seedJournal{}, nil
		}
		if err == nil {
			err = j.undo(dst)
		}
		if err == nil {
			err = syncFS(dst) // the undo is durable before its journal goes
		}
		if err == nil {
			err = removeSeedJournal(p)
		}
		if err != nil {
			return fmt.Errorf("an unfinished promotion in %s cannot be undone: %w", p, err)
		}
	}
	for _, p := range ours {
		_ = os.RemoveAll(p)
	}
	return nil
}

// seedStaged copies from into a staging directory under to, checks the
// copy (seedProblem) and moves its entries into to; the reason it did
// not, or "". The move is whole or nothing, across a crash too: what
// keeps any entry from moving is found before the first rename
// (moveProblem); every step is planned and written to a synced journal
// before the first is made; a step that fails undoes the steps, and a
// helper killed part way has its steps undone by the next seed
// (removeSeedStaging). A refused copy leaves to as it was.
func seedStaged(before seedSource, from, to, marker, manifest string, exact bool) string {
	if err := os.MkdirAll(to, 0o777); err != nil {
		return "cannot make the destination: " + err.Error()
	}
	stage, err := makeSeedStaging(to)
	if err != nil {
		return "cannot make the staging directory: " + err.Error()
	}
	cerr := copyTreeWith(from, stage, copyOpts{exact: exact, strict: true})
	if reason := seedProblem(before, marker, manifest, stage, cerr); reason != "" {
		_ = os.RemoveAll(stage)
		return reason
	}
	if err := moveProblem(stage, to); err != nil {
		_ = os.RemoveAll(stage)
		return "the copy cannot be moved into place whole: " + err.Error()
	}
	// The files the copy replaces are set aside here, under their own
	// paths, with the journal, until the move is whole.
	aside, err := makeSeedStaging(to)
	if err != nil {
		_ = os.RemoveAll(stage)
		return "cannot make the staging directory: " + err.Error()
	}
	done := func() {
		_ = os.RemoveAll(aside)
		_ = os.RemoveAll(stage)
	}
	j := seedJournal{}
	if err := j.plan(to, stage, aside, to, true); err != nil {
		done()
		return "cannot plan the move: " + err.Error()
	}
	// The destination takes the owner and mode the copy gave its root.
	if err := j.meta(to, to, stage); err != nil {
		done()
		return "cannot plan the move: " + err.Error()
	}
	if err := writeSeedJournal(aside, j); err != nil {
		done()
		return "cannot write the journal: " + err.Error()
	}
	if made, err := j.run(to, exact); err != nil {
		if made == 0 {
			// No step was made: nothing to undo. The copy, the aside
			// and the journal (in the aside) go; the destination is as
			// it was.
			done()
			return "cannot move the copy into place: " + err.Error()
		}
		if uerr := j.undo(to); uerr != nil {
			// The journal stays, and with it everything set aside: the
			// next seed undoes the move before anything is removed.
			fmt.Fprintf(os.Stderr, "nvsnap: seed: undoing a partial move: %v; it is kept, with its journal, in %s\n", uerr, aside)
			return "cannot move the copy into place: " + err.Error()
		}
		// The undo is durable before the journal that could redo it
		// goes.
		if serr := syncFS(to); serr != nil {
			fmt.Fprintf(os.Stderr, "nvsnap: seed: %v; %s is kept with its journal\n", serr, aside)
			return "cannot move the copy into place: " + err.Error()
		}
		if rerr := removeSeedJournal(aside); rerr != nil {
			fmt.Fprintf(os.Stderr, "nvsnap: seed: %v; %s is kept\n", rerr, aside)
			return "cannot move the copy into place: " + err.Error()
		}
		done()
		return "cannot move the copy into place: " + err.Error()
	}
	// Whole: the steps are made durable before the journal that could
	// undo them goes. Until it is gone the promotion is not reported:
	// the next seed undoes it.
	if err := syncFS(to); err != nil {
		return "the moved copy is not durable (" + err.Error() + "); the next seed undoes it from the journal"
	}
	if err := removeSeedJournal(aside); err != nil {
		return "the journal cannot be removed (" + err.Error() + "); the next seed undoes the move"
	}
	done()
	return ""
}

// seedJournalFile, in a promotion's aside directory, lists the steps of
// the promotion; while it is there the promotion may be part made.
const seedJournalFile = ".nvsnap-seed-journal"

// seedStep is one step of a promotion. Paths are relative to the
// destination. A rename moves From to To; a change (Meta) gives To the
// owner and mode of Src, and undoing it gives back the ones recorded.
type seedStep struct {
	From string    `json:"from,omitempty"`
	To   string    `json:"to"`
	Src  string    `json:"src,omitempty"`
	Meta *seedMeta `json:"meta,omitempty"`
}

// seedMeta is a directory's owner and mode before a promotion.
type seedMeta struct {
	Mode uint32 `json:"mode"`
	UID  int    `json:"uid"`
	GID  int    `json:"gid"`
}

// seedJournal is a promotion's steps, in the order they are made.
type seedJournal struct {
	Steps []seedStep `json:"steps"`
}

// plan adds the steps that move the entries of src into dst (both under
// root), merging into the directories dst already has: a file dst has
// where src has one is first moved to the same path under aside. top:
// src is the staging directory, whose owner file is not moved.
func (j *seedJournal) plan(root, src, aside, dst string, top bool) error {
	ents, err := os.ReadDir(src)
	if err != nil {
		return err
	}
	rel := func(p string) string { r, _ := filepath.Rel(root, p); return r }
	for _, e := range ents {
		if top && e.Name() == seedStagingOwner {
			continue // the staging directory's own, not the copy's
		}
		if e.IsDir() && isSeedStaging(e.Name()) {
			continue // another seed's staging: never moved into place
		}
		from, to := filepath.Join(src, e.Name()), filepath.Join(dst, e.Name())
		fi, err := os.Lstat(to)
		switch {
		case err == nil && e.IsDir() && fi.IsDir():
			if err := j.plan(root, from, aside, to, false); err != nil {
				return err
			}
			if err := j.meta(root, to, from); err != nil {
				return err
			}
			continue
		case err == nil:
			j.Steps = append(j.Steps, seedStep{From: rel(to), To: rel(filepath.Join(aside, rel(to)))})
		case !errors.Is(err, fs.ErrNotExist):
			return err
		}
		j.Steps = append(j.Steps, seedStep{From: rel(from), To: rel(to)})
	}
	return nil
}

// meta adds the step that gives dir the owner and mode of src,
// recording dir's own.
func (j *seedJournal) meta(root, dir, src string) error {
	fi, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("%s: no owner", dir)
	}
	r, _ := filepath.Rel(root, dir)
	s, _ := filepath.Rel(root, src)
	j.Steps = append(j.Steps, seedStep{To: r, Src: s, Meta: &seedMeta{Mode: st.Mode & 0o7777, UID: int(st.Uid), GID: int(st.Gid)}})
	return nil
}

// beneath resolves paths under a root directory without following a
// symbolic link in any component (openat2 RESOLVE_BENEATH |
// RESOLVE_NO_SYMLINKS): no link the destination holds, planted by the
// engine or by an earlier writer, leads a step out of it or onto
// another file. Owner and mode changes are made on the opened file.
type beneath struct{ fd int }

const beneathResolve = unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS

func openBeneath(root string) (*beneath, error) {
	fd, err := unix.Open(root, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: root, Err: err}
	}
	return &beneath{fd: fd}, nil
}

func (b *beneath) close() { _ = unix.Close(b.fd) }

// openat2 is unix.Openat2; tests make it fail as a kernel or seccomp
// profile without it does.
var openat2 = unix.Openat2

// openat2Missing: openat2 failed with ENOSYS or EPERM once.
var openat2Missing atomic.Bool

// open opens rel under the root (flags as open(2)). Where openat2 is
// missing (ENOSYS: a kernel before 5.6) or denied (ENOSYS or EPERM: a
// seccomp profile), found once per process, rel is walked instead.
func (b *beneath) open(rel string, flags int) (int, error) {
	if !openat2Missing.Load() {
		fd, err := openat2(b.fd, rel, &unix.OpenHow{Flags: uint64(flags | unix.O_CLOEXEC), Resolve: beneathResolve})
		if err == nil {
			return fd, nil
		}
		if !errors.Is(err, unix.ENOSYS) && !errors.Is(err, unix.EPERM) {
			return -1, &fs.PathError{Op: "openat2", Path: rel, Err: err}
		}
		openat2Missing.Store(true)
	}
	fd, err := b.walk(rel, flags)
	if err != nil {
		return -1, &fs.PathError{Op: "openat", Path: rel, Err: err}
	}
	return fd, nil
}

// walk opens rel one component at a time from the root, each directory
// with openat O_NOFOLLOW, as openat2 RESOLVE_BENEATH|RESOLVE_NO_SYMLINKS
// resolves it: a link anywhere on the way, the last component included,
// is refused with ELOOP, and ".." with EXDEV (journal paths are clean
// and have none).
func (b *beneath) walk(rel string, flags int) (int, error) {
	if rel == "." {
		// The root itself: a directory (openBeneath), never a link.
		return unix.Openat(b.fd, ".", flags|unix.O_CLOEXEC, 0)
	}
	parts := strings.Split(rel, "/")
	dir := b.fd
	defer func() {
		if dir != b.fd {
			_ = unix.Close(dir)
		}
	}()
	for i, c := range parts {
		if c == "" || c == "." || c == ".." {
			return -1, unix.EXDEV
		}
		if i == len(parts)-1 {
			return noLinkAt(dir, c, flags)
		}
		next, err := noLinkAt(dir, c, unix.O_PATH|unix.O_DIRECTORY)
		if err != nil {
			return -1, err
		}
		if dir != b.fd {
			_ = unix.Close(dir)
		}
		dir = next
	}
	return -1, unix.EINVAL // not reached: rel has a last component
}

// noLinkAt opens name in dir without following it: a link is ELOOP,
// whatever the flags (O_PATH|O_NOFOLLOW would open the link itself,
// O_DIRECTORY|O_NOFOLLOW would say ENOTDIR).
func noLinkAt(dir int, name string, flags int) (int, error) {
	isLink := func() bool {
		var st unix.Stat_t
		return unix.Fstatat(dir, name, &st, unix.AT_SYMLINK_NOFOLLOW) == nil && st.Mode&unix.S_IFMT == unix.S_IFLNK
	}
	fd, err := unix.Openat(dir, name, flags|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if (errors.Is(err, unix.ENOTDIR) || errors.Is(err, unix.ELOOP)) && isLink() {
			return -1, unix.ELOOP
		}
		return -1, err
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return -1, err
	}
	if st.Mode&unix.S_IFMT == unix.S_IFLNK {
		_ = unix.Close(fd)
		return -1, unix.ELOOP
	}
	return fd, nil
}

// parent opens rel's directory (O_PATH) and returns it with rel's name.
func (b *beneath) parent(rel string) (int, string, error) {
	fd, err := b.open(filepath.Dir(rel), unix.O_PATH|unix.O_DIRECTORY)
	return fd, filepath.Base(rel), err
}

// lstat is rel's own status, a link not followed.
func (b *beneath) lstat(rel string) (unix.Stat_t, error) {
	var st unix.Stat_t
	if rel == "." {
		return st, unix.Fstat(b.fd, &st)
	}
	dir, name, err := b.parent(rel)
	if err != nil {
		return st, err
	}
	defer func() { _ = unix.Close(dir) }()
	if err := unix.Fstatat(dir, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return st, &fs.PathError{Op: "lstat", Path: rel, Err: err}
	}
	return st, nil
}

// mkdirAll makes rel's directories one by one; an existing component
// that is a link is refused by the next open.
func (b *beneath) mkdirAll(rel string, perm uint32) error {
	if rel == "." {
		return nil
	}
	cur := "."
	for _, c := range strings.Split(rel, "/") {
		dir, err := b.open(cur, unix.O_PATH|unix.O_DIRECTORY)
		if err != nil {
			return err
		}
		err = unix.Mkdirat(dir, c, perm)
		_ = unix.Close(dir)
		if err != nil && !errors.Is(err, unix.EEXIST) {
			return &fs.PathError{Op: "mkdirat", Path: filepath.Join(cur, c), Err: err}
		}
		cur = filepath.Join(cur, c)
	}
	// The whole path, as a directory reached without a link.
	fd, err := b.open(rel, unix.O_PATH|unix.O_DIRECTORY)
	if err != nil {
		return err
	}
	return unix.Close(fd)
}

// rename moves from to to, both under the root; the final names are
// renamed as they are (a link is moved, never followed).
func (b *beneath) rename(from, to string) error {
	fd, fn, err := b.parent(from)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	td, tn, err := b.parent(to)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(td) }()
	if err := unix.Renameat(fd, fn, td, tn); err != nil {
		return &os.LinkError{Op: "renameat", Old: from, New: to, Err: err}
	}
	return nil
}

// setOwnerMode gives rel, a directory under the root reached without a
// link, owner uid:gid (when root; reported when exact) and, when mode
// is set, mode (permission and setuid, setgid and sticky bits), on the
// opened directory.
func (b *beneath) setOwnerMode(rel string, uid, gid int, mode uint32, setMode, exact bool) error {
	fd, err := b.open(rel, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	if os.Geteuid() == 0 {
		if err := unix.Fchown(fd, uid, gid); err != nil && exact {
			return &fs.PathError{Op: "fchown", Path: rel, Err: err}
		}
	}
	if setMode {
		// After the chown, which clears setuid and setgid.
		if err := unix.Fchmod(fd, mode&0o7777); err != nil {
			return &fs.PathError{Op: "fchmod", Path: rel, Err: err}
		}
	}
	return nil
}

// run makes the steps in order, every path resolved under root without
// following a link (beneath), and returns how many it made: a change
// counts once it is tried (it may be part made), a rename once it is
// made.
func (j *seedJournal) run(root string, exact bool) (made int, err error) {
	b, err := openBeneath(root)
	if err != nil {
		return 0, err
	}
	defer b.close()
	for _, s := range j.Steps {
		if s.Meta != nil {
			st, err := b.lstat(s.Src)
			if err != nil {
				return made, err
			}
			made++
			if err := b.setOwnerMode(s.To, int(st.Uid), int(st.Gid), st.Mode, exact, exact); err != nil && exact {
				return made, err
			}
			continue
		}
		if err := beforeSeedRename(filepath.Join(root, s.From), filepath.Join(root, s.To)); err != nil {
			return made, err
		}
		if err := b.mkdirAll(filepath.Dir(s.To), 0o700); err != nil {
			return made, err
		}
		if err := b.rename(s.From, s.To); err != nil {
			return made, err
		}
		made++
	}
	return made, nil
}

// check refuses a journal any of whose steps would be resolved through a
// link: a directory on the way to a rename's names, or a change's
// directory itself. One such step refuses the whole replay.
func (j *seedJournal) check(b *beneath) error {
	for _, s := range j.Steps {
		if s.Meta != nil {
			if fd, err := b.open(s.To, unix.O_PATH|unix.O_DIRECTORY|unix.O_NOFOLLOW); err != nil {
				if !errors.Is(err, unix.ENOENT) {
					return fmt.Errorf("journal step on %s: %w", s.To, err)
				}
			} else {
				_ = unix.Close(fd)
			}
			continue
		}
		for _, q := range []string{s.From, s.To} {
			// The deepest directory of q that is there is reached
			// without a link.
			for d := filepath.Dir(q); ; d = filepath.Dir(d) {
				fd, err := b.open(d, unix.O_PATH|unix.O_DIRECTORY)
				if err == nil {
					_ = unix.Close(fd)
					break
				}
				if !errors.Is(err, unix.ENOENT) || d == "." {
					return fmt.Errorf("journal step %s -> %s: %w", s.From, s.To, err)
				}
			}
		}
	}
	return nil
}

// undo puts back, last first, whichever steps were made, every path
// resolved under root without following a link; a journal with a step
// that would be is not replayed at all (check). Undone last first, a
// rename's From is free again exactly when the rename was made (a later
// step that took its place is undone before it): one whose From is
// there was not made; one whose From is gone is moved back from To. Run
// again after a crash, it does nothing more.
func (j *seedJournal) undo(root string) error {
	b, err := openBeneath(root)
	if err != nil {
		return err
	}
	defer b.close()
	if err := j.check(b); err != nil {
		return err
	}
	var first error
	keep := func(err error) {
		if err != nil && first == nil {
			first = err
		}
	}
	for i := len(j.Steps) - 1; i >= 0; i-- {
		s := j.Steps[i]
		if m := s.Meta; m != nil {
			keep(b.setOwnerMode(s.To, m.UID, m.GID, m.Mode, true, true))
			continue
		}
		if _, err := b.lstat(s.From); err == nil {
			continue // not made
		} else if !errors.Is(err, unix.ENOENT) {
			keep(err)
			continue
		}
		if err := beforeSeedUndo(filepath.Join(root, s.To), filepath.Join(root, s.From)); err != nil {
			keep(err)
			continue
		}
		if err := b.mkdirAll(filepath.Dir(s.From), 0o700); err != nil {
			keep(err)
			continue
		}
		keep(b.rename(s.To, s.From)) // To gone too: lost, and reported
	}
	return first
}

// writeSeedJournal writes j into dir, synced, with dir and its parent
// synced, before the first step is made.
func writeSeedJournal(dir string, j seedJournal) error {
	b, err := json.Marshal(j)
	if err != nil {
		return err
	}
	// Written whole under another name and renamed: a journal is there
	// complete or not at all.
	tmp := filepath.Join(dir, seedJournalFile+".tmp")
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, seedJournalFile)); err != nil {
		return err
	}
	if err := syncDir(dir); err != nil {
		return err
	}
	return syncDir(filepath.Dir(dir))
}

// readSeedJournal reads the journal in dir: a regular file whose every
// path stays under the destination.
func readSeedJournal(dir string) (seedJournal, error) {
	var j seedJournal
	p := filepath.Join(dir, seedJournalFile)
	fi, err := os.Lstat(p)
	if err != nil {
		return j, err
	}
	if !fi.Mode().IsRegular() {
		return j, fmt.Errorf("%s is not a regular file", p)
	}
	b, err := os.ReadFile(p)
	if err != nil {
		return j, err
	}
	if err := json.Unmarshal(b, &j); err != nil {
		return seedJournal{}, fmt.Errorf("%w: %s: %v", errJournalIncomplete, p, err)
	}
	for _, s := range j.Steps {
		for _, q := range []string{s.From, s.To, s.Src} {
			if q != "" && q != "." && (!filepath.IsLocal(q) || filepath.Clean(q) != q) {
				return j, fmt.Errorf("journal path %q leaves the destination", q)
			}
		}
		if (s.Meta == nil) == (s.From == "") {
			return j, fmt.Errorf("journal step %+v is neither a rename nor a change", s)
		}
	}
	return j, nil
}

// errJournalIncomplete: a journal that does not parse, which a helper
// killed while writing it leaves (before the first step).
var errJournalIncomplete = errors.New("an incomplete journal")

// removeSeedJournal removes the journal in dir, durably: the promotion
// it describes is whole or undone.
func removeSeedJournal(dir string) error {
	if err := os.Remove(filepath.Join(dir, seedJournalFile)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("cannot remove the journal: %w", err)
	}
	return syncDir(dir)
}

// syncDir syncs the directory dir's entries.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

// syncFS syncs the filesystem dir is on (syncfs(2)): the renames of a
// promotion, in whichever directories they were made.
func syncFS(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return unix.Syncfs(int(d.Fd()))
}

// beforeSeedUndo runs before each rename an undo makes; tests set it to
// make the undo fail.
var beforeSeedUndo = func(from, to string) error { return nil }

// beforeSeedRename runs before each rename a promotion makes; tests set
// it to make one fail.
var beforeSeedRename = func(from, to string) error { return nil }

// moveProblem reports what keeps planMove(src, dst) from moving every
// entry: an entry of dst that is a symbolic link (a rename would write
// where it points, or replace what the engine placed), a directory where
// src has something else, or something else where src has a directory.
// Nothing changes the destination while the seed runs: the engine's
// containers start after the init containers.
func moveProblem(src, dst string) error {
	return filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil || rel == "." {
			return err
		}
		if rel == seedStagingOwner {
			return nil
		}
		fi, err := os.Lstat(filepath.Join(dst, rel))
		switch {
		case errors.Is(err, fs.ErrNotExist):
			if d.IsDir() {
				return fs.SkipDir // renamed whole
			}
			return nil
		case err != nil:
			return err
		case fi.Mode()&fs.ModeSymlink != 0:
			return fmt.Errorf("%s is a symbolic link in the destination", rel)
		case d.IsDir() != fi.IsDir():
			return fmt.Errorf("%s is a %s in the copy and not in the destination", rel, map[bool]string{true: "directory", false: "file"}[d.IsDir()])
		}
		return nil
	})
}

// compileCachesOnly reports a cachedir capture manifest written once
// captures held the compile caches only (format "compile-caches").
func compileCachesOnly(manifest string) bool {
	b, err := os.ReadFile(manifest) //nolint:gosec // the init container's own read-only mount
	if err != nil {
		return false
	}
	var m struct {
		Format string `json:"format"`
	}
	return json.Unmarshal(b, &m) == nil && m.Format == "compile-caches"
}

// makeLinks makes the symbolic links manifest lists under dir: each path,
// confined to dir, pointing where it pointed in the capture. A link there
// of another target is replaced; a file or directory there is left as it
// is.
func makeLinks(manifest, dir string) error {
	b, err := os.ReadFile(manifest)
	if err != nil {
		return err
	}
	return makeLinksFrom(b, dir)
}

// mkdirNoLinks makes the directories from root down to p (p under
// root), refusing any that exists as a symbolic link or not as a
// directory: what the links point at is never reached through a link
// the destination already holds.
func mkdirNoLinks(root, p string) error {
	rel, err := filepath.Rel(root, p)
	if err != nil || strings.HasPrefix(rel, "..") {
		return fmt.Errorf("%s is outside %s", p, root)
	}
	if rel == "." {
		return nil
	}
	cur := root
	for _, c := range strings.Split(rel, string(filepath.Separator)) {
		cur = filepath.Join(cur, c)
		fi, err := os.Lstat(cur)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			if err := os.Mkdir(cur, 0o777); err != nil {
				return err
			}
		case err != nil:
			return err
		case fi.Mode()&fs.ModeSymlink != 0:
			return fmt.Errorf("%s is a symbolic link", cur)
		case !fi.IsDir():
			return fmt.Errorf("%s is not a directory", cur)
		}
	}
	return nil
}

// afterSeedCheck runs in seedCmd once the copy is checked and in place,
// before the links are made; tests set it.
var afterSeedCheck = func() {}

// makeLinksFrom is makeLinks of the manifest b.
func makeLinksFrom(b []byte, dir string) error {
	var m struct {
		Links map[string]string `json:"links"`
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	for rel, target := range m.Links {
		p := filepath.Join(dir, filepath.FromSlash(rel))
		if r, err := filepath.Rel(dir, p); err != nil || r == "." || strings.HasPrefix(r, "..") {
			return fmt.Errorf("link %q is outside %s", rel, dir)
		}
		if err := mkdirNoLinks(dir, filepath.Dir(p)); err != nil {
			return fmt.Errorf("link %q: %w", rel, err)
		}
		fi, err := os.Lstat(p)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			if err := os.Symlink(target, p); err != nil && !os.IsExist(err) {
				return err
			}
		case err != nil:
			return err
		case fi.Mode()&fs.ModeSymlink != 0:
			// A link of another target (an older seed's, or one the
			// engine left) is replaced, in one rename: the link points
			// where the manifest says.
			if cur, err := os.Readlink(p); err == nil && cur == target {
				continue
			}
			tmp := filepath.Join(filepath.Dir(p), fmt.Sprintf(".%s.nvsnap-link-%d", filepath.Base(p), os.Getpid()))
			_ = os.Remove(tmp)
			if err := os.Symlink(target, tmp); err != nil {
				return err
			}
			if err := os.Rename(tmp, p); err != nil {
				_ = os.Remove(tmp)
				return err
			}
		}
		// Anything else at the path (a file or directory of the engine's)
		// is left as it is.
	}
	return nil
}

// awaitMarker waits for marker, polling every poll, for at most deadline.
func awaitMarker(marker string, deadline, poll time.Duration) bool {
	start := time.Now()
	for {
		if exists(marker) {
			return true
		}
		if time.Since(start) >= deadline {
			return false
		}
		time.Sleep(poll)
	}
}

// copyTree copies src's contents into dst, keeping modes, times and
// symlinks; existing directories are merged into. With exact, dst and
// every entry get their source's owner and full mode, past the umask, and
// a failure to give them is reported.
func copyTree(src, dst string, exact bool) error {
	return copyTreeWith(src, dst, copyOpts{exact: exact})
}

// copyOpts: exact as copyTree's; strict reports any entry that could not
// be read or copied, which is otherwise skipped.
type copyOpts struct {
	exact, strict bool
}

// afterCopyEntry runs after copyTreeWith has handled each entry; tests set
// it to change the source while a copy is under way.
var afterCopyEntry = func(rel string) {}

func copyTreeWith(src, dst string, o copyOpts) error {
	var first error
	fail := func(err error, report bool) {
		if report && first == nil {
			first = err
		}
	}
	keep := func(out string, info fs.FileInfo) {
		if err := keepOwnerMode(out, info, o.exact); err != nil {
			fail(err, true)
		}
	}
	_ = filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			fail(err, o.exact || o.strict)
			return nil // best effort: skip what cannot be read
		}
		rel, _ := filepath.Rel(src, p)
		if d.IsDir() && rel != "." && isSeedStaging(d.Name()) {
			return fs.SkipDir // a seed's staging is never copied, at any depth
		}
		defer afterCopyEntry(rel)
		out := filepath.Join(dst, rel)
		info, err := d.Info()
		if err != nil {
			fail(err, o.strict)
			return nil
		}
		switch {
		case d.IsDir():
			if err := os.MkdirAll(out, info.Mode().Perm()|0o700); err != nil {
				fail(err, o.strict)
				return nil
			}
			keep(out, info)
		case info.Mode()&fs.ModeSymlink != 0:
			t, err := os.Readlink(p)
			if err != nil {
				fail(err, o.strict)
				return nil
			}
			_ = os.Remove(out)
			if err := os.Symlink(t, out); err != nil {
				fail(err, o.strict)
				return nil
			}
			keep(out, info)
		case info.Mode().IsRegular():
			err := copyFile(p, out, info)
			if err != nil {
				fmt.Fprintln(os.Stderr, "nvsnap: seed:", err)
				fail(err, o.exact || o.strict)
				return nil
			}
			keep(out, info)
		}
		return nil
	})
	return first
}

// keepOwnerMode gives the copy its source's owner, as cp -a does; only
// root can. With exact it also gives the full mode, setuid, setgid and
// sticky included, and reports what it could not give.
func keepOwnerMode(p string, info fs.FileInfo, exact bool) error {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nil
	}
	if os.Geteuid() == 0 {
		if err := os.Lchown(p, int(st.Uid), int(st.Gid)); err != nil && exact {
			return err
		}
	}
	if !exact || info.Mode()&fs.ModeSymlink != 0 {
		return nil
	}
	// After the chown, which clears setuid and setgid.
	return syscall.Chmod(p, st.Mode&0o7777)
}

func copyFile(src, dst string, info fs.FileInfo) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, info.Mode().Perm())
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	return os.Chtimes(dst, info.ModTime(), info.ModTime())
}

// openToAll gives every user read on the tree, read, write and search on
// its directories, and execute on files already executable by someone;
// a file stays writable only by its owner.
func openToAll(root string) {
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.Type()&fs.ModeSymlink != 0 {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		// Readable by any user, never writable by others: a directory is
		// opened so the engine can add and replace entries in it.
		m := info.Mode().Perm()&^0o022 | 0o444
		if d.IsDir() {
			m |= 0o777
		} else if info.Mode().Perm()&0o111 != 0 {
			m |= 0o111
		}
		_ = os.Chmod(p, m)
		return nil
	})
}

// listFiles returns the regular files under root, relative and sorted,
// without skip.
func listFiles(root, skip string) []string {
	var out []string
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err == nil && d.IsDir() && p != root && isSeedStaging(d.Name()) {
			return fs.SkipDir // a seed's staging, kept or left: not seeded
		}
		if err != nil || !d.Type().IsRegular() {
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		if rel != skip {
			out = append(out, rel)
		}
		return nil
	})
	sort.Strings(out)
	return out
}

// prewarmCmd reads a volume once so its pages are in the node's cache
// before the engine loads them. Parallelism comes from byte ranges, not
// files: a model is a dozen files, a few of them most of the bytes.
// Symlinks are followed (a Hugging Face snapshot is read through its entry
// names), original/ and blobs/ are skipped. Best effort, never fails.
// NVSNAP_PREWARM=0 in the environment turns it off.
func prewarmCmd(args []string) {
	fs := flag.NewFlagSet("prewarm", flag.ExitOnError)
	root := fs.String("root", "", "directory to read")
	workers := fs.Int("workers", 8, "parallel readers")
	chunk := fs.Int64("chunk", 256<<20, "bytes per range of a large file")
	_ = fs.Parse(args)
	if os.Getenv("NVSNAP_PREWARM") == "0" {
		return
	}
	type rng struct {
		path     string
		off, len int64
	}
	work := make(chan rng, 64)
	var wg sync.WaitGroup
	for range max(*workers, 1) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 16<<20)
			for r := range work {
				f, err := os.Open(r.path)
				if err != nil {
					continue
				}
				for off, end := r.off, r.off+r.len; off < end; {
					n := int64(len(buf))
					if end-off < n {
						n = end - off
					}
					k, err := f.ReadAt(buf[:n], off)
					off += int64(k)
					if err != nil {
						break
					}
				}
				_ = f.Close()
			}
		}()
	}
	seen := map[[2]uint64]bool{}
	var walk func(dir string)
	walk = func(dir string) {
		ents, err := os.ReadDir(dir)
		if err != nil {
			return
		}
		for _, e := range ents {
			p := filepath.Join(dir, e.Name())
			if e.Name() == "original" || e.Name() == "blobs" {
				continue
			}
			fi, err := os.Stat(p) // follows symlinks
			if err != nil {
				continue
			}
			st, _ := fi.Sys().(*syscall.Stat_t)
			if fi.IsDir() {
				if st != nil {
					k := [2]uint64{st.Dev, st.Ino}
					if seen[k] {
						continue // a symlink loop
					}
					seen[k] = true
				}
				walk(p)
				continue
			}
			if !fi.Mode().IsRegular() {
				continue
			}
			for off := int64(0); off < fi.Size(); off += *chunk {
				work <- rng{path: p, off: off, len: min(*chunk, fi.Size()-off)}
			}
		}
	}
	walk(*root)
	close(work)
	wg.Wait()
}

func exists(p string) bool { _, err := os.Stat(p); return err == nil }
