// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

// A tool's output that an error or a log quotes is bounded where it is
// collected (toolOutput, runBounded) and quoted as its redacted head
// (quoteOutput, redactHead): whole, it costs the redactor seconds a MiB
// on every sink the error reaches. This fails on a source file of the
// package that collects a tool's whole output (CombinedOutput) or quotes
// one unbounded, but for the uses listed, which quote nothing.
func TestGuardToolOutputIsBounded(t *testing.T) {
	allowed := map[string]string{
		"bundle_tools.go:CombinedOutput":      "CRIU's --help, parsed for its flags, never quoted",
		"restored_stacks.go:CombinedOutput":   "py-spy's stacks, written to the restore's stacks file, never quoted",
		"checkpoint.go:a tool's whole output": "nvidia-smi's GPU list, split into lines and parsed, never quoted",
	}
	bad := []struct {
		name string
		re   *regexp.Regexp
	}{
		{"CombinedOutput", regexp.MustCompile(`\.CombinedOutput\(\)`)},
		{"an unbounded quote of a tool's output", regexp.MustCompile(`\b(Errorf|WithField|WithFields|Warn|Info|Error)\(.*(TrimSpace\(string\((out|b|log|stderr)\)\)|stderr\.String\(\)|string\(out\)\))`)},
		// An error's arguments can wrap onto the next lines.
		{"a tool's whole output", regexp.MustCompile(`TrimSpace\(string\((out|stderr)\)\)`)},
		{"a whole file read into a log's tail", regexp.MustCompile(`tailOfText\(string\(\w+\)`)},
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for i, line := range strings.Split(string(b), "\n") {
			if strings.Contains(line, "redactHead(") || strings.Contains(line, "quoteOutput(") {
				continue // bounded and redacted where it is quoted
			}
			for _, r := range bad {
				if !r.re.MatchString(line) {
					continue
				}
				if _, ok := allowed[f+":"+r.name]; ok {
					continue
				}
				if r.name == "a whole file read into a log's tail" && (f == "restore_v2.go" && strings.Contains(line, "tailOfText(string(b), 8)") ||
					f == "checkpoint_v2.go" && (strings.Contains(line, "tailOfText(string(b), n)") || strings.Contains(line, "tailOfText(string(head)+string(fromLineStart(tail)), n)"))) {
					continue // bounded: readTail's tail (restoreLogTail), tailOfFile's windows
				}
				t.Errorf("%s:%d: %s: %s", f, i+1, r.name, strings.TrimSpace(line))
			}
		}
	}
}

// tailOfFile reads only the start and the end of a log: a 32 MiB log
// costs about its windows, not its size.
func TestTailOfFileReadsOnlyItsWindow(t *testing.T) {
	p := filepath.Join(t.TempDir(), "dump.log")
	body := "(00.0) Error (criu/cr-dump.c:9): the first error\n" + strings.Repeat("(00.000001) filler line of a long CRIU log\n", (32<<20)/43) + "(00.1) Error (criu/cr-dump.c:1): the last error\n(00.2) Dumping FAILED.\n"
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	got := tailOfFile(p, 6)
	runtime.ReadMemStats(&after)
	// Its windows (128 KiB) are redacted whole, which allocates a few MiB
	// whatever the log's size; a whole read is at least the log's 32 MiB.
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 16<<20 {
		t.Errorf("tailOfFile of a 32 MiB log allocated %d bytes", alloc)
	}
	if !strings.Contains(got, "Dumping FAILED") || !strings.Contains(got, "the last error") || !strings.Contains(got, "first errors: (00.0) Error (criu/cr-dump.c:9): the first error") {
		t.Errorf("tailOfFile = %q", got)
	}
	if got := tailOfFile(filepath.Join(t.TempDir(), "none.log"), 6); got != "(no none.log)" {
		t.Errorf("tailOfFile of no file = %q", got)
	}
	small := filepath.Join(t.TempDir(), "small.log")
	if err := os.WriteFile(small, []byte("one\ntwo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := tailOfFile(small, 6); !strings.Contains(got, "one") || !strings.Contains(got, "two") {
		t.Errorf("tailOfFile of a short log = %q", got)
	}
}

// A first error that is a YAML block scalar's value line is redacted with
// its key: the content is redacted whole before its lines are chosen.
func TestTailOfTextRedactsWithContext(t *testing.T) {
	log := "(00.0) config:\npassword: |\n  (00.1) Error (criu/x.c:1): QzBlockSecret\n" +
		strings.Repeat("(00.2) filler\n", 20) + "(00.3) Dumping FAILED.\n"
	if got := tailOfText(log, 6); strings.Contains(got, "QzBlockSecret") || !strings.Contains(got, "Dumping FAILED") {
		t.Errorf("tailOfText = %q", got)
	}
}

// A log whose first window holds no whole line drops it: no part of a
// line is joined to the tail.
func TestTailOfFileDropsAHeadWithNoWholeLine(t *testing.T) {
	p := filepath.Join(t.TempDir(), "dump.log")
	body := "(00.0) Error (criu/x.c:1): " + strings.Repeat("x", 3*tailOfFileWindow) + "QzHeadEnd\n" + strings.Repeat("(00.1) filler\n", 10000) + "(00.2) Dumping FAILED.\n"
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := tailOfFile(p, 6); strings.Contains(got, "xxx") || !strings.Contains(got, "Dumping FAILED") {
		t.Errorf("tailOfFile = %q", got[:min(len(got), 200)])
	}
}
