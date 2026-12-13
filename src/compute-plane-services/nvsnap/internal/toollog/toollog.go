// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package toollog keeps what a tool printed, and other bytes the agent did
// not write, on the node and nowhere else (docs/design/FAILURE-VISIBILITY.md,
// invariant I1).
//
// A command's stdout and stderr are collected in a Capture, bounded. When
// the run fails, Write puts what was collected in one file of its own,
// <data dir>/.logs/<record>/<step>.log, mode 0600, and returns the
// report.LogRef that names it. That ref is all an error, a record or a
// reply carries of the output. An operator reads the file on the node
// (kubectl exec into the agent, then cat). The record GC removes a
// record's logs with it (Remove, Sweep).
package toollog

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/report"
)

// MaxBytes bounds one log: its first and its last MaxBytes/2 bytes are
// kept, and a line between them says how much was left out.
const MaxBytes = 8 << 20

// Subdir is the logs' directory under the data directory: a dot
// directory, which the checkpoint reaper's scan skips.
const Subdir = ".logs"

// Unattributed is the record of a log whose run named none.
const Unattributed = "unattributed"

type config struct{ dir, node string }

var cur atomic.Pointer[config]

// Configure puts the logs under dataDir (the agent's data volume) and
// names them for node. Until it is called, Write keeps nothing. It
// returns a func that restores the configuration before it, for tests.
func Configure(dataDir, node string) (restore func()) {
	prev := cur.Swap(&config{dir: filepath.Join(dataDir, Subdir), node: node})
	return func() { cur.Store(prev) }
}

// Root is the directory the logs are under; "" when none is configured.
func Root() string {
	if cfg := cur.Load(); cfg != nil {
		return cfg.dir
	}
	return ""
}

type recordKey struct{}

// WithRecord is ctx naming the record (a checkpoint ID, a pod's UID) the
// logs of its runs belong to and go with.
func WithRecord(ctx context.Context, record string) context.Context {
	return context.WithValue(ctx, recordKey{}, record)
}

// RecordOf is ctx's record: Unattributed when it names none or one that
// is not a plain name.
func RecordOf(ctx context.Context) string {
	if r, ok := ctx.Value(recordKey{}).(string); ok {
		if _, valid := report.NewLogRef("n", r, "s"); valid {
			return r
		}
	}
	return Unattributed
}

// Capture collects a command's output: stdout and stderr as written, in
// one stream, within MaxBytes (its head and its end), and stdout's last
// stdoutMax bytes apart, for the caller to parse.
type Capture struct {
	mu        sync.Mutex
	head      []byte
	tail      tailBuf
	total     int64
	stdout    tailBuf
	stdoutMax int
}

// NewCapture is an empty Capture keeping stdoutMax bytes of stdout.
func NewCapture(stdoutMax int) *Capture {
	return &Capture{tail: tailBuf{max: MaxBytes / 2}, stdout: tailBuf{max: stdoutMax}, stdoutMax: stdoutMax}
}

type captureWriter struct {
	c      *Capture
	stdout bool
}

func (w captureWriter) Write(p []byte) (int, error) {
	c := w.c
	c.mu.Lock()
	defer c.mu.Unlock()
	c.total += int64(len(p))
	b := p
	if room := MaxBytes/2 - len(c.head); room > 0 {
		k := min(room, len(b))
		c.head = appendCapped(c.head, b[:k], MaxBytes/2)
		b = b[k:]
	}
	if len(b) > 0 {
		c.tail.write(b)
	}
	if w.stdout {
		c.stdout.write(p)
	}
	return len(p), nil
}

// Out is the writer for the command's stdout, Err for its stderr.
func (c *Capture) Out() io.Writer { return captureWriter{c, true} }
func (c *Capture) Err() io.Writer { return captureWriter{c, false} }

// Stdout is the last stdoutMax bytes of stdout; when more was written,
// from the first line that starts in them.
func (c *Capture) Stdout() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.stdout.bytes()
	if !c.stdout.dropped() {
		return string(b)
	}
	for i := range b {
		if b[i] == '\n' {
			return string(b[i+1:])
		}
	}
	return ""
}

// Cut is whether stdout was longer than stdoutMax.
func (c *Capture) Cut() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stdout.dropped()
}

// Len is how many bytes were written in all.
func (c *Capture) Len() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.total
}

// Contains is whether what was kept holds key, in the head or the end: a
// whole-output test before a scan of its lines.
func (c *Capture) Contains(key []byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return bytes.Contains(c.head, key) || bytes.Contains(c.tail.bytes(), key)
}

// Lines calls f on each line kept, the head's then the end's. f must not
// keep the line.
func (c *Capture) Lines(f func(line []byte)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, part := range [][]byte{c.head, c.tail.bytes()} {
		for len(part) > 0 {
			i := 0
			for i < len(part) && part[i] != '\n' {
				i++
			}
			f(part[:i])
			if i == len(part) {
				break
			}
			part = part[i+1:]
		}
	}
}

// kept is what was collected, with the gap marked, in parts: the head,
// the gap's line and the end (not copied: c must not be written to while
// they are in use).
func (c *Capture) kept() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := [][]byte{c.head}
	if dropped := c.total - int64(len(c.head)) - int64(len(c.tail.bytes())); dropped > 0 {
		out = append(out, []byte(fmt.Sprintf("\n… %d bytes not kept …\n", dropped)))
	}
	return append(out, c.tail.bytes())
}

// tailBuf keeps the last max bytes written to it, in at most 2*max: the
// kept bytes are moved down only when that fills, so writing n bytes
// costs O(n).
type tailBuf struct {
	b   []byte
	max int
	cut bool
}

func (t *tailBuf) write(p []byte) {
	if t.max <= 0 {
		t.cut = t.cut || len(p) > 0
		return
	}
	if len(p) > t.max {
		p, t.cut = p[len(p)-t.max:], true
	}
	if len(t.b)+len(p) > 2*t.max {
		keep := t.max - len(p)
		t.b, t.cut = append(t.b[:0], t.b[len(t.b)-keep:]...), true
	}
	t.b = appendCapped(t.b, p, 2*t.max)
}

// appendCapped is append(b, p...) for a slice that never holds more than
// limit: its capacity doubles up to limit, so filling it allocates about
// 2*limit in all, not the many copies of append's slower growth.
func appendCapped(b, p []byte, limit int) []byte {
	if need := len(b) + len(p); need > cap(b) {
		n := min(limit, max(need, 2*cap(b), 4096))
		b = append(make([]byte, 0, max(n, need)), b...)
	}
	return append(b, p...)
}

func (t *tailBuf) bytes() []byte { return t.b[max(0, len(t.b)-t.max):] }

func (t *tailBuf) dropped() bool { return t.cut || len(t.b) > t.max }

var seq atomic.Uint64

// Write keeps what c collected as the log of step (a tool's verb: a
// plain name) of ctx's record, in a file of its own, and returns its ref.
// The zero ref when no log is configured or the file cannot be written.
func Write(ctx context.Context, step string, c *Capture) report.LogRef {
	return write(ctx, step, c.kept()...)
}

// WriteBytes is Write of b: a log file the tool left, a peer's reply
// body. b past MaxBytes keeps its head and its end.
func WriteBytes(ctx context.Context, step string, b []byte) report.LogRef {
	if len(b) > MaxBytes {
		gap := fmt.Sprintf("\n… %d bytes not kept …\n", len(b)-MaxBytes)
		b = append(append(append([]byte(nil), b[:MaxBytes/2]...), gap...), b[len(b)-MaxBytes/2:]...)
	}
	return write(ctx, step, b)
}

// write keeps parts, already bounded, as a log of its own.
func write(ctx context.Context, step string, parts ...[]byte) report.LogRef {
	cfg := cur.Load()
	if cfg == nil {
		return report.LogRef{}
	}
	// Each failure its own file: the step's name, when, and a sequence.
	name := step + "." + strconv.FormatInt(time.Now().UnixNano(), 36) + "." + strconv.FormatUint(seq.Add(1), 36)
	ref, ok := report.NewLogRef(cfg.node, RecordOf(ctx), name)
	if !ok {
		ref, ok = report.NewLogRef(cfg.node, RecordOf(ctx), "tool."+name[len(step)+1:])
		if !ok {
			return report.LogRef{}
		}
	}
	dir := filepath.Join(cfg.dir, ref.Record())
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return report.LogRef{}
	}
	f, err := os.OpenFile(filepath.Join(dir, ref.Step()+".log"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600) //nolint:gosec // a name NewLogRef validated
	if err != nil {
		return report.LogRef{}
	}
	var werr error
	for _, b := range parts {
		if _, werr = f.Write(b); werr != nil {
			break
		}
	}
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		_ = os.Remove(f.Name())
		return report.LogRef{}
	}
	// The record's directory is as recent as its last log (Sweep).
	now := time.Now()
	_ = os.Chtimes(dir, now, now)
	return ref
}

// Path is the file ref names on this node; "" when no log is configured.
func Path(ref report.LogRef) string {
	cfg := cur.Load()
	if cfg == nil || ref.IsZero() {
		return ""
	}
	return filepath.Join(cfg.dir, ref.Record(), ref.Step()+".log")
}

// Remove removes record's logs.
func Remove(record string) error {
	cfg := cur.Load()
	if cfg == nil {
		return nil
	}
	if _, ok := report.NewLogRef("n", record, "s"); !ok {
		return errors.New("toollog: not a record name")
	}
	return os.RemoveAll(filepath.Join(cfg.dir, record))
}

// Sweep removes the logs of every record last written before before,
// unless keep says the record is still there. It returns how many records
// it removed.
func Sweep(before time.Time, keep func(record string) bool) int {
	cfg := cur.Load()
	if cfg == nil {
		return 0
	}
	ents, err := os.ReadDir(cfg.dir)
	if err != nil {
		return 0
	}
	n := 0
	for _, e := range ents {
		info, err := e.Info()
		if err != nil || !e.IsDir() || !info.ModTime().Before(before) || keep(e.Name()) {
			continue
		}
		if os.RemoveAll(filepath.Join(cfg.dir, e.Name())) == nil {
			n++
		}
	}
	return n
}
