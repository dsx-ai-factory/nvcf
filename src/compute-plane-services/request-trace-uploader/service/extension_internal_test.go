// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package service

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

type headerOnlyWriter struct{ header http.Header }

func (w *headerOnlyWriter) Header() http.Header         { return w.header }
func (w *headerOnlyWriter) Write(b []byte) (int, error) { return len(b), nil }
func (w *headerOnlyWriter) WriteHeader(int)             {}

type failingFlushWriter struct {
	headerOnlyWriter
	err error
}

func (w *failingFlushWriter) FlushError() error { return w.err }

// A flush through the status wrapper returns what the server's writer
// returns, so a handler sees a failed or unsupported flush.
func TestStatusWriterFlushReturnsTheWritersResult(t *testing.T) {
	failed := errors.New("write deadline passed")
	for _, tc := range []struct {
		name      string
		writer    http.ResponseWriter
		wantErr   error
		thenWrite int
		wantClass string
	}{
		{"a failed flush still committed 200", &failingFlushWriter{err: failed}, failed, http.StatusInternalServerError, "2xx"},
		{"an unsupported flush commits nothing", &headerOnlyWriter{header: http.Header{}}, http.ErrNotSupported, http.StatusInternalServerError, "5xx"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status := &statusWriter{ResponseWriter: tc.writer}
			if err := http.NewResponseController(status).Flush(); !errors.Is(err, tc.wantErr) {
				t.Fatalf("Flush() error = %v, want %v", err, tc.wantErr)
			}
			status.WriteHeader(tc.thenWrite)
			if got := status.class(false); got != tc.wantClass {
				t.Fatalf("class = %q, want %q", got, tc.wantClass)
			}
		})
	}
}

// The extension's gate admits nothing once the stop request ends, whether
// it opens after that or was open before, and never reopens once closed.
func TestRequestGateAdmitsNothingOnceTheStopRequestEnds(t *testing.T) {
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	late := &requestGate{stop: ended}
	late.open()
	if late.enter() {
		t.Error("a gate opened after the stop request admitted a request")
	}

	stop, cancel := context.WithCancel(context.Background())
	defer cancel()
	open := &requestGate{stop: stop}
	open.open()
	if !open.enter() {
		t.Fatal("an open gate refused a request")
	}
	open.leave()
	cancel()
	if open.enter() {
		t.Error("an open gate admitted a request after the stop request")
	}

	closed := &requestGate{stop: context.Background()}
	closed.closeAndWait(0)
	closed.open()
	if closed.enter() {
		t.Error("a closed gate reopened")
	}
}

// hookTask records the contexts its final flush gets and counts plain
// flushes.
type hookTask struct {
	flushes   int
	finalErrs []error
}

func (h *hookTask) Sweep(context.Context) error  { return nil }
func (h *hookTask) Flush(context.Context) error  { h.flushes++; return nil }
func (h *hookTask) FlushInterval() time.Duration { return time.Hour }
func (h *hookTask) FinalFlush(ctx context.Context) error {
	h.finalErrs = append(h.finalErrs, ctx.Err())
	return nil
}

// The final flush hook runs once, in place of the last Flush, even when the
// drain has already run out, so the task can still count what it holds.
func TestTheFinalFlushHookRunsOnceEvenOnAnEndedContext(t *testing.T) {
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	cases := map[string]struct {
		ctx     context.Context
		wantErr error
	}{
		"a live context":   {ctx: context.Background()},
		"an ended context": {ctx: ended, wantErr: context.Canceled},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			task := &hookTask{}
			u := &Uploader{ext: Extension{Spool: task}}
			<-u.stopExtension(context.Background(), tc.ctx, func(context.Context) {}, func() {})
			if len(task.finalErrs) != 1 {
				t.Fatalf("final flush ran %d times, want 1", len(task.finalErrs))
			}
			if !errors.Is(task.finalErrs[0], tc.wantErr) {
				t.Errorf("final flush context error = %v, want %v", task.finalErrs[0], tc.wantErr)
			}
			if task.flushes != 0 {
				t.Errorf("plain Flush ran %d times, want none beside the hook", task.flushes)
			}
		})
	}
}
