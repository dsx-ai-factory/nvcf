// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package service

import (
	"errors"
	"net/http"
	"testing"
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
