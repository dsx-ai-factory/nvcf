// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package service_test

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/backend"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/config"
)

// capture wraps a backend and keeps the records of every file it is asked to
// submit, read at submit time, because the pipeline removes its transport
// files once an export is confirmed.
type capture struct {
	backend.Client
	t     testing.TB
	mu    sync.Mutex
	lines []string
}

func newCapture(t testing.TB, client backend.Client) *capture {
	return &capture{Client: client, t: t}
}

func (c *capture) Submit(ctx context.Context, request backend.SubmitRequest) (string, error) {
	for _, file := range request.Transports() {
		lines := readGzipLines(c.t, file.Path)
		c.mu.Lock()
		c.lines = append(c.lines, lines...)
		c.mu.Unlock()
	}
	return c.Client.Submit(ctx, request)
}

func (c *capture) exported() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.lines...)
}

func readGzipLines(t testing.TB, path string) []string {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("open submitted file: %v", err)
	}
	defer file.Close()
	reader, err := gzip.NewReader(file)
	if err != nil {
		t.Fatalf("read submitted file: %v", err)
	}
	var lines []string
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 0, 1<<20), 64<<20)
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("read submitted file: %v", err)
	}
	return lines
}

// loadEnv loads configuration from env. A value that config.Load would
// replace by its default fails the test, so a test never runs on a default
// it did not mean to use.
func loadEnv(t testing.TB, env map[string]string) config.Config {
	t.Helper()
	cfg, warnings, err := config.Load(func(name string) (string, bool) {
		value, ok := env[name]
		return value, ok
	})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if len(warnings) > 0 {
		t.Fatalf("Load() fell back to defaults for %v", warnings)
	}
	return cfg
}

// spoolEnv is the minimal environment for a spool directory.
func spoolEnv(t *testing.T, dir string, extra map[string]string) map[string]string {
	t.Helper()
	secrets := filepath.Join(t.TempDir(), "secrets.json")
	if err := os.WriteFile(secrets, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{
		config.EnvSourceDir:   dir,
		config.EnvBackend:     string(config.BackendDebug),
		config.EnvSecretsFile: secrets,
		// Most tests stop Run on an idle spool; the drain tests turn the
		// wait for a quiet spool back on.
		config.EnvDrainQuiet: "0s",
	}
	for name, value := range extra {
		env[name] = value
	}
	return env
}

// captureLogs sends the default logger to a buffer for the test.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	setDefaultLogger(t, &lockedWriter{w: &buf})
	return &buf
}

// captureLiveLogs sends the default logger to a buffer the test can read
// while the uploader still writes to it.
func captureLiveLogs(t *testing.T) *lockedWriter {
	t.Helper()
	w := &lockedWriter{w: &bytes.Buffer{}}
	setDefaultLogger(t, w)
	return w
}

// setDefaultLogger sends slog's default logger, and with it the standard
// logger, to w for the test. Restoring slog's built-in default does not
// reset the standard logger, so its writer and flags are restored too.
func setDefaultLogger(t *testing.T, w io.Writer) {
	t.Helper()
	previous, writer, flags := slog.Default(), log.Writer(), log.Flags()
	slog.SetDefault(slog.New(slog.NewJSONHandler(w, nil)))
	t.Cleanup(func() {
		slog.SetDefault(previous)
		log.SetOutput(writer)
		log.SetFlags(flags)
	})
}

func (l *lockedWriter) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.String()
}

type lockedWriter struct {
	mu sync.Mutex
	w  *bytes.Buffer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}
