// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
)

const legacyCanary = "LEGACY-PRIVATE-CANARY-9d3a"

// An earlier agent's private output that startup could not remove (here a
// .restore-work it may not unlink, as on a read-only mount) is logged, and
// no peer route lists or serves it, nor any other legacy private
// directory left under a checkpoint or a capture, whatever the tool log
// and rails jobs settings. What is not private is still served.
func TestPeerHandlers_RefuseLegacyPrivateDirsLeftBehind(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root removes from a 0500 directory")
	}
	base := t.TempDir()
	ck := filepath.Join(base, "checkpoints")
	cache := filepath.Join(base, "cache")
	write := func(p, body string) {
		t.Helper()
		mkdirs(t, filepath.Dir(p))
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(ck, legacyRestoreWorkDir, "4242", "restore.log"), legacyCanary)
	write(filepath.Join(ck, "ck1", "pages-1.img"), "image")
	write(filepath.Join(cache, "h1", "pages-1.img"), "image")
	for name := range legacyPrivateNames {
		write(filepath.Join(ck, "ck1", name, "r", "dump.log"), legacyCanary)
		write(filepath.Join(cache, "h1", name, "r", "dump.log"), legacyCanary)
	}
	// A name that reads plain but resolves into a legacy dir, and a legacy
	// name that resolves to plain data: each is refused.
	linkTo(t, legacyDiagnosticsDir, filepath.Join(ck, "ck1", "alias"))
	write(filepath.Join(ck, "ck2", "r", "plain.log"), "plain")
	linkTo(t, filepath.Join("..", "ck2"), filepath.Join(ck, "ck3", legacyFailedLogsDir))
	locked := filepath.Join(ck, legacyRestoreWorkDir, "4242")
	if err := os.Chmod(locked, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o700) })

	log, hook := logtest.NewNullLogger()
	removeLegacyRestoreWork(ck, logrus.NewEntry(log))
	if _, err := os.Stat(filepath.Join(locked, "restore.log")); err != nil {
		t.Fatalf("the leftover was removed after all (%v): the test needs one that stays", err)
	}
	if e := hook.LastEntry(); e == nil || e.Level != logrus.WarnLevel || e.Data[logrus.ErrorKey] == nil {
		t.Errorf("a remove that failed was not logged with its error: %v", e)
	}

	a := &Agent{log: logrus.New()}
	a.config.CheckpointDir = ck
	a.config.RootfsCapture.CacheDir = cache
	a.config.ToolLogDir = filepath.Join(base, "tool-logs")
	ckv := func(id string) map[string]string { return map[string]string{"id": id} }
	hv := map[string]string{"hash": "h1"}
	type req struct {
		name string
		h    http.HandlerFunc
		vars map[string]string
		path string
	}
	reqs := []req{
		{"the leftover as a checkpoint: manifest", a.checkpointManifestHandler, ckv(legacyRestoreWorkDir), ""},
		{"the leftover as a checkpoint: listing", a.listCheckpointFilesHandler, ckv(legacyRestoreWorkDir), ""},
		{"the leftover as a checkpoint: listing of its run", a.listCheckpointFilesHandler, ckv(legacyRestoreWorkDir), "4242"},
		{"the leftover as a checkpoint: file", a.readCheckpointFileHandler, ckv(legacyRestoreWorkDir), "4242/restore.log"},
		{"a checkpoint's manifest", a.checkpointManifestHandler, ckv("ck1"), ""},
		{"a checkpoint's listing", a.listCheckpointFilesHandler, ckv("ck1"), ""},
		{"the capture's manifest", a.captureManifestHandler, hv, ""},
		{"a plain name resolving into a legacy dir: listing", a.listCheckpointFilesHandler, ckv("ck1"), "alias/r"},
		{"a plain name resolving into a legacy dir: file", a.readCheckpointFileHandler, ckv("ck1"), "alias/r/dump.log"},
		{"a legacy name resolving to plain data: listing", a.listCheckpointFilesHandler, ckv("ck3"), legacyFailedLogsDir + "/r"},
	}
	for name := range legacyPrivateNames {
		reqs = append(reqs,
			req{"a checkpoint's " + name + " listing", a.listCheckpointFilesHandler, ckv("ck1"), name + "/r"},
			req{"a checkpoint's " + name + " file", a.readCheckpointFileHandler, ckv("ck1"), name + "/r/dump.log"},
			req{"the capture's " + name + " file", a.captureFileHandler, hv, name + "/r/dump.log"})
	}
	for _, q := range reqs {
		code, body := peerAt(q.h, q.vars, q.path)
		if strings.Contains(body, legacyCanary) || strings.Contains(body, "dump.log") || strings.Contains(body, "restore.log") ||
			strings.Contains(body, "plain.log") {
			t.Errorf("%s: %d serves legacy private output: %s", q.name, code, body)
		}
		for name := range legacyPrivateNames {
			if strings.Contains(body, `"`+name+`"`) || strings.Contains(body, name+"/") {
				t.Errorf("%s: %d names %s: %s", q.name, code, name, body)
			}
		}
		if code == http.StatusOK && q.path != "" {
			t.Errorf("%s: 200 for legacy private output", q.name)
		}
	}
	if code, body := peerAt(a.readCheckpointFileHandler, ckv("ck1"), "pages-1.img"); code != http.StatusOK || body != "image" {
		t.Errorf("a checkpoint's own file: %d %q", code, body)
	}
	if code, body := peerAt(a.captureFileHandler, hv, "pages-1.img"); code != http.StatusOK || body != "image" {
		t.Errorf("a capture's own file: %d %q", code, body)
	}
	if code, body := peerAt(a.checkpointManifestHandler, ckv("ck1"), ""); code != http.StatusOK || !strings.Contains(body, "pages-1.img") {
		t.Errorf("a checkpoint's manifest without its own file: %d %s", code, body)
	}
}
