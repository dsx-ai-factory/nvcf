/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package progress

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/nvkit/logs"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/metering"
)

// TestMonitor waits for each progress update before overwriting the file.
func TestMonitor(t *testing.T) {
	zapLogger := logs.NewZapLogger(zap.NewAtomicLevelAt(zap.DebugLevel))
	t.Cleanup(zap.ReplaceGlobals(zapLogger.GetZapLogger()))
	t.Cleanup(zap.RedirectStdLog(zapLogger.GetZapLogger()))

	testDir := t.TempDir()
	monitor := New(testDir)
	require.NoError(t, monitor.Start())
	responseChan := make(chan *http.Response, 3)
	t.Cleanup(func() {
		// Close without holding monitor.lock so an in-flight event can finish.
		// Stop's lifecycle behavior is covered separately.
		require.NoError(t, monitor.watcher.Close())
		select {
		case <-monitor.monitorClosed:
			if extra := len(responseChan); extra != 0 {
				t.Errorf("received %d unexpected extra progress messages", extra)
			}
		case <-time.After(5 * time.Second):
			t.Error("progress monitor did not stop after closing its watcher")
		}
	})

	requestId := "reqid-abc-123"
	meteringConfig := metering.Config{
		Backend:           "LocalBackend",
		NcaId:             "nca-abc-123",
		FunctionId:        "fid-abc-123",
		FunctionVersionId: "fvid-abc-123",
		ICMSEnvironment:   "LocalEnvironment",
		ZoneName:          "LocalZone",
	}
	meteringEvent := metering.New(&meteringConfig, requestId, "sub-abc-123", "invoker-nca-id", nil)

	monitoredWork := &MonitoredWork{
		Context:       context.Background(),
		MeteringEvent: meteringEvent,
		RespondToWork: responseChan,
	}

	monitor.Monitor(requestId, monitoredWork)

	requestDir := filepath.Join(testDir, requestId)
	require.NoError(t, os.Mkdir(requestDir, 0777))
	require.Eventually(t, func() bool {
		return slices.Contains(monitor.watcher.WatchList(), requestDir)
	}, 5*time.Second, time.Millisecond, "request directory was not watched")

	progressFile := filepath.Join(requestDir, "progress")
	progressToSend := []uint32{15, 45, 75}
	for _, p := range progressToSend {
		t.Logf("writing file for %d", p)
		require.NoError(t, writeProgressMessage(progressFile, requestId, p))
		var progressMessage *http.Response
		select {
		case progressMessage = <-responseChan:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for progress update %d", p)
		}

		// Use direct map access for the custom header
		percentCompleteHeader := progressMessage.Header.Get("Nvcf-Percent-Complete")
		// Parse the percent complete from header
		percentComplete, err := strconv.Atoi(percentCompleteHeader)
		if err != nil {
			t.Fatalf("failed to parse percent complete from header: %v", err)
		}
		if percentComplete != int(p) {
			t.Fatalf("percent complete = %d, want = %d", percentComplete, p)
		}
		if progressMessage.StatusCode != http.StatusAccepted {
			t.Fatalf("message status code = %d, want = %d", progressMessage.StatusCode, http.StatusAccepted)
		}
		// Read the body to verify the message
		body, err := io.ReadAll(progressMessage.Body)
		if err != nil {
			t.Fatalf("failed to read response body: %v", err)
		}
		_ = progressMessage.Body.Close()
		expectedMessage := fmt.Sprintf("{\"message\":\"i'm %d complete\"}", percentComplete)
		receivedMessage := string(body)
		if receivedMessage != expectedMessage {
			t.Fatalf("received message = %s, want = %s", receivedMessage, expectedMessage)
		}
	}
}

// TestMonitorSameModTime publishes updates that share one file modification
// time, as happens when updates land within one filesystem timestamp tick.
// Each distinct update must be delivered, and rewriting unchanged content must
// not be delivered again.
func TestMonitorSameModTime(t *testing.T) {
	testDir := t.TempDir()
	monitor := New(testDir)
	require.NoError(t, monitor.Start())
	responseChan := make(chan *http.Response, 4)
	t.Cleanup(func() {
		require.NoError(t, monitor.watcher.Close())
		select {
		case <-monitor.monitorClosed:
			if extra := len(responseChan); extra != 0 {
				t.Errorf("received %d unexpected extra progress messages", extra)
			}
		case <-time.After(5 * time.Second):
			t.Error("progress monitor did not stop after closing its watcher")
		}
	})

	requestId := "reqid-same-mtime"
	monitor.Monitor(requestId, &MonitoredWork{
		Context:       context.Background(),
		MeteringEvent: newMeteringEvent(requestId),
		RespondToWork: responseChan,
	})

	// A second request in its own directory acts as a barrier. The monitor
	// handles events from one watcher in order, so once a barrier update is
	// delivered, every earlier event for the main request has been handled.
	barrierId := "reqid-same-mtime-barrier"
	barrierChan := make(chan *http.Response, 1)
	monitor.Monitor(barrierId, &MonitoredWork{
		Context:       context.Background(),
		MeteringEvent: newMeteringEvent(barrierId),
		RespondToWork: barrierChan,
	})

	requestDir := filepath.Join(testDir, requestId)
	barrierDir := filepath.Join(testDir, barrierId)
	require.NoError(t, os.Mkdir(requestDir, 0777))
	require.NoError(t, os.Mkdir(barrierDir, 0777))
	require.Eventually(t, func() bool {
		watched := monitor.watcher.WatchList()
		return slices.Contains(watched, requestDir) && slices.Contains(watched, barrierDir)
	}, 5*time.Second, time.Millisecond, "request directories were not watched")

	progressFile := filepath.Join(requestDir, "progress")
	barrierFile := filepath.Join(barrierDir, "progress")
	modTime := time.Unix(1_700_000_000, 0)
	receive := func(want uint32) {
		t.Helper()
		select {
		case resp := <-responseChan:
			require.Equal(t, strconv.Itoa(int(want)), resp.Header.Get("Nvcf-Percent-Complete"))
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for progress update %d", want)
		}
	}

	require.NoError(t, writeProgressMessageAt(progressFile, requestId, 15, modTime))
	receive(15)
	require.NoError(t, writeProgressMessageAt(progressFile, requestId, 45, modTime))
	receive(45)

	// Republish the same content with the same mtime, then wait for the
	// barrier so the duplicate event is handled while the file still holds 45.
	// No message for the main request may have been sent.
	require.NoError(t, writeProgressMessageAt(progressFile, requestId, 45, modTime))
	require.NoError(t, writeProgressMessageAt(barrierFile, barrierId, 1, modTime))
	select {
	case resp := <-barrierChan:
		require.Equal(t, "1", resp.Header.Get("Nvcf-Percent-Complete"))
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for barrier progress update")
	}
	select {
	case resp := <-responseChan:
		t.Fatalf("unchanged progress file was delivered again with progress %s",
			resp.Header.Get("Nvcf-Percent-Complete"))
	default:
	}

	require.NoError(t, writeProgressMessageAt(progressFile, requestId, 75, modTime))
	receive(75)
}

func TestIsNewUpdate(t *testing.T) {
	lastUpdate := time.Unix(1_700_000_000, 0)
	digestA := sha256.Sum256([]byte("a"))
	digestB := sha256.Sum256([]byte("b"))

	delivered := &MonitoredWork{}
	delivered.markUpdated(lastUpdate, digestA)
	seeded := &MonitoredWork{LastUpdate: lastUpdate}

	tests := []struct {
		name    string
		work    *MonitoredWork
		modTime time.Time
		digest  [sha256.Size]byte
		want    bool
	}{
		{"first update", &MonitoredWork{}, lastUpdate, digestA, true},
		{"later mtime", delivered, lastUpdate.Add(time.Nanosecond), digestA, true},
		{"earlier mtime", delivered, lastUpdate.Add(-time.Nanosecond), digestB, false},
		{"same mtime same content", delivered, lastUpdate, digestA, false},
		{"same mtime new content", delivered, lastUpdate, digestB, true},
		{"same mtime as seeded LastUpdate", seeded, lastUpdate, digestB, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, tt.work.isNewUpdate(tt.modTime, tt.digest))
		})
	}
}

func writeProgressMessage(progressFile string, requestId string, progress uint32) error {
	return publishProgressMessage(progressFile, requestId, progress, nil)
}

// writeProgressMessageAt publishes a progress message whose file modification
// time is modTime.
func writeProgressMessageAt(progressFile string, requestId string, progress uint32, modTime time.Time) error {
	return publishProgressMessage(progressFile, requestId, progress, &modTime)
}

func publishProgressMessage(progressFile string, requestId string, progress uint32, modTime *time.Time) error {
	progressMessage := fmt.Sprintf("{\"id\": \"%s\", \"progress\": %d, \"partialResponse\": {\"message\": \"i'm %d complete\"}}", requestId, progress, progress)
	// Publish a complete update atomically so the watcher never reads a
	// truncated file while the next message is being written.
	temporaryFile := progressFile + ".tmp"
	if err := os.WriteFile(temporaryFile, []byte(progressMessage), 0644); err != nil {
		return err
	}
	if modTime != nil {
		if err := os.Chtimes(temporaryFile, *modTime, *modTime); err != nil {
			return err
		}
	}
	return os.Rename(temporaryFile, progressFile)
}
