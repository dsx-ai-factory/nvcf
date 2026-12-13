// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/report"
)

// A peer's checkpoint failure says its source must be replaced by its
// Code: groupCheckpoint reads that (sourceMustBeReplaced), whatever else
// the failure carried.
func TestPostCheckpointKeepsTheReplacementSignal(t *testing.T) {
	exited := markWorkloadExited(errSourceLeftSuspended)
	for name, cause := range map[string]error{
		"suspended": errSourceLeftSuspended,
		"locked":    errSourceLeftLocked,
		"exited":    exited,
		"wrapped":   errors.Join(errors.New("criu-v2 pid-namespace dump"), errSourceLeftLocked),
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeFailure(w, http.StatusInternalServerError, report.FailureOf(cause, codeCaptureFailed))
		}))
		_, err := postCheckpoint(context.Background(), srv.Client(), srv.URL, CheckpointRequest{})
		srv.Close()
		if err == nil || !sourceMustBeReplaced(err) {
			t.Errorf("%s: the replacement signal is lost from the peer's failure: %v", name, err)
		}
	}
}

// A reply that is no Failure (text a proxy, or anything but an agent,
// wrote) is a PEER_FAILED: its text, whatever it says, is no signal, and
// it stays in the tool log.
func TestReplacementSignalNotForged(t *testing.T) {
	body := "capture: " + strings.Repeat("diag\n", 100) + errSourceLeftSuspended.Error() + "\n" + errSourceLeftLocked.Error()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()
	_, err := postCheckpoint(context.Background(), srv.Client(), srv.URL, CheckpointRequest{})
	if err == nil || sourceMustBeReplaced(err) {
		t.Errorf("a text reply made a replacement signal: %v", err)
	}
	if !report.HasCode(err, codePeerFailed) {
		t.Errorf("a text reply is %v, want %s", err, codePeerFailed)
	}
	if strings.Contains(err.Error(), "diag") {
		t.Errorf("the peer's text reached the error: %v", err)
	}
	// A Failure of a code no agent has is UNKNOWN, no signal.
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"code":"SOURCE_LEFT_SUSPENDED_NOT","detail":"` + errSourceLeftSuspended.Error() + `"}`))
	}))
	defer srv2.Close()
	if _, err := postCheckpoint(context.Background(), srv2.Client(), srv2.URL, CheckpointRequest{}); err == nil || sourceMustBeReplaced(err) {
		t.Errorf("an unknown code made a replacement signal: %v", err)
	}
}

// replacedAcrossTheWire is sourceMustBeReplaced of err as a peer reads
// it: the Failure the agent replies with.
func replacedAcrossTheWire(err error) bool {
	return sourceMustBeReplaced(report.FailureOf(err, codeCheckpointFailed).Err())
}
