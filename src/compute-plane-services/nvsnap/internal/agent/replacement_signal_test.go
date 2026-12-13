// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// A peer's checkpoint error whose diagnostic fills the quote still says
// its source must be replaced: groupCheckpoint reads that from the error's
// text (sourceMustBeReplacedText), and the cut must not drop it.
func TestPostCheckpointKeepsTheReplacementSignal(t *testing.T) {
	filler := strings.Repeat("criu: Error (compel/src/lib/infect.c:1234): diagnostic line\n", 600) // ~36 KiB
	for name, tail := range map[string]string{
		"suspended": errSourceLeftSuspended.Error(),
		"locked":    errSourceLeftLocked.Error(),
		"exited":    errWorkloadExited.Error() + ": " + workloadExitedReplaced,
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "capture: "+filler+tail, http.StatusInternalServerError)
		}))
		_, err := postCheckpoint(context.Background(), srv.Client(), srv.URL, CheckpointRequest{})
		srv.Close()
		if err == nil || !sourceMustBeReplacedText(err.Error()) {
			t.Errorf("%s: the replacement signal is lost from the peer's error (%d bytes)", name, len(errText(err)))
		}
		if len(errText(err)) > quotedOutputMax+redactHeadMargin+1024 {
			t.Errorf("%s: the quoted error is %d bytes", name, len(errText(err)))
		}
	}
	// A short body is quoted as it is: no signal is added twice.
	if got := quoteOutput([]byte("x: " + errSourceLeftLocked.Error())); strings.Count(got, errSourceLeftLocked.Error()) != 1 {
		t.Errorf("quoteOutput of a short body = %q", got)
	}
	// A body that says nothing of a replacement gains nothing.
	if got := quoteOutput([]byte(filler)); sourceMustBeReplacedText(got) || strings.Contains(got, " ... ") {
		t.Errorf("quoteOutput of a diagnostic gained a signal: %q", got[max(0, len(got)-80):])
	}
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
