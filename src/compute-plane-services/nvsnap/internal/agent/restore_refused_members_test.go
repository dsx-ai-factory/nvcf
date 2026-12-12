// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"testing"

	"github.com/sirupsen/logrus"
)

// A group restore whose every member refuses as already running a GPU
// process fails (refusedIsFailure), as a namespace restore does: a GPU
// sidecar in a shared pid namespace is no proof the engine runs.
func TestRestoreGroup_EveryMemberRefusedIsAFailure(t *testing.T) {
	f := newPublishFixture(t, nil, nil)
	var got *GroupRestoreRequest
	restoreInstance = func(_ *Agent, _ context.Context, req GroupRestoreRequest, _ *logrus.Entry) (*GroupRestoreResult, error) {
		got = &req
		return &GroupRestoreResult{}, nil
	}
	f.run(t)
	if got == nil {
		t.Fatal("the restore never ran")
	}
	ms := []GroupRestoreMemberResult{{Pod: "kimi-0", Error: errNotPlaceholder.Error()}, {Pod: "kimi-1", Error: errNotPlaceholder.Error()}}
	if refusalCountsAsRestored(*got, ms) {
		t.Errorf("a group restore (restoreGroup's request) whose every member refused as a non-placeholder counts as restored")
	}
}
