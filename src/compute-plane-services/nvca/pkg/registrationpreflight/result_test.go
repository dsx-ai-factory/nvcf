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

package registrationpreflight

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExitCodes(t *testing.T) {
	assert.Equal(t, 0, Accepted.ExitCode())
	assert.Equal(t, 1, Error.ExitCode())
	assert.Equal(t, 3, Rejected.ExitCode())
	assert.Equal(t, 4, Unsupported.ExitCode())
	assert.Equal(t, 5, Deferred.ExitCode())
	assert.Equal(t, 1, Outcome("Maybe").ExitCode(), "an unknown outcome exits as Error")
	for outcome, code := range exitCodes {
		assert.NotEqual(t, 2, code, "%s must not share the exit code of a Go panic", outcome)
	}
}

func TestEncodeKeepsASmallResult(t *testing.T) {
	result := Result{
		Outcome:           Rejected,
		HTTPStatus:        409,
		Reason:            "ACTIVE_INSTANCES_ON_REMOVED_INSTANCE_TYPES",
		InstanceTypes:     []string{"NCP.GPU.H100_64x"},
		ActiveInstanceIDs: []string{"i-1"},
		Message:           "ICMS rejects the registration: <reason> & more",
	}

	msg := Encode(result, MaxEncodedBytes)

	got, err := Decode(string(msg), Rejected.ExitCode())
	require.NoError(t, err)
	result.SchemaVersion = SchemaVersion
	assert.Equal(t, result, got)
	assert.Contains(t, string(msg), "<reason> & more", "no HTML escaping")
}

func TestEncodeBoundsTheEncodedResult(t *testing.T) {
	longIDs := make([]string, 200)
	for i := range longIDs {
		longIDs[i] = fmt.Sprintf("instance-%d-%s", i, strings.Repeat("x", 100))
	}
	tests := []struct {
		name          string
		result        Result
		wantTruncated bool
	}{
		{
			// With HTML escaping each '<' took six bytes; now the message fits whole.
			name:   "message of angle brackets",
			result: Result{Outcome: Rejected, Message: strings.Repeat("<", 1024)},
		},
		{
			name:          "message of control characters",
			result:        Result{Outcome: Error, Message: strings.Repeat("\x01", 2000)},
			wantTruncated: true,
		},
		{
			name:          "multibyte message",
			result:        Result{Outcome: Error, Message: strings.Repeat("é", 3000)},
			wantTruncated: true,
		},
		{
			name: "long lists",
			result: Result{
				Outcome:           Rejected,
				InstanceTypes:     longIDs,
				ActiveInstanceIDs: longIDs,
				Message:           strings.Repeat("m", 500),
			},
			wantTruncated: true,
		},
		{
			name:          "long reason",
			result:        Result{Outcome: Rejected, Reason: strings.Repeat("\x02", 3000)},
			wantTruncated: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg := Encode(tt.result, MaxEncodedBytes)

			assert.LessOrEqual(t, len(msg), MaxEncodedBytes)
			got, err := Decode(string(msg), tt.result.Outcome.ExitCode())
			require.NoError(t, err, "the bounded result stays complete JSON")
			assert.Equal(t, SchemaVersion, got.SchemaVersion)
			assert.Equal(t, tt.result.Outcome, got.Outcome)
			assert.Equal(t, tt.wantTruncated, got.Truncated)
			if !tt.wantTruncated {
				assert.Equal(t, tt.result.Message, got.Message)
			}
		})
	}
}

func TestDecode(t *testing.T) {
	valid := string(Encode(Result{Outcome: Accepted, Message: "ok"}, MaxEncodedBytes))
	tests := []struct {
		name     string
		message  string
		exitCode int
		wantErr  string
	}{
		{name: "valid", message: valid, exitCode: 0},
		{
			name:     "unknown fields of a compatible version",
			message:  `{"schemaVersion":"v1","outcome":"Accepted","candidate":"abc"}`,
			exitCode: 0,
		},
		{name: "empty", message: " \n", exitCode: 0, wantErr: "empty termination message"},
		{name: "not JSON", message: "panic: boom", exitCode: 2, wantErr: "invalid character"},
		{name: "truncated", message: valid[:len(valid)-5], exitCode: 0, wantErr: "unexpected EOF"},
		{name: "text after the result", message: valid + "\nerror: boom", exitCode: 0, wantErr: "data after the result"},
		{
			name:     "no schema version",
			message:  `{"outcome":"Accepted"}`,
			exitCode: 0,
			wantErr:  `unsupported schema version ""`,
		},
		{
			name:     "unsupported schema version",
			message:  `{"schemaVersion":"v2","outcome":"Accepted"}`,
			exitCode: 0,
			wantErr:  `unsupported schema version "v2"`,
		},
		{
			name:     "unknown outcome",
			message:  `{"schemaVersion":"v1","outcome":"Maybe"}`,
			exitCode: 1,
			wantErr:  `unknown outcome "Maybe"`,
		},
		{
			name:     "outcome and exit code disagree",
			message:  `{"schemaVersion":"v1","outcome":"Accepted"}`,
			exitCode: 3,
			wantErr:  "outcome Accepted exits with 0, not 3",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Decode(tt.message, tt.exitCode)
			if tt.wantErr == "" {
				require.NoError(t, err)
				assert.Equal(t, Accepted, got.Outcome)
				return
			}
			require.ErrorIs(t, err, ErrInvalidResult)
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}
