/*
SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

package audit

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func TestNewNoopAuditor(t *testing.T) {
	auditor := NewNoopAuditor()
	assert.NotNil(t, auditor)
	auditor.RecordEvent(&AuditPayload{
		Timestamp: time.Now(),
		Operation: "test-op",
		Summary:   "test summary",
	})
}

func TestNewLogAuditor(t *testing.T) {
	// Capture stdout when the constructor binds its output.
	file, err := os.CreateTemp(t.TempDir(), "audit")
	require.NoError(t, err)
	defer file.Close()
	stdout := os.Stdout
	os.Stdout = file
	auditor, err := NewLogAuditor()
	os.Stdout = stdout
	require.NoError(t, err)
	payload := AuditPayload{
		Operation: "create",
		Type:      "resource",
		ActorID:   "user-123",
		Summary:   "created resource",
		Data: AuditRequestData{
			HttpMethod: "POST",
			RequestUri: "/api/v1/resource",
			HttpStatus: 201,
		},
	}
	auditor.RecordEvent(&payload)

	out, err := os.ReadFile(file.Name())
	require.NoError(t, err)
	require.Equal(t, 1, bytes.Count(out, []byte("\n")))
	parts := strings.SplitN(string(out), "\t", 4)
	require.Len(t, parts, 4)
	assert.Equal(t, "AUDIT", parts[1])
	assert.Equal(t, "AuditEvent", parts[2])
	var fields AuditLog
	require.NoError(t, json.Unmarshal([]byte(parts[3]), &fields))
	assert.Equal(t, payload, fields.Payload)
}

func TestAuditLevel_String(t *testing.T) {
	assert.Equal(t, "audit", auditLevel.String())
	assert.Equal(t, "AUDIT", auditLevel.CapitalString())
}

func TestAuditLevel_MarshalText(t *testing.T) {
	data, err := auditLevel.MarshalText()
	require.NoError(t, err)
	assert.Equal(t, "audit", string(data))
}

func TestAuditLevel_UnmarshalText(t *testing.T) {
	var l AuditLevel
	err := (&l).UnmarshalText([]byte("audit"))
	assert.NoError(t, err)
	assert.Equal(t, "audit", l.String())
}

func TestAuditLevel_SetAndGet(t *testing.T) {
	var l AuditLevel
	err := (&l).Set("audit")
	assert.NoError(t, err)
	// Get() returns the level value; verify its string representation equals the set string.
	assert.Equal(t, "audit", l.String())
	assert.Equal(t, l, l.Get().(AuditLevel))
}

func TestAuditLevel_EnabledAtLevel0(t *testing.T) {
	// zapcore.DebugLevel == 0; AuditLevel.Enabled always returns true regardless of the level.
	const level0 = 0
	assert.True(t, auditLevel.Enabled(level0))
}

func TestNoopAuditor_RecordEventNil(t *testing.T) {
	auditor := &NoopAuditor{}
	auditor.RecordEvent(&AuditPayload{})
}

func TestJSONAuditorPreservesEvent(t *testing.T) {
	var out bytes.Buffer
	payload := AuditPayload{
		ID:              "event-2",
		ParentAuditID:   "event-1",
		MachineID:       "worker-1",
		Timestamp:       time.Now().UTC(),
		Operation:       "GET",
		Type:            "API",
		State:           "served",
		ActorID:         "issuer_user-123",
		SubjectID:       "user-123",
		ActorLocation:   "192.0.2.1",
		SubjectLocation: "192.0.2.2",
		ObjectID:        "task-456",
		ObjectLocation:  "urn:nvcf:cassandra:nvct:tasks",
		Summary:         "read \"task\"\ncompleted",
		Data:            AuditRequestData{HttpMethod: "GET", RequestUri: "/v1/tasks/task-456", HttpStatus: 200},
	}
	want := payload
	NewJSONAuditor(&out).RecordEvent(&payload)
	require.Equal(t, 1, bytes.Count(out.Bytes(), []byte("\n")))
	var entry struct {
		Level   string       `json:"level"`
		Time    string       `json:"ts"`
		Message string       `json:"msg"`
		Payload AuditPayload `json:"payload"`
	}
	require.NoError(t, json.Unmarshal(out.Bytes(), &entry))
	assert.Equal(t, "AUDIT", entry.Level)
	assert.NotEmpty(t, entry.Time)
	assert.Equal(t, "[AUDIT] AuditEvent", entry.Message)
	assert.Equal(t, want, entry.Payload)
}

func TestJSONAuditorDefaults(t *testing.T) {
	var out bytes.Buffer
	auditor := NewJSONAuditor(&out)
	payload := AuditPayload{Operation: "GET", Type: "API", Data: AuditRequestData{HttpStatus: 404}}
	original := payload
	start := time.Now()
	auditor.RecordEvent(&payload)
	auditor.RecordEvent(&payload)
	assert.Equal(t, original, payload)
	payload.ActorID = "health-check"
	payload.SubjectID = " "
	auditor.RecordEvent(&payload)

	require.Equal(t, 3, bytes.Count(out.Bytes(), []byte("\n")))
	decoder := json.NewDecoder(&out)
	ids := make(map[string]bool)
	for _, actor := range []string{"unknown", "unknown", "health-check"} {
		var entry AuditLog
		require.NoError(t, decoder.Decode(&entry))
		event := entry.Payload
		assert.NoError(t, uuid.Validate(event.ID))
		assert.False(t, ids[event.ID], "reused audit ID %s", event.ID)
		ids[event.ID] = true
		assert.WithinRange(t, event.Timestamp, start, time.Now())
		assert.Equal(t, time.UTC, event.Timestamp.Location())
		assert.Equal(t, "unknown", event.MachineID)
		assert.Equal(t, actor, event.ActorID)
		assert.Equal(t, actor, event.SubjectID)
		assert.Equal(t, 404, event.Data.HttpStatus)
	}
}

func TestJSONAuditorURLs(t *testing.T) {
	for _, tt := range []struct{ uri, want string }{
		{"https://user:private-pass@example.org:443/v1/a%2Fb%20c?key=private-query#private-fragment", "https://example.org:443/v1/a%2Fb%20c"},
		{"/v1/tasks/my task?token=private-token", "/v1/tasks/my%20task"},
		{"/v1/tasks/my%2Ffirst task?token=private-token", "/v1/tasks/my%2Ffirst%20task"},
		{"/v1/secrets/token%3Fid", "/v1/secrets/token%3Fid"},
		{"/v1/tasks?", "/v1/tasks"},
		{"DATABASE-cluster_by_id", "DATABASE-cluster_by_id"},
		{"http://[::1%zz?token=private-token", ""},
		{"https:private-pass@example.org", ""},
	} {
		var out bytes.Buffer
		event := AuditPayload{ObjectLocation: tt.uri, Data: AuditRequestData{RequestUri: tt.uri}}
		original := event
		NewJSONAuditor(&out).RecordEvent(&event)
		var entry AuditLog
		require.NoError(t, json.Unmarshal(out.Bytes(), &entry))
		assert.Equal(t, tt.want, entry.Payload.Data.RequestUri)
		assert.Equal(t, tt.want, entry.Payload.ObjectLocation)
		assert.Equal(t, original, event)
		assert.NotContains(t, out.String(), "private-")
	}
}

func TestNewJSONLogger(t *testing.T) {
	var out bytes.Buffer
	logger := NewJSONLogger(&out).With(zap.String("plugin", "webhook"))
	logger.Info("[AUDIT] Webhook authentication", zap.String("result", "allow"), zap.String("user_id", "worker-123"))
	logger.Info("[AUDIT] Webhook authentication", zap.String("result", "deny"), zap.Int("status", 401), zap.String("error", "denied\n\"invalid\""))

	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	require.Len(t, lines, 2)
	for i, want := range []map[string]any{
		{"level": "AUDIT", "msg": "[AUDIT] Webhook authentication", "plugin": "webhook", "result": "allow", "user_id": "worker-123"},
		{"level": "AUDIT", "msg": "[AUDIT] Webhook authentication", "plugin": "webhook", "result": "deny", "status": float64(401), "error": "denied\n\"invalid\""},
	} {
		var entry map[string]any
		require.NoError(t, json.Unmarshal([]byte(lines[i]), &entry))
		assert.NotEmpty(t, entry["ts"])
		delete(entry, "ts")
		assert.Equal(t, want, entry)
	}
}

func TestNewJSONLoggerKeepsRepeatedEvents(t *testing.T) {
	var out bytes.Buffer
	logger := NewJSONLogger(&out)
	// Send enough identical events to catch Zap's default production sampling.
	const count = 200
	for range count {
		logger.Info("[AUDIT] Worker connected")
	}

	require.Equal(t, count, bytes.Count(out.Bytes(), []byte("\n")))
	decoder := json.NewDecoder(&out)
	for range count {
		var entry map[string]string
		require.NoError(t, decoder.Decode(&entry))
		assert.Equal(t, "[AUDIT] Worker connected", entry["msg"])
	}
}

func TestAuditLevelEncoder(t *testing.T) {
	// AuditLevelEncoder encodes levels as the audit level string.
	// Verify via the level encoder set on the logAuditor's zap config.
	enc := &testPrimitiveEncoder{}
	AuditLevelEncoder(zapcore.InfoLevel, enc)
	assert.Equal(t, []string{"AUDIT"}, enc.strings)
}

// testPrimitiveEncoder is a minimal zapcore.PrimitiveArrayEncoder for tests.
type testPrimitiveEncoder struct {
	strings []string
}

func (e *testPrimitiveEncoder) AppendBool(_ bool)             {}
func (e *testPrimitiveEncoder) AppendByteString(_ []byte)     {}
func (e *testPrimitiveEncoder) AppendComplex128(_ complex128) {}
func (e *testPrimitiveEncoder) AppendComplex64(_ complex64)   {}
func (e *testPrimitiveEncoder) AppendFloat64(_ float64)       {}
func (e *testPrimitiveEncoder) AppendFloat32(_ float32)       {}
func (e *testPrimitiveEncoder) AppendInt(_ int)               {}
func (e *testPrimitiveEncoder) AppendInt64(_ int64)           {}
func (e *testPrimitiveEncoder) AppendInt32(_ int32)           {}
func (e *testPrimitiveEncoder) AppendInt16(_ int16)           {}
func (e *testPrimitiveEncoder) AppendInt8(_ int8)             {}
func (e *testPrimitiveEncoder) AppendString(s string)         { e.strings = append(e.strings, s) }
func (e *testPrimitiveEncoder) AppendUint(_ uint)             {}
func (e *testPrimitiveEncoder) AppendUint64(_ uint64)         {}
func (e *testPrimitiveEncoder) AppendUint32(_ uint32)         {}
func (e *testPrimitiveEncoder) AppendUint16(_ uint16)         {}
func (e *testPrimitiveEncoder) AppendUint8(_ uint8)           {}
func (e *testPrimitiveEncoder) AppendUintptr(_ uintptr)       {}
