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
	"io"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type AuditLevel zapcore.Level

func (l AuditLevel) String() string                   { return "audit" }
func (l AuditLevel) CapitalString() string            { return "AUDIT" }
func (l AuditLevel) MarshalText() ([]byte, error)     { return []byte(l.String()), nil }
func (l *AuditLevel) UnmarshalText(text []byte) error { return nil }
func (l *AuditLevel) Set(s string) error              { return l.UnmarshalText([]byte(s)) }
func (l *AuditLevel) Get() interface{}                { return *l }
func (l AuditLevel) Enabled(_ zapcore.Level) bool     { return true }

const auditLevel AuditLevel = AuditLevel(zapcore.FatalLevel + 1)

func AuditLevelEncoder(lvl zapcore.Level, enc zapcore.PrimitiveArrayEncoder) {
	enc.AppendString(auditLevel.CapitalString())
}

type logAuditor struct {
	logger *zap.Logger
}

func (l *logAuditor) RecordEvent(payload *AuditPayload) {
	l.logger.Info("AuditEvent", zap.Any("payload", payload))
}

// NewLogAuditor writes payloads to stdout in console format.
// Callers must redact sensitive fields before recording events.
func NewLogAuditor() (Auditor, error) {
	return &logAuditor{logger: newLogger(os.Stdout, zapcore.NewConsoleEncoder)}, nil
}

// NewJSONAuditor writes one [AUDIT] JSON record per event. It fills missing
// UUIDs and UTC timestamps. Missing actors and machines default to "unknown".
// A blank subject defaults to the actor. It strips URL credentials, queries
// and fragments from RequestUri and ObjectLocation. Callers must supply
// safe paths, identifiers and text.
func NewJSONAuditor(w io.Writer) Auditor {
	return &jsonAuditor{logger: NewJSONLogger(w)}
}

type jsonAuditor struct {
	logger *zap.Logger
}

func (a *jsonAuditor) RecordEvent(payload *AuditPayload) {
	a.logger.Info("[AUDIT] AuditEvent", zap.Any("payload", payload.forLog()))
}

func (p *AuditPayload) forLog() *AuditPayload {
	if p == nil {
		return nil
	}
	event := *p
	if event.ID == "" {
		event.ID = uuid.NewString()
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}
	if event.MachineID == "" {
		event.MachineID = "unknown"
	}
	if strings.TrimSpace(event.ActorID) == "" {
		event.ActorID = "unknown"
	}
	if strings.TrimSpace(event.SubjectID) == "" {
		event.SubjectID = event.ActorID
	}
	event.Data.RequestUri = auditURI(event.Data.RequestUri)
	event.ObjectLocation = auditURI(event.ObjectLocation)
	return &event
}

func auditURI(raw string) string {
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	// Object locations can be resource URNs. Other opaque URIs may hide credentials.
	if err != nil || (u.Opaque != "" && u.Scheme != "urn") {
		return ""
	}
	u.User = nil
	// A literal space makes URL.String ignore RawPath and turn %2F into /.
	u.RawPath = strings.ReplaceAll(u.RawPath, " ", "%20")
	u.RawQuery = ""
	u.ForceQuery = false
	u.Fragment = ""
	u.RawFragment = ""
	return u.String()
}

// NewJSONLogger writes one JSON line per Info call with level AUDIT.
// Callers supply the message and fields, including any redaction.
func NewJSONLogger(w io.Writer) *zap.Logger {
	return newLogger(w, zapcore.NewJSONEncoder)
}

func newLogger(w io.Writer, newEncoder func(zapcore.EncoderConfig) zapcore.Encoder) *zap.Logger {
	cfg := zap.NewProductionEncoderConfig()
	cfg.EncodeLevel = AuditLevelEncoder
	cfg.EncodeTime = zapcore.ISO8601TimeEncoder
	cfg.EncodeDuration = zapcore.MillisDurationEncoder
	sink := zapcore.Lock(zapcore.AddSync(w))
	return zap.New(zapcore.NewCore(newEncoder(cfg), sink, zapcore.InfoLevel))
}
