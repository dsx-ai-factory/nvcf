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
	"os"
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
	l.logger.Info("AuditEvent", zap.Any("payload", payload.utcCopy()))
}

// NewLogAuditor writes payloads to stdout in console format.
// Callers must redact sensitive fields before recording events.
func NewLogAuditor() (Auditor, error) {
	return &logAuditor{logger: newLogger(os.Stdout, zapcore.NewConsoleEncoder)}, nil
}

// NewJSONAuditor writes one unsampled JSON record per event to w.
// It generates missing event IDs and timestamps. Callers supply redacted fields.
func NewJSONAuditor(w io.Writer) Auditor {
	return &jsonAuditor{logger: newLogger(w, zapcore.NewJSONEncoder)}
}

type jsonAuditor struct {
	logger *zap.Logger
}

func (a *jsonAuditor) RecordEvent(payload *AuditPayload) {
	event := payload.utcCopy()
	if event != nil {
		if event.ID == "" {
			event.ID = uuid.NewString()
		}
		if event.Timestamp.IsZero() {
			event.Timestamp = time.Now().UTC()
		}
	}
	a.logger.Info("[AUDIT] AuditEvent", zap.Any("payload", event))
}

func (p *AuditPayload) utcCopy() *AuditPayload {
	if p == nil {
		return nil
	}
	event := *p
	event.Timestamp = event.Timestamp.UTC()
	return &event
}

func newLogger(w io.Writer, newEncoder func(zapcore.EncoderConfig) zapcore.Encoder) *zap.Logger {
	cfg := zap.NewProductionEncoderConfig()
	cfg.EncodeLevel = AuditLevelEncoder
	cfg.EncodeTime = func(t time.Time, enc zapcore.PrimitiveArrayEncoder) {
		zapcore.ISO8601TimeEncoder(t.UTC(), enc)
	}
	cfg.EncodeDuration = zapcore.MillisDurationEncoder
	sink := zapcore.Lock(zapcore.AddSync(w))
	return zap.New(zapcore.NewCore(newEncoder(cfg), sink, zapcore.InfoLevel))
}
