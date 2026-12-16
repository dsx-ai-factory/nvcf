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

// NewLogAuditor writes audit payloads to stdout in console format.
func NewLogAuditor() (Auditor, error) {
	return newLogAuditor(os.Stdout), nil
}

func newLogAuditor(w io.Writer) *logAuditor {
	return &logAuditor{logger: newLogger(w, zapcore.NewConsoleEncoder)}
}

// NewJSONLogger writes one JSON line per Info call with level AUDIT.
// Callers supply the message and fields. Use os.Stdout for service audit logs.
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
