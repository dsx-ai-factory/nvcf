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

// Package registrationpreflight is the contract of `nvca preflight-registration`:
// the JSON result it writes as its termination message and the exit code that goes
// with each outcome. The agent writes the result and the operator reads it, so both
// use this package.
package registrationpreflight

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"
)

// SchemaVersion is the version of the result format. A compatible change only adds
// optional fields.
const SchemaVersion = "v1"

// MaxEncodedBytes bounds an encoded result. Kubernetes keeps at most 4096 bytes of a
// container's termination message, and less when the messages of all containers in
// the pod exceed 12288 bytes together. 2048 bytes leaves room for six containers.
const MaxEncodedBytes = 2048

// Outcome is the verdict of a preflight.
type Outcome string

const (
	// Accepted means ICMS would accept the registration.
	Accepted Outcome = "Accepted"
	// Rejected means ICMS would reject the registration.
	Rejected Outcome = "Rejected"
	// Unsupported means ICMS has no registration validation route.
	Unsupported Outcome = "Unsupported"
	// Deferred means the agent would not register yet: GracefulNoGPU is on and the
	// cluster has no GPUs, so the agent waits for GPUs before it registers.
	Deferred Outcome = "Deferred"
	// Error means the preflight reached no verdict.
	Error Outcome = "Error"
)

// exitCodes maps each outcome to its exit code. They avoid 2, the exit code of a Go
// panic, so that a crash cannot pass for a verdict.
var exitCodes = map[Outcome]int{
	Accepted:    0,
	Error:       1,
	Rejected:    3,
	Unsupported: 4,
	Deferred:    5,
}

// ExitCode returns the exit code of the outcome. An unknown outcome exits as Error.
func (o Outcome) ExitCode() int {
	if code, ok := exitCodes[o]; ok {
		return code
	}
	return exitCodes[Error]
}

func (o Outcome) known() bool {
	_, ok := exitCodes[o]
	return ok
}

// Result is the result of a preflight. Reason, InstanceTypes, and ActiveInstanceIDs
// come from an ICMS rejection.
type Result struct {
	SchemaVersion     string   `json:"schemaVersion"`
	Outcome           Outcome  `json:"outcome"`
	HTTPStatus        int      `json:"httpStatus,omitempty"`
	Reason            string   `json:"reason,omitempty"`
	InstanceTypes     []string `json:"instanceTypes,omitempty"`
	ActiveInstanceIDs []string `json:"activeInstanceIds,omitempty"`
	Message           string   `json:"message,omitempty"`
	// Truncated reports that Encode shortened the details to fit.
	Truncated bool `json:"truncated,omitempty"`
}

// Encode returns result as JSON of at most maxBytes bytes, with the current schema
// version. When the JSON is longer, it shortens the details in this order: the
// message, the instance IDs, the instance types, and the reason, and sets Truncated.
// It always keeps the schema version and the outcome.
func Encode(result Result, maxBytes int) []byte {
	result.SchemaVersion = SchemaVersion
	for {
		b := marshal(result)
		if len(b) <= maxBytes {
			return b
		}
		result.Truncated = true
		switch {
		case result.Message != "":
			result.Message = firstHalf(result.Message)
		case len(result.ActiveInstanceIDs) > 0:
			result.ActiveInstanceIDs = result.ActiveInstanceIDs[:len(result.ActiveInstanceIDs)/2]
		case len(result.InstanceTypes) > 0:
			result.InstanceTypes = result.InstanceTypes[:len(result.InstanceTypes)/2]
		case result.Reason != "":
			result.Reason = firstHalf(result.Reason)
		default:
			return marshal(Result{SchemaVersion: SchemaVersion, Outcome: result.Outcome, Truncated: true})
		}
	}
}

// ErrInvalidResult wraps every reason for which Decode rejects a result.
var ErrInvalidResult = errors.New("invalid registration preflight result")

// Decode reads a result from a container's termination message and exit code. The
// message must hold exactly one JSON result with a supported schema version and a
// known outcome whose exit code is exitCode. Unknown fields are ignored, so a
// compatible version can add optional fields.
func Decode(message string, exitCode int) (Result, error) {
	if strings.TrimSpace(message) == "" {
		return Result{}, fmt.Errorf("%w: empty termination message", ErrInvalidResult)
	}
	dec := json.NewDecoder(strings.NewReader(message))
	var result Result
	if err := dec.Decode(&result); err != nil {
		return Result{}, fmt.Errorf("%w: %v", ErrInvalidResult, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return Result{}, fmt.Errorf("%w: data after the result", ErrInvalidResult)
	}
	if result.SchemaVersion != SchemaVersion {
		return Result{}, fmt.Errorf("%w: unsupported schema version %q", ErrInvalidResult, result.SchemaVersion)
	}
	if !result.Outcome.known() {
		return Result{}, fmt.Errorf("%w: unknown outcome %q", ErrInvalidResult, result.Outcome)
	}
	if want := result.Outcome.ExitCode(); want != exitCode {
		return Result{}, fmt.Errorf("%w: outcome %s exits with %d, not %d",
			ErrInvalidResult, result.Outcome, want, exitCode)
	}
	return result, nil
}

// marshal encodes result without HTML escaping, which would turn each '<', '>', and
// '&' into six bytes.
func marshal(result Result) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(result); err != nil {
		// Strings, string slices, an int, and a bool always encode.
		return []byte(`{"schemaVersion":"` + SchemaVersion + `","outcome":"` + string(Error) + `"}`)
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
}

// firstHalf returns about the first half of s, cut at a character boundary.
func firstHalf(s string) string {
	n := len(s) / 2
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
