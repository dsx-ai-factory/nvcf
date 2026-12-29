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

package must

import (
	"errors"
	"testing"
)

func panicMessage(t *testing.T, fn func()) string {
	t.Helper()

	var recovered any
	func() {
		defer func() { recovered = recover() }()
		fn()
	}()

	if recovered == nil {
		t.Fatal("expected panic, got none")
	}
	msg, ok := recovered.(string)
	if !ok {
		t.Fatalf("panic value = %T(%v), want string", recovered, recovered)
	}
	return msg
}

func TestGet(t *testing.T) {
	const want = 42
	if got := Get(want, nil); got != want {
		t.Fatalf("Get(%d, nil) = %d, want %d", want, got, want)
	}

	err := errors.New("get failed")
	wantPanic := "must.Get[int] received an error: get failed"
	if got := panicMessage(t, func() { Get(want, err) }); got != wantPanic {
		t.Fatalf("panic = %q, want %q", got, wantPanic)
	}
}

func TestDo(t *testing.T) {
	Do(nil)

	err := errors.New("do failed")
	wantPanic := "must.Do received an error: do failed"
	if got := panicMessage(t, func() { Do(err) }); got != wantPanic {
		t.Fatalf("panic = %q, want %q", got, wantPanic)
	}
}

func TestTrue(t *testing.T) {
	if got := True("ready", true); got != "ready" {
		t.Fatalf("True() = %q, want %q", got, "ready")
	}

	wantPanic := "must.True[string] received false"
	if got := panicMessage(t, func() { True("ready", false) }); got != wantPanic {
		t.Fatalf("panic = %q, want %q", got, wantPanic)
	}
}

func TestFalse(t *testing.T) {
	if got := False(7, false); got != 7 {
		t.Fatalf("False() = %d, want 7", got)
	}

	wantPanic := "must.False[int] received true"
	if got := panicMessage(t, func() { False(7, true) }); got != wantPanic {
		t.Fatalf("panic = %q, want %q", got, wantPanic)
	}
}

func TestAs(t *testing.T) {
	var src any = "payload"
	if got := As[string](src); got != "payload" {
		t.Fatalf("As[string]() = %q, want %q", got, "payload")
	}

	wantPanic := "must.As: cannot convert string to int"
	var mismatch any = "payload"
	if got := panicMessage(t, func() { As[int](mismatch) }); got != wantPanic {
		t.Fatalf("panic = %q, want %q", got, wantPanic)
	}
}
