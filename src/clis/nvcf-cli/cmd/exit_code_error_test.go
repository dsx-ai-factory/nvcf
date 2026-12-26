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

package cmd

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestExitCodeFromError_DirectExitCodeError(t *testing.T) {
	err := &ExitCodeError{Code: 7, Msg: "boom"}
	assert.Equal(t, 7, ExitCodeFromError(err))
}

func TestExitCodeFromError_WrappedExitCodeError(t *testing.T) {
	inner := &ExitCodeError{Code: 7, Msg: "boom"}
	wrapped := fmt.Errorf("higher context: %w", inner)
	assert.Equal(t, 7, ExitCodeFromError(wrapped))
}

func TestExitCodeFromError_PlainError(t *testing.T) {
	assert.Equal(t, 1, ExitCodeFromError(errors.New("oops")))
}

func TestExitCodeFromError_Nil(t *testing.T) {
	assert.Equal(t, 0, ExitCodeFromError(nil))
}

func TestExitCodeErrorFormattingAndUnwrap(t *testing.T) {
	cause := errors.New("fixture connection failure")
	for _, tc := range []struct {
		name string
		err  *ExitCodeError
		want string
	}{
		{name: "message", err: &ExitCodeError{Code: 2, Msg: "validation failed"}, want: "validation failed"},
		{name: "code only", err: &ExitCodeError{Code: 7}, want: "exit status 7"},
		{name: "wrapped cause", err: &ExitCodeError{Code: 3, Msg: "request failed", Err: cause},
			want: "request failed: fixture connection failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.err.Error())
			assert.Equal(t, tc.err.Err, errors.Unwrap(tc.err))
			assert.Equal(t, tc.err.Code, ExitCodeFromError(fmt.Errorf("command: %w", tc.err)))
			if tc.err.Err != nil {
				assert.ErrorIs(t, fmt.Errorf("command: %w", tc.err), cause)
			}
		})
	}
}
