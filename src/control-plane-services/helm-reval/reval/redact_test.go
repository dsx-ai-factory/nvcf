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

package reval

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/helm-reval/reval/chartlimit"
)

func TestRedactURLQueries(t *testing.T) {
	assert.NoError(t, redactURLQueries(nil))

	plain := errors.New(`GET "https://registry.example.com/v2/charts/test/blobs/sha256:abc": response status code 500`)
	assert.Same(t, plain, redactURLQueries(plain), "errors without a query string are returned unchanged")

	inner := &url.Error{
		Op:  "Get",
		URL: "https://objects.example.com/bucket/layer?X-Amz-Signature=" + presignedSecret + "&b=c",
		Err: chartlimit.ErrTooLarge,
	}
	wrapped := fmt.Errorf(`failed to perform "Fetch" on source: %w; also see HTTPS://other.example.com/x?token=%s#frag`, inner, presignedSecret)
	got := redactURLQueries(wrapped)
	assert.Equal(t,
		`failed to perform "Fetch" on source: Get "https://objects.example.com/bucket/layer?REDACTED": OCI chart content exceeds the size limit; also see HTTPS://other.example.com/x?REDACTED#frag`,
		got.Error())
	assert.ErrorIs(t, got, chartlimit.ErrTooLarge, "the error chain is kept")
	var uerr *url.Error
	assert.ErrorAs(t, got, &uerr)
}

type errBody struct{ err error }

func (b errBody) Read([]byte) (int, error) { return 0, b.err }
func (b errBody) Close() error             { return nil }

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestRedactingTransport(t *testing.T) {
	presigned := "https://objects.example.com/layer?sig=" + presignedSecret
	cause := fmt.Errorf(`failed to perform "Fetch" on source: GET %q: response status code 403: Forbidden`, presigned)
	readErr := fmt.Errorf("read body: %w", errors.Join(context.Canceled, cause))

	t.Run("body read error", func(t *testing.T) {
		transport := redactingTransport{next: roundTripperFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Body: errBody{err: readErr}}, nil
		})}
		resp, err := transport.RoundTrip(&http.Request{})
		require.NoError(t, err)
		_, err = resp.Body.Read(make([]byte, 1))
		require.Error(t, err)
		assert.NotContains(t, err.Error(), presignedSecret)
		assert.ErrorIs(t, err, context.Canceled)
	})

	t.Run("body EOF is unchanged", func(t *testing.T) {
		transport := redactingTransport{next: roundTripperFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(""))}, nil
		})}
		resp, err := transport.RoundTrip(&http.Request{})
		require.NoError(t, err)
		_, err = resp.Body.Read(make([]byte, 1))
		assert.Equal(t, io.EOF, err)
	})

	t.Run("round trip error", func(t *testing.T) {
		transport := redactingTransport{next: roundTripperFunc(func(*http.Request) (*http.Response, error) {
			return nil, readErr
		})}
		_, err := transport.RoundTrip(&http.Request{})
		require.Error(t, err)
		assert.NotContains(t, err.Error(), presignedSecret)
		assert.ErrorIs(t, err, context.Canceled)
	})
}
