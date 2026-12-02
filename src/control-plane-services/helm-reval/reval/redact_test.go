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
	"net/http/httptest"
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
		`failed to perform "Fetch" on source: Get "https://objects.example.com/bucket/layer?REDACTED": OCI chart content exceeds the size limit; also see HTTPS://other.example.com/x?REDACTED`,
		got.Error())
	assert.ErrorIs(t, got, chartlimit.ErrTooLarge, "the error chain is kept")
	var uerr *url.Error
	assert.ErrorAs(t, got, &uerr)
}

func TestRedactURLQueryText(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "no URL",
			in:   `open /tmp/chart.tgz: no such file or directory; token=abc?x`,
			want: `open /tmp/chart.tgz: no such file or directory; token=abc?x`,
		},
		{
			name: "URL without query",
			in:   `GET "https://registry.example.com/v2/x/blobs/sha256:abc": 500 (see https://docs.example.com/a#b)`,
			want: `GET "https://registry.example.com/v2/x/blobs/sha256:abc": 500 (see https://docs.example.com/a#b)`,
		},
		{
			name: "double-quoted query with apostrophes",
			in:   `Get "https://objects.example.com/layer?name='chart'&token=secret": EOF`,
			want: `Get "https://objects.example.com/layer?REDACTED": EOF`,
		},
		{
			name: "double-quoted query with escaped double quotes",
			in:   `Get "https://objects.example.com/layer?q=\"x\"&token=secret": EOF`,
			want: `Get "https://objects.example.com/layer?REDACTED": EOF`,
		},
		{
			name: "double-quoted query with a space",
			in:   `Get "https://objects.example.com/layer?q=a b&token=secret": EOF`,
			want: `Get "https://objects.example.com/layer?REDACTED": EOF`,
		},
		{
			name: "unterminated double quote",
			in:   `Get "https://objects.example.com/layer?name='chart'&token=secret`,
			want: `Get "https://objects.example.com/layer?REDACTED`,
		},
		{
			name: "single-quoted query with apostrophes",
			in:   `fetch 'https://objects.example.com/layer?name='chart'&token=secret': EOF`,
			want: `fetch 'https://objects.example.com/layer?REDACTED': EOF`,
		},
		{
			name: "unquoted URL at end of text",
			in:   `redirected to https://objects.example.com/layer?name='chart'&token=secret`,
			want: `redirected to https://objects.example.com/layer?REDACTED`,
		},
		{
			name: "unquoted URL followed by colon",
			in:   `Get https://objects.example.com/layer?token=secret: EOF`,
			want: `Get https://objects.example.com/layer?REDACTED: EOF`,
		},
		{
			name: "unquoted URL followed by parenthesis",
			in:   `blob moved (to https://objects.example.com/layer?name='chart'&token=secret)`,
			want: `blob moved (to https://objects.example.com/layer?REDACTED)`,
		},
		{
			name: "unquoted URL followed by whitespace",
			in:   "GET https://objects.example.com/layer?token=secret\tfailed",
			want: "GET https://objects.example.com/layer?REDACTED\tfailed",
		},
		{
			name: "fragment after query",
			in:   `Get "https://objects.example.com/layer?token=secret#sig=more": EOF; HTTP://b.example.com/?t=secret#frag x`,
			want: `Get "https://objects.example.com/layer?REDACTED": EOF; HTTP://b.example.com/?REDACTED x`,
		},
		{
			name: "several URLs",
			in:   `a "https://a.example.com/x?token=secret" b 'http://b.example.com?token=secret' c https://c.example.com/?token=secret`,
			want: `a "https://a.example.com/x?REDACTED" b 'http://b.example.com?REDACTED' c https://c.example.com/?REDACTED`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := redactURLQueryText(tt.in)
			assert.Equal(t, tt.want, got)
			assert.NotContains(t, got, "secret")
		})
	}
}

// TestRedactURLQueriesHTTPClientError checks the *url.Error that net/http
// returns when it rejects a redirect whose query holds apostrophes and double
// quotes. net/http reports the raw Location header, which can be relative.
// When the Location does not parse, net/http quotes it twice in text that is
// not in the error chain.
func TestRedactURLQueriesHTTPClientError(t *testing.T) {
	const query = `?name='chart'&q="x"&token=` + presignedSecret + `#frag`
	const reqPath = "/v2/charts/test/blobs/sha256:abc"
	const notHTTPS = `": redirected requests must use HTTPS, got "http"`
	tests := []struct {
		name     string
		location func(srvURL string) string
		want     func(srvURL string) string
	}{
		{
			name:     "absolute location",
			location: func(srvURL string) string { return srvURL + "/layer" + query },
			want:     func(srvURL string) string { return `Get "` + srvURL + "/layer?REDACTED" + notHTTPS },
		},
		{
			name:     "relative location",
			location: func(string) string { return "/layer" + query },
			want:     func(string) string { return `Get "/layer?REDACTED` + notHTTPS },
		},
		{
			name:     "scheme-relative location",
			location: func(srvURL string) string { return strings.TrimPrefix(srvURL, "http:") + "/layer" + query },
			want: func(srvURL string) string {
				return `Get "` + strings.TrimPrefix(srvURL, "http:") + "/layer?REDACTED" + notHTTPS
			},
		},
		{
			name:     "malformed relative location",
			location: func(string) string { return "/bad%zz" + query },
			want: func(srvURL string) string {
				return `Get "` + srvURL + reqPath + `": failed to parse Location header "/bad%zz?REDACTED": ` +
					`parse "/bad%zz?REDACTED": invalid URL escape "%zz"`
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var srv *httptest.Server
			srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Location", tt.location(srv.URL))
				w.WriteHeader(http.StatusFound)
			}))
			t.Cleanup(srv.Close)

			client := &http.Client{CheckRedirect: checkRedirect}
			resp, err := client.Get(srv.URL + reqPath)
			if resp != nil {
				_ = resp.Body.Close()
			}
			var uerr *url.Error
			require.ErrorAs(t, err, &uerr)
			require.Contains(t, err.Error(), presignedSecret, "net/http keeps the raw query in the error text")

			got := redactURLQueries(err)
			assert.Equal(t, tt.want(srv.URL), got.Error())
			assert.NotContains(t, got.Error(), presignedSecret)
			assert.ErrorAs(t, got, &uerr, "the error chain is kept")
			assert.Same(t, err, errors.Unwrap(got))
		})
	}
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
