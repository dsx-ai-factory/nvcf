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
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
)

// Non-ASCII test text is built from escapes so the source stays ASCII.
const (
	aUmlaut  = "\u00e4"
	idnLabel = "m\u00fcnchen"
	cjkLabel = "\u65e5\u672c\u8a9e"
)

// hugeUnicodeHost has one label of 32Ki distinct CJK code points. Punycode
// encoding does work proportional to distinct code points times label length,
// so converting this label with IDNA takes several seconds.
var hugeUnicodeHost = func() string {
	var b strings.Builder
	for i := 0; i < 1<<15; i++ {
		b.WriteRune(rune(0x4e00 + i%20000))
	}
	return b.String() + ".example.com"
}()

// quickBound is generous so that slow CI machines pass, while the quadratic
// conversion of hugeUnicodeHost would not finish within it.
const quickBound = 2 * time.Second

func TestValidateHostname(t *testing.T) {
	tests := []struct {
		name    string
		host    string
		wantErr bool
	}{
		{name: "ascii", host: "charts.example.com"},
		{name: "trailing root dot", host: "charts.example.com."},
		{name: "ipv4", host: "8.8.8.8"},
		{name: "ipv6", host: "2001:db8::1"},
		{name: "idn label", host: idnLabel + ".example"},
		{name: "cjk label", host: cjkLabel + ".jp"},
		{name: "punycode label", host: "xn--mnchen-3ya.example"},
		{name: "63-byte label", host: strings.Repeat("a", 63) + ".example.com"},
		{name: "63-byte non-ascii label", host: strings.Repeat("\u65e5", 21) + ".jp"},
		{name: "253-byte host", host: hostOfLength(253)},
		{name: "253-byte host with root dot", host: hostOfLength(253) + "."},
		{name: "64-byte label", host: strings.Repeat("a", 64) + ".example.com", wantErr: true},
		{name: "66-byte non-ascii label", host: strings.Repeat("\u65e5", 22) + ".jp", wantErr: true},
		{name: "254-byte host", host: hostOfLength(254), wantErr: true},
		{name: "oversized label after dots", host: "a.b." + strings.Repeat(aUmlaut, 40), wantErr: true},
		{name: "fullwidth dots do not split labels", host: strings.Repeat("a\uff0e", 30), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateHostname(tt.host)
			if !tt.wantErr {
				assert.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, errInvalidHostname)
			assert.NotContains(t, err.Error(), tt.host, "error must not echo the host")
		})
	}
}

// hostOfLength returns a valid ASCII host of exactly n bytes.
func hostOfLength(n int) string {
	var b strings.Builder
	for b.Len() < n {
		if b.Len() > 0 {
			b.WriteByte('.')
		}
		b.WriteString(strings.Repeat("a", min(63, n-b.Len())))
	}
	return b.String()
}

func TestValidateHelmChartURLRejectsOversizedUnicodeLabel(t *testing.T) {
	start := time.Now()
	errs := validateHelmChartURL("https://" + hugeUnicodeHost + "/chart.tgz?token=secret")
	elapsed := time.Since(start)

	require.Len(t, errs, 1)
	assert.ErrorIs(t, errs[0], errInvalidHostname)
	assert.Less(t, elapsed, quickBound)
	assert.NotContains(t, errs[0].Error(), "secret")
	assert.Less(t, len(errs[0].Error()), 200, "error must not echo the host")
}

func TestValidateHelmChartURLAllowsIDNHosts(t *testing.T) {
	assert.Empty(t, validateHelmChartURL("https://"+idnLabel+".example/chart.tgz"))
	assert.Empty(t, validateHelmChartURL("oci://"+cjkLabel+".jp/charts/demo:1.0.0"))
	assert.Empty(t, validateHelmChartURL("https://xn--mnchen-3ya.example/chart.tgz"))
}

func TestCheckRedirectRejectsOversizedHost(t *testing.T) {
	u, err := url.Parse("https://" + hugeUnicodeHost + "/")
	require.NoError(t, err)
	err = checkRedirect(&http.Request{URL: u}, nil)
	assert.ErrorIs(t, err, errInvalidHostname)
}

// recordingTransport serves canned responses and records request hosts.
type recordingTransport struct {
	mu      sync.Mutex
	hosts   []string
	respond func(req *http.Request) *http.Response
}

func (t *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.mu.Lock()
	t.hosts = append(t.hosts, req.URL.Hostname())
	t.mu.Unlock()
	return t.respond(req), nil
}

func (t *recordingTransport) seen() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.hosts...)
}

func newResponse(req *http.Request, code int, location string) *http.Response {
	h := http.Header{}
	if location != "" {
		h.Set("Location", location)
	}
	return &http.Response{
		StatusCode: code,
		Header:     h,
		Body:       io.NopCloser(strings.NewReader("ok")),
		Request:    req,
	}
}

func newValidatingClient(rt http.RoundTripper) *http.Client {
	return &http.Client{
		Transport:     newInstrumentedOutboundTransport(rt),
		CheckRedirect: checkRedirect,
	}
}

func TestHostValidatingTransportRejectsOversizedRequestHost(t *testing.T) {
	rt := &recordingTransport{respond: func(req *http.Request) *http.Response {
		return newResponse(req, http.StatusOK, "")
	}}
	client := newValidatingClient(rt)

	start := time.Now()
	resp, err := client.Get("https://" + hugeUnicodeHost + "/chart.tgz")
	elapsed := time.Since(start)
	if resp != nil {
		resp.Body.Close()
	}

	require.ErrorIs(t, err, errInvalidHostname)
	assert.Less(t, elapsed, quickBound)
	assert.Empty(t, rt.seen(), "the request must not reach the inner transport")
}

func TestHostValidatingTransportRejectsRedirectToOversizedHost(t *testing.T) {
	for _, code := range []int{
		http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther,
		http.StatusTemporaryRedirect, http.StatusPermanentRedirect,
	} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			rt := &recordingTransport{respond: func(req *http.Request) *http.Response {
				return newResponse(req, code, "https://"+hugeUnicodeHost+"/chart.tgz?sig=secret")
			}}
			client := newValidatingClient(rt)

			start := time.Now()
			resp, err := client.Get("https://charts.example.com/chart.tgz")
			elapsed := time.Since(start)
			if resp != nil {
				resp.Body.Close()
			}

			require.ErrorIs(t, err, errInvalidHostname)
			assert.Contains(t, err.Error(), "redirect host")
			assert.Less(t, elapsed, quickBound)
			assert.Equal(t, []string{"charts.example.com"}, rt.seen())
		})
	}
}

func TestHostValidatingTransportFollowsIDNRedirect(t *testing.T) {
	target := idnLabel + ".example"
	rt := &recordingTransport{respond: func(req *http.Request) *http.Response {
		if req.URL.Hostname() == "charts.example.com" {
			return newResponse(req, http.StatusFound, "https://"+target+"/chart.tgz")
		}
		return newResponse(req, http.StatusOK, "")
	}}
	client := newValidatingClient(rt)

	resp, err := client.Get("https://charts.example.com/chart.tgz")
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, []string{"charts.example.com", target}, rt.seen())
}

func TestHostValidatingTransportAllowsIDNRequestHost(t *testing.T) {
	rt := &recordingTransport{respond: func(req *http.Request) *http.Response {
		return newResponse(req, http.StatusOK, "")
	}}
	client := newValidatingClient(rt)

	for _, host := range []string{idnLabel + ".example", cjkLabel + ".jp", "xn--mnchen-3ya.example"} {
		resp, err := client.Get("https://" + host + "/chart.tgz")
		require.NoError(t, err, host)
		resp.Body.Close()
	}
	assert.Len(t, rt.seen(), 3)
}

func TestHostValidatingTransportPassesNonRedirectLocation(t *testing.T) {
	rt := &recordingTransport{respond: func(req *http.Request) *http.Response {
		return newResponse(req, http.StatusCreated, "https://"+hugeUnicodeHost+"/")
	}}
	resp, err := hostValidatingTransport{next: rt}.RoundTrip(
		&http.Request{Method: http.MethodGet, URL: &url.URL{Scheme: "https", Host: "charts.example.com"}})
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusCreated, resp.StatusCode)
}

// TestNewHandlerRejectsOversizedHosts checks the wiring of every outbound
// path: the shared HTTP client used for OCI registries and image checks, the
// chart registry client, and the transport Helm's HTTP getter uses.
func TestNewHandlerRejectsOversizedHosts(t *testing.T) {
	h, err := NewHandler(zaptest.NewLogger(t), "reval", HandlerOptions{})
	require.NoError(t, err)
	chartClient, _ := h.newChartRegistryClient()

	clients := map[string]*http.Client{
		"http client":           h.httpClient,
		"chart registry client": chartClient,
		"helm getter transport": {Transport: h.helmGetterTransport},
	}
	for name, client := range clients {
		t.Run(name, func(t *testing.T) {
			start := time.Now()
			resp, err := client.Get("https://" + hugeUnicodeHost + "/chart.tgz")
			elapsed := time.Since(start)
			if resp != nil {
				resp.Body.Close()
			}
			require.Error(t, err)
			assert.True(t, errors.Is(err, errInvalidHostname), "got %v", err)
			assert.Less(t, elapsed, quickBound)
		})
	}
}
