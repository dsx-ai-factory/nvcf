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

// Package httpsafe provides the redirect policy shared by every HTTP client
// in the CLI. Credentials and request bodies never follow a redirect to a
// different origin.
package httpsafe

import (
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// CredentialHeaders are request headers that carry caller credentials and
// must not follow a redirect to a different origin.
var CredentialHeaders = []string{"Authorization", "Proxy-Authorization", "Cookie", "Cookie2", "Www-Authenticate"}

// ErrCrossOriginBodyRedirect is returned when a server answers a request that
// carries a body with a 307 or 308 redirect to a different origin. Following
// it would replay the body, which can hold secrets, to that origin.
var ErrCrossOriginBodyRedirect = errors.New("refusing to replay a request body on a redirect to a different origin")

// Origin returns the normalized origin of u: lowercase scheme and host, with
// the default port made explicit.
func Origin(u *url.URL) string {
	if u == nil {
		return ""
	}
	scheme := strings.ToLower(u.Scheme)
	return scheme + "://" + NormalizeHost(scheme, u.Host)
}

// NormalizeHost lowercases host and adds the default port for scheme when
// host has none.
func NormalizeHost(scheme, host string) string {
	scheme = strings.ToLower(scheme)
	h, port, err := net.SplitHostPort(host)
	if err != nil {
		h, port = strings.Trim(host, "[]"), ""
	}
	if port == "" {
		switch scheme {
		case "http", "ws":
			port = "80"
		case "https", "wss":
			port = "443"
		}
	}
	return net.JoinHostPort(strings.ToLower(h), port)
}

// SameHost reports whether two host[:port] values name the same endpoint for
// scheme once default ports and case are normalized.
func SameHost(scheme, a, b string) bool {
	return NormalizeHost(scheme, a) == NormalizeHost(scheme, b)
}

// requestOrigin identifies where a request goes and which virtual host it
// addresses. A change in either the URL origin or the Host header counts as
// a different origin.
func requestOrigin(req *http.Request) string {
	if req.URL == nil {
		return ""
	}
	host := req.Host
	if host == "" {
		host = req.URL.Host
	}
	return Origin(req.URL) + "#" + NormalizeHost(req.URL.Scheme, host)
}

// InitialRequest walks a redirect chain back to the request the caller sent.
func InitialRequest(req *http.Request) *http.Request {
	for req.Response != nil && req.Response.Request != nil {
		req = req.Response.Request
	}
	return req
}

// IsCrossOriginRedirect reports whether req is a redirect hop whose origin or
// Host header differs from the first request in its chain.
func IsCrossOriginRedirect(req *http.Request) bool {
	if req.Response == nil {
		return false
	}
	first := InitialRequest(req)
	if first.URL == nil || req.URL == nil {
		return true
	}
	return requestOrigin(first) != requestOrigin(req)
}

func hasBody(req *http.Request) bool {
	return (req.Body != nil && req.Body != http.NoBody) || req.ContentLength > 0
}

type redirectGuard struct {
	base http.RoundTripper
}

// NewTransport wraps base so that a redirect hop to a different origin is
// sent without credential headers, and a cross-origin hop that would replay a
// request body is refused. It must sit below any transport that adds
// credentials, so it sees the final headers.
func NewTransport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	if _, ok := base.(*redirectGuard); ok {
		return base
	}
	return &redirectGuard{base: base}
}

func (g *redirectGuard) RoundTrip(req *http.Request) (*http.Response, error) {
	if !IsCrossOriginRedirect(req) {
		return g.base.RoundTrip(req)
	}
	if hasBody(req) {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, ErrCrossOriginBodyRedirect
	}
	stripped := req.Clone(req.Context())
	for _, name := range CredentialHeaders {
		stripped.Header.Del(name)
	}
	return g.base.RoundTrip(stripped)
}

// Unwrap returns the transport a guard created by NewTransport wraps.
func Unwrap(rt http.RoundTripper) (http.RoundTripper, bool) {
	g, ok := rt.(*redirectGuard)
	if !ok {
		return nil, false
	}
	return g.base, true
}

// NewClient returns an HTTP client with the given timeout whose transport is
// guarded by NewTransport.
func NewClient(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, Transport: NewTransport(nil)}
}
