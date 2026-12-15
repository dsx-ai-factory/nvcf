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

package httpsafe

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
)

type capture struct {
	mu     sync.Mutex
	auth   string
	body   string
	hits   int
	server *httptest.Server
}

func newCapture(t *testing.T) *capture {
	c := &capture{}
	c.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		c.mu.Lock()
		c.hits++
		c.auth = r.Header.Get("Authorization")
		c.body = string(b)
		c.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(c.server.Close)
	return c
}

func redirector(t *testing.T, location string, code int) *httptest.Server {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, location, code)
	}))
	t.Cleanup(s.Close)
	return s
}

// The target listens on 127.0.0.1; "localhost" names a different origin.
func otherOrigin(u string) string { return strings.Replace(u, "127.0.0.1", "localhost", 1) }

func TestGuardStripsCredentialsOnCrossOriginRedirect(t *testing.T) {
	target := newCapture(t)
	src := redirector(t, otherOrigin(target.server.URL)+"/x", http.StatusFound)

	req, _ := http.NewRequest(http.MethodGet, src.URL, nil)
	req.Header.Set("Authorization", "Bearer secret")
	resp, err := NewClient(0).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if target.hits != 1 || target.auth != "" {
		t.Fatalf("expected credentials to be stripped, hits=%d auth=%q", target.hits, target.auth)
	}
}

func TestGuardKeepsCredentialsOnSameOriginRedirect(t *testing.T) {
	mux := http.NewServeMux()
	var auth string
	mux.HandleFunc("/start", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/end", http.StatusFound) })
	mux.HandleFunc("/end", func(w http.ResponseWriter, r *http.Request) { auth = r.Header.Get("Authorization") })
	s := httptest.NewServer(mux)
	defer s.Close()

	req, _ := http.NewRequest(http.MethodGet, s.URL+"/start", nil)
	req.Header.Set("Authorization", "Bearer secret")
	resp, err := NewClient(0).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if auth != "Bearer secret" {
		t.Fatalf("expected same-origin redirect to keep credentials, got %q", auth)
	}
}

func TestGuardRefusesCrossOriginBodyReplay(t *testing.T) {
	for _, code := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		target := newCapture(t)
		src := redirector(t, otherOrigin(target.server.URL)+"/x", code)

		req, _ := http.NewRequest(http.MethodPut, src.URL, strings.NewReader(`{"secrets":[{"name":"k","value":"v"}]}`))
		resp, err := NewClient(0).Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		if err == nil {
			t.Fatalf("%d: expected cross-origin body replay to be refused", code)
		}
		if target.hits != 0 {
			t.Fatalf("%d: body was replayed to the redirect target: %q", code, target.body)
		}
	}
}

func TestGuardTreatsLostHostOverrideAsCrossOrigin(t *testing.T) {
	var auth, base string
	var hits int
	mux := http.NewServeMux()
	mux.HandleFunc("/start", func(w http.ResponseWriter, r *http.Request) {
		// Absolute redirect to the same URL origin; Go drops the custom Host.
		http.Redirect(w, r, base+"/end", http.StatusFound)
	})
	mux.HandleFunc("/end", func(w http.ResponseWriter, r *http.Request) {
		hits++
		auth = r.Header.Get("Authorization")
	})
	s := httptest.NewServer(mux)
	defer s.Close()
	base = s.URL

	req, _ := http.NewRequest(http.MethodGet, s.URL+"/start", nil)
	req.Host = "api.example.test"
	req.Header.Set("Authorization", "Bearer secret")
	resp, err := NewClient(0).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if hits != 1 || auth != "" {
		t.Fatalf("expected credentials stripped when the Host override is lost, hits=%d auth=%q", hits, auth)
	}
}

func TestOriginNormalization(t *testing.T) {
	cases := []struct {
		a, b string
		same bool
	}{
		{"https://gateway", "https://gateway:443", true},
		{"https://GATEWAY/x", "https://gateway:443/y", true},
		{"http://gateway", "http://gateway:80", true},
		{"https://gateway", "http://gateway", false},
		{"https://gateway", "https://gateway:8443", false},
		{"https://gateway", "https://other", false},
	}
	for _, tc := range cases {
		a, _ := url.Parse(tc.a)
		b, _ := url.Parse(tc.b)
		if got := Origin(a) == Origin(b); got != tc.same {
			t.Errorf("Origin(%s) vs Origin(%s): same=%v, want %v", tc.a, tc.b, got, tc.same)
		}
	}
	if !SameHost("https", "gateway", "gateway:443") || SameHost("https", "gateway", "gateway:8443") {
		t.Error("SameHost does not normalize default ports")
	}
}
