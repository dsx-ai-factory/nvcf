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

package selfhosted

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestUpgradeManifestProbe(t *testing.T) {
	for _, tc := range []struct {
		code int
		want ManifestStatus
	}{{200, Present}, {404, Missing}, {403, Denied}, {400, Unreachable}} {
		s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "HEAD" || r.URL.Path != "/v2/team/app/manifests/v1" || r.Header.Get("Accept") == "" {
				t.Error(r.Method, r.URL.Path)
			}
			w.WriteHeader(tc.code)
		}))
		got, _ := probeManifest(context.Background(), s.Client(), strings.TrimPrefix(s.URL, "https://")+"/team/app:v1")
		s.Close()
		if got != tc.want {
			t.Errorf("%d: %v", tc.code, got)
		}
	}
	for _, bad := range []string{"malformed:", "../../etc", "example.com/team?x=1:v1"} {
		if _, err := ParseImage(bad); err == nil {
			t.Error(bad)
		}
	}
}

func TestParseImageRegistry(t *testing.T) {
	for _, ref := range []string{"alpine:v1", "docker.io/alpine:v1", "index.docker.io/alpine:v1"} {
		got, err := ParseImage(ref)
		if err != nil || got != (ImageReference{Host: "registry-1.docker.io", Repository: "library/alpine", Reference: "v1"}) {
			t.Fatalf("ParseImage(%q) = %+v, %v", ref, got, err)
		}
	}
	for _, host := range []string{"[2001:db8::1]", "[2001:db8::1]:5000"} {
		got, err := ParseImage(host + "/team/app:v1")
		if err != nil || got.Host != host || got.Repository != "team/app" || got.Reference != "v1" {
			t.Fatalf("%s: %+v %v", host, got, err)
		}
	}
	for _, host := range []string{"[bad::host]", "[127.0.0.1]", "[::1]:99999", "[::1", "[::1]:abc", "[fe80::1%eth0]"} {
		if _, err := ParseImage(host + "/team/app:v1"); err == nil {
			t.Errorf("accepted %s", host)
		}
	}
}
