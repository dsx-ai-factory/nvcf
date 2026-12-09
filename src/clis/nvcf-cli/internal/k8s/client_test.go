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

package k8s

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestNewClientRejectsInvalidCertificateAuthorityBeforeConnecting(t *testing.T) {
	file := filepath.Join(t.TempDir(), "kubeconfig")
	data := strings.Replace(localCoverageKubeconfig("https://127.0.0.1:1"), "insecure-skip-tls-verify: true", "certificate-authority-data: "+base64.StdEncoding.EncodeToString([]byte("not a PEM certificate")), 1)
	if err := os.WriteFile(file, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := NewClient(&ClientConfig{KubeconfigPath: file})
	if err == nil || !strings.Contains(err.Error(), "failed to create Kubernetes client") || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("client=%v,error=%v;want invalid CA error", c, err)
	}
	if c != nil {
		t.Fatal("invalid CA returned a client")
	}
}

func localCoverageKubeconfig(server string) string {
	return fmt.Sprintf("apiVersion: v1\nkind: Config\nclusters:\n- name: local\n  cluster:\n    server: %s\n    insecure-skip-tls-verify: true\ncontexts:\n- name: fixture\n  context:\n    cluster: local\n    user: fixture\ncurrent-context: fixture\nusers:\n- name: fixture\n  user:\n    token: unit-kube-token\n", server)
}

func TestBuildRestConfigLocalSources(t *testing.T) {
	for _, name := range []string{"explicit", "environment", "home", "context", "missing", "malformed", "unknown-context"} {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			t.Setenv("KUBECONFIG", "")
			t.Setenv("KUBERNETES_SERVICE_HOST", "")
			t.Setenv("KUBERNETES_SERVICE_PORT", "")
			file := filepath.Join(home, "fixture.yaml")
			body := localCoverageKubeconfig("http://127.0.0.1:12345")
			if name == "malformed" {
				body = "invalid: ["
			}
			if err := os.WriteFile(file, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			input, selected := file, ""
			switch name {
			case "environment":
				input = ""
				t.Setenv("KUBECONFIG", file)
			case "home":
				input = ""
				if err := os.MkdirAll(filepath.Join(home, ".kube"), 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(home, ".kube", "config"), []byte(body), 0600); err != nil {
					t.Fatal(err)
				}
			case "context":
				selected = "fixture"
			case "unknown-context":
				selected = "absent"
			case "missing":
				input = filepath.Join(home, "absent.yaml")
			}
			cfg, err := buildRestConfig(input, selected, true)
			wantError := name == "missing" || name == "malformed" || name == "unknown-context"
			if wantError {
				if err == nil || cfg != nil {
					t.Fatalf("cfg=%+v, err=%v; want configuration error", cfg, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Host != "http://127.0.0.1:12345" {
				t.Fatalf("Host=%q", cfg.Host)
			}
		})
	}
}

func TestKubeClientLocalAPIResults(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer unit-kube-token" {
			t.Errorf("missing fixture authorization")
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "/secrets/missing"), strings.Contains(r.URL.Path, "/pods/missing"):
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
		case strings.Contains(r.URL.Path, "/secrets/"):
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "Secret", "data": map[string]string{
				"plain":   base64.StdEncoding.EncodeToString([]byte("plain-value")),
				"nested":  base64.StdEncoding.EncodeToString([]byte(base64.StdEncoding.EncodeToString([]byte("nested-value")))),
				"invalid": base64.StdEncoding.EncodeToString([]byte("not-base64!")),
			}})
		case strings.Contains(r.URL.Path, "/pods/"):
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Pod","metadata":{"name":"present"}}`))
		case r.URL.Path == "/api/v1/namespaces":
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"NamespaceList","items":[]}`))
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(path, []byte(localCoverageKubeconfig(server.URL)), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := NewClient(&ClientConfig{KubeconfigPath: path, ContextOverride: "fixture", Debug: true})
	if err != nil {
		t.Fatal(err)
	}
	if c.Clientset() == nil || c.Dynamic() == nil {
		t.Fatal("typed or dynamic client not initialized")
	}
	ctx := context.Background()
	if value, err := c.GetSecretData(ctx, "unit", "present", "plain"); err != nil || value != "plain-value" {
		t.Fatalf("value=%q err=%v", value, err)
	}
	if value, err := c.GetBase64SecretData(ctx, "unit", "present", "nested"); err != nil || value != "nested-value" {
		t.Fatalf("value=%q err=%v", value, err)
	}
	if _, err := c.GetSecretData(ctx, "unit", "present", "absent"); err == nil {
		t.Fatal("missing key accepted")
	}
	if _, err := c.GetSecretData(ctx, "unit", "missing", "plain"); err == nil {
		t.Fatal("missing secret accepted")
	}
	if _, err := c.GetBase64SecretData(ctx, "unit", "missing", "plain"); err == nil {
		t.Fatal("missing encoded secret accepted")
	}
	if _, err := c.GetBase64SecretData(ctx, "unit", "present", "invalid"); err == nil {
		t.Fatal("invalid base64 accepted")
	}
	if exists, err := c.CheckPodExists(ctx, "unit", "present"); err != nil || !exists {
		t.Fatalf("exists=%v err=%v", exists, err)
	}
	if exists, err := c.CheckPodExists(ctx, "unit", "missing"); err == nil || exists {
		t.Fatalf("exists=%v err=%v", exists, err)
	}
	if err := c.TestConnection(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestKubeClientLocalConnectionFailures(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","message":"fixture unavailable","code":503}`))
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(path, []byte(localCoverageKubeconfig(server.URL)), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := NewClient(&ClientConfig{KubeconfigPath: path})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.TestConnection(context.Background()); err == nil {
		t.Fatal("connection error was discarded")
	}
	if err := os.WriteFile(path, []byte("invalid: ["), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewClient(&ClientConfig{KubeconfigPath: path}); err == nil || !strings.Contains(err.Error(), "failed to build Kubernetes config") {
		t.Fatalf("unexpected config error: %v", err)
	}
}
