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

package kube

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestReadBoundary(t *testing.T) {
	rt := reflect.TypeOf((*Reader)(nil)).Elem()
	var methods []string
	for i := 0; i < rt.NumMethod(); i++ {
		methods = append(methods, rt.Method(i).Name)
	}
	if strings.Join(methods, ",") != "Bao,Ledger,Members,Read,Snapshots,Streams" {
		t.Fatalf("review reader permissions: %v", methods)
	}
	var requests []string
	var commands [][]string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" && r.URL.Path == "/api/v1/namespaces/test/pods/server/exec" {
			q := r.URL.Query()
			cmd := q["command"]
			commands = append(commands, cmd)
			wantStdin := len(cmd) > 0 && cmd[0] == "cqlsh"
			if (q.Get("stdin") == "true") != wantStdin || q.Get("tty") == "true" || strings.Contains(r.URL.RawQuery, "synthetic-password") {
				t.Error("unexpected stdin, TTY or credential in URL")
			}
			http.Error(w, "stop before protocol upgrade", http.StatusBadRequest)
			return
		}
		if r.Method != "GET" {
			t.Errorf("unexpected HTTP method %s", r.Method)
		}
		requests = append(requests, r.URL.Path)
		if strings.Contains(r.URL.Path, "/secrets") || strings.Contains(r.URL.Path, "/configmaps") {
			if r.Header.Get("Accept") != metadataOnly || r.URL.Query().Get("labelSelector") != "owner=helm" {
				t.Error("expected only Helm metadata")
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"items":[]}`)
	}))
	defer server.Close()
	cfg := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(cfg, []byte(fmt.Sprintf(`apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: "%s"}}]
contexts: [{name: c, context: {cluster: c, user: test}}]
current-context: c
users: [{name: test, user: {}}]
`, server.URL)), 0600); err != nil {
		t.Fatal(err)
	}
	c := New(cfg, "c", nil)
	ctx := context.Background()
	for _, resource := range []string{"secrets", "configmaps"} {
		if err := c.Read(ctx, new(List), resource, "", "", "owner=helm"); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Read(ctx, new(List), "secrets", "ns", "name", ""); err == nil {
		t.Fatal("read a Secret")
	}
	if err := c.Read(ctx, new(List), "pods/exec", "ns", "", ""); err == nil {
		t.Fatal("unsupported subresource")
	}
	if _, err := c.Ledger(Pod{Context: ctx}, "unexpected name", "cassandra", []byte("sample")); err == nil {
		t.Fatal("invalid table accepted")
	}
	if _, err := c.Streams(Pod{Context: ctx, Namespace: "nats", Name: "server"}, 8222); err != nil {
		t.Fatal(err)
	}
	pod := Pod{Context: ctx, Namespace: "test", Name: "server", Container: "container"}
	_, _ = c.Members(pod)
	_, _ = c.Snapshots(pod)
	_, _ = c.Bao(pod, "http://127.0.0.1:8200")
	_, _ = c.Ledger(pod, "", "cassandra", []byte("synthetic-password"))
	_, _ = c.Ledger(pod, "app", "cassandra", []byte("synthetic-password"))
	expected := [][]string{
		{"nodetool", "status"},
		{"nodetool", "listsnapshots"},
		{"bao", "status", "-format=json", "-address=http://127.0.0.1:8200"},
		{"cqlsh", "--cqlshrc=/dev/null", "--credentials=/dev/null", "--username", "cassandra", "--no-color", "-e",
			"SELECT table_name FROM system_schema.tables WHERE keyspace_name = 'schema_migrations';"},
		{"cqlsh", "--cqlshrc=/dev/null", "--credentials=/dev/null", "--username", "cassandra", "--no-color", "-e",
			"SELECT version, dirty FROM schema_migrations.app;"},
	}
	if !reflect.DeepEqual(commands, expected) {
		t.Errorf("unexpected pod read commands: %v", commands)
	}
	if len(requests) != 3 || !strings.HasSuffix(requests[2], "/pods/server:8222/proxy/jsz") {
		t.Fatal(requests)
	}
}

func TestReadErrorsExposeOnlySafeContext(t *testing.T) {
	dir := t.TempDir()
	config := filepath.Join(dir, "control.yaml")
	read := func(name string) string {
		t.Helper()
		err := New(config, name, nil).Read(t.Context(), new(List), "nodes", "", "", "")
		if err == nil {
			t.Fatal("expected a read error")
		}
		if strings.Contains(err.Error(), "private-marker") || strings.Contains(err.Error(), dir) {
			t.Fatalf("sensitive diagnostic: %s", err)
		}
		return err.Error()
	}
	if msg := read(""); !strings.Contains(msg, "control.yaml") || !strings.Contains(msg, "not found") {
		t.Error(msg)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "private-marker", http.StatusForbidden)
	}))
	defer server.Close()
	body := fmt.Sprintf("apiVersion: v1\nkind: Config\nclusters:\n- name: cp\n  cluster: {server: %s}\ncontexts:\n- name: prod\n  context: {cluster: cp}\ncurrent-context: prod\n", server.URL)
	if err := os.WriteFile(config, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	if msg := read("other"); !strings.Contains(msg, "other") || !strings.Contains(msg, "control.yaml") {
		t.Error(msg)
	}
	if msg := read("prod"); !strings.Contains(msg, "nodes") || !strings.Contains(msg, "permission denied") {
		t.Error(msg)
	}
}
