// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestServerCommands(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/health":
			_, _ = fmt.Fprint(w, `{"status":"healthy"}`)
		case "/api/v1/checkpoints":
			_, _ = fmt.Fprint(w, `{"checkpoints":[{"id":"first","podName":"engine","checkpointSize":2048,"createdAt":"2026-01-02T03:04:05Z"}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	old := serverURL
	defer func() { serverURL = old }()
	serverURL = server.URL
	for _, tc := range []struct {
		name string
		want []string
	}{
		{"status", []string{"healthy"}},
		{"checkpoints", []string{"engine", "2.0", "2026-01-02"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := statusCmd()
			if tc.name == "checkpoints" {
				cmd = checkpointsCmd()
			}
			var buf bytes.Buffer
			cmd.SetOut(&buf)
			cmd.SetArgs([]string{})
			if err := cmd.Execute(); err != nil {
				t.Fatal(err)
			}
			for _, s := range tc.want {
				if !strings.Contains(buf.String(), s) {
					t.Errorf("missing %q in %q", s, buf.String())
				}
			}
			serverURL = server.URL + "/unknown"
			defer func() { serverURL = server.URL }()
			if cmd.Execute() == nil {
				t.Error("accepted 404")
			}
		})
	}
}
