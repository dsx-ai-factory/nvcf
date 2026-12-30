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

package nvcaenvtest

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/version"
	"k8s.io/client-go/rest"
)

// TestEnvtestHarness is the preflight every envtest run starts with: it
// starts the policy environment, which fails unless the assets exist, the
// server matches NVCA_ENVTEST_K8S_VERSION, RBAC denies an unbound user, and
// Pod Security rejects a privileged pod.
func TestEnvtestHarness(t *testing.T) {
	env := StartPolicyEnv(t)
	if env.Version == nil {
		t.Fatal("policy environment returned no server version")
	}
}

func TestAssetsDir(t *testing.T) {
	writeBin := func(dir, name string, mode os.FileMode) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"), mode); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("unset", func(t *testing.T) {
		t.Setenv(AssetsEnv, "")
		if _, err := AssetsDir(); err == nil {
			t.Fatal("want an error when the variable is unset")
		}
	})
	t.Run("missing etcd", func(t *testing.T) {
		dir := t.TempDir()
		writeBin(dir, "kube-apiserver", 0o755)
		t.Setenv(AssetsEnv, dir)
		if _, err := AssetsDir(); err == nil {
			t.Fatal("want an error when etcd is missing")
		}
	})
	t.Run("not executable", func(t *testing.T) {
		dir := t.TempDir()
		writeBin(dir, "kube-apiserver", 0o644)
		writeBin(dir, "etcd", 0o755)
		t.Setenv(AssetsEnv, dir)
		if _, err := AssetsDir(); err == nil {
			t.Fatal("want an error when kube-apiserver is not executable")
		}
	})
	t.Run("usable", func(t *testing.T) {
		dir := t.TempDir()
		writeBin(dir, "kube-apiserver", 0o755)
		writeBin(dir, "etcd", 0o755)
		t.Setenv(AssetsEnv, dir)
		got, err := AssetsDir()
		if err != nil || got != dir {
			t.Fatalf("AssetsDir() = %q, %v; want %q, nil", got, err, dir)
		}
	})
}

func TestCheckVersion(t *testing.T) {
	server := version.MustParseGeneric("v1.30.3")
	for _, tc := range []struct {
		want    string
		wantErr bool
	}{
		{want: "", wantErr: false},
		{want: "1.30", wantErr: false},
		{want: "1.34", wantErr: true},
		{want: "1.3", wantErr: true},
		{want: "not-a-version", wantErr: true},
	} {
		err := checkVersion(server, tc.want)
		if (err != nil) != tc.wantErr {
			t.Errorf("checkVersion(v1.30.3, %q) error = %v, wantErr %v", tc.want, err, tc.wantErr)
		}
	}
}

type fakeEnvironment struct {
	startErr, stopErr error
	stopped           bool
}

func (f *fakeEnvironment) Start() (*rest.Config, error) {
	if f.startErr != nil {
		return nil, f.startErr
	}
	return &rest.Config{Host: "https://127.0.0.1"}, nil
}

func (f *fakeEnvironment) Stop() error {
	f.stopped = true
	return f.stopErr
}

// A Start that fails after launching the control plane must not leave
// kube-apiserver and etcd running.
func TestStartOrStop(t *testing.T) {
	startErr := errors.New("default namespace didn't register within deadline")

	t.Run("a failed start is stopped", func(t *testing.T) {
		env := &fakeEnvironment{startErr: startErr}
		_, err := startOrStop(env)
		if !errors.Is(err, startErr) {
			t.Fatalf("want the start error, got %v", err)
		}
		if !env.stopped {
			t.Fatal("the environment was not stopped after a failed start")
		}
	})
	t.Run("a failed stop keeps the start error", func(t *testing.T) {
		env := &fakeEnvironment{startErr: startErr, stopErr: errors.New("process still running")}
		_, err := startOrStop(env)
		if !errors.Is(err, startErr) || !strings.Contains(err.Error(), "process still running") {
			t.Fatalf("want the start error with the stop failure added, got %v", err)
		}
	})
	t.Run("a successful start is not stopped", func(t *testing.T) {
		env := &fakeEnvironment{}
		cfg, err := startOrStop(env)
		if err != nil || cfg == nil {
			t.Fatalf("want a config, got %v, %v", cfg, err)
		}
		if env.stopped {
			t.Fatal("a running environment was stopped")
		}
	})
}
