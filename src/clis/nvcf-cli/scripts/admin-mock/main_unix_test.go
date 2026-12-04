//go:build unix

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

package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"
)

func TestMockMainServesAndShutsDownOnInterrupt(t *testing.T) {
	const helperPortEnv = "NVCF_ADMIN_MOCK_UT_HELPER_PORT"
	if port := os.Getenv(helperPortEnv); port != "" {
		os.Args = []string{"admin-mock", port}
		main()
		return
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"-test.run=^TestMockMainServesAndShutsDownOnInterrupt$", "-test.count=1"}
	// Let the Go test driver merge coverage written by the child process.
	if coverageDir := flag.Lookup("test.gocoverdir"); coverageDir != nil && coverageDir.Value.String() != "" {
		args = append(args, "-test.gocoverdir="+coverageDir.Value.String())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, executable, args...)
	command.Env = append(os.Environ(), helperPortEnv+"="+strconv.Itoa(port))
	var logs bytes.Buffer
	command.Stdout, command.Stderr = &logs, &logs
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	finished := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = command.Wait()
		close(finished)
	}()
	t.Cleanup(func() {
		cancel()
		<-finished
	})

	client := &http.Client{Timeout: time.Second}
	t.Cleanup(client.CloseIdleConnections)
	address := fmt.Sprintf("http://127.0.0.1:%d/v2/nvcf/accounts", port)
	ready := false
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		response, err := client.Get(address)
		if err == nil {
			response.Body.Close()
			if response.StatusCode != http.StatusOK {
				t.Fatalf("HTTP %d, want 200", response.StatusCode)
			}
			ready = true
			break
		}
		select {
		case <-finished:
			t.Fatalf("mock exited before becoming ready: %v\n%s", waitErr, logs.String())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if !ready {
		cancel()
		<-finished
		t.Fatalf("local mock did not start\n%s", logs.String())
	}
	// Signal only the child, leaving the UT runner's signal handlers untouched.
	if err := command.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	select {
	case <-finished:
		if waitErr != nil {
			t.Fatalf("mock exited unsuccessfully: %v\n%s", waitErr, logs.String())
		}
		if !bytes.Contains(logs.Bytes(), []byte("shutting down")) {
			t.Fatalf("missing graceful-shutdown log\n%s", logs.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("mock main did not shut down")
	}
}
