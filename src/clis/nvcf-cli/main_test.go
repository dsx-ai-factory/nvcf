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
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestMainUnknownCommandReturnsFailure(t *testing.T) {
	if os.Getenv("NVCF_CLI_UT_MAIN_ERROR") == "1" {
		os.Args = []string{os.Args[0], "unknown-unit-test-command"}
		main()
		return
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, binary, "-test.run=^TestMainUnknownCommandReturnsFailure$")
	command.Env = append(os.Environ(), "NVCF_CLI_UT_MAIN_ERROR=1")
	if dir := flag.Lookup("test.gocoverdir"); dir != nil && dir.Value.String() != "" {
		command.Env = append(command.Env, "GOCOVERDIR="+dir.Value.String())
	}
	output, err := command.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("CLI did not terminate: %v", ctx.Err())
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(string(output), "unknown command") {
		t.Fatalf("exit = %v, output = %s", err, output)
	}
}

func TestMainVersionCommandUsesBuildMetadata(t *testing.T) {
	previousArgs, previousOutput := os.Args, os.Stdout
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	t.Cleanup(func() { os.Args, os.Stdout = previousArgs, previousOutput })
	os.Args = []string{"nvcf-cli", "version"}
	os.Stdout = writer
	main()
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	os.Stdout = previousOutput
	output, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"Version:     " + Version, "Git Commit:  " + GitCommit, "Git Branch:  " + GitBranch, "Build User:  " + BuildUser} {
		if !strings.Contains(string(output), field) {
			t.Errorf("missing build field %q in %s", field, output)
		}
	}
}
