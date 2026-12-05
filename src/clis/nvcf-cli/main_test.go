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
	"io"
	"os"
	"strings"
	"testing"
)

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
