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

package logging

import (
	"io"
	"log"
	"os"
	"strings"
	"testing"
)

func captureLoggerStreams(t *testing.T, run func()) (string, string) {
	t.Helper()
	oldOut, oldErr := os.Stdout, os.Stderr
	outRead, outWrite, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	errRead, errWrite, err := os.Pipe()
	if err != nil {
		_ = outRead.Close()
		_ = outWrite.Close()
		t.Fatal(err)
	}
	defer func() {
		os.Stdout, os.Stderr = oldOut, oldErr
		_ = outRead.Close()
		_ = outWrite.Close()
		_ = errRead.Close()
		_ = errWrite.Close()
	}()
	os.Stdout, os.Stderr = outWrite, errWrite
	run()
	os.Stdout, os.Stderr = oldOut, oldErr
	if err := outWrite.Close(); err != nil {
		t.Fatal(err)
	}
	if err := errWrite.Close(); err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(outRead)
	if err != nil {
		t.Fatal(err)
	}
	errs, err := io.ReadAll(errRead)
	if err != nil {
		t.Fatal(err)
	}
	return string(out), string(errs)
}

func TestColorPreferenceHonorsEnvironment(t *testing.T) {
	for _, tc := range []struct {
		name, noColor, term string
		want                bool
	}{
		{name: "disabled explicitly", noColor: "1", term: "xterm"},
		{name: "dumb terminal", term: "dumb"},
		{name: "color terminal", term: "xterm", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("NO_COLOR", tc.noColor)
			t.Setenv("TERM", tc.term)
			if got := NewLogger().colorEnabled; got != tc.want {
				t.Fatalf("color = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestJSONLoggingKeepsPayloadSeparateFromDiagnostics(t *testing.T) {
	oldMode, oldColor, oldLogOutput, oldSavedLog := jsonOutputEnabled, DefaultLogger.colorEnabled, log.Writer(), stdLogOutput
	t.Cleanup(func() {
		jsonOutputEnabled, DefaultLogger.colorEnabled, stdLogOutput = oldMode, oldColor, oldSavedLog
		log.SetOutput(oldLogOutput)
	})
	SetJSONOutput(true)
	out, errs := captureLoggerStreams(t, func() {
		if outputWriter() != os.Stderr {
			t.Error("JSON diagnostics must use stderr")
		}
		Info("hidden info")
		Success("hidden success")
		Warning("hidden warning")
		Debug("hidden debug")
		Plain("hidden plain")
		PrintJSON(`{"result":"fixture"}`)
		Error("visible error")
	})
	if out != "{\"result\":\"fixture\"}\n" {
		t.Fatalf("stdout = %q", out)
	}
	if !strings.Contains(errs, "visible error") || strings.Contains(errs, "hidden") {
		t.Fatalf("stderr = %q", errs)
	}
	if DefaultLogger.colorEnabled {
		t.Error("JSON mode must disable color")
	}
	SetJSONOutput(false)
}

func TestHumanJSONOutputAppliesColorOnlyWhenEnabled(t *testing.T) {
	oldMode := jsonOutputEnabled
	jsonOutputEnabled = false
	t.Cleanup(func() { jsonOutputEnabled = oldMode })
	out, errs := captureLoggerStreams(t, func() { (&Logger{colorEnabled: true}).PrintJSON(`{"result":"fixture"}`) })
	if !strings.HasPrefix(out, ColorCyan) || !strings.Contains(out, ColorReset) {
		t.Fatalf("colored JSON = %q", out)
	}
	if errs != "" {
		t.Fatalf("unexpected diagnostics: %q", errs)
	}
}
