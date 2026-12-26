// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
)

// runMainEnv makes the test binary run main() with the arguments after "--"
// (TestMain_AcceptsRemovedFlags).
const runMainEnv = "GO_WANT_NVSNAP_AGENT_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(runMainEnv) == "1" {
		for i, a := range os.Args {
			if a == "--" {
				os.Args = append([]string{"nvsnap-agent"}, os.Args[i+1:]...)
				break
			}
		}
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestSecretEnvKeyRejectsInvalidLength(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	path := t.TempDir() + "/key"
	for _, length := range []int{0, 31, 33} {
		if err := os.WriteFile(path, []byte(strings.Repeat("Z", length)), 0o600); err != nil {
			t.Fatal(err)
		}
		// #nosec G204 -- rerun this test binary with a file from t.TempDir.
		cmd := exec.CommandContext(t.Context(), binary, "-test.run=^$", "--", "--secret-env-key-file="+path)
		cmd.Env = append(os.Environ(), runMainEnv+"=1")
		out, err := cmd.CombinedOutput()
		if err == nil || !strings.Contains(string(out), "--secret-env-key-file requires") || strings.Contains(string(out), "ZZZZ") {
			t.Errorf("expected a safe startup failure for %d key bytes", length)
		}
	}
}

// An image-only upgrade keeps the previous chart's DaemonSet args: the agent
// must still start when they carry a flag this release removed, in every
// form the chart or an operator could pass it. -h stops main right after
// flag parsing: 0 when every flag parsed, 2 when one is not defined.
func TestMain_AcceptsRemovedFlags(t *testing.T) {
	for _, args := range [][]string{
		{"--webhook-gpushare-ibv=true"},
		{"--webhook-gpushare-ibv=false"},
		{"--webhook-gpushare-ibv"},
		{"--webhook-skip-unused-inits=true"},
	} {
		cmd := exec.Command(os.Args[0], append(append([]string{"-test.run=^$", "--"}, args...), "-h")...)
		cmd.Env = append(os.Environ(), runMainEnv+"=1")
		out, err := cmd.CombinedOutput()
		code := 0
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			code = ee.ExitCode()
		} else if err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		if code != 0 {
			t.Errorf("%v: agent exited %d, want 0 (flag parsing):\n%s", args, code, out)
		}
		// -h printed the usage, so main reached flag.Parse (not an early return).
		if !strings.Contains(string(out), "webhook-gpushare-ibv") {
			t.Errorf("%v: no usage naming the removed flag; main did not parse the flags:\n%s", args, out)
		}
	}
}

// A removed flag that was passed gets one warning naming it and its value;
// none is logged when the args do not pass one.
func TestWarnRemovedFlags(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--webhook-gpushare-ibv=true"}, "--webhook-gpushare-ibv=true"},
		{[]string{"--webhook-gpushare-ibv"}, "--webhook-gpushare-ibv=true"},
		{[]string{"--webhook-gpushare-ibv=false"}, "--webhook-gpushare-ibv=false"},
		{[]string{"--webhook-skip-unused-inits=true"}, "--webhook-skip-unused-inits=true"},
		{nil, ""},
	} {
		fs := flag.NewFlagSet("agent", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		registerRemovedFlags(fs)
		if err := fs.Parse(append(tc.args, "next")); err != nil {
			t.Fatalf("%v: %v", tc.args, err)
		}
		if got := fs.Args(); len(got) != 1 || got[0] != "next" {
			t.Errorf("%v: the flag took the next argument: remaining %v", tc.args, got)
		}
		log, hook := test.NewNullLogger()
		warnRemovedFlags(fs, log)
		entries := hook.AllEntries()
		if tc.want == "" {
			if len(entries) != 0 {
				t.Errorf("no removed flag passed, got %d log entries", len(entries))
			}
			continue
		}
		if len(entries) != 1 || entries[0].Level != logrus.WarnLevel || entries[0].Data["flag"] != tc.want ||
			!strings.Contains(entries[0].Message, "removed flag") {
			t.Errorf("%v: want one warning for %s, got %+v", tc.args, tc.want, entries)
		}
	}
}

// An invalid effective interval must not silently turn polling off. An invalid
// tool-log directory stops the otherwise valid cases before any startup writes.
func TestPollIntervalStartup(t *testing.T) {
	for _, tc := range []struct {
		env, flag string
		ok        bool
	}{
		{"", "", true}, {"0", "", true}, {"0s", "", true}, {"1s", "", true},
		{"request-v1:30s", "", true}, {"request-v1:", "", false}, {"request-v1:10ms", "", false},
		{"request-v1:30sec", "", false}, {"request-v1:30sec", "0", true}, {"request-v1:0", "", true},
		{"1m0.5s", "", true}, {"1000ms", "", true}, {"30sec", "", true},
		{"1e3", "", true}, {"-5s", "", true}, {"10ms", "", true},
		{"private-canary", "", true}, {"private-canary", "30s", true},
		{"30s", "0", true}, {"1m", "-10s", false}, {"0", "500ms", false}, {"0", "private-canary", false},
	} {
		dir := t.TempDir()
		cmd := exec.CommandContext(t.Context(), "/proc/self/exe", "-test.run=^$", "--")
		cmd.Args = append(cmd.Args, "--tool-log-dir="+dir, "--checkpoint-dir="+dir)
		if tc.flag != "" {
			cmd.Args = append(cmd.Args, "--replication-poll-interval="+tc.flag)
		}
		cmd.Env = []string{runMainEnv + "=1", "NVSNAP_REPLICATION_POLL_INTERVAL=" + tc.env}
		out, err := cmd.CombinedOutput()
		warn := tc.flag == "" && tc.env != "" && tc.env != "0" && tc.env != "0s" && !strings.HasPrefix(tc.env, "request-v1:")
		if strings.Contains(string(out), "legacy NVSNAP_REPLICATION_POLL_INTERVAL") != warn {
			t.Errorf("env %q flag %q expected migration warning = %t", tc.env, tc.flag, warn)
		}
		reached := strings.Contains(string(out), "invalid tool log directory")
		if err == nil || reached != tc.ok || (!tc.ok && !strings.Contains(string(out), "replication-poll-interval")) || strings.Contains(string(out), "private-canary") {
			t.Errorf("env %q flag %q reached later startup checks = %t, want %t", tc.env, tc.flag, reached, tc.ok)
		}
	}
}
