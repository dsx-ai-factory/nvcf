// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// Exercise the daemon's startup path in a separate process. Overlapping
// data and tool directories stop a valid configuration before any writes.
func startAgentForTest(t *testing.T, env []string, args ...string) string {
	t.Helper()
	dir := t.TempDir()
	args = append(args, "--checkpoint-dir="+dir, "--tool-log-dir="+dir)
	return runAgentForTest(t, env, args...)
}

func runAgentForTest(t *testing.T, env []string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "/proc/self/exe", "-test.run=^$", "--")
	cmd.Args = append(cmd.Args, args...)
	cmd.Env = append([]string{runMainEnv + "=1"}, env...)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatal("expected a startup error")
	}
	if strings.Contains(string(out), "private-canary") {
		t.Fatal("agent printed a configuration value")
	}
	return string(out)
}

func TestAgentStartupRejectsUnknownNames(t *testing.T) {
	for _, name := range []string{
		"NVSNAP_PREWRAM", "NVSNAP_MISC_PORT", "NVSNAP_BAD_SERVICE_PORT_HTTPS", "NVSNAP_ABC_PORT_80_TCP_OTHER",
		"NVSNAP_PIDNS_STDO", "NVSNAP_CUDA_LIB_DIRS", "NVSNAP_GPUSHARE_DEBUG",
	} {
		t.Run(name, func(t *testing.T) {
			out := startAgentForTest(t, []string{
				"NVSNAP_ABC_SERVICE_HOST=10.0.0.8", "NVSNAP_ABC_SERVICE_PORT=80",
				"NVSNAP_PIDNS_STDIO=private-canary", name + "=private-canary",
			})
			if !strings.Contains(out, name) || !strings.Contains(out, "unknown") || strings.Contains(out, "invalid tool log directory") {
				t.Errorf("unknown name passed startup validation: %s", out)
			}
		})
	}
}

func TestAgentStartupLegacyEnvironment(t *testing.T) {
	removed := []string{
		"NVSNAP_BLOB_STORE_URL", "NVSNAP_CUDA_PARALLELISM", "NVSNAP_SKIP_SHM_CLEANUP",
		"NVSNAP_COMPRESS_CHECKPOINT", "NVSNAP_CRIU_V2_COMPRESS", "NVSNAP_PIDNS_STDIO",
	}
	env := make([]string, 1+len(removed))
	env[0] = "NVSNAP_CUDA_LIB_DIR=private-canary"
	for i, name := range removed {
		env[i+1] = name + "=private-canary"
	}
	out := startAgentForTest(t, env)
	if !strings.Contains(out, "invalid tool log directory") {
		t.Fatalf("legacy settings stopped startup: %s", out)
	}
	for _, name := range removed {
		if strings.Count(out, "ignoring removed "+name) != 1 {
			t.Errorf("expected one removal warning for %s: %s", name, out)
		}
	}
	if !strings.Contains(out, "NVSNAP_CUDA_LIB_DIR") || strings.Contains(out, "ignoring removed NVSNAP_CUDA_LIB_DIR") {
		t.Errorf("expected a CUDA wrapper warning: %s", out)
	}
}

func TestAgentStartupServiceLinksAndEffectiveSettings(t *testing.T) {
	env := []string{
		"NVSNAP_AGENT_TOKEN=private-canary", "NVSNAP_PREWARM=0", "NVSNAP_ALLOW_WHOLE_ROOTFS=1",
		"NVSNAP_CATALOG_URL=https://private-canary/", "NVSNAP_WEBHOOK_DEBUG_ENV=private-canary",
		"NVSNAP_BLOB_STORE_URL=private-canary", "OTHER_VENDOR_TOKEN=private-canary",
		"NVSNAP_SERVICE_HOST=10.0.0.1", "NVSNAP_SERVICE_PORT=443", "NVSNAP_SERVICE_PORT_HTTP_2=443",
		"NVSNAP_PORT=tcp://10.0.0.1:443", "NVSNAP_PORT_443_TCP=tcp://10.0.0.1:443",
		"NVSNAP_PORT_443_TCP_ADDR=10.0.0.1", "NVSNAP_PORT_443_TCP_PORT=443", "NVSNAP_PORT_443_TCP_PROTO=tcp",
		// The service nvsnap-service-port-x shares a prefix with a named port of nvsnap.
		"NVSNAP_SERVICE_PORT_X_SERVICE_HOST=10.0.0.3", "NVSNAP_SERVICE_PORT_X_SERVICE_PORT=443",
		"NVSNAP_SERVICE_PORT_X_PORT_443_TCP_PROTO=tcp",
		"NVSNAP_OTHER_SVC_SERVICE_HOST=fd00::1", "NVSNAP_OTHER_SVC_SERVICE_PORT=53",
		"NVSNAP_OTHER_SVC_PORT_53_UDP_ADDR=fd00::1", "NVSNAP_OTHER_SVC_PORT_53_SCTP_PROTO=sctp",
	}
	out := startAgentForTest(t, env, "--prewarm=true", "--auth-mode=required", "--criu-min-driver-major=610")
	for _, want := range []string{"invalid tool log directory", "prewarm=true", "allow_whole_rootfs=true",
		"auth_required=true", "criu_min_driver_major=610", "NVSNAP_BLOB_STORE_URL"} {
		if !strings.Contains(out, want) {
			t.Errorf("startup log missing %q: %s", want, out)
		}
	}
	if strings.Count(out, "nvsnap-agent configuration") != 1 {
		t.Errorf("expected one configuration summary: %s", out)
	}
}

func TestAgentStartupDoesNotCheckSubcommandEnvironments(t *testing.T) {
	for _, name := range []string{"capture-write", "capture-copy", "pidns-restore-exec", "pidns-dump-exec", "placeholder-files"} {
		t.Run(name, func(t *testing.T) {
			out := runAgentForTest(t, []string{"NVSNAP_CUSTOM_CHILD=private-canary", "NVSNAP_PIDNS_UNIX_LISTENERS=bad"}, name)
			if !strings.Contains(out, name) || strings.Contains(out, "NVSNAP_CUSTOM_CHILD") {
				t.Errorf("subcommand failed daemon validation: %s", out)
			}
		})
	}
}

func TestAgentStartupDriverFloor(t *testing.T) {
	for _, tt := range []struct {
		args []string
		want string
	}{
		{nil, "610"},
		{[]string{"--criu-min-driver-major=0"}, "610"},
		{[]string{"--criu-min-driver-major=615"}, "615"},
	} {
		out := startAgentForTest(t, nil, tt.args...)
		if !slices.Contains(strings.Fields(out), "criu_min_driver_major="+tt.want) {
			t.Errorf("with %v want effective floor %s, got %s", tt.args, tt.want, out)
		}
	}
}

func TestAgentStartupFetchSettings(t *testing.T) {
	env := []string{"NVSNAP_PEER_FETCH_CONCURRENCY=17", "NVSNAP_L2_FETCH_WORKERS=19"}
	for _, tt := range []struct {
		name      string
		env, args []string
		peer, l2  string
	}{
		{"defaults", nil, nil, "8", "32"},
		{"legacy", env, nil, "17", "19"},
		{"legacy fallback", []string{"NVSNAP_PEER_FETCH_CONCURRENCY=invalid", "NVSNAP_L2_FETCH_WORKERS=-1"}, nil, "8", "32"},
		{"flags take precedence", env, []string{"--peer-fetch-concurrency=1", "--l2-fetch-workers=256"}, "1", "256"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			out := startAgentForTest(t, tt.env, tt.args...)
			if !strings.Contains(out, "invalid tool log directory") {
				t.Fatalf("did not reach directory checks: %s", out)
			}
			for _, want := range []string{"peer_fetch_concurrency=" + tt.peer, "l2_fetch_workers=" + tt.l2} {
				if !slices.Contains(strings.Fields(out), want) {
					t.Fatalf("startup log missing %q: %s", want, out)
				}
			}
		})
	}
	for _, flag := range []string{"--peer-fetch-concurrency", "--l2-fetch-workers"} {
		for _, value := range []string{"0", "-1", "257", "invalid"} {
			out := startAgentForTest(t, nil, flag+"="+value)
			if !strings.Contains(out, "1 to 256") || strings.Contains(out, "invalid tool log directory") {
				t.Fatalf("invalid setting %s=%s: %s", flag, value, out)
			}
		}
	}
}

func TestAgentStartupReplayAndTreecopy(t *testing.T) {
	legacy := []string{"NVSNAP_REPLAY_EMPTYDIR_MAX_BYTES=73", "NVSNAP_TREECOPY_WORKERS=19"}
	for _, tc := range []struct {
		name           string
		env, flags     []string
		limit, workers string
	}{
		{"defaults", []string{"GOMAXPROCS=2"}, nil, "4294967296", "4"},
		{"legacy", legacy, nil, "73", "19"},
		{"legacy zero", []string{"NVSNAP_REPLAY_EMPTYDIR_MAX_BYTES=0", "NVSNAP_TREECOPY_WORKERS=0", "GOMAXPROCS=6"}, nil, "0", "8"},
		{"explicit zero", legacy, []string{"--replay-emptydir-max-bytes=0", "--treecopy-workers=1"}, "0", "1"},
		{"maximum", legacy, []string{"--replay-emptydir-max-bytes=9007199254740991", "--treecopy-workers=256"}, "9007199254740991", "256"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := startAgentForTest(t, tc.env, tc.flags...)
			for _, want := range []string{"replay_emptydir_max_bytes=" + tc.limit, "treecopy_workers=" + tc.workers, "l2_fetch_workers=32"} {
				if !slices.Contains(strings.Fields(out), want) {
					t.Fatalf("missing %s in startup log: %s", want, out)
				}
			}
		})
	}
	for _, arg := range []string{
		"--replay-emptydir-max-bytes=-1", "--replay-emptydir-max-bytes=9007199254740992",
		"--replay-emptydir-max-bytes=1.5", "--replay-emptydir-max-bytes=9223372036854775808",
		"--treecopy-workers=0", "--treecopy-workers=257", "--treecopy-workers=bad",
	} {
		out := startAgentForTest(t, legacy, arg)
		if !strings.Contains(out, "invalid value") || strings.Contains(out, "nvsnap-agent configuration") {
			t.Fatalf("invalid flag %s: %s", arg, out)
		}
	}
}

func TestAgentStartupCaptureFlags(t *testing.T) {
	legacy := []string{
		"NVSNAP_DEFAULT_CAPTURE_PATH=criu", "NVSNAP_CRIU_V2=1", "NVSNAP_DISABLE_CUDA=yes",
		"NVSNAP_REPLAY_MOUNTS=/private-canary", "NVSNAP_ROOTFS_DIFF_EXCLUDE=",
		"NVSNAP_CRIU_CAPTURE_OPT_IN=[{\"label\":\"private-canary\"}]",
	}
	for _, tc := range []struct {
		name            string
		env, args, want []string
	}{
		{"defaults", nil, nil, []string{
			"rootfs_default=true", "criu_v2_auto=false", "disable_cuda=false",
			"replay_mounts=2", "rootfs_diff_excludes=2", "capture_opt_ins=0",
			"mount_prep_deadline=15m0s", "mount_prep_poll=500ms", "l2_wait_timeout=15m0s",
			"l2_wait_poll=2s", "l2_wait_max_poll=30s"}},
		{"legacy", legacy, nil, []string{
			"rootfs_default=false", "criu_v2_auto=true", "disable_cuda=true",
			"replay_mounts=1", "rootfs_diff_excludes=0", "capture_opt_ins=1"}},
		{"override", legacy, []string{"--capture-method=cachedir", "--criu-v2=false", "--disable-cuda=false",
			"--replay-mounts=[]", `--rootfs-diff-exclude=["*/private-canary"]`, "--criu-capture-opt-in=[]",
			"--mount-prep-deadline=9m", "--mount-prep-poll=250ms", "--l2-wait-timeout=4m", "--l2-wait-poll=1s", "--l2-wait-max-poll=20s"},
			[]string{"rootfs_default=true", "criu_v2_auto=false", "disable_cuda=false",
				"replay_mounts=0", "rootfs_diff_excludes=1", "capture_opt_ins=0",
				"mount_prep_deadline=9m0s", "mount_prep_poll=250ms", "l2_wait_timeout=4m0s",
				"l2_wait_poll=1s", "l2_wait_max_poll=20s"}},
		{"explicit", nil, []string{"--capture-method=criu", "--criu-v2=false", "--disable-cuda",
			`--criu-capture-opt-in=[{"label":"private-canary","values":["api"]}]`,
			`--replay-mounts=["/private-canary"]`, "--rootfs-diff-exclude=[]"},
			[]string{"rootfs_default=false", "criu_v2_auto=false", "disable_cuda=true",
				"capture_opt_ins=1", "replay_mounts=1", "rootfs_diff_excludes=0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := startAgentForTest(t, tc.env, tc.args...)
			for _, want := range append(tc.want, "invalid tool log directory") {
				if !strings.Contains(out, want) {
					t.Fatalf("agent startup missing %q: %s", want, out)
				}
			}
		})
	}
}

func TestAgentStartupCaptureRejectsInvalid(t *testing.T) {
	for _, arg := range []string{
		"--capture-method=none", "--criu-v2=maybe", "--disable-cuda=2",
		"--replay-mounts=null", `--replay-mounts=["relative"]`, `--replay-mounts=["/"]`,
		`--rootfs-diff-exclude=[""]`, "--rootfs-diff-exclude=null",
		`--criu-capture-opt-in=[{"label":"service","valus":["bad"]}]`, `--criu-capture-opt-in=[{}]`, "--criu-capture-opt-in=null",
		`--criu-capture-opt-in=[{"label":"service","values":null}]`,
		`--criu-capture-opt-in=[{"label":"service","values":[null]}]`,
		`--criu-capture-opt-in=[{"label":"service","values":["api"],"values":[]}]`,
		"--mount-prep-deadline=0", "--mount-prep-poll=1ms", "--mount-prep-poll=61s",
		"--l2-wait-timeout=25h", "--l2-wait-poll=-1s", "--l2-wait-max-poll=1s",
	} {
		out := startAgentForTest(t, nil, arg)
		if strings.Contains(out, "flag provided but not defined") || strings.Contains(out, "nvsnap-agent configuration") || !strings.Contains(out, "invalid") {
			t.Errorf("bad setting %s not validated: %s", arg, out)
		}
	}
}

func TestAgentStartupSelectorValidation(t *testing.T) {
	const name = "NVSNAP_CRIU_CAPTURE_OPT_IN="
	const warning = "ignoring invalid NVSNAP_CRIU_CAPTURE_OPT_IN"
	for _, raw := range []string{
		`[{"label":"private-canary","value":["api"]}]`,
		`[{"label":"private-canary","values":null}]`,
		`[{"label":"private-canary","values":[null]}]`,
		`[{"label":"private-canary","values":["api"],"Values":[]}]`,
		`[{"label":"private-canary","values":["api"],"values":[]}]`,
		`[{"label":"private-canary","label":"other"}]`,
		`[{"label":"private-canary"},{"label":"bad..prefix/service"}]`,
		`[{"label":"service","values":["bad/value"]}]`,
	} {
		out := startAgentForTest(t, []string{name + raw})
		if !strings.Contains(out, warning) || !strings.Contains(out, "capture_opt_ins=0") ||
			!strings.Contains(out, "invalid tool log directory") {
			t.Errorf("invalid selector %s did not disable the legacy list: %s", raw, out)
		}
	}
	const valid = `[{"Label":"apps.example/Service_1","Values":["api.v2",""]},{"LABEL":"wildcard"}]`
	for _, tc := range []struct {
		env  string
		args []string
	}{
		{valid, nil},
		{`[{"label":"private-canary","values":null}]`, []string{"--criu-capture-opt-in=" + valid}},
	} {
		out := startAgentForTest(t, []string{name + tc.env}, tc.args...)
		if strings.Contains(out, warning) || !strings.Contains(out, "capture_opt_ins=2") {
			t.Errorf("lost valid serialized selectors: %s", out)
		}
	}
	items, err := parseCaptureSelectors(valid)
	if err != nil || len(items) != 2 || items[0].Label != "apps.example/Service_1" ||
		!slices.Equal(items[0].Values, []string{"api.v2", ""}) || len(items[1].Values) != 0 {
		t.Fatalf("changed legacy selector scope: %v, %v", items, err)
	}
}

func TestAgentStartupCaptureFlagErrorsOmitValues(t *testing.T) {
	for name, input := range map[string]string{
		"criu-capture-opt-in": `[{"label":"private-canary","values":null}]`,
		"replay-mounts":       `["private-canary"]`,
		"rootfs-diff-exclude": `["*/private-canary",null]`,
	} {
		t.Run(name, func(t *testing.T) {
			// startAgentForTest checks all stdout and stderr for the canary.
			out := startAgentForTest(t, nil, "--"+name+"="+input)
			if !strings.Contains(out, "invalid --"+name) || strings.Contains(out, "nvsnap-agent configuration") {
				t.Fatalf("missing safe validation error for %s: %s", name, out)
			}
		})
	}
}
