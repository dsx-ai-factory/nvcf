// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os/exec"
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
	for _, name := range []string{"NVSNAP_PREWRAM", "NVSNAP_MISC_PORT", "NVSNAP_BAD_SERVICE_PORT_HTTPS", "NVSNAP_ABC_PORT_80_TCP_OTHER"} {
		t.Run(name, func(t *testing.T) {
			out := startAgentForTest(t, []string{
				"NVSNAP_ABC_SERVICE_HOST=10.0.0.8", "NVSNAP_ABC_SERVICE_PORT=80",
				name + "=private-canary",
			})
			if !strings.Contains(out, name) || !strings.Contains(out, "unknown") || strings.Contains(out, "invalid tool log directory") {
				t.Errorf("unknown name passed startup validation: %s", out)
			}
		})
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
