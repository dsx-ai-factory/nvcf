// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/sirupsen/logrus"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/agent"
)

// A pod gets the service's host and port plus optional named ports and
// Docker-compatible links. Require the pair for that same service so a
// typo ending in _PORT does not pass just because a service exists.
var serviceLink = regexp.MustCompile(`^_(?:SERVICE_HOST|SERVICE_PORT(?:_[A-Z0-9_]+)?|PORT(?:_[0-9]+_(?:TCP|UDP|SCTP)(?:_(?:ADDR|PORT|PROTO))?)?)$`)

func checkAgentEnvironment(environ []string, log logrus.FieldLogger) error {
	names := make(map[string]bool)
	for _, entry := range environ {
		name, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(name, "NVSNAP_") {
			names[name] = true
		}
	}
	var services []string
	for name := range names {
		if service, ok := strings.CutSuffix(name, "_SERVICE_HOST"); ok && names[service+"_SERVICE_PORT"] {
			services = append(services, service)
		}
	}
	var unknown []string
	for name := range names {
		switch {
		case slices.Contains(agentEnvNames, name):
			continue
		case name == "NVSNAP_BLOB_STORE_URL":
			// Still set by both raw DaemonSets and previous Helm charts.
			log.Warn("ignoring removed NVSNAP_BLOB_STORE_URL")
		default:
			if !slices.ContainsFunc(services, func(service string) bool {
				suffix, ok := strings.CutPrefix(name, service)
				return ok && serviceLink.MatchString(suffix)
			}) {
				unknown = append(unknown, name)
			}
		}
	}
	if len(unknown) > 0 {
		slices.Sort(unknown)
		return fmt.Errorf("unknown nvsnap environment variables %q", unknown)
	}
	return nil
}

// Only booleans and counts are safe. URLs, paths, selectors, tokens and
// workload settings must never be copied into startup logs.
func logAgentConfig(log logrus.FieldLogger, cfg *agent.Config) {
	log.WithFields(logrus.Fields{
		"prewarm":                   cfg.Prewarm,
		"auth_required":             cfg.AuthMode == agent.AuthRequired,
		"auth_permissive":           cfg.AuthMode == agent.AuthPermissive,
		"rootfs_default":            agent.RootfsIsDefault(),
		"rootfs_capture":            cfg.RootfsCapture.Enabled,
		"allow_whole_rootfs":        cfg.RootfsCapture.AllowWholeRootfs,
		"criu_min_driver_major":     cfg.CRIUMinDriverMajor,
		"capture_opt_ins":           len(cfg.CaptureOptIn),
		"capture_hold":              cfg.Webhook.CaptureHold,
		"nixl_pause":                cfg.Webhook.NIXLPause,
		"identity_restore":          cfg.IdentityRestore,
		"node_model_cache":          cfg.NodeModelCache.Enabled,
		"model_volume":              cfg.ModelVolume.Enabled,
		"webhook":                   cfg.Webhook.Enabled,
		"replay_mounts":             len(agent.ReplayMountAllowlist()),
		"replay_emptydir_max_bytes": agent.ReplayEmptyDirMaxBytes(),
	}).Info("nvsnap-agent configuration")
}
