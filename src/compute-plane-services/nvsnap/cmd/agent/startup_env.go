// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/sirupsen/logrus"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/agent"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/treecopy"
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
		if slices.Contains(agentEnvNames, name) {
			continue
		}
		switch name {
		case "NVSNAP_BLOB_STORE_URL", "NVSNAP_CUDA_PARALLELISM", "NVSNAP_SKIP_SHM_CLEANUP",
			"NVSNAP_COMPRESS_CHECKPOINT", "NVSNAP_CRIU_V2_COMPRESS", "NVSNAP_PIDNS_STDIO":
			// An image-only upgrade can keep the previous daemon's settings.
			log.Warn("ignoring removed " + name)
		case "NVSNAP_CUDA_LIB_DIR":
			// Driver discovery may replace the wrapper's inherited fallback.
			log.Warn("NVSNAP_CUDA_LIB_DIR is a CUDA wrapper fallback and may be overridden by driver discovery")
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

// Only explicit flags override the environment. Existing DaemonSets can
// keep their previous worker counts during an image-only upgrade.
func registerCopyFlags(fs *flag.FlagSet, cfg *agent.Config) (peerWorkers, treeWorkers *int) {
	count := func(target *int) func(string) error {
		return func(value string) error {
			n, err := strconv.Atoi(value)
			if err != nil || n < 1 || n > 256 {
				return fmt.Errorf("expected a worker count from 1 to 256")
			}
			*target = n
			return nil
		}
	}
	var peer, tree int
	fs.Func("peer-fetch-concurrency", "Concurrent peer requests per fetch, 1 to 256 (default 8, legacy NVSNAP_PEER_FETCH_CONCURRENCY)", count(&peer))
	fs.Func("l2-fetch-workers", "Concurrent files copied from an L2 volume, 1 to 256 (default 32, legacy NVSNAP_L2_FETCH_WORKERS)", count(&cfg.L2FetchWorkers))
	fs.Func("treecopy-workers", "Default file copy workers, 1 to 256 (default 8 capped at twice GOMAXPROCS, legacy NVSNAP_TREECOPY_WORKERS)", count(&tree))
	// Keep integer bytes exact even when Helm decodes JSON numbers as float64.
	const maxExactBytes = 1<<53 - 1
	fs.Func("replay-emptydir-max-bytes", "Largest emptyDir to replay outside the allowlist, 0 to 9007199254740991 bytes (default 4 GiB, legacy NVSNAP_REPLAY_EMPTYDIR_MAX_BYTES)", func(value string) error {
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil || n < 0 || n > maxExactBytes {
			return fmt.Errorf("expected a byte limit from 0 to %d", maxExactBytes)
		}
		cfg.ReplayEmptyDirLimit = &n
		return nil
	})
	return &peer, &tree
}

// Only booleans and counts are safe. URLs, paths, selectors, tokens and
// workload settings must never be copied into startup logs.
func logAgentConfig(log logrus.FieldLogger, cfg *agent.Config) {
	log.WithFields(logrus.Fields{
		"peer_fetch_concurrency":    agent.PeerFetchConcurrency(),
		"l2_fetch_workers":          cfg.L2Workers(),
		"treecopy_workers":          treecopy.DefaultWorkers(),
		"prewarm":                   cfg.Prewarm,
		"auth_required":             cfg.AuthMode == agent.AuthRequired,
		"auth_permissive":           cfg.AuthMode == agent.AuthPermissive,
		"rootfs_default":            agent.RootfsIsDefault(),
		"rootfs_capture":            cfg.RootfsCapture.Enabled,
		"allow_whole_rootfs":        cfg.RootfsCapture.AllowWholeRootfs,
		"criu_min_driver_major":     cfg.EffectiveCRIUMinDriverMajor(),
		"capture_opt_ins":           len(cfg.CaptureOptIn),
		"capture_hold":              cfg.Webhook.CaptureHold,
		"nixl_pause":                cfg.Webhook.NIXLPause,
		"identity_restore":          cfg.IdentityRestore,
		"node_model_cache":          cfg.NodeModelCache.Enabled,
		"model_volume":              cfg.ModelVolume.Enabled,
		"webhook":                   cfg.Webhook.Enabled,
		"replay_mounts":             len(agent.ReplayMountAllowlist()),
		"replay_emptydir_max_bytes": cfg.ReplayEmptyDirMaxBytes(),
	}).Info("nvsnap-agent configuration")
}
