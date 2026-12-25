// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	"k8s.io/apimachinery/pkg/util/validation"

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

// Nil overrides leave the legacy environment fallback in place. In
// particular false and an empty JSON array are both explicit settings.
func registerCaptureFlags(fs *flag.FlagSet, cfg *agent.Config) func() error {
	fs.Func("capture-method", "Default capture method, cachedir or criu (default cachedir)", func(value string) error {
		if value != "cachedir" && value != "criu" {
			return errors.New("expected cachedir or criu")
		}
		cfg.CaptureMethod = value
		return nil
	})
	boolean := func(target **bool) func(string) error {
		return func(value string) error {
			v, err := strconv.ParseBool(value)
			if err != nil {
				return errors.New("expected a boolean")
			}
			*target = &v
			return nil
		}
	}
	fs.BoolFunc("criu-v2", "Treat automatic CRIU-default requests as explicit CRIU requests (default true)", boolean(&cfg.CRIUV2))
	fs.BoolFunc("disable-cuda", "Skip GPU discovery and CUDA checkpointing (default false)", boolean(&cfg.DisableCUDA))
	// flag.Parse echoes the entire value on error. Save only the first
	// safe validation error and report it immediately after parsing.
	var listErr error
	listFlag := func(name, usage string, set func(string) error) {
		fs.Func(name, usage, func(value string) error {
			if err := set(value); err != nil && listErr == nil {
				listErr = fmt.Errorf("invalid --%s: %w", name, err)
			}
			return nil
		})
	}
	listFlag("criu-capture-opt-in", "JSON array of capture label selectors (label and optional values)", func(value string) error {
		items, err := parseCaptureSelectors(value)
		if err != nil {
			return err
		}
		cfg.CaptureOptIn = items
		return nil
	})
	listFlag("replay-mounts", "JSON array of absolute mount paths to replay, [] for none", func(value string) error {
		return parseCaptureList(value, &cfg.ReplayMounts, true)
	})
	listFlag("rootfs-diff-exclude", "JSON array of tar exclusion patterns for the writable layer, [] for none", func(value string) error {
		return parseCaptureList(value, &cfg.RootfsDiffExclude, false)
	})
	timing := &cfg.Webhook.InitTiming
	duration := func(target *time.Duration, minimum, maximum time.Duration) func(string) error {
		return func(value string) error {
			v, err := time.ParseDuration(value)
			if err != nil || v < minimum || v > maximum {
				return fmt.Errorf("expected a duration from %s to %s", minimum, maximum)
			}
			*target = v
			return nil
		}
	}
	fs.Func("mount-prep-deadline", "Mount preparation timeout (default 15m)", duration(&timing.MountPrepDeadline, time.Second, time.Hour))
	fs.Func("mount-prep-poll", "Mount preparation polling interval (default 500ms)", duration(&timing.MountPrepPoll, 100*time.Millisecond, time.Minute))
	fs.Func("l2-wait-timeout", "L2 promotion wait timeout (default 15m)", duration(&timing.L2WaitTimeout, time.Second, 24*time.Hour))
	fs.Func("l2-wait-poll", "Initial L2 promotion polling interval (default 2s)", duration(&timing.L2WaitPoll, 100*time.Millisecond, time.Minute))
	fs.Func("l2-wait-max-poll", "Maximum L2 promotion polling interval (default 30s)", duration(&timing.L2WaitMaxPoll, 100*time.Millisecond, time.Minute))
	return func() error {
		if listErr != nil {
			return listErr
		}
		return validateInitTiming(cfg)
	}
}

// Decoding null into []string silently opts in every pod with that label.
// Accept the wildcard only if values is absent or an explicit empty array.
func parseCaptureSelectors(value string) ([]agent.CaptureOptIn, error) {
	var input []json.RawMessage
	if err := json.Unmarshal([]byte(value), &input); err != nil || input == nil {
		return nil, errors.New("expected an array of capture label selectors")
	}
	items := make([]agent.CaptureOptIn, len(input))
	for i, raw := range input {
		// Keep the original case-insensitive field names. Read each key
		// before decoding its value so a duplicate cannot erase a filter.
		dec := json.NewDecoder(bytes.NewReader(raw))
		if token, err := dec.Token(); err != nil || token != json.Delim('{') {
			return nil, errors.New("expected a capture label selector")
		}
		item := &items[i]
		for dec.More() {
			token, err := dec.Token()
			key, ok := token.(string)
			if err != nil || !ok {
				return nil, errors.New("invalid selector field")
			}
			switch strings.ToLower(key) {
			case "label":
				if item.Label != "" || dec.Decode(&item.Label) != nil || len(validation.IsQualifiedName(item.Label)) != 0 {
					return nil, errors.New("invalid or duplicate capture label")
				}
			case "values":
				var values []*string
				if item.Values != nil || dec.Decode(&values) != nil || values == nil {
					return nil, errors.New("expected one array of capture label values")
				}
				item.Values = make([]string, len(values))
				for j, v := range values {
					if v == nil || len(validation.IsValidLabelValue(*v)) != 0 {
						return nil, errors.New("invalid capture label value")
					}
					item.Values[j] = *v
				}
			default:
				return nil, errors.New("unknown capture selector field")
			}
		}
		if item.Label == "" {
			return nil, errors.New("missing capture label")
		}
	}
	return items, nil
}

func parseCaptureList(value string, target *[]string, mounts bool) error {
	var entries []string
	if err := json.Unmarshal([]byte(value), &entries); err != nil || entries == nil {
		return errors.New("expected a JSON array of strings")
	}
	for _, entry := range entries {
		if strings.TrimSpace(entry) == "" || strings.ContainsRune(entry, 0) {
			return errors.New("expected nonempty entries without NUL")
		}
		if mounts && (!filepath.IsAbs(entry) || entry == "/" || filepath.Clean(entry) != entry) {
			return errors.New("expected clean absolute mount paths below /")
		}
	}
	*target = entries
	return nil
}

func validateInitTiming(cfg *agent.Config) error {
	t := cfg.Webhook.InitTiming.Effective()
	if t.MountPrepPoll > t.MountPrepDeadline {
		return errors.New("--mount-prep-poll exceeds --mount-prep-deadline")
	}
	if t.L2WaitPoll > t.L2WaitMaxPoll || t.L2WaitPoll > t.L2WaitTimeout {
		return errors.New("--l2-wait-poll exceeds --l2-wait-max-poll or --l2-wait-timeout")
	}
	return nil
}

// Only booleans, counts and durations are safe. URLs, paths, selectors, tokens and
// workload settings must never be copied into startup logs.
func logAgentConfig(log logrus.FieldLogger, cfg *agent.Config) {
	timing := cfg.Webhook.InitTiming.Effective()
	log.WithFields(logrus.Fields{
		"peer_fetch_concurrency":    agent.PeerFetchConcurrency(),
		"l2_fetch_workers":          cfg.L2Workers(),
		"treecopy_workers":          treecopy.DefaultWorkers(),
		"prewarm":                   cfg.Prewarm,
		"auth_required":             cfg.AuthMode == agent.AuthRequired,
		"auth_permissive":           cfg.AuthMode == agent.AuthPermissive,
		"rootfs_default":            cfg.RootfsIsDefault(),
		"criu_v2_auto":              cfg.IsCRIUV2(""),
		"disable_cuda":              cfg.CUDADisabled(),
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
		"replay_mounts":             len(cfg.ReplayMountAllowlist()),
		"rootfs_diff_excludes":      len(cfg.RootfsDiffExcludeGlobs()),
		"mount_prep_deadline":       timing.MountPrepDeadline,
		"mount_prep_poll":           timing.MountPrepPoll,
		"l2_wait_timeout":           timing.L2WaitTimeout,
		"l2_wait_poll":              timing.L2WaitPoll,
		"l2_wait_max_poll":          timing.L2WaitMaxPoll,
		"replay_emptydir_max_bytes": cfg.ReplayEmptyDirMaxBytes(),
	}).Info("nvsnap-agent configuration")
}
