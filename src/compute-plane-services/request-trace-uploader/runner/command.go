// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runner

import (
	"fmt"
	"io"
	"strings"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/config"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/service"
)

// releaseStrandedCommand releases stranded batches for one more send. An
// operator runs it in the uploader container, for example with kubectl
// exec, so it reads the same configuration as the running uploader.
const releaseStrandedCommand = "release-stranded"

const releaseStrandedUsage = "usage: " + releaseStrandedCommand + " <batch-id>... | --all"

// command runs a one-shot operator command named by args and reports
// whether args named one. Without one, the process runs the uploader.
func command(args []string, lookup config.LookupFunc, environ []string, o options, stdout, stderr io.Writer) (int, bool) {
	if len(args) == 0 || args[0] != releaseStrandedCommand {
		return 0, false
	}
	all := false
	var ids []string
	for _, arg := range args[1:] {
		switch {
		case arg == "--all":
			all = true
		case strings.HasPrefix(arg, "-"):
			fmt.Fprintf(stderr, "unknown flag %q\n%s\n", arg, releaseStrandedUsage)
			return 2, true
		default:
			ids = append(ids, arg)
		}
	}
	if all == (len(ids) > 0) {
		fmt.Fprintln(stderr, releaseStrandedUsage)
		return 2, true
	}
	cfg, err := loadConfig(lookup, environ, o)
	if err != nil {
		fmt.Fprintf(stderr, "read the uploader configuration: %v\n", err)
		return 2, true
	}
	name, err := service.RequestRelease(cfg.StateDir, all, ids)
	if err != nil {
		fmt.Fprintf(stderr, "request the release: %v\n", err)
		return 2, true
	}
	fmt.Fprintf(stdout, "release requested in %s; the running uploader applies it at its next poll and logs each batch it releases. Each released batch may land twice.\n", name)
	return 0, true
}
