// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"os"
	"strconv"
)

const (
	l2CopyDefaultWorkers = 32
	l2CopyWorkersEnv     = "NVSNAP_L2_FETCH_WORKERS"
)

// L2Workers reports the configured copy concurrency. Keep the original
// environment fallback for older DaemonSets and programmatic callers.
func (c *Config) L2Workers() int {
	if c.L2FetchWorkers > 0 {
		return c.L2FetchWorkers
	}
	if n, err := strconv.Atoi(os.Getenv(l2CopyWorkersEnv)); err == nil && n > 0 {
		return n
	}
	return l2CopyDefaultWorkers
}
