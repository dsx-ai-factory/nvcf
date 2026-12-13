// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package cachedirlayout names the places in a pod's cachedir that the
// webhook points the compile caches at, the agent captures and the seed
// (nvsnap-helper seed) fills. It has no dependencies, so the static helper
// and the webhook share one list.
package cachedirlayout

import (
	"maps"
	"slices"
)

// CompileDirs are the compile caches by env name, each at its place under
// the cachedir: the only subtrees a cachedir capture holds and the only
// consumer paths a seed links to its current generation.
var CompileDirs = map[string]string{
	"TORCHINDUCTOR_CACHE_DIR": "cache/torchinductor", "TRITON_CACHE_DIR": "cache/.triton/cache",
	"VLLM_CACHE_ROOT": "cache/.cache/vllm", "CUDA_CACHE_PATH": "cache/.nv/ComputeCache",
}

// Consumers are the CompileDirs paths, sorted.
func Consumers() []string { return slices.Sorted(maps.Values(CompileDirs)) }

// GenerationRoot is the directory, at the top of the cachedir, that holds
// a seed's generations and its current pointer. It is outside every
// compile cache: never captured, never served.
const GenerationRoot = ".nvsnap-seed"
