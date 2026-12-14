// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package cachedirlayout names the places in a pod's cachedir that the
// webhook points the compile caches at, the agent captures and the seed
// (nvsnap-helper seed) fills. It has no dependencies, so the static helper
// and the webhook share one list.
package cachedirlayout

import (
	"maps"
	"path"
	"slices"
	"strings"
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

// CredentialFile reports whether rel, a slash-separated path in a pod's
// cachedir, is a file a tool keeps a credential in, wherever it is in
// the volume: no capture holds one and no seed installs one. A login at
// run time sets no env a check could judge, so these are left out by
// name:
//   - the Hugging Face token and stored tokens at an HF home (the
//     volume's root, anywhere in its model subtree, where HF_HOME may
//     point, or a huggingface directory);
//   - .netrc, .git-credentials, .docker/config.json, .ngc/config;
//   - credentials under .aws, and under .config/gcloud.
func CredentialFile(rel string) bool {
	rel = path.Clean(strings.TrimPrefix(rel, "/"))
	base, dir := path.Base(rel), path.Dir(rel)
	segs := strings.Split(dir, "/")
	switch {
	case base == ".netrc" || base == ".git-credentials":
		return true
	case base == "token" || base == "stored_tokens":
		p := path.Base(dir)
		return dir == "." || dir == "model" || strings.HasPrefix(dir, "model/") || p == "huggingface" || p == ".huggingface"
	case base == "config.json" && path.Base(dir) == ".docker", base == "config" && path.Base(dir) == ".ngc":
		return true
	case slices.Contains(segs, ".aws") && strings.Contains(base, "credentials"):
		return true
	}
	for i := 0; i+1 < len(segs); i++ {
		if segs[i] == ".config" && segs[i+1] == "gcloud" {
			return strings.Contains(rel[strings.Index(rel, ".config/gcloud/"):], "credentials")
		}
	}
	return false
}
