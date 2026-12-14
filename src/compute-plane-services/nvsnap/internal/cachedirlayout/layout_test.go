// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cachedirlayout

import "testing"

func TestCredentialFile(t *testing.T) {
	for rel, want := range map[string]bool{
		"token": true, "stored_tokens": true, "model/token": true, "model/stored_tokens": true, "model/x/token": true, "model/huggingface/stored_tokens": true,
		"cache/.cache/huggingface/token": true, "home/.huggingface/token": true,
		"cache/.netrc": true, ".netrc": true, "a/b/.git-credentials": true,
		".docker/config.json": true, "cache/.docker/config.json": true, "cache/.ngc/config": true, ".ngc/config": true,
		".aws/credentials": true, "x/.aws/sso/cache/credentials.json": true,
		".config/gcloud/application_default_credentials.json": true, ".config/gcloud/legacy_credentials": true,
		"cache/.config/gcloud/credentials.db": true,
		// what the caches keep under the same names is not a credential
		"cache/torchinductor/k.py": false, "cache/.triton/cache/x/token.json": false, "model/hub/models--x/config.json": false,
		"cache/torchinductor/token": false, "model/x/tokenizer.json": false, ".aws/config": false, "cache/.ngc/cache.json": false, ".config/gcloud/configurations": false,
		"hf_modules/mod.py": false, ".": false,
	} {
		if got := CredentialFile(rel); got != want {
			t.Errorf("CredentialFile(%q) = %v, want %v", rel, got, want)
		}
	}
}

func TestCredentialDirectoryLinks(t *testing.T) {
	for _, tc := range []struct {
		rel, target string
		unsafe      bool
	}{
		{"model/login", "../cache/torchinductor", true},
		{"model/public/model", "/opt/nvsnap/cache", true},
		{"model/home/config", "next/../token-dir", true},
		{"model/hub/snapshots/sha/weights", "../../blobs/sha", false},
		{"cache/torchinductor/link", "../other", false},
		{"app/.aws/configdir", "../../cache", true},
		{"app/.config/gcloud/settings", "../../../cache", true},
	} {
		if CredentialLink(tc.rel, tc.target) != tc.unsafe {
			t.Errorf("%s -> %s: unsafe should be %t", tc.rel, tc.target, tc.unsafe)
		}
	}
}
