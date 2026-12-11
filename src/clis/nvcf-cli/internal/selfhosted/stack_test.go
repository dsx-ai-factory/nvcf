/*
SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package selfhosted

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStackResolversPreserveUnavailableCacheDirectory(t *testing.T) {
	t.Setenv("HOME", "")
	t.Setenv("XDG_CACHE_HOME", "")
	_, err := resolveGit(context.Background(), "file:///fixture", "")
	require.ErrorContains(t, err, "resolving cache dir")
	_, err = ResolveStack(context.Background(), StackOptions{Source: "oci://registry.example.invalid/stack:v1"})
	require.ErrorContains(t, err, "resolving cache dir")
	assert.Empty(t, ExtractedOCIStack("oci://registry.example.invalid/stack:v1"))
}

func TestGitStackResolverPreservesBlockedParentCache(t *testing.T) {
	cache := filepath.Join(t.TempDir(), "blocked-cache")
	require.NoError(t, os.WriteFile(cache, []byte("fixture"), 0o600))
	_, err := resolveGit(context.Background(), "file:///fixture", cache)
	require.Error(t, err)
	var pathErr *os.PathError
	require.ErrorAs(t, err, &pathErr)
	assert.Equal(t, "mkdir", pathErr.Op)
}

func TestResolveStack_LocalPath_HappyPath(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "helmfile.d"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "global.yaml.gotmpl"), []byte("# stub\n"), 0o644))

	resolved, err := ResolveStack(context.Background(), StackOptions{Source: dir})
	require.NoError(t, err)
	assert.Equal(t, dir, resolved.Path)
	assert.Equal(t, "local", resolved.Source)
}

func TestResolveStack_LocalPath_MissingHelmfileD(t *testing.T) {
	dir := t.TempDir()
	_, err := ResolveStack(context.Background(), StackOptions{Source: dir})
	assert.ErrorContains(t, err, "helmfile.d")
}

// TestResolveStack_DefaultsToBuiltIn verifies that an empty Source falls back
// to BuiltInOCIRef and routes to the OCI resolver. Requires oras on PATH
// because resolveOCI now performs a real fetch.
func TestResolveStack_DefaultsToBuiltIn(t *testing.T) {
	if _, err := exec.LookPath("oras"); err != nil {
		t.Skip("oras not on PATH; skipping OCI dispatch test (run on mcamp-dev-vm)")
	}
	cache := t.TempDir()
	resolved, err := ResolveStack(context.Background(), StackOptions{
		Source:        "",
		BuiltInOCIRef: "oci://nvcr.io/0651155215864979/ncp-dev/helm-nvcf-nats:0.6.0",
		CacheDir:      cache,
	})
	require.NoError(t, err)
	assert.Equal(t, "oci", resolved.Source)
	assert.Equal(t, "oci://nvcr.io/0651155215864979/ncp-dev/helm-nvcf-nats:0.6.0", resolved.OCIRef)
	assert.NotEmpty(t, resolved.Path)
}

func TestResolveStack_ErrorWhenNoSourceAndNoDefault(t *testing.T) {
	_, err := ResolveStack(context.Background(), StackOptions{})
	assert.ErrorContains(t, err, "no stack provided")
}

// TestResolveOCI_FetchesArtifactToCacheDir is an integration test that requires
// 'oras' on PATH and network access to nvcr.io. It is automatically skipped on
// hosts without oras (e.g. macOS CI). Run it on mcamp-dev-vm where oras is
// installed and nvcr.io credentials are available.
//
// Test artifact: nvcr.io/0651155215864979/ncp-dev/helm-nvcf-nats:0.6.0
// Rationale: this is a known-good artifact in the ncp-dev registry that is
// accessible without interactive login (docker config.json credential already
// present on the dev VM). The nvcf-stack bundle artifact doesn't exist yet
// (M1 Task 3 publish deferred to first release). The helm chart tar.gz
// serves as a stand-in: it is a real OCI artifact with a gzip layer blob,
// exercises the full oras manifest fetch → blob fetch → tar extract path.
// We assert the extracted directory is non-empty rather than asserting
// helmfile.d/ (which a helm chart won't have).
func TestResolveOCI_FetchesArtifactToCacheDir(t *testing.T) {
	if _, err := exec.LookPath("oras"); err != nil {
		t.Skip("oras not on PATH; skipping OCI integration test (run on mcamp-dev-vm)")
	}

	cache := t.TempDir()
	r, err := ResolveStack(context.Background(), StackOptions{
		Source:   "oci://nvcr.io/0651155215864979/ncp-dev/helm-nvcf-nats:0.6.0",
		CacheDir: cache,
	})
	require.NoError(t, err)
	assert.Equal(t, "oci", r.Source)
	assert.Equal(t, "oci://nvcr.io/0651155215864979/ncp-dev/helm-nvcf-nats:0.6.0", r.OCIRef)
	assert.NotEmpty(t, r.Path)

	// Verify the sentinel file was written.
	assert.FileExists(t, filepath.Join(r.Path, ".extraction-complete"))

	// Second call must be a cache hit (no oras invocation needed).
	r2, err := ResolveStack(context.Background(), StackOptions{
		Source:   "oci://nvcr.io/0651155215864979/ncp-dev/helm-nvcf-nats:0.6.0",
		CacheDir: cache,
	})
	require.NoError(t, err)
	assert.Equal(t, r.Path, r2.Path, "cache hit should return same path")
}

// TestExtractTarGzDigest covers the pure-function parser with no oras dependency.
func TestExtractTarGzDigest(t *testing.T) {
	type layer struct {
		MediaType string `json:"mediaType"`
		Digest    string `json:"digest"`
	}
	type manifest struct {
		Layers []layer `json:"layers"`
	}
	makeJSON := func(layers []layer) []byte {
		b, err := json.Marshal(manifest{Layers: layers})
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		return b
	}

	tests := []struct {
		name       string
		layers     []layer
		wantDigest string
		wantErrSub string
	}{
		{
			name: "application/gzip matches",
			layers: []layer{
				{MediaType: "application/gzip", Digest: "sha256:aaa"},
			},
			wantDigest: "sha256:aaa",
		},
		{
			name: "nvcf tar+gzip mediatype matches",
			layers: []layer{
				{MediaType: "application/vnd.nvidia.nvcf.stack.v1.tar+gzip", Digest: "sha256:bbb"},
			},
			wantDigest: "sha256:bbb",
		},
		{
			name: "empty digest on matching layer returns error",
			layers: []layer{
				{MediaType: "application/gzip", Digest: ""},
			},
			wantErrSub: "empty digest",
		},
		{
			name:       "no layers returns error",
			layers:     []layer{},
			wantErrSub: "no tar.gz layer found",
		},
		{
			name: "non-matching mediatypes return error",
			layers: []layer{
				{MediaType: "application/vnd.oci.image.config.v1+json", Digest: "sha256:ccc"},
				{MediaType: "application/json", Digest: "sha256:ddd"},
			},
			wantErrSub: "no tar.gz layer found",
		},
		{
			name: "multi-layer: second matches, returns first match",
			layers: []layer{
				{MediaType: "application/vnd.oci.image.config.v1+json", Digest: "sha256:skip"},
				{MediaType: "application/gzip", Digest: "sha256:eee"},
			},
			wantDigest: "sha256:eee",
		},
		{
			name: "application/octet-stream is not matched",
			layers: []layer{
				{MediaType: "application/octet-stream", Digest: "sha256:fff"},
			},
			wantErrSub: "no tar.gz layer found",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := extractTarGzDigest(makeJSON(tc.layers))
			if tc.wantErrSub != "" {
				assert.ErrorContains(t, err, tc.wantErrSub)
				assert.Empty(t, got)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.wantDigest, got)
			}
		})
	}
}

// TestResolveGit_ClonesShallowToCache verifies that resolveGit shallow-clones
// a local repo and writes the extraction sentinel.
func TestResolveGit_ClonesShallowToCache(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not on PATH")
	}
	srcDir := t.TempDir()
	// Build a minimal stack tree + commit it so we have a local "remote".
	// Note: git does not track empty directories, so helmfile.d/ must contain a file.
	require.NoError(t, os.MkdirAll(filepath.Join(srcDir, "helmfile.d"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "helmfile.d", "values.yaml"), []byte("# stub\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "global.yaml.gotmpl"), []byte("# stub\n"), 0o644))
	for _, args := range [][]string{
		{"init", "-b", "main"},
		{"add", "."},
		{"-c", "user.email=a@b", "-c", "user.name=t", "commit", "-m", "init"},
	} {
		c := exec.Command("git", args...)
		c.Dir = srcDir
		require.NoError(t, c.Run(), "git %v", args)
	}

	cache := t.TempDir()
	r, err := ResolveStack(context.Background(), StackOptions{
		// file:// URLs dispatch to the git resolver and are cloneable locally.
		Source:   "file://" + srcDir + "@main",
		CacheDir: cache,
	})
	require.NoError(t, err)
	assert.Equal(t, "git", r.Source)
	assert.DirExists(t, filepath.Join(r.Path, "helmfile.d"))
	assert.FileExists(t, filepath.Join(r.Path, ".extraction-complete"))
}

// TestResolveStack_GitURI_DispatchesToGitResolver verifies that git@ URIs
// dispatch to resolveGit (not resolveLocal or resolveOCI).
//
// A fake git on PATH stands in for the real one. Real git would open an SSH
// connection to the host in the URI, and on a machine without that host in
// known_hosts ssh asks the host-key question on the terminal and blocks go
// test until answered. Git config from the environment can also rewrite the
// URL to HTTPS and reach the network another way. The fake records its
// arguments and fails, so no git config, git version, or network is involved.
func TestResolveStack_GitURI_DispatchesToGitResolver(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell-script fake git")
	}
	bin := t.TempDir()
	argsFile := filepath.Join(bin, "args")
	script := "#!/bin/sh\nprintf '%s\\n' \"$@\" > '" + argsFile + "'\nexit 128\n"
	require.NoError(t, os.WriteFile(filepath.Join(bin, "git"), []byte(script), 0o755))
	t.Setenv("PATH", bin)

	const uri = "git@github.com:nonexistent/nonexistent.git"
	cache := t.TempDir()
	_, err := ResolveStack(context.Background(), StackOptions{Source: uri, CacheDir: cache})
	require.Error(t, err)
	// The resolveGit clone error names the git command, so the call went
	// through the git path, not local-path Stat or OCI.
	assert.Contains(t, err.Error(), "git [clone ")

	recorded, err := os.ReadFile(argsFile)
	require.NoError(t, err, "fake git was not run")
	args := strings.Split(strings.TrimSuffix(string(recorded), "\n"), "\n")
	require.Len(t, args, 4, "git %q", args)
	assert.Equal(t, []string{"clone", "--depth=1", uri}, args[:3])
	assert.Equal(t, cache, filepath.Dir(args[3]))
}

func TestResolveOCIWithLocalCommandFixtures(t *testing.T) {
	for _, mode := range []string{"success", "manifest", "invalid", "blob", "tar", "sentinel"} {
		t.Run(mode, func(t *testing.T) {
			bin := t.TempDir()
			calls := filepath.Join(t.TempDir(), "calls")
			t.Setenv("CLI_UT_OCI_MODE", mode)
			t.Setenv("CLI_UT_OCI_CALLS", calls)
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			require.NoError(t, os.WriteFile(filepath.Join(bin, "oras"), []byte(`#!/bin/sh
echo "$1 $2" >> "$CLI_UT_OCI_CALLS"
if [ "$1" = manifest ]; then
  [ "$CLI_UT_OCI_MODE" = manifest ] && { echo manifest-failed >&2; exit 1; }
  [ "$CLI_UT_OCI_MODE" = invalid ] && { echo '{'; exit 0; }
  echo '{"layers":[{"mediaType":"application/gzip","digest":"sha256:fixture"}]}'
else
  [ "$CLI_UT_OCI_MODE" = blob ] && { echo blob-failed >&2; exit 1; }
  printf fixture > "$4"
fi
`), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(bin, "tar"), []byte(`#!/bin/sh
[ "$CLI_UT_OCI_MODE" = tar ] && { echo tar-failed >&2; exit 1; }
if [ "$CLI_UT_OCI_MODE" = sentinel ]; then
  /bin/mkdir "$4/.extraction-complete"
else
  printf fixture > "$4/extracted.txt"
fi
`), 0o755))
			ref := "oci://registry.example.test/stack:fixture"
			cache := t.TempDir()
			got, err := resolveOCI(context.Background(), ref, cache)
			if mode != "success" {
				require.Error(t, err)
				want := map[string]string{"manifest": "oras manifest fetch", "invalid": "parsing manifest", "blob": "oras blob fetch", "tar": "extracting", "sentinel": "writing extraction sentinel"}[mode]
				assert.ErrorContains(t, err, want)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "oci", got.Source)
			assert.Equal(t, ref, got.OCIRef)
			data, err := os.ReadFile(filepath.Join(got.Path, "extracted.txt"))
			require.NoError(t, err)
			assert.Equal(t, "fixture", string(data))
			first, err := os.ReadFile(calls)
			require.NoError(t, err)
			again, err := resolveOCI(context.Background(), ref, cache)
			require.NoError(t, err)
			assert.Equal(t, got, again)
			second, err := os.ReadFile(calls)
			require.NoError(t, err)
			assert.Equal(t, first, second, "cached artifacts must not be fetched again")
		})
	}
	t.Run("cache parent is a file", func(t *testing.T) {
		parent := filepath.Join(t.TempDir(), "file")
		require.NoError(t, os.WriteFile(parent, nil, 0o600))
		_, err := resolveOCI(context.Background(), "oci://fixture", parent)
		assert.ErrorContains(t, err, "creating cache dir")
	})
	t.Run("temporary directory unavailable", func(t *testing.T) {
		t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "absent"))
		_, err := resolveOCI(context.Background(), "oci://fixture", t.TempDir())
		require.Error(t, err)
	})
}

func TestResolveGitLocalCommandFailuresAndCache(t *testing.T) {
	for _, mode := range []string{"success", "clone failure", "missing content", "sentinel failure"} {
		t.Run(mode, func(t *testing.T) {
			bin := t.TempDir()
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("CLI_UT_GIT_MODE", mode)
			require.NoError(t, os.WriteFile(filepath.Join(bin, "git"), []byte(`#!/bin/sh
[ "$1" = -C ] && exit 1
[ "$CLI_UT_GIT_MODE" = "clone failure" ] && exit 1
for arg do destination="$arg"; done
/bin/mkdir -p "$destination"
if [ "$CLI_UT_GIT_MODE" != "missing content" ]; then /bin/mkdir "$destination/helmfile.d"; fi
if [ "$CLI_UT_GIT_MODE" = "sentinel failure" ]; then /bin/mkdir "$destination/.extraction-complete"; fi
`), 0o755))
			t.Setenv("XDG_CACHE_HOME", t.TempDir())
			got, err := resolveGit(context.Background(), "https://example.test/stack.git@fixture", "")
			if mode != "success" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "git", got.Source)
			cached, err := resolveGit(context.Background(), "https://example.test/stack.git@fixture", "")
			require.NoError(t, err, "an offline fetch must retain the verified cache")
			assert.Equal(t, got.Path, cached.Path)
		})
	}
}
