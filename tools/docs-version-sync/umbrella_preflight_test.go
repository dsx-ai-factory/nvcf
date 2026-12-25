// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const preflightTestIndex = `schema_version: 2
target: "1.1.2"
paths:
  - upgrade-preflight/from-1.0.4.yaml
  - upgrade-preflight/from-1.1.0.yaml
`

func preflightTestRule(source string) string {
	return fmt.Sprintf(`schema_version: 1
target: "1.1.2"
rule_version: "fixture-%[1]s"
guide: upgrade.md
sources: [{umbrella: "%[1]s", control_plane: "stack-%[1]s", nvca_operator_chart: "1"}]
default_advice: Check the source version.
checks:
  installed-version: {guide: receipt, remedy: Check the source version.}
`, source)
}

func TestUmbrellaPreflightBundle(t *testing.T) {
	fixture := umbrellaBundleFixture(t)
	if err := runUmbrella(fixture.releaseLocalArgs()[1:]); err != nil {
		t.Fatal(err)
	}
	manifest, _, err := loadUmbrellaManifest(fixture.manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	assemble := func() (*umbrellaReleaseAssets, string) {
		t.Helper()
		data, err := marshalUmbrellaManifest(manifest)
		if err != nil {
			t.Fatal(err)
		}
		out := filepath.Join(t.TempDir(), "assets")
		if err := assembleUmbrellaBundle(fixture.root, fixture.inventories, out, manifest, data, nil); err != nil {
			t.Fatal(err)
		}
		release, err := readUmbrellaReleaseAssets(out)
		if err != nil {
			t.Fatal(err)
		}
		return release, out
	}

	manifest.Version = "1.1.1"
	legacy, _ := assemble()
	if _, ok := legacy.files[umbrellaPreflightName]; ok {
		t.Fatal("changed the layout of the published 1.1.1 bundle")
	}
	manifest.Version = "1.1.1+build.1"
	withMetadata, _ := assemble()
	if _, ok := withMetadata.files[umbrellaPreflightName]; ok {
		t.Fatal("build metadata changed the preflight cutoff")
	}
	manifest.Version = "1.1.2+build.1"
	metadata, err := marshalUmbrellaManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := verifyUmbrellaPreflight(manifest.Version, nil); err == nil || !strings.Contains(err.Error(), umbrellaPreflightName) {
		t.Fatalf("missing rules for %s: %v", manifest.Version, err)
	}
	if _, _, err := umbrellaBundleFiles(fixture.root, fixture.inventories, manifest, metadata); err == nil || !strings.Contains(err.Error(), umbrellaPreflightName) {
		t.Fatalf("assembled %s without committed rules: %v", manifest.Version, err)
	}

	manifest.Version = "1.1.2"
	data, err := marshalUmbrellaManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(fixture.root, "deploy/releases", manifest.Version)
	writeFile(t, filepath.Join(dir, "manifest.json"), string(data))
	writeFile(t, filepath.Join(dir, "notes.md"), "Fixture release.\n")
	const first = "upgrade-preflight/from-1.0.4.yaml"
	const second = "upgrade-preflight/from-1.1.0.yaml"
	expected := map[string]string{
		umbrellaPreflightName: preflightTestIndex,
		first:                 preflightTestRule("1.0.4"),
		second:                preflightTestRule("1.1.0"),
	}
	for name, content := range expected {
		writeFile(t, filepath.Join(dir, name), content)
	}
	const unlisted = "upgrade-preflight/from-unreviewed.yaml"
	writeFile(t, filepath.Join(dir, unlisted), "not an indexed rule\n")
	editionGit(t, fixture.root, "add", ".")
	editionGit(t, fixture.root, "commit", "-m", "review product rules")
	target := editionGit(t, fixture.root, "rev-parse", "HEAD")
	if _, err := committedUmbrellaPreflight(fixture.root, manifest.Version, ""); err == nil || !strings.Contains(err.Error(), "product commit") {
		t.Fatalf("expected explicit product commit, got %v", err)
	}
	release, out := assemble()
	var index umbrellaFileIndex
	if err := json.Unmarshal(release.files["bundle-files.json"].data, &index); err != nil {
		t.Fatal(err)
	}
	for name, content := range expected {
		want := umbrellaFileReceipt{Mode: 0o644, SHA256: umbrellaDigest([]byte(content))}
		if string(release.files[name].data) != content || index.Files[name] != want {
			t.Fatalf("incorrect contents or file index for %s", name)
		}
		if _, ok := release.assets[name]; ok {
			t.Fatalf("unexpected standalone asset %s", name)
		}
	}
	if _, ok := release.files[unlisted]; ok {
		t.Fatal("included unlisted rules")
	}
	bundle := umbrellaBundleName(manifest.Version)
	writeFile(t, filepath.Join(dir, second), "# unreviewed\n"+expected[second])
	repeated, _ := assemble()
	if !bytes.Equal(release.assets[bundle], repeated.assets[bundle]) {
		t.Fatal("the worktree affected the bundle")
	}

	publish := func(commit string) error {
		return runUmbrellaPublish([]string{"--repo", fixture.root, "--target", commit, "--assets", out})
	}
	editionGit(t, fixture.root, "commit", "-am", "change one indexed rule")
	if err := publish(target); err != nil {
		t.Fatal(err)
	}
	if err := publish(editionGit(t, fixture.root, "rev-parse", "HEAD")); err == nil || !strings.Contains(err.Error(), second) {
		t.Fatalf("expected a release target mismatch for %s, got %v", second, err)
	}
	// An incomplete rule must fail before the publisher compares the bytes.
	writeFile(t, filepath.Join(dir, second), incompletePreflightRule)
	editionGit(t, fixture.root, "commit", "-am", "omit required fields")
	if err := publish(editionGit(t, fixture.root, "rev-parse", "HEAD")); err == nil || !strings.Contains(err.Error(), "rule_version") {
		t.Fatalf("expected invalid committed rule, got %v", err)
	}
	editionGit(t, fixture.root, "tag", umbrellaTag(manifest.Version), target)
	tagged, _ := assemble()
	if !bytes.Equal(release.assets[bundle], tagged.assets[bundle]) {
		t.Fatal("reassembly did not use the published rules")
	}

	for _, name := range []string{umbrellaPreflightName, first} {
		t.Run("changed "+name, func(t *testing.T) {
			files := maps.Clone(release.files)
			files[name] = umbrellaFile{data: []byte("# modified\n" + expected[name]), mode: 0o644}
			verifyBrokenPreflight(t, files, data, name)
		})
		t.Run("omitted "+name, func(t *testing.T) {
			files := maps.Clone(release.files)
			delete(files, name)
			// Even a new, internally consistent index cannot omit required rules.
			delete(files, "bundle-files.json")
			if err := addUmbrellaFileIndex(files, manifest, data); err != nil {
				t.Fatal(err)
			}
			verifyBrokenPreflight(t, files, data, name)
		})
	}
	t.Run("CLI", func(t *testing.T) {
		testBundledPreflightCLI(t, filepath.Join(out, bundle), index)
	})
}

func verifyBrokenPreflight(t *testing.T, files map[string]umbrellaFile, manifest []byte, name string) {
	t.Helper()
	broken, err := archiveUmbrellaFiles(files)
	if err != nil {
		t.Fatal(err)
	}
	if err := verifyUmbrellaArchive(broken, manifest, umbrellaDigest(broken)); err == nil || !strings.Contains(err.Error(), name) {
		t.Fatalf("expected verification failure for %s, got %v", name, err)
	}
}

const incompletePreflightRule = "schema_version: 1\ntarget: '1.1.2'\n"

func TestUmbrellaPreflightInputs(t *testing.T) {
	const name = "upgrade-preflight/from-1.0.4.yaml"
	const index = "schema_version: 2\ntarget: '1.1.2'\npaths: [" + name + "]\n"
	rule := preflightTestRule("1.0.4")
	for _, tc := range []struct{ test, root, child, want string }{
		{"standalone", rule, "", ""},
		{"incomplete root", incompletePreflightRule, "", "rule_version"},
		{"incomplete child", index, incompletePreflightRule, "rule_version"},
		{"bad trailing YAML", rule + "---\nbad: [\n", "", "yaml: line"},
		{"invalid location", index, rule + "locations: {unknown: {}}\n", "field unknown"},
		{"missing root", "", "", umbrellaPreflightName},
		{"wrong target", strings.Replace(rule, "1.1.2", "1.1.3", 1), "", "target"},
		{"unknown schema", "schema_version: 3\ntarget: '1.1.2'", "", "schema_version"},
		{"multiple documents", rule + "---\n{}\n", "", "one YAML document"},
		{"empty index", strings.Replace(index, name, "", 1), "", "requires target and paths"},
		{"unknown index field", index + "typo: 1\n", "", "typo"},
		{"duplicate", strings.Replace(index, name, name+", "+name, 1), rule, "duplicate"},
		{"traversal", strings.Replace(index, name, "../notes.md", 1), "", "expected upgrade-preflight"},
		{"absolute", strings.Replace(index, name, "/"+name, 1), "", "expected upgrade-preflight"},
		{"missing child", index, "", name},
		{"nested index", index, index, "nested"},
		{"wrong child target", index, strings.Replace(rule, "1.1.2", "1.1.3", 1), "target"},
	} {
		t.Run(tc.test, func(t *testing.T) {
			files := map[string]umbrellaFile{}
			for path, content := range map[string]string{umbrellaPreflightName: tc.root, name: tc.child} {
				if content != "" {
					files[path] = umbrellaFile{data: []byte(content), mode: 0o644}
				}
			}
			err := verifyUmbrellaPreflight("1.1.2", files)
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
		})
	}
	root := initTestGitRepo(t)
	dir := filepath.Join(root, "deploy/releases/1.1.2")
	writeFile(t, filepath.Join(dir, umbrellaPreflightName), index)
	writeFile(t, filepath.Join(dir, "upgrade-preflight/real.yaml"), rule)
	if err := os.Symlink("real.yaml", filepath.Join(dir, name)); err != nil {
		t.Fatal(err)
	}
	editionGit(t, root, "add", ".")
	editionGit(t, root, "commit", "-m", "link rule")
	commit := editionGit(t, root, "rev-parse", "HEAD")
	if _, err := committedUmbrellaPreflight(root, "1.1.2", commit); err == nil || !strings.Contains(err.Error(), "regular file") {
		t.Fatalf("expected rejection of symlink, got %v", err)
	}
}

// Exercise the independently released CLI against the extracted archive.
// The only configured check reads the upgrade receipt from a local server.
func testBundledPreflightCLI(t *testing.T, archive string, index umbrellaFileIndex) {
	cli := os.Getenv("NVCF_CLI")
	if cli == "" {
		t.Skip("set NVCF_CLI to a preflight-capable nvcf-cli binary")
	}
	dir := t.TempDir()
	if out, err := exec.Command("tar", "-xzf", archive, "-C", dir).CombinedOutput(); err != nil {
		t.Fatalf("extract: %v\n%s", err, out)
	}
	for _, source := range []string{"1.0.4", "1.1.0"} {
		t.Run(source, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.URL.Path != "/api/v1/namespaces/nvcf/configmaps/nvcf-upgrade-receipt" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
					return
				}
				fmt.Fprintf(w, `{"data":{"installed_stack_version":"stack-%s"}}`, source)
			}))
			defer server.Close()
			home := t.TempDir()
			config := filepath.Join(home, "kubeconfig")
			writeFile(t, config, fmt.Sprintf(`apiVersion: v1
kind: Config
clusters: [{name: test, cluster: {server: "%s"}}]
contexts: [{name: test, context: {cluster: test, user: test}}]
current-context: test
users: [{name: test, user: {}}]
`, server.URL))
			report := filepath.Join(home, "report.json")
			command := exec.Command(cli, "self-hosted", "upgrade", "preflight", "--release-dir", dir,
				"--env", "prd", "--non-interactive", "--report", report)
			command.Env = []string{"HOME=" + home, "CONTROL_KUBECONFIG=" + config, "KUBECONFIG=" + config}
			if output, err := command.CombinedOutput(); err != nil {
				t.Fatalf("preflight: %v\n%s", err, output)
			}
			data, err := os.ReadFile(report)
			if err != nil {
				t.Fatal(err)
			}
			var got struct {
				Override    *bool  `json:"rules_override"`
				IndexPath   string `json:"rules_index_path"`
				IndexDigest string `json:"rules_index_digest"`
				Path        string `json:"rules_path"`
				Digest      string `json:"rules_digest"`
				RuleVersion string `json:"rule_version"`
			}
			if err := json.Unmarshal(data, &got); err != nil {
				t.Fatal(err)
			}
			name := "upgrade-preflight/from-" + source + ".yaml"
			if got.Override == nil || *got.Override || got.RuleVersion != "fixture-"+source ||
				got.IndexPath != filepath.Join(dir, umbrellaPreflightName) || got.IndexDigest != index.Files[umbrellaPreflightName].SHA256 ||
				got.Path != filepath.Join(dir, name) || got.Digest != index.Files[name].SHA256 {
				t.Fatalf("unexpected rules selection: %s", data)
			}
		})
	}
}
