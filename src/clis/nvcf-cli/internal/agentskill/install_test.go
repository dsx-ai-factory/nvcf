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

package agentskill

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
)

type secondManifestOpenFailure struct {
	fs.FS
	opens int
	cause error
}

func (f *secondManifestOpenFailure) Open(name string) (fs.File, error) {
	if name == "data/manifest.json" {
		f.opens++
		if f.opens == 2 {
			return nil, f.cause
		}
	}
	return f.FS.Open(name)
}

func TestInstallRejectsMissingTargets(t *testing.T) {
	if err := Install(context.Background(), nil); err == nil || !strings.Contains(err.Error(), "no target directories") {
		t.Fatalf("install error = %v", err)
	}
}

func TestInstallAndUninstallPropagateEmbeddedDataFailure(t *testing.T) {
	replaceEmbeddedSkillFS(t, FS())
	cause := errors.New("fixture embedded data unavailable")
	skillDataErr = cause
	if _, err := FS().Open("data/manifest.json"); !errors.Is(err, cause) {
		t.Fatalf("embedded FS error = %v", err)
	}
	for _, run := range []func(context.Context, []string) error{Install, Uninstall} {
		if err := run(context.Background(), []string{t.TempDir()}); !errors.Is(err, cause) {
			t.Fatalf("operation error = %v", err)
		}
	}
}

func TestInstallPreservesManifestFailureAfterSuccessfulVerification(t *testing.T) {
	cause := errors.New("fixture manifest changed after verification")
	fsys := &secondManifestOpenFailure{FS: FS(), cause: cause}
	replaceEmbeddedSkillFS(t, fsys)
	if err := Install(context.Background(), []string{t.TempDir()}); !errors.Is(err, cause) {
		t.Fatalf("install error = %v", err)
	}
	if fsys.opens != 2 {
		t.Fatalf("manifest opens = %d, want 2", fsys.opens)
	}
}

func TestUninstallReportsRemovalFailures(t *testing.T) {
	t.Run("invalid target", func(t *testing.T) {
		if err := Uninstall(context.Background(), []string{"invalid\x00target"}); err == nil || !strings.Contains(err.Error(), "uninstall") {
			t.Fatalf("uninstall error = %v", err)
		}
	})
	t.Run("nonempty marker directory", func(t *testing.T) {
		target := t.TempDir()
		marker := filepath.Join(target, manifestMarker)
		if err := os.Mkdir(marker, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(marker, "keep"), []byte("fixture"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := Uninstall(context.Background(), []string{target}); err == nil || !strings.Contains(err.Error(), "remove") {
			t.Fatalf("uninstall error = %v", err)
		}
		if _, err := os.Stat(filepath.Join(marker, "keep")); err != nil {
			t.Fatalf("marker contents changed: %v", err)
		}
	})
}

func TestSkillNamesIgnoreEntriesWithoutDirectory(t *testing.T) {
	got := SkillNames(&Manifest{Files: []ManifestFile{{Path: "SKILL.md"}, {Path: "/missing-name"}, {Path: "z-skill/SKILL.md"}, {Path: "a-skill/SKILL.md"}}})
	if len(got) != 2 || got[0] != "a-skill" || got[1] != "z-skill" {
		t.Fatalf("skill names = %v", got)
	}
}

func TestInstall_WritesPublicUserSkills(t *testing.T) {
	tmpDir := t.TempDir()
	ctx := context.Background()

	if err := Install(ctx, []string{tmpDir}); err != nil {
		t.Fatalf("Install: %v", err)
	}

	m, err := LoadManifest(FS())
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}

	// Count files: managed manifest marker + TotalFiles manifest entries + version marker.
	wantCount := 1 + m.TotalFiles + 1
	var got int
	err = filepath.Walk(tmpDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			got++
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Walk: %v", err)
	}
	if got != wantCount {
		t.Errorf("file count = %d, want %d", got, wantCount)
	}

	// Spot-check public user skills exist and content matches embedded.
	skillPath := filepath.Join(tmpDir, "nvcf-self-managed-cli", "SKILL.md")
	diskContent, err := os.ReadFile(skillPath)
	if err != nil {
		t.Fatalf("read SKILL.md: %v", err)
	}
	embeddedContent, err := fs.ReadFile(FS(), "data/nvcf-self-managed-cli/SKILL.md")
	if err != nil {
		t.Fatalf("read embedded SKILL.md: %v", err)
	}
	if !bytes.Equal(diskContent, embeddedContent) {
		t.Error("SKILL.md content mismatch between installed and embedded")
	}

	installSkillPath := filepath.Join(tmpDir, "nvcf-self-managed-installation", "SKILL.md")
	if _, err := os.Stat(installSkillPath); err != nil {
		t.Errorf("expected nvcf-self-managed-installation/SKILL.md to exist: %v", err)
	}

	// Spot-check a prompts file exists.
	promptsFile := filepath.Join(tmpDir, "nvcf-self-managed-cli", "prompts", "install-from-scratch.md")
	if _, err := os.Stat(promptsFile); err != nil {
		t.Errorf("expected prompts/install-from-scratch.md to exist: %v", err)
	}

	// Check version marker exists.
	versionPath := filepath.Join(tmpDir, ".nvcf-cli-public-skills.version")
	if _, err := os.Stat(versionPath); err != nil {
		t.Errorf("expected .version file: %v", err)
	}
}

func TestInstall_Idempotent(t *testing.T) {
	tmpDir := t.TempDir()
	ctx := context.Background()

	if err := Install(ctx, []string{tmpDir}); err != nil {
		t.Fatalf("Install (first): %v", err)
	}
	if err := Install(ctx, []string{tmpDir}); err != nil {
		t.Fatalf("Install (second): %v", err)
	}

	// Count files after second run — should be the same as after first.
	m, err := LoadManifest(FS())
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	wantCount := 1 + m.TotalFiles + 1
	var got int
	_ = filepath.Walk(tmpDir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			got++
		}
		return nil
	})
	if got != wantCount {
		t.Errorf("after second install, file count = %d, want %d", got, wantCount)
	}
}

// TestInstall_RefusesOnCorruptManifest covers Verify independently in
// manifest_test.go; Install's call to Verify is a thin pass-through. Adding a
// package-level FS override would add unnecessary complexity because
// manifest_test.go already exercises every corruption path.

func TestUninstall_RemovesAll(t *testing.T) {
	tmpDir := t.TempDir()
	ctx := context.Background()
	unrelated := filepath.Join(tmpDir, "unrelated-skill")
	if err := os.MkdirAll(unrelated, 0o755); err != nil {
		t.Fatalf("mkdir unrelated: %v", err)
	}

	if err := Install(ctx, []string{tmpDir}); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if err := Uninstall(ctx, []string{tmpDir}); err != nil {
		t.Fatalf("Uninstall: %v", err)
	}
	if _, err := os.Stat(filepath.Join(tmpDir, "nvcf-self-managed-cli")); !os.IsNotExist(err) {
		t.Errorf("expected nvcf-self-managed-cli to be removed after Uninstall, got: %v", err)
	}
	if _, err := os.Stat(filepath.Join(tmpDir, "nvcf-self-managed-installation")); !os.IsNotExist(err) {
		t.Errorf("expected nvcf-self-managed-installation to be removed after Uninstall, got: %v", err)
	}
	if _, err := os.Stat(unrelated); err != nil {
		t.Errorf("expected unrelated skill to remain after Uninstall, got: %v", err)
	}
}

func TestUninstall_Idempotent(t *testing.T) {
	ctx := context.Background()
	// Uninstall a path that was never created.
	never := filepath.Join(t.TempDir(), "never-existed")
	if err := Uninstall(ctx, []string{never}); err != nil {
		t.Fatalf("Uninstall on missing path: %v", err)
	}
}

func TestInstall_MultipleTargets(t *testing.T) {
	dir1 := t.TempDir()
	dir2 := t.TempDir()
	ctx := context.Background()

	if err := Install(ctx, []string{dir1, dir2}); err != nil {
		t.Fatalf("Install: %v", err)
	}

	// Both dirs should have the same public CLI skill content.
	content1, err := os.ReadFile(filepath.Join(dir1, "nvcf-self-managed-cli", "SKILL.md"))
	if err != nil {
		t.Fatalf("read dir1/SKILL.md: %v", err)
	}
	content2, err := os.ReadFile(filepath.Join(dir2, "nvcf-self-managed-cli", "SKILL.md"))
	if err != nil {
		t.Fatalf("read dir2/SKILL.md: %v", err)
	}
	if !bytes.Equal(content1, content2) {
		t.Error("SKILL.md content differs between the two target directories")
	}

	// Both dirs should have the version marker.
	for _, dir := range []string{dir1, dir2} {
		vp := filepath.Join(dir, ".nvcf-cli-public-skills.version")
		if _, err := os.Stat(vp); err != nil {
			t.Errorf("expected .version in %s: %v", dir, err)
		}
	}
}
func TestSkillInstallIntoReportsLocalFilesystemFailures(t *testing.T) {
	for _, mode := range []string{"target", "missing data", "parent", "destination", "missing manifest", "manifest destination", "version destination"} {
		t.Run(mode, func(t *testing.T) {
			target := filepath.Join(t.TempDir(), "target")
			manifest := &Manifest{SchemaVersion: 1, TotalFiles: 1, Files: []ManifestFile{{Path: "fixture/SKILL.md"}}}
			files := fstest.MapFS{"data/fixture/SKILL.md": &fstest.MapFile{Data: []byte("fixture")}, "data/manifest.json": &fstest.MapFile{Data: []byte(`{"schemaVersion":1,"totalFiles":0}`)}}
			if mode == "target" {
				if err := os.WriteFile(target, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			} else if err := os.MkdirAll(target, 0o700); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "missing data":
				delete(files, "data/fixture/SKILL.md")
			case "parent":
				if err := os.WriteFile(filepath.Join(target, "fixture"), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			case "destination":
				if err := os.MkdirAll(filepath.Join(target, "fixture", "SKILL.md"), 0o700); err != nil {
					t.Fatal(err)
				}
			case "missing manifest":
				delete(files, "data/manifest.json")
			case "manifest destination":
				if err := os.Mkdir(filepath.Join(target, manifestMarker), 0o700); err != nil {
					t.Fatal(err)
				}
			case "version destination":
				if err := os.Mkdir(filepath.Join(target, versionMarker), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			if err := installInto(context.Background(), files, target, manifest); err == nil {
				t.Fatal("invalid installation destination was accepted")
			}
		})
	}
	parent := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(parent, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Install(context.Background(), []string{parent}); err == nil {
		t.Fatal("install must return destination failures")
	}
}
