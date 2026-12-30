// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"path"
	"strings"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/preflightrules"
)

const umbrellaPreflightName = "upgrade-preflight.yaml"

func requiresUmbrellaPreflight(version string) bool {
	// The published 1.1.1 archive predates bundled preflight rules.
	return compareVersions(version, "1.1.1") > 0
}

// Retain exactly the bytes the shared loader validated. The reader supplies
// either committed Git blobs or files from the verified archive index.
func umbrellaPreflightFiles(version string, read func(string) ([]byte, error)) (map[string]umbrellaFile, error) {
	files := map[string]umbrellaFile{}
	collect := func(name string) ([]byte, error) {
		data, err := read(name)
		if err != nil {
			return nil, err
		}
		files[name] = umbrellaFile{data: data, mode: 0o644}
		return data, nil
	}
	root, err := collect(umbrellaPreflightName)
	if err != nil {
		return nil, err
	}
	set, err := preflightrules.LoadWithReader(umbrellaPreflightName, root, collect)
	if err != nil {
		return nil, err
	}
	if set.Target != version {
		return nil, fmt.Errorf("%s: target %q differs from umbrella version %s", umbrellaPreflightName, set.Target, version)
	}
	return files, nil
}

// Released versions use the product tag. Candidates use the checked-out
// commit, which can contain rules added after manifest.source_commit.
func umbrellaProductCommit(root, version string) (string, error) {
	ref, err := publishedUmbrellaRef(root, version)
	if err != nil {
		return "", err
	}
	if ref == "" {
		ref = "HEAD"
	}
	commit, err := gitOutput(root, "rev-parse", "--verify", ref+"^{commit}")
	if err != nil {
		return "", err
	}
	return trimOutput(commit), nil
}

func committedUmbrellaPreflight(root, version, target string) (map[string]umbrellaFile, error) {
	if !requiresUmbrellaPreflight(version) {
		return nil, nil
	}
	if !fullLowercaseCommitSHARe.MatchString(target) {
		return nil, fmt.Errorf("umbrella preflight requires a full product commit SHA")
	}
	return umbrellaPreflightFiles(version, func(name string) ([]byte, error) {
		source := path.Join(path.Dir(umbrellaManifestPath(version)), name)
		entry, err := gitOutput(root, "ls-tree", "-z", "--full-tree", target, "--", source)
		if err != nil {
			return nil, err
		}
		meta, filename, _ := strings.Cut(string(entry), "\t")
		fields := strings.Fields(meta)
		if filename != source+"\x00" || len(fields) != 3 || fields[1] != "blob" || (fields[0] != "100644" && fields[0] != "100755") {
			return nil, fmt.Errorf("umbrella preflight requires a committed regular file at %s", source)
		}
		return gitOutput(root, "cat-file", "blob", fields[2])
	})
}

func verifyUmbrellaPreflight(version string, files map[string]umbrellaFile) error {
	if !requiresUmbrellaPreflight(version) {
		return nil
	}
	rules, err := umbrellaPreflightFiles(version, func(name string) ([]byte, error) {
		file, ok := files[name]
		if !ok || file.mode != 0o644 {
			return nil, fmt.Errorf("bundle requires %s with mode 0644", name)
		}
		return file.data, nil
	})
	if err != nil {
		return err
	}
	for name := range files {
		if name == umbrellaPreflightName || strings.HasPrefix(name, "upgrade-preflight/") {
			if _, ok := rules[name]; !ok {
				return fmt.Errorf("unexpected preflight file in bundle: %s", name)
			}
		}
	}
	return nil
}
