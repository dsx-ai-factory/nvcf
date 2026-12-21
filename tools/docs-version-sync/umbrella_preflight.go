// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"fmt"
	"io"
	"path"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

const umbrellaPreflightName = "upgrade-preflight.yaml"

var umbrellaPreflightPath = regexp.MustCompile(`^upgrade-preflight/from-[a-zA-Z0-9][a-zA-Z0-9._+-]*\.yaml$`)

func requiresUmbrellaPreflight(version string) bool {
	// The published 1.1.1 archive predates bundled preflight rules.
	return compareVersions(version, "1.1.1") > 0
}

// The CLI owns check semantics. Assembly and offline verification need only
// the target and the set of files the CLI will open relative to the index.
func umbrellaPreflightFiles(version string, read func(string) ([]byte, error)) (map[string]umbrellaFile, error) {
	files := map[string]umbrellaFile{}
	load := func(name string) ([]string, error) {
		data, err := read(name)
		if err != nil {
			return nil, err
		}
		var header struct {
			SchemaVersion int                  `yaml:"schema_version"`
			Target        string               `yaml:"target"`
			Paths         []string             `yaml:"paths"`
			Fields        map[string]yaml.Node `yaml:",inline"`
		}
		decoder := yaml.NewDecoder(bytes.NewReader(data))
		if err := decoder.Decode(&header); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		if decoder.Decode(new(yaml.Node)) != io.EOF {
			return nil, fmt.Errorf("%s: expected one YAML document", name)
		}
		if header.Target != version {
			return nil, fmt.Errorf("%s: target %q differs from umbrella version %s", name, header.Target, version)
		}
		switch header.SchemaVersion {
		case 1:
			if header.Paths != nil {
				return nil, fmt.Errorf("%s: only a schema 2 index can list paths", name)
			}
		case 2:
			if name != umbrellaPreflightName {
				return nil, fmt.Errorf("%s: nested preflight indexes are not supported", name)
			}
			if len(header.Paths) == 0 {
				return nil, fmt.Errorf("%s: schema 2 index requires nonempty paths", name)
			}
			for field := range header.Fields {
				return nil, fmt.Errorf("%s: unknown schema 2 index field %q", name, field)
			}
		default:
			return nil, fmt.Errorf("%s: unsupported schema_version %d", name, header.SchemaVersion)
		}
		files[name] = umbrellaFile{data: data, mode: 0o644}
		return header.Paths, nil
	}
	paths, err := load(umbrellaPreflightName)
	if err != nil {
		return nil, err
	}
	for _, name := range paths {
		if !umbrellaPreflightPath.MatchString(name) {
			return nil, fmt.Errorf("%s: expected upgrade-preflight/from-<source>.yaml, got %q", umbrellaPreflightName, name)
		}
		if _, exists := files[name]; exists {
			return nil, fmt.Errorf("%s: duplicate path %s", umbrellaPreflightName, name)
		}
		if _, err := load(name); err != nil {
			return nil, err
		}
	}
	return files, nil
}

func committedUmbrellaPreflight(root, version, target string) (map[string]umbrellaFile, error) {
	if !requiresUmbrellaPreflight(version) {
		return nil, nil
	}
	// Candidate CI stages the manifest outside the checkout. Read the rules
	// from the product commit, which can be newer than manifest.source_commit.
	if target == "" {
		ref, err := publishedUmbrellaRef(root, version)
		if err != nil {
			return nil, err
		}
		if ref == "" {
			ref = "HEAD"
		}
		commit, err := gitOutput(root, "rev-parse", "--verify", ref+"^{commit}")
		if err != nil {
			return nil, err
		}
		target = trimOutput(commit)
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
