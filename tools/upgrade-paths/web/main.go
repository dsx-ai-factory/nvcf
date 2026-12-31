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

// Command web adds the browser planner to a disposable Fern build directory.
package main

import (
	"bytes"
	"compress/gzip"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"
)

//go:embed UpgradePlanner.tsx
var component string

//go:embed planner.css
var styles string

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: web STAGED_SITE WASM_DIRECTORY")
		os.Exit(2)
	}
	if err := stage(os.Args[1], os.Args[2]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

const notes = "docs/overview/release-notes/"
const componentPath = notes + "UpgradePlanner.tsx"

func guideSlugs(nav []byte) (map[string]string, error) {
	var navigation struct {
		Navigation []struct {
			Tab    string
			Layout []struct {
				Section  string
				Contents []struct{ Path, Slug string }
			}
		}
	}
	if err := yaml.Unmarshal(nav, &navigation); err != nil {
		return nil, err
	}
	slugs := map[string]string{}
	for _, tab := range navigation.Navigation {
		if tab.Tab != "release-notes" {
			continue
		}
		for _, section := range tab.Layout {
			if section.Section != "Upgrade Notes" {
				continue
			}
			for _, entry := range section.Contents {
				if strings.HasPrefix(entry.Path, "../"+notes) && entry.Slug != "" {
					slugs["./"+path.Base(entry.Path)] = entry.Slug
				}
			}
		}
	}
	return slugs, nil
}

func stage(site, assets string) error {
	root, err := os.OpenRoot(site)
	if err != nil {
		return err
	}
	defer root.Close()
	if _, err := root.Stat("docs-build-receipt.json"); err != nil {
		return fmt.Errorf("expected a staged Fern site: %w", err)
	}
	config, err := root.ReadFile("fern/docs.yml")
	if err != nil {
		return err
	}
	type edition struct{ Slug, Path string }
	var siteConfig struct{ Versions []edition }
	if err := yaml.Unmarshal(config, &siteConfig); err != nil {
		return err
	}
	// A prepared release can also have a local navigation.yml.
	if !slices.Contains(siteConfig.Versions, edition{"dev", "navigation.yml"}) {
		return fmt.Errorf("expected a local Development edition")
	}
	page, err := root.ReadFile(notes + "upgrade-planner.mdx")
	if err != nil {
		return err
	}
	if !bytes.Contains(page, []byte(`import { UpgradePlanner } from "./UpgradePlanner"`)) ||
		!bytes.Contains(page, []byte("<UpgradePlanner />")) {
		return fmt.Errorf("missing UpgradePlanner component in the Development page")
	}
	nav, err := root.ReadFile("fern/navigation.yml")
	if err != nil {
		return err
	}
	slugs, err := guideSlugs(nav)
	if err != nil {
		return err
	}
	if slugs["./upgrade-paths.md"] != "upgrade-paths" {
		return fmt.Errorf("missing Development Upgrade Paths navigation")
	}
	plans, err := root.ReadFile(notes + "upgrade-plans.json")
	if err != nil {
		return err
	}
	var results []struct {
		Legs []struct{ Procedure, Evidence string }
	}
	if err := json.Unmarshal(plans, &results); err != nil {
		return err
	}
	for _, result := range results {
		for _, leg := range result.Legs {
			for _, link := range []string{leg.Procedure, leg.Evidence} {
				file, _, _ := strings.Cut(link, "#")
				if strings.HasPrefix(file, "./") && slugs[file] == "" {
					return fmt.Errorf("no Fern page for %s", link)
				}
			}
		}
	}
	source, err := bundle(assets, slugs)
	if err != nil {
		return err
	}
	// The page is outside fern/, where Fern cannot resolve @/components.
	// Put the component beside the page and register only the generated file.
	for _, edit := range []struct{ name, anchor, insert string }{
		{"fern/docs.yml", "title: NVIDIA Cloud Functions\n", "\nexperimental:\n  mdx-components:\n    - ../" + componentPath + "\n"},
		{"fern/navigation.yml", "      slug: upgrade-paths\n", "    - page: Upgrade Planner\n      path: ../" + notes + "upgrade-planner.mdx\n      slug: upgrade-planner\n"},
		{notes + "upgrade-paths.md", "# Upgrade Paths\n", "\n[Plan an upgrade in your browser](./upgrade-planner.mdx).\n"},
		{"docs/overview/cli.md", "## Plan an upgrade offline\n", "\nYou can also use the [Web planner](./release-notes/upgrade-planner.mdx).\n"},
	} {
		data, err := root.ReadFile(edit.name)
		if err != nil {
			return err
		}
		if bytes.Count(data, []byte(edit.anchor)) != 1 || bytes.Contains(data, []byte(edit.insert)) {
			return fmt.Errorf("unexpected planner insertion point in %s", edit.name)
		}
		data = bytes.Replace(data, []byte(edit.anchor), []byte(edit.anchor+edit.insert), 1)
		if err := root.WriteFile(edit.name, data, 0644); err != nil {
			return err
		}
	}
	return root.WriteFile(componentPath, []byte(source), 0644)
}

// Package the module and its matching Go runtime with the component. Fern
// can serve file attachments from a separate origin, so avoid attachment URLs.
func bundle(dir string, slugs map[string]string) (string, error) {
	wasm, err := os.ReadFile(filepath.Join(dir, "planner.wasm"))
	if err != nil {
		return "", err
	}
	runtime, err := os.ReadFile(filepath.Join(dir, "wasm_exec.js"))
	if err != nil {
		return "", err
	}
	license, err := os.ReadFile(filepath.Join(dir, "LICENSE"))
	if err != nil {
		return "", err
	}
	var buf bytes.Buffer
	zip := gzip.NewWriter(&buf)
	if _, err := zip.Write(wasm); err != nil {
		return "", err
	}
	if err := zip.Close(); err != nil {
		return "", err
	}
	pages, err := json.Marshal(slugs)
	if err != nil {
		return "", err
	}
	return strings.NewReplacer(
		// Hosted previews can omit site-wide custom CSS.
		`"PLANNER_CSS"`, strconv.Quote(styles),
		"/* GO_RUNTIME */", "/*!\n"+string(license)+"*/\n"+string(runtime),
		"WASM_GZIP", base64.StdEncoding.EncodeToString(buf.Bytes()),
		"{/* GUIDE_SLUGS */}", string(pages),
	).Replace(component), nil
}
