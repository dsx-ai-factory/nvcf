// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestUmbrellaDocsSupplementalDoesNotReplaceSelectedImage(t *testing.T) {
	selected := Artifact{ID: "cache-image", Name: "cache", Type: ArtifactTypeImage, Registry: defaultImageRegistry, Version: "1.0.0"}
	expected := &Catalog{Artifacts: []Artifact{selected}}
	candidate := &Catalog{SupplementalArtifacts: []Artifact{selected}}
	candidate.SupplementalArtifacts[0].Version = "2.0.0"
	product := &Catalog{
		SupplementalArtifacts: []Artifact{selected},
		Publications:          []Publication{{Name: selected.Name, Type: selected.Type, Registry: selected.Registry, Version: selected.Version}},
		Manifest: ManifestMetadata{Entries: []ManifestEntry{{
			ArtifactID: selected.ID, Plane: ManifestPlaneCompute, Kind: ManifestKindServiceImage, Requirement: ManifestOptional,
		}}},
	}
	allowUmbrellaDocsSupplementalImages(expected, candidate, product)
	if !reflect.DeepEqual(expected.Artifacts, []Artifact{selected}) || len(expected.SupplementalArtifacts) != 0 || len(expected.Publications) != 0 || len(expected.Manifest.Entries) != 0 {
		t.Fatal("supplemental image replaced an inventory-selected image")
	}
}

func TestUmbrellaDocsSupplementalImages(t *testing.T) {
	f := newSchema2DocsFixture(t)
	for _, change := range []string{"valid", "unknown", "stack-owned", "selected-image", "selected-pin", "repository", "registry", "publication", "classification", "missing-publication"} {
		t.Run(change, func(t *testing.T) {
			catalog, err := umbrellaDocsCatalog(f.root, f.manifest, f.data, f.inputs)
			if err != nil {
				t.Fatal(err)
			}
			image := Artifact{ID: "fixture-cache-image", Name: "fixture-cache", Type: ArtifactTypeImage, Registry: defaultImageRegistry, Version: "1.2.0"}
			entry := ManifestEntry{ArtifactID: image.ID, Plane: ManifestPlaneCompute, Kind: ManifestKindServiceImage, Requirement: ManifestOptional, Description: "Updated cache guidance."}
			publication := Publication{Name: image.Name, Type: image.Type, Registry: image.Registry, Version: image.Version}
			switch change {
			case "unknown":
				image.ID, image.Name = "unknown", "unknown"
				entry.ArtifactID, publication.Name = image.ID, image.Name
			case "stack-owned":
				image.Stacks = []string{computePlaneStackKey}
			case "selected-image":
				image.Name = catalog.Artifacts[0].Name
			case "selected-pin":
				catalog.Artifacts[0].Version = "88.0.0"
			case "repository":
				image.RepositoryName = "other-image"
			case "registry":
				image.Registry = defaultStackRegistry
			case "publication":
				publication.PublishedVersion = "other-version"
			case "classification":
				entry.Requirement = ManifestRequired
			}
			catalog.SupplementalArtifacts = append(catalog.SupplementalArtifacts, image)
			catalog.Manifest.Entries = append(catalog.Manifest.Entries, entry)
			if change != "missing-publication" {
				catalog.Publications = append(catalog.Publications, publication)
			}
			err = validateUmbrellaDocsCatalog(f.root, f.manifest, f.data, catalog, f.inputs)
			if change == "valid" {
				if err != nil {
					t.Fatal(err)
				}
				if err := ValidateCatalog(catalog); err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "immutable product catalog") {
				t.Fatalf("accepted %s or returned unexpected error: %v", change, err)
			}
		})
	}
}

func TestUmbrellaDocsRejectsIneligibleRegisteredImage(t *testing.T) {
	f := newSchema2DocsFixture(t)
	for _, change := range []string{"stack-owned", "required", "non-service", "published-version"} {
		t.Run(change, func(t *testing.T) {
			product, err := catalogAtCommit(f.root, f.inputs.ProductCommit)
			if err != nil {
				t.Fatal(err)
			}
			image := Artifact{Name: "registered-image", Type: ArtifactTypeImage, Registry: defaultImageRegistry, Version: "1.0.0"}
			entry := ManifestEntry{ArtifactID: image.Name, Plane: ManifestPlaneCompute, Kind: ManifestKindServiceImage, Requirement: ManifestOptional, Description: "Registered supplemental image."}
			publication := Publication{Name: image.Name, Type: image.Type, Registry: image.Registry, Version: image.Version}
			switch change {
			case "stack-owned":
				image.Stacks = []string{computePlaneStackKey}
			case "required":
				entry.Requirement = ManifestRequired
			case "non-service":
				entry.Kind = ManifestKindChart
			case "published-version":
				publication.PublishedVersion = "public-tag"
			}
			product.SupplementalArtifacts = append(product.SupplementalArtifacts, image)
			product.Manifest.Entries = append(product.Manifest.Entries, entry)
			product.Publications = append(product.Publications, publication)
			if err := WriteCatalog(filepath.Join(f.root, "docs/version-catalog/main.yaml"), product); err != nil {
				t.Fatal(err)
			}
			editionGit(t, f.root, "commit", "-am", change)
			inputs := f.inputs
			inputs.ProductCommit = editionGit(t, f.root, "rev-parse", "HEAD")
			candidate, err := umbrellaDocsCatalog(f.root, f.manifest, f.data, inputs)
			if err != nil {
				t.Fatal(err)
			}
			image.Version = "1.2.0"
			publication.Version = image.Version
			candidate.SupplementalArtifacts = append(candidate.SupplementalArtifacts, image)
			candidate.Manifest.Entries = append(candidate.Manifest.Entries, entry)
			candidate.Publications = append(candidate.Publications, publication)
			err = validateUmbrellaDocsCatalog(f.root, f.manifest, f.data, candidate, inputs)
			if err == nil || !strings.Contains(err.Error(), "immutable product catalog") {
				t.Fatalf("expected immutable product catalog error, got %v", err)
			}
		})
	}
}
