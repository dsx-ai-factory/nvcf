// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import "reflect"

// allowUmbrellaDocsSupplementalImages permits reviewed additions of optional
// images registered with the product but absent from its selected inventories.
// Only their independently published versions may differ from product metadata.
func allowUmbrellaDocsSupplementalImages(expected, candidate, product *Catalog) {
	selected := map[string]bool{}
	for _, artifact := range append(append([]Artifact{}, expected.Artifacts...), expected.SupplementalArtifacts...) {
		selected[artifactNameAndTypeKey(artifact)] = true
	}
	for _, image := range candidate.SupplementalArtifacts {
		if image.Type != ArtifactTypeImage || selected[artifactNameAndTypeKey(image)] {
			continue
		}
		for _, registered := range product.SupplementalArtifacts {
			if registered.Type != ArtifactTypeImage || len(registered.Stacks) != 0 || registered.catalogKey() != image.catalogKey() {
				continue
			}
			publication, published := product.publicationFor(registered)
			registered.Version = image.Version
			if !published || publication.PublishedVersion != "" || !reflect.DeepEqual(registered, image) {
				continue
			}
			for _, entry := range product.Manifest.Entries {
				if entry.ArtifactID != image.catalogKey() || entry.Kind != ManifestKindServiceImage || entry.Requirement != ManifestOptional {
					continue
				}
				publication.Version = image.Version
				expected.SupplementalArtifacts = append(expected.SupplementalArtifacts, image)
				expected.Publications = append(expected.Publications, publication)
				expected.Manifest.Entries = append(expected.Manifest.Entries, entry)
			}
		}
	}
}
