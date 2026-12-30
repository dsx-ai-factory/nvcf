// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestResolvedInventoryFindsNVCACollectorImages(t *testing.T) {
	byooImage := "mirror.example.com/team/byoo-otel-collector:fixture"
	collectorImage := "mirror.example.com/team/nvcf-otel-collector:fixture"
	overrides, err := json.Marshal(map[string]string{
		"BYOO_OTEL_COLLECTOR_CONTAINER": byooImage,
		"UNRELATED":                     "not-an-image",
	})
	if err != nil {
		t.Fatal(err)
	}
	encoded := base64.StdEncoding.EncodeToString(overrides)
	for _, flag := range []string{"--function-env-overrides-b64", "--task-env-overrides-b64"} {
		t.Run(flag, func(t *testing.T) {
			inputs := resolvedInventoryTestInputs(t)
			inputs[1].ManifestByRelease["resource-config"] = []byte(fmt.Sprintf(`
apiVersion: apps/v1
kind: Deployment
spec:
  template:
    spec:
      containers:
        - name: nvca-operator
          image: registry.example.com/operator:fixture
          env:
            - name: OTEL_COLLECTOR_ENABLED
              value: "false"
            - name: OTEL_COLLECTOR_IMAGE_REPO
              value: mirror.example.com/team/nvcf-otel-collector
            - name: OTEL_COLLECTOR_IMAGE_TAG
              value: fixture
          args:
            - %s
            - %s
            - %s
            - %s
`, flag, encoded, flag, encoded))
			inventory, err := generateResolvedStackInventory(resolvedInventoryTestSource(), inputs)
			if err != nil {
				t.Fatal(err)
			}
			byoo := findResolvedInventoryArtifact(t, inventory, "container-image", byooImage)
			collector := findResolvedInventoryArtifact(t, inventory, "container-image", collectorImage)
			if len(byoo.Sources) != 1 || byoo.Sources[0].Requirement != ManifestRequired {
				t.Fatalf("BYOO workload image must be deduplicated and required: %+v", byoo)
			}
			if len(collector.Sources) != 1 || collector.Sources[0].Requirement != ManifestOptional {
				t.Fatalf("ordinary collector must remain optional: %+v", collector)
			}
		})
	}
}

// TestResolvedInventoryIncludesInjectedAgentImages keeps controller-selected
// agent images visible even when they differ from the injector container.
func TestResolvedInventoryIncludesInjectedAgentImages(t *testing.T) {
	inputs := resolvedInventoryTestInputs(t)
	inputs[1].ManifestByRelease["resource-config"] = []byte(`
apiVersion: apps/v1
kind: Deployment
spec:
  template:
    spec:
      containers:
        - name: injector
          image: registry.example.com/injector:fixture
          env:
            - name: AGENT_INJECT_VAULT_IMAGE
              value: mirror.example.com/agent:fixture
`)
	inventory, err := generateResolvedStackInventory(resolvedInventoryTestSource(), inputs)
	if err != nil {
		t.Fatal(err)
	}
	findResolvedInventoryArtifact(t, inventory, "container-image", "registry.example.com/injector:fixture")
	agent := findResolvedInventoryArtifact(t, inventory, "container-image", "mirror.example.com/agent:fixture")
	if len(agent.Sources) != 1 || agent.Sources[0].Requirement != ManifestOptional {
		t.Fatalf("injected-only image must retain its indirect requirement: %+v", agent)
	}
}

// TestResolvedAgentEnvironmentPreservesDirectImageRequirement ensures an
// injected reference cannot weaken an existing Pod image requirement.
func TestResolvedAgentEnvironmentPreservesDirectImageRequirement(t *testing.T) {
	reference := "registry.example.com/agent:fixture"
	environment := "env: [{name: AGENT_INJECT_VAULT_IMAGE, value: " + reference + "}]\n"
	direct := "image: " + reference + "\n"
	for _, manifest := range []string{direct + environment, environment + direct} {
		images, err := extractResolvedImages([]byte(manifest))
		if err != nil {
			t.Fatal(err)
		}
		if len(images) != 1 || images[0].Indirect {
			t.Fatalf("direct image requirement was lost: %+v", images)
		}
	}
}

// TestResolvedAgentEnvironmentRejectsIncompleteImages prevents unresolved agent
// settings from entering a published inventory as usable image references.
func TestResolvedAgentEnvironmentRejectsIncompleteImages(t *testing.T) {
	for _, reference := range []string{"", "missing-tag", "${REGISTRY}/agent:fixture"} {
		manifest := fmt.Sprintf("env: [{name: AGENT_INJECT_VAULT_IMAGE, value: %q}]\n", reference)
		_, err := extractResolvedImages([]byte(manifest))
		if err == nil || !strings.Contains(err.Error(), "AGENT_INJECT_VAULT_IMAGE") {
			t.Fatalf("invalid agent image %q: %v", reference, err)
		}
	}
}

func TestResolvedCollectorEnvironmentPreservesDirectImageRequirement(t *testing.T) {
	for _, manifest := range []string{
		"image: registry.example.com/collector:fixture\n" + collectorEnvironmentFixture(),
		collectorEnvironmentFixture() + "image: registry.example.com/collector:fixture\n",
	} {
		images, err := extractResolvedImages([]byte(manifest))
		if err != nil {
			t.Fatal(err)
		}
		if len(images) != 1 || images[0].Indirect {
			t.Fatalf("direct image requirement was lost: %+v", images)
		}
	}
}

// TestResolvedBYOOOverridesPreserveRequiredImages covers both workload flags and traversal orders.
func TestResolvedBYOOOverridesPreserveRequiredImages(t *testing.T) {
	reference := "mirror.example.com/byoo-otel-collector:fixture"
	encoded := base64.StdEncoding.EncodeToString(mustJSON(t, map[string]string{
		"BYOO_OTEL_COLLECTOR_CONTAINER": reference,
	}))
	for _, flag := range []string{"--function-env-overrides-b64", "--task-env-overrides-b64"} {
		for name, other := range map[string]string{
			"direct":   "image: " + reference + "\n",
			"indirect": "command: [--collector-image=" + reference + "]\n",
		} {
			byoo := fmt.Sprintf("args: [%s, %s]\n", flag, encoded)
			for order, manifest := range []string{other + byoo, byoo + other} {
				t.Run(fmt.Sprintf("%s/%s/order-%d", flag, name, order), func(t *testing.T) {
					inputs := resolvedInventoryTestInputs(t)
					inputs[1].ManifestByRelease["resource-config"] = []byte(manifest)
					inventory, err := generateResolvedStackInventory(resolvedInventoryTestSource(), inputs)
					if err != nil {
						t.Fatal(err)
					}
					image := findResolvedInventoryArtifact(t, inventory, "container-image", reference)
					if len(image.Sources) != 1 || image.Sources[0].Requirement != ManifestRequired {
						t.Fatalf("required image precedence was lost: %+v", image)
					}
				})
			}
		}
	}
}

// TestResolvedCollectorEnvironmentAllowsDisabledPartialImages keeps enabled inputs strict.
func TestResolvedCollectorEnvironmentAllowsDisabledPartialImages(t *testing.T) {
	for _, enabled := range []string{"false", "true", "unspecified"} {
		for field, value := range map[string]string{
			"OTEL_COLLECTOR_IMAGE_REPO": "registry.example.com/collector",
			"OTEL_COLLECTOR_IMAGE_TAG":  "fixture",
		} {
			t.Run(enabled+"/"+field, func(t *testing.T) {
				manifest := fmt.Sprintf("env:\n  - name: %s\n    value: %s\n", field, value)
				if enabled != "unspecified" {
					manifest += fmt.Sprintf("  - name: OTEL_COLLECTOR_ENABLED\n    value: %q\n", enabled)
				}
				images, err := extractResolvedImages([]byte(manifest))
				if enabled == "false" {
					if err != nil || len(images) != 0 {
						t.Fatalf("disabled partial image: images=%+v, error=%v", images, err)
					}
				} else if err == nil {
					t.Fatal("expected an unresolved enabled or unspecified collector image to fail")
				}
			})
		}
	}
}

func collectorEnvironmentFixture() string {
	return `env:
  - name: OTEL_COLLECTOR_IMAGE_REPO
    value: registry.example.com/collector
  - name: OTEL_COLLECTOR_IMAGE_TAG
    value: fixture
`
}

func TestResolvedCollectorInputsRejectUnresolvedImages(t *testing.T) {
	invalidImage := base64.StdEncoding.EncodeToString([]byte(`{"BYOO_OTEL_COLLECTOR_CONTAINER":"missing-tag"}`))
	invalidJSON := base64.StdEncoding.EncodeToString([]byte(`not-json`))
	for name, manifest := range map[string]string{
		"missing argument":      "args: [--function-env-overrides-b64]",
		"invalid base64":        "args: [--task-env-overrides-b64, invalid]",
		"invalid JSON":          "args: [--task-env-overrides-b64, " + invalidJSON + "]",
		"invalid BYOO image":    "args: [--function-env-overrides-b64, " + invalidImage + "]",
		"missing repository":    "env: [{name: OTEL_COLLECTOR_IMAGE_TAG, value: fixture}]",
		"missing tag":           "env: [{name: OTEL_COLLECTOR_IMAGE_REPO, value: registry.example.com/collector}]",
		"unresolved repository": strings.ReplaceAll(collectorEnvironmentFixture(), "registry.example.com/collector", "${REGISTRY}/collector"),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := extractResolvedImages([]byte(manifest)); err == nil {
				t.Fatal("expected unresolved collector input to fail")
			}
		})
	}
}

func TestResolvedCollectorInputsIgnoreUnrelatedConfiguration(t *testing.T) {
	emptyOverrides := base64.StdEncoding.EncodeToString([]byte(`{"UNRELATED":"not-an-image"}`))
	images, err := extractResolvedImages([]byte(fmt.Sprintf(`
env:
  - name: UNRELATED_IMAGE_TAG
    value: fixture
args: [--function-env-overrides-b64, %s]
data:
  example: --task-env-overrides-b64
`, emptyOverrides)))
	if err != nil || len(images) != 0 {
		t.Fatalf("unrelated config produced images=%+v, error=%v", images, err)
	}
}

func TestGenerateResolvedStackInventoryIncludesAllPlanesAndOptionalArtifacts(t *testing.T) {
	inputs := resolvedInventoryTestInputs(t)
	inventory, err := generateResolvedStackInventory(resolvedInventoryTestSource(), inputs)
	if err != nil {
		t.Fatal(err)
	}

	if len(inventory.Releases) != 4 {
		t.Fatalf("got %d releases, want 4", len(inventory.Releases))
	}
	autoscaler := findResolvedInventoryRelease(t, inventory, "observability", "function-autoscaler")
	if autoscaler.Required {
		t.Fatal("function-autoscaler must remain optional when its Helmfile release is disabled")
	}
	if autoscaler.Chart != "nvcf/helm-nvcf-function-autoscaler" || autoscaler.Version != "0.3.2" {
		t.Fatalf("unexpected function-autoscaler chart: %+v", autoscaler)
	}

	notary := findResolvedInventoryArtifact(t, inventory, "container-image", "registry.example.com/nvcf-notary:1.14.0")
	if notary.Name != "nvcf-notary" || notary.Repository != "registry.example.com/nvcf-notary" || notary.Version != "1.14.0" {
		t.Fatalf("repository override was not preserved: %+v", notary)
	}
	findResolvedInventoryArtifact(t, inventory, "container-image", "registry.example.com/function-autoscaler:0.3.2")
	findResolvedInventoryArtifact(t, inventory, "container-image", "registry.example.com/nvca:4.1.0")
	findResolvedInventoryArtifact(t, inventory, "helm-chart", "nvcf/helm-resource-config@1.2.0")
}

func TestGenerateResolvedStackInventoryFindsChartOwnedImagesAndDeduplicatesSources(t *testing.T) {
	inputs := resolvedInventoryTestInputs(t)
	inputs[1].ManifestByRelease["resource-config"] = []byte(`
apiVersion: v1
kind: ConfigMap
metadata:
  annotations:
    release-artifact-worker-image: registry.example.com/shared-worker:2.7.1
`)
	inputs[1].ManifestByRelease["notary-service"] = append(inputs[1].ManifestByRelease["notary-service"], []byte(`
---
apiVersion: v1
kind: ConfigMap
metadata:
  annotations:
    release-artifact-worker-image: registry.example.com/shared-worker:2.7.1
`)...)

	inventory, err := generateResolvedStackInventory(resolvedInventoryTestSource(), inputs)
	if err != nil {
		t.Fatal(err)
	}
	worker := findResolvedInventoryArtifact(t, inventory, "container-image", "registry.example.com/shared-worker:2.7.1")
	if len(worker.Sources) != 2 {
		t.Fatalf("got %d shared worker sources, want 2: %+v", len(worker.Sources), worker.Sources)
	}
	if worker.Sources[0].Release != "notary-service" || worker.Sources[1].Release != "resource-config" {
		t.Fatalf("shared worker sources are not deterministic: %+v", worker.Sources)
	}
}

func TestExtractResolvedImagesFindsImageArguments(t *testing.T) {
	manifest := []byte(`
apiVersion: apps/v1
kind: Deployment
spec:
  template:
    spec:
      containers:
        - name: controller
          image: registry.example.com/controller:v1.20.2
          args:
            - --acme-http01-solver-image=registry.example.com/acmesolver:v1.20.2
            - --image-pull-policy=IfNotPresent
            - --unrelated=value
          command:
            - controller
            - --operator-image=registry.example.com/operator@sha256:abc123
---
apiVersion: v1
kind: ConfigMap
metadata:
  annotations:
    release-artifact-worker-image: registry.example.com/worker:2.7.1
data:
  example: --ignored-image=registry.example.com/not-an-argument:1.0.0
`)

	images, err := extractResolvedImages(manifest)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"registry.example.com/acmesolver:v1.20.2",
		"registry.example.com/controller:v1.20.2",
		"registry.example.com/operator@sha256:abc123",
		"registry.example.com/worker:2.7.1",
	}
	if len(images) != len(want) {
		t.Fatalf("got %d images, want %d: %+v", len(images), len(want), images)
	}
	for i, reference := range want {
		if images[i].Reference != reference {
			t.Fatalf("image %d reference = %q, want %q", i, images[i].Reference, reference)
		}
	}
}

func TestOptionalIndirectImageAppearsOptionalInManifest(t *testing.T) {
	inputs := resolvedInventoryTestInputs(t)
	inputs[1].ManifestByRelease["notary-service"] = append(inputs[1].ManifestByRelease["notary-service"], []byte(`
---
apiVersion: apps/v1
kind: Deployment
spec:
  template:
    spec:
      containers:
        - name: controller
          image: registry.example.com/controller:1.0.0
          args:
            - --solver-image=registry.example.com/optional-solver:2.0.0
`)...)
	inventory, err := generateResolvedStackInventory(resolvedInventoryTestSource(), inputs)
	if err != nil {
		t.Fatal(err)
	}
	resolvedSolver := findResolvedInventoryArtifact(t, inventory, "container-image", "registry.example.com/optional-solver:2.0.0")
	if len(resolvedSolver.Sources) != 1 || resolvedSolver.Sources[0].Requirement != ManifestOptional {
		t.Fatalf("optional solver inventory sources = %+v, want optional", resolvedSolver.Sources)
	}
	controller := findResolvedInventoryArtifact(t, inventory, "container-image", "registry.example.com/controller:1.0.0")
	if len(controller.Sources) != 1 || controller.Sources[0].Requirement != ManifestRequired {
		t.Fatalf("required controller inventory sources = %+v, want required", controller.Sources)
	}
	artifacts, err := catalogArtifactsFromResolvedStackInventory(inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	var solver Artifact
	for _, artifact := range artifacts {
		if artifact.Name == "optional-solver" {
			solver = artifact
			break
		}
	}
	if solver.Requirement != ManifestOptional {
		t.Fatalf("optional solver requirement = %q, want optional", solver.Requirement)
	}
	if strings.Join(solver.Stacks, ",") != selfManagedStackKey {
		t.Fatalf("optional solver stacks = %v, want self-managed", solver.Stacks)
	}

	catalog := testCatalog()
	catalog.Artifacts = append(catalog.Artifacts, solver)
	catalog.Manifest.Entries = append(catalog.Manifest.Entries, ManifestEntry{
		ArtifactID: solver.catalogKey(), Plane: ManifestPlaneControl, Kind: ManifestKindServiceImage,
		Requirement: ManifestRequired, Description: "Solves optional certificate challenges.",
	})
	catalog.PublicationPending = append(catalog.PublicationPending, solver.catalogKey())
	manifest, err := renderManifestArtifactRegistryPaths(catalog)
	if err != nil {
		t.Fatal(err)
	}
	row := manifestRow(t, manifest, solver.Name)
	if !strings.Contains(row, "| Optional |") {
		t.Fatalf("optional indirect image row is not optional: %s", row)
	}
}

func TestExtractResolvedImagesDeduplicatesImageArguments(t *testing.T) {
	manifest := []byte(`
apiVersion: apps/v1
kind: Deployment
spec:
  template:
    spec:
      containers:
        - name: controller
          image: registry.example.com/acmesolver:v1.20.2
          args:
            - --acme-http01-solver-image=registry.example.com/acmesolver:v1.20.2
            - --fallback-image=registry.example.com/acmesolver:v1.20.2
`)

	images, err := extractResolvedImages(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if len(images) != 1 || images[0].Reference != "registry.example.com/acmesolver:v1.20.2" {
		t.Fatalf("unexpected images: %+v", images)
	}
}

func TestExtractResolvedImagesRejectsUnresolvedImageArguments(t *testing.T) {
	tests := []struct {
		name      string
		argument  string
		wantError string
	}{
		{name: "empty", argument: "--solver-image=", wantError: "unresolved"},
		{name: "placeholder", argument: "--solver-image=${registry}/solver:1.0.0", wantError: "unresolved"},
		{name: "missing tag", argument: "--solver-image=registry.example.com/solver", wantError: "no tag or digest"},
		{name: "latest tag", argument: "--solver-image=registry.example.com/solver:latest", wantError: "unresolved latest tag"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			manifest := []byte("apiVersion: v1\nkind: Pod\nspec:\n  containers:\n    - name: controller\n      args:\n        - " + test.argument + "\n")
			_, err := extractResolvedImages(manifest)
			if err == nil || !strings.Contains(err.Error(), test.wantError) || !strings.Contains(err.Error(), "image argument") {
				t.Fatalf("got error %v, want image argument error containing %q", err, test.wantError)
			}
		})
	}
}

func TestResolvedImageArgumentRequiresCompleteImageFlag(t *testing.T) {
	tests := []struct {
		value string
		want  string
		ok    bool
	}{
		{value: "--acme-http01-solver-image=registry.example.com/acmesolver:v1.20.2", want: "registry.example.com/acmesolver:v1.20.2", ok: true},
		{value: "--operator_v2-image=registry.example.com/operator:1.0.0", want: "registry.example.com/operator:1.0.0", ok: true},
		{value: "--operator.image=registry.example.com/operator:1.0.0", ok: false},
		{value: "--image=registry.example.com/operator:1.0.0"},
		{value: "--solver-image", ok: false},
		{value: "prefix --solver-image=registry.example.com/solver:1.0.0", ok: false},
		{value: "--image-pull-policy=IfNotPresent", ok: false},
	}
	for _, test := range tests {
		t.Run(test.value, func(t *testing.T) {
			got, ok := resolvedImageArgument(test.value)
			if got != test.want || ok != test.ok {
				t.Fatalf("resolvedImageArgument(%q) = %q, %t; want %q, %t", test.value, got, ok, test.want, test.ok)
			}
		})
	}
}

func TestGenerateResolvedStackInventoryIsDeterministic(t *testing.T) {
	inputs := resolvedInventoryTestInputs(t)
	first, err := generateResolvedStackInventory(resolvedInventoryTestSource(), inputs)
	if err != nil {
		t.Fatal(err)
	}
	firstJSON, err := marshalResolvedStackInventory(first)
	if err != nil {
		t.Fatal(err)
	}

	inputs[0], inputs[2] = inputs[2], inputs[0]
	second, err := generateResolvedStackInventory(resolvedInventoryTestSource(), inputs)
	if err != nil {
		t.Fatal(err)
	}
	secondJSON, err := marshalResolvedStackInventory(second)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(firstJSON, secondJSON) {
		t.Fatalf("inventory changed with input order:\nfirst:\n%s\nsecond:\n%s", firstJSON, secondJSON)
	}
	if !bytes.HasSuffix(firstJSON, []byte("\n")) {
		t.Fatal("serialized inventory must end with a newline")
	}

	parsed, err := parseResolvedStackInventory(firstJSON)
	if err != nil {
		t.Fatal(err)
	}
	roundTrip, err := marshalResolvedStackInventory(parsed)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(firstJSON, roundTrip) {
		t.Fatal("inventory JSON did not round trip deterministically")
	}
}

func TestGenerateResolvedStackInventoryRejectsIncompleteReleaseRenders(t *testing.T) {
	inputs := resolvedInventoryTestInputs(t)
	delete(inputs[2].ManifestByRelease, "function-autoscaler")
	_, err := generateResolvedStackInventory(resolvedInventoryTestSource(), inputs)
	if err == nil || !strings.Contains(err.Error(), "function-autoscaler has no rendered manifest entry") {
		t.Fatalf("got error %v, want missing optional release render", err)
	}

	inputs = resolvedInventoryTestInputs(t)
	inputs[0].ManifestByRelease["unknown"] = nil
	_, err = generateResolvedStackInventory(resolvedInventoryTestSource(), inputs)
	if err == nil || !strings.Contains(err.Error(), "unknown release unknown") {
		t.Fatalf("got error %v, want unknown release render", err)
	}

	inputs = resolvedInventoryTestInputs(t)
	inputs[1].ManifestByRelease["resource-config"] = nil
	_, err = generateResolvedStackInventory(resolvedInventoryTestSource(), inputs)
	if err == nil || !strings.Contains(err.Error(), "resource-config has empty rendered manifests") {
		t.Fatalf("got error %v, want empty release render", err)
	}
}

func TestGenerateResolvedStackInventoryRejectsDuplicateHelmfileReleases(t *testing.T) {
	inputs := resolvedInventoryTestInputs(t)
	releases := []helmfileRelease{
		{Name: "nvca", Namespace: "nvca", Enabled: true, Installed: true, Chart: "nvcf/helm-nvca", Version: "4.1.0"},
		{Name: "nvca", Namespace: "other", Enabled: true, Installed: true, Chart: "nvcf/helm-nvca", Version: "4.1.0"},
	}
	inputs[0].ReleaseList = mustMarshalHelmfileReleases(t, releases)
	_, err := generateResolvedStackInventory(resolvedInventoryTestSource(), inputs)
	if err == nil || !strings.Contains(err.Error(), "duplicate Helmfile release nvca") {
		t.Fatalf("got error %v, want duplicate release", err)
	}
}

func TestGenerateResolvedStackInventoryRejectsUnresolvedImages(t *testing.T) {
	tests := []struct {
		name      string
		reference string
	}{
		{name: "chart placeholder", reference: "${registry}/nvcf-notary:1.14.0"},
		{name: "missing tag", reference: "registry.example.com/nvcf-notary"},
		{name: "latest tag", reference: "registry.example.com/nvcf-notary:latest"},
		{name: "null image", reference: "null"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			inputs := resolvedInventoryTestInputs(t)
			inputs[1].ManifestByRelease["notary-service"] = []byte("apiVersion: v1\nkind: Pod\nspec:\n  containers:\n    - name: notary\n      image: " + test.reference + "\n")
			_, err := generateResolvedStackInventory(resolvedInventoryTestSource(), inputs)
			if err == nil {
				t.Fatalf("unresolved image %q was accepted", test.reference)
			}
		})
	}
}

func TestValidateResolvedStackInventoryRejectsMissingAndDuplicateArtifacts(t *testing.T) {
	inventory, err := generateResolvedStackInventory(resolvedInventoryTestSource(), resolvedInventoryTestInputs(t))
	if err != nil {
		t.Fatal(err)
	}

	missing := inventory
	missing.Artifacts = append([]resolvedInventoryArtifact(nil), inventory.Artifacts...)
	for i, artifact := range missing.Artifacts {
		if artifact.Reference == "nvcf/helm-nvcf-function-autoscaler@0.3.2" {
			missing.Artifacts = append(missing.Artifacts[:i], missing.Artifacts[i+1:]...)
			break
		}
	}
	if err := validateResolvedStackInventory(missing); err == nil || !strings.Contains(err.Error(), "has no matching chart artifact") {
		t.Fatalf("got error %v, want missing chart artifact", err)
	}

	duplicate := inventory
	duplicate.Artifacts = append([]resolvedInventoryArtifact(nil), inventory.Artifacts...)
	duplicate.Artifacts = append(duplicate.Artifacts, inventory.Artifacts[len(inventory.Artifacts)-1])
	if err := validateResolvedStackInventory(duplicate); err == nil {
		t.Fatal("duplicate artifact was accepted")
	}
}

func TestValidateResolvedStackInventoryRejectsStaleRepositoryName(t *testing.T) {
	inventory, err := generateResolvedStackInventory(resolvedInventoryTestSource(), resolvedInventoryTestInputs(t))
	if err != nil {
		t.Fatal(err)
	}
	for i := range inventory.Artifacts {
		if inventory.Artifacts[i].Reference == "registry.example.com/nvcf-notary:1.14.0" {
			inventory.Artifacts[i].Name = "notary-service"
			break
		}
	}
	if err := validateResolvedStackInventory(inventory); err == nil || !strings.Contains(err.Error(), "stale repository name") {
		t.Fatalf("got error %v, want stale repository name", err)
	}
}

func TestParseResolvedStackInventoryRejectsUnknownFields(t *testing.T) {
	inventory, err := generateResolvedStackInventory(resolvedInventoryTestSource(), resolvedInventoryTestInputs(t))
	if err != nil {
		t.Fatal(err)
	}
	body, err := marshalResolvedStackInventory(inventory)
	if err != nil {
		t.Fatal(err)
	}
	body = bytes.Replace(body, []byte(`"schema_version": 1`), []byte(`"schema_version": 1, "unexpected": true`), 1)
	if _, err := parseResolvedStackInventory(body); err == nil || !strings.Contains(err.Error(), "unknown field") {
		t.Fatalf("got error %v, want unknown field", err)
	}
}

func resolvedInventoryTestInputs(t *testing.T) []resolvedInventoryPlaneInput {
	t.Helper()
	computeReleases := []helmfileRelease{
		{Name: "nvca", Namespace: "nvca", Enabled: true, Installed: true, Labels: "release-group:compute", Chart: "nvcf/helm-nvca", Version: "4.1.0"},
	}
	controlReleases := []helmfileRelease{
		{Name: "resource-config", Namespace: "nvcf", Enabled: true, Installed: true, Labels: "release-group:config", Chart: "nvcf/helm-resource-config", Version: "1.2.0"},
		{Name: "notary-service", Namespace: "nvcf", Enabled: true, Installed: true, Labels: "release-group:services", Chart: "nvcf/helm-nvcf-notary-service", Version: "1.5.1"},
	}
	observabilityReleases := []helmfileRelease{
		{Name: "function-autoscaler", Namespace: "function-autoscaler", Enabled: false, Installed: true, Labels: "release-group:observability", Chart: "nvcf/helm-nvcf-function-autoscaler", Version: "0.3.2"},
	}
	return []resolvedInventoryPlaneInput{
		{
			Name:        "compute-plane",
			ReleaseList: mustMarshalHelmfileReleases(t, computeReleases),
			ManifestByRelease: map[string][]byte{
				"nvca": []byte(`
apiVersion: v1
kind: ConfigMap
metadata:
  annotations:
    release-artifact-nvca-image: registry.example.com/nvca:4.1.0
`),
			},
		},
		{
			Name:        "control-plane",
			ReleaseList: mustMarshalHelmfileReleases(t, controlReleases),
			ManifestByRelease: map[string][]byte{
				"notary-service": []byte(`
apiVersion: apps/v1
kind: Deployment
spec:
  template:
    spec:
      containers:
        - name: notary
          image: registry.example.com/nvcf-notary:1.14.0
`),
				"resource-config": []byte(`
apiVersion: v1
kind: ConfigMap
metadata:
  name: resource-config
`),
			},
		},
		{
			Name:        "observability",
			ReleaseList: mustMarshalHelmfileReleases(t, observabilityReleases),
			ManifestByRelease: map[string][]byte{
				"function-autoscaler": []byte(`
apiVersion: apps/v1
kind: Deployment
spec:
  template:
    spec:
      containers:
        - name: autoscaler
          image: registry.example.com/function-autoscaler:0.3.2
`),
			},
		},
	}
}

func resolvedInventoryTestSource() stackSourceRelease {
	return stackSourceRelease{
		Version: "1.2.3",
		Tag:     stackTagPrefix + "1.2.3",
		Commit:  strings.Repeat("a", 40),
	}
}

func mustMarshalHelmfileReleases(t *testing.T, releases []helmfileRelease) []byte {
	t.Helper()
	body, err := json.Marshal(releases)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func findResolvedInventoryRelease(t *testing.T, inventory resolvedStackInventory, plane, name string) resolvedInventoryRelease {
	t.Helper()
	for _, release := range inventory.Releases {
		if release.Plane == plane && release.Name == name {
			return release
		}
	}
	t.Fatalf("release %s/%s not found", plane, name)
	return resolvedInventoryRelease{}
}

func findResolvedInventoryArtifact(t *testing.T, inventory resolvedStackInventory, artifactType, reference string) resolvedInventoryArtifact {
	t.Helper()
	for _, artifact := range inventory.Artifacts {
		if artifact.Type == artifactType && artifact.Reference == reference {
			return artifact
		}
	}
	t.Fatalf("artifact %s %s not found", artifactType, reference)
	return resolvedInventoryArtifact{}
}

const natsExporterRepository = "docker.io/natsio/prometheus-nats-exporter"

func natsOptionalImageInputs(t *testing.T, exporterReference string) []resolvedInventoryPlaneInput {
	t.Helper()
	releases := []helmfileRelease{
		{Name: "nats", Namespace: "nats-system", Enabled: true, Installed: true, Labels: "release-group:dependencies", Chart: "nvcf/helm-nvcf-nats", Version: "0.9.0"},
	}
	statefulSet := fmt.Sprintf(`
apiVersion: apps/v1
kind: StatefulSet
spec:
  template:
    spec:
      containers:
        - name: nats
          image: docker.io/synadia/nats-server:2.14.9-alpine3.22
        - name: prom-exporter
          image: %s
`, exporterReference)
	return []resolvedInventoryPlaneInput{{
		Name:        "control-plane",
		ReleaseList: mustMarshalHelmfileReleases(t, releases),
		ManifestByRelease: map[string][]byte{
			"nats": []byte(statefulSet),
		},
	}}
}

// addOtherRelease adds a second required release whose own container uses the exporter image.
func addOtherRelease(t *testing.T, inputs []resolvedInventoryPlaneInput) {
	t.Helper()
	releases := []helmfileRelease{
		{Name: "nats", Namespace: "nats-system", Enabled: true, Installed: true, Labels: "release-group:dependencies", Chart: "nvcf/helm-nvcf-nats", Version: "0.9.0"},
		{Name: "other", Namespace: "other", Enabled: true, Installed: true, Labels: "release-group:dependencies", Chart: "nvcf/helm-other", Version: "1.0.0"},
	}
	inputs[0].ReleaseList = mustMarshalHelmfileReleases(t, releases)
	inputs[0].ManifestByRelease["other"] = []byte(`
apiVersion: apps/v1
kind: Deployment
spec:
  template:
    spec:
      containers:
        - name: sidecar
          image: natsio/prometheus-nats-exporter:0.17.3
`)
}

func TestResolvedInventoryDirectImageOfRequiredReleaseIsRequiredByDefault(t *testing.T) {
	inventory, err := generateResolvedStackInventory(resolvedInventoryTestSource(), natsOptionalImageInputs(t, "natsio/prometheus-nats-exporter:0.17.3"))
	if err != nil {
		t.Fatal(err)
	}
	exporter := findResolvedInventoryArtifact(t, inventory, "container-image", "natsio/prometheus-nats-exporter:0.17.3")
	for _, source := range exporter.Sources {
		if source.Requirement != ManifestRequired {
			t.Fatalf("without an exception a direct image of a required release is required: %+v", exporter)
		}
	}
}

func TestResolvedInventoryOptionalImageOfRequiredRelease(t *testing.T) {
	for _, reference := range []string{
		"natsio/prometheus-nats-exporter:0.17.3",
		"docker.io/natsio/prometheus-nats-exporter:0.17.3",
		"index.docker.io/natsio/prometheus-nats-exporter:0.17.3",
	} {
		t.Run(reference, func(t *testing.T) {
			inputs := natsOptionalImageInputs(t, reference)
			inputs[0].OptionalImages = []resolvedInventoryOptionalImage{{Release: "nats", Repository: natsExporterRepository}}
			inventory, err := generateResolvedStackInventory(resolvedInventoryTestSource(), inputs)
			if err != nil {
				t.Fatal(err)
			}
			if !findResolvedInventoryRelease(t, inventory, "control-plane", "nats").Required {
				t.Fatal("the nats release must stay required")
			}
			server := findResolvedInventoryArtifact(t, inventory, "container-image", "docker.io/synadia/nats-server:2.14.9-alpine3.22")
			if len(server.Sources) != 1 || server.Sources[0].Requirement != ManifestRequired {
				t.Fatalf("the NATS server image must stay required: %+v", server)
			}
			exporter := findResolvedInventoryArtifact(t, inventory, "container-image", reference)
			if len(exporter.Sources) != 1 || exporter.Sources[0].Release != "nats" || exporter.Sources[0].Requirement != ManifestOptional {
				t.Fatalf("the exporter must be present and optional for the nats release: %+v", exporter)
			}
			artifacts, err := catalogArtifactsFromResolvedStackInventory(inventory, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, artifact := range artifacts {
				switch artifact.Name {
				case "prometheus-nats-exporter":
					if artifact.Requirement != ManifestOptional {
						t.Fatalf("the optional classification must survive catalog conversion: %+v", artifact)
					}
				case "nats-server":
					if artifact.Requirement != ManifestRequired {
						t.Fatalf("the NATS server must stay required in the catalog: %+v", artifact)
					}
				}
			}
		})
	}
}

func TestResolvedInventoryOptionalImageDoesNotAffectOtherReleases(t *testing.T) {
	inputs := natsOptionalImageInputs(t, "natsio/prometheus-nats-exporter:0.17.3")
	addOtherRelease(t, inputs)
	inputs[0].OptionalImages = []resolvedInventoryOptionalImage{{Release: "nats", Repository: natsExporterRepository}}
	inventory, err := generateResolvedStackInventory(resolvedInventoryTestSource(), inputs)
	if err != nil {
		t.Fatal(err)
	}
	exporter := findResolvedInventoryArtifact(t, inventory, "container-image", "natsio/prometheus-nats-exporter:0.17.3")
	if len(exporter.Sources) != 2 {
		t.Fatalf("the same image from two releases keeps two sources: %+v", exporter)
	}
	for _, source := range exporter.Sources {
		want := ManifestRequired
		if source.Release == "nats" {
			want = ManifestOptional
		}
		if source.Requirement != want {
			t.Fatalf("source %s requirement = %s, want %s", source.Release, source.Requirement, want)
		}
	}
	artifacts, err := catalogArtifactsFromResolvedStackInventory(inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, artifact := range artifacts {
		if artifact.Name == "prometheus-nats-exporter" && artifact.Requirement != ManifestRequired {
			t.Fatalf("an image another release requires must stay required in the catalog: %+v", artifact)
		}
	}
}

func TestResolvedInventoryOptionalImageRejectsStaleEntries(t *testing.T) {
	inputs := natsOptionalImageInputs(t, "natsio/prometheus-nats-exporter:0.17.3")
	inputs[0].OptionalImages = []resolvedInventoryOptionalImage{{Release: "nats", Repository: "docker.io/natsio/not-rendered"}}
	if _, err := generateResolvedStackInventory(resolvedInventoryTestSource(), inputs); err == nil || !strings.Contains(err.Error(), "not found in the rendered inventory") {
		t.Fatalf("a stale optional image entry must fail, got %v", err)
	}
	inputs[0].OptionalImages = []resolvedInventoryOptionalImage{{Release: "missing-release", Repository: natsExporterRepository}}
	if _, err := generateResolvedStackInventory(resolvedInventoryTestSource(), inputs); err == nil {
		t.Fatal("an optional image entry for a release that is not rendered must fail")
	}
}

func TestCanonicalImageRepository(t *testing.T) {
	for input, want := range map[string]string{
		"natsio/prometheus-nats-exporter":                         "docker.io/natsio/prometheus-nats-exporter",
		"docker.io/natsio/prometheus-nats-exporter":               "docker.io/natsio/prometheus-nats-exporter",
		"index.docker.io/natsio/prometheus-nats-exporter":         "docker.io/natsio/prometheus-nats-exporter",
		"nvcr.io/nvidia/nvcf/pylon":                               "nvcr.io/nvidia/nvcf/pylon",
		"localhost/team/image":                                    "localhost/team/image",
		"registry.example.com:5000/team/prometheus-nats-exporter": "registry.example.com:5000/team/prometheus-nats-exporter",
	} {
		if got := canonicalImageRepository(input); got != want {
			t.Errorf("canonicalImageRepository(%q) = %q, want %q", input, got, want)
		}
	}
	if canonicalImageRepository("natsio/prometheus-nats-exporter") == canonicalImageRepository("quay.io/natsio/prometheus-nats-exporter") {
		t.Error("the same name on another registry must not match")
	}
	if canonicalImageRepository("natsio/prometheus-nats-exporter") == canonicalImageRepository("natsio/other-exporter") {
		t.Error("a different repository with a similar name must not match")
	}
}

func TestValidResolvedInventoryOptionalRepository(t *testing.T) {
	for _, valid := range []string{natsExporterRepository, "natsio/prometheus-nats-exporter", "registry.example.com:5000/team/prometheus-nats-exporter"} {
		if !validResolvedInventoryOptionalRepository(valid) {
			t.Errorf("%q must be valid", valid)
		}
	}
	for _, invalid := range []string{"", " docker.io/x/y", "prometheus-nats-exporter", "docker.io/x/y:0.17.3", "registry.example.com:5000/team/y:0.17.3", "docker.io/x/y@sha256:abc", "docker.io/x/y/", "/x/y", "docker.io/{{ x }}/y"} {
		if validResolvedInventoryOptionalRepository(invalid) {
			t.Errorf("%q must be invalid", invalid)
		}
	}
}

func TestResolvedInventoryOptionalImageMatchesRepositoryNotBasename(t *testing.T) {
	inputs := natsOptionalImageInputs(t, "natsio/prometheus-nats-exporter:0.17.3")
	inputs[0].ManifestByRelease["nats"] = []byte(`
apiVersion: apps/v1
kind: StatefulSet
spec:
  template:
    spec:
      containers:
        - name: prom-exporter
          image: natsio/prometheus-nats-exporter:0.17.3
        - name: other-registry-exporter
          image: quay.io/natsio/prometheus-nats-exporter:0.17.3
        - name: other-namespace-exporter
          image: docker.io/team/prometheus-nats-exporter:0.17.3
`)
	inputs[0].OptionalImages = []resolvedInventoryOptionalImage{{Release: "nats", Repository: natsExporterRepository}}
	inventory, err := generateResolvedStackInventory(resolvedInventoryTestSource(), inputs)
	if err != nil {
		t.Fatal(err)
	}
	for reference, want := range map[string]ManifestRequirement{
		"natsio/prometheus-nats-exporter:0.17.3":         ManifestOptional,
		"quay.io/natsio/prometheus-nats-exporter:0.17.3": ManifestRequired,
		"docker.io/team/prometheus-nats-exporter:0.17.3": ManifestRequired,
	} {
		artifact := findResolvedInventoryArtifact(t, inventory, "container-image", reference)
		if len(artifact.Sources) != 1 || artifact.Sources[0].Requirement != want {
			t.Fatalf("%s must be %s, same basename on another registry or namespace must not match: %+v", reference, want, artifact)
		}
	}
}
