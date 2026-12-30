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

package upgradepreflight

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"

	"nvcf-cli/internal/selfhosted"
	"nvcf-cli/internal/selfhosted/upgradepreflight/kube"
	"nvcf-cli/internal/selfhosted/upgradepreflight/release"
	"nvcf-cli/internal/selfhosted/upgradepreflight/report"
	"nvcf-cli/internal/selfhosted/upgradepreflight/values"
)

type workload struct {
	kind, namespace, name string
}

type imageUse struct {
	workload
	container, ref string
}

type renderPlane struct {
	label   string
	cluster kube.Reader
	images  []imageUse
}

// renderResult shares evidence from independent stack renders across checks.
type renderResult struct {
	missingTool bool
	incomplete  bool
	failures    []string
	diagnostics []string
	planes      []renderPlane
	parts       []string // one line per rendered stack
	notes       []string
	images      []string // images in pod specs: what the cluster pulls during the upgrade
	handed      []string // other concrete image references, such as worker and sidecar images the control plane hands to workloads
	// statefulSets holds the replica count the render gives each StatefulSet, by name.
	statefulSets map[string]int
}

// RenderDir is where renders are written under the work directory. They can
// contain secrets and are removed after the run unless kept on request.
func (e *Env) RenderDir() string { return filepath.Join(e.WorkDir, "render") }

// SaveRenderDiagnostics writes only filtered diagnostics requested by the operator.
func (e *Env) SaveRenderDiagnostics() error {
	r := e.renders
	if r == nil || (!r.incomplete && !r.missingTool && len(r.failures) == 0) {
		return nil
	}
	var lines []string
	if r.missingTool {
		lines = append(lines, "helmfile is not installed")
	}
	lines = append(lines, r.diagnostics...)
	lines = append(lines, r.failures...)
	lines = append(lines, r.notes...)
	return os.WriteFile(filepath.Join(e.WorkDir, "render-diagnostics.txt"), []byte(strings.Join(lines, "\n")+"\n"), 0o600)
}

// helmEnv isolates Helm and Helmfile from the operator's configuration and
// from any cluster: an empty kubeconfig and a private repository file.
func (e *Env) helmEnv() ([]string, error) {
	dir := filepath.Join(e.WorkDir, "helm")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	empty := filepath.Join(dir, "empty.kubeconfig")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		return nil, err
	}
	return []string{
		"KUBERNETES_SERVICE_HOST=", "KUBERNETES_SERVICE_PORT=",
		"HELM_KUBEAPISERVER=", "HELM_KUBECONTEXT=", "HELM_KUBETOKEN=",
		"KUBECONFIG=" + empty,
		"HELM_REPOSITORY_CONFIG=" + filepath.Join(dir, "repositories.yaml"),
		"HELM_REPOSITORY_CACHE=" + filepath.Join(dir, "repository"),
	}, nil
}

var (
	// imageLine finds anything written as an image, as the guide's image-move script does.
	imageLine = regexp.MustCompile(`image:\s*["']?([^\s"']+)`)
	// concreteRef accepts a pullable reference and rejects template placeholders and stray text.
	concreteRef = regexp.MustCompile(`^[a-z0-9]([a-z0-9.-]*[a-z0-9])?(:[0-9]+)?(/[a-z0-9._-]+)+(:[A-Za-z0-9._-]+)?(@sha256:[0-9a-f]{64})?$`)
)

// collectImages reads rendered manifests. Images in pod specs go to pods;
// other concrete references written as an image go to handed.
func collectImages(dir string, pods map[imageUse]bool, handed map[string]bool, statefulSets map[string]int) (int, error) {
	files := 0
	var invalid bool
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || strings.HasSuffix(path, "-register-values.yaml") || (!strings.HasSuffix(path, ".yaml") && !strings.HasSuffix(path, ".yml")) {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		files++
		dec := yaml.NewDecoder(bytes.NewReader(raw))
		for {
			var node yaml.Node
			if err := dec.Decode(&node); err != nil {
				if err != io.EOF {
					invalid = true
				}
				break // A syntax error prevents decoding the rest of this file.
			}
			var doc any
			if err := node.Decode(&doc); err != nil {
				// nvcf-unbound 0.7.19 repeats name: dns-logger in the
				// StatefulSet. Remove this retry when no supported chart
				// repeats a field. Conflicting values must still fail.
				collapseRepeatedFields(&node)
				doc = nil
				if err := node.Decode(&doc); err != nil {
					invalid = true
					continue
				}
			}
			collectDocument(doc, pods, handed, statefulSets)
		}
		return nil
	})
	if err == nil && invalid {
		err = errors.New("invalid rendered YAML or conflicting duplicate keys")
	}
	return files, err
}

// Compare the YAML values without source positions, comments or quoting.
// Compare alias targets by identity so recursive aliases cannot cause a loop.
func sameYAMLValue(a, b *yaml.Node) bool {
	return a.Kind == b.Kind && a.Tag == b.Tag && a.Value == b.Value &&
		a.Alias == b.Alias && slices.EqualFunc(a.Content, b.Content, sameYAMLValue)
}

func collapseRepeatedFields(n *yaml.Node) {
	for _, child := range n.Content {
		collapseRepeatedFields(child)
	}
	if n.Kind != yaml.MappingNode {
		return
	}
	seen := make(map[string]*yaml.Node)
	fields := n.Content[:0]
	for i := 0; i < len(n.Content); i += 2 {
		key, value := n.Content[i], n.Content[i+1]
		if key.Kind == yaml.ScalarNode && key.Tag == "!!str" {
			if prev := seen[key.Value]; prev != nil && sameYAMLValue(prev, value) {
				continue
			}
			seen[key.Value] = value
		}
		fields = append(fields, key, value)
	}
	n.Content = fields
}

// statefulSetReplicas records the replica count of a rendered StatefulSet.
func statefulSetReplicas(doc any, into map[string]int) {
	m, ok := doc.(map[string]any)
	if !ok || m["kind"] != "StatefulSet" {
		return
	}
	meta, _ := m["metadata"].(map[string]any)
	name, _ := meta["name"].(string)
	if name == "" {
		return
	}
	spec, ok := m["spec"].(map[string]any)
	if !ok {
		return
	}
	replicas := 1 // the Kubernetes default for an omitted field
	if raw, set := spec["replicas"]; set {
		replicas, ok = raw.(int)
		if !ok || replicas < 0 || replicas > 1<<31-1 {
			return
		}
	}
	into[name] = replicas
}

// Only test hooks are excluded. An upgrade hook can share a manifest or
// even an image with a test, so filter documents before collecting references.
func collectDocument(doc any, pods map[imageUse]bool, handed map[string]bool, sets map[string]int) {
	m, ok := doc.(map[string]any)
	if !ok {
		return
	}
	meta, _ := m["metadata"].(map[string]any)
	annotations, _ := meta["annotations"].(map[string]any)
	hooks, _ := annotations["helm.sh/hook"].(string)
	if hooks != "" {
		onlyTests := true
		for _, hook := range strings.Split(hooks, ",") {
			switch strings.TrimSpace(hook) {
			case "test", "test-success", "test-failure":
			default:
				onlyTests = false
			}
		}
		if onlyTests {
			return
		}
	}
	if m["kind"] == "List" {
		items, _ := m["items"].([]any)
		for _, item := range items {
			collectDocument(item, pods, handed, sets)
		}
		return
	}
	statefulSetReplicas(doc, sets)
	kind, _ := m["kind"].(string)
	ns, _ := meta["namespace"].(string)
	name, _ := meta["name"].(string)
	walkImages(doc, workload{kind, ns, name}, pods, handed)
}

func walkImages(v any, owner workload, pods map[imageUse]bool, handed map[string]bool) {
	switch t := v.(type) {
	case map[string]any:
		for k, child := range t {
			switch k {
			case "containers", "initContainers", "ephemeralContainers":
				list, _ := child.([]any)
				for _, c := range list {
					container, _ := c.(map[string]any)
					if image, _ := container["image"].(string); image != "" {
						name, _ := container["name"].(string)
						pods[imageUse{owner, k + "/" + name, image}] = true
					}
				}
			default:
				if ref, ok := child.(string); ok && strings.HasSuffix(k, "image") && concreteRef.MatchString(ref) {
					handed[ref] = true
				}
			}
			walkImages(child, owner, pods, handed)
		}
	case []any:
		for _, child := range t {
			walkImages(child, owner, pods, handed)
		}
	case string:
		// ConfigMaps also contain references inside embedded configuration.
		for _, match := range imageLine.FindAllStringSubmatch(t, -1) {
			if concreteRef.MatchString(match[1]) {
				handed[match[1]] = true
			}
		}
	}
}

// rendered renders the control-plane stack and, for each compute cluster
// with a registration file, the compute-plane stack. It runs once.
func (e *Env) rendered(ctx context.Context) *renderResult {
	if e.renders != nil {
		return e.renders
	}
	r := &renderResult{statefulSets: map[string]int{}}
	e.renders = r
	env, err := e.helmEnv()
	if err != nil {
		r.gap("cannot prepare private Helm configuration")
		return r
	}
	images, handed := map[string]bool{}, map[string]bool{}
	run := func(label, stack, out string, cluster kube.Reader, extra ...string) {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		defer cancel()
		_, err := e.Run(ctx, Command{Name: "helmfile", Dir: stack, Env: append(append([]string{}, env...), extra...),
			EnvName: e.EnvName, OutputDir: out})
		if errors.Is(err, exec.ErrNotFound) {
			r.missingTool = true
			return
		}
		if err != nil {
			msg := label + ": " + tail(err.Error(), 400)
			var failure *renderFailure
			if errors.As(err, &failure) {
				r.diagnostics = append(r.diagnostics, label+": "+failure.detail)
			}
			if ctx.Err() != nil || errors.Is(err, errUnavailable) {
				r.gap(msg)
			} else {
				r.failures = append(r.failures, msg)
			}
			return
		}
		// Valid documents can still prove a failure in an incomplete render.
		pods, other, sets := map[imageUse]bool{}, map[string]bool{}, map[string]int{}
		files, err := collectImages(out, pods, other, sets)
		if err != nil {
			r.gap(label + ": " + shortErr(err))
		} else if files == 0 || len(pods) == 0 {
			r.gap(label + ": empty render")
		}
		if len(pods) == 0 {
			return
		}
		if label == "control plane" {
			r.statefulSets = sets
		}
		part := renderPlane{label: label, cluster: cluster}
		for use := range pods {
			images[use.ref] = true
			delete(other, use.ref)
			part.images = append(part.images, use)
		}
		for ref := range other {
			handed[ref] = true
			part.images = append(part.images, imageUse{ref: ref})
		}
		r.planes = append(r.planes, part)
		r.parts = append(r.parts, fmt.Sprintf("%s: %d manifests, %d images", label, files, len(pods)))
	}

	if c := e.configuration(); c.err != nil {
		r.gap("the target configuration could not be read: " + shortErr(c.err))
	} else {
		run("control plane", e.ControlStack, filepath.Join(e.RenderDir(), "control"), e.Control)
	}
	for _, c := range e.Compute {
		if ctx.Err() != nil || r.missingTool {
			break
		}
		if e.RegistrationDir == "" {
			r.gap("compute stack not rendered without --registration-dir")
			break
		}
		reg := e.registrationPath(c.Name)
		id, err := loadRegistration(reg)
		label := "compute " + c.Name
		if err != nil || id["ncaID"] == "" {
			r.gap(label + ": not rendered, no usable registration file")
			continue
		}
		out, err := filepath.Abs(filepath.Join(e.RenderDir(), "compute-"+c.Name))
		if err != nil {
			r.gap(label + ": cannot resolve the compute render directory")
			continue
		}
		// The compute Helmfile reads the registration values from its output directory.
		raw, err := os.ReadFile(reg)
		if err != nil || os.MkdirAll(out, 0o700) != nil || os.WriteFile(filepath.Join(out, filepath.Base(reg)), raw, 0o600) != nil {
			r.gap(label + ": cannot stage registration values")
			continue
		}
		run(label, e.ComputeStack, out, c.Kube, "CLUSTER_NAME="+c.Name, "NCA_ID="+id["ncaID"], "OUTPUT_DIR="+out)
		// --keep-render should not retain the private registration input.
		if err := os.Remove(filepath.Join(out, filepath.Base(reg))); err != nil && !os.IsNotExist(err) {
			r.failures = append(r.failures, label+": cannot remove staged registration values")
		}
	}
	for ref := range images {
		r.images = append(r.images, ref)
	}
	for ref := range handed {
		if !images[ref] {
			r.handed = append(r.handed, ref)
		}
	}
	sort.Strings(r.images)
	sort.Strings(r.handed)
	return r
}

func (r *renderResult) gap(message string) {
	r.incomplete = true
	r.notes = append(r.notes, message)
}

func (r *renderResult) gaps() []string {
	if r.incomplete || len(r.failures) != 0 || r.missingTool {
		return []string{"some stacks did not render; see the render check"}
	}
	return nil
}

func (e *Env) renderUnavailable(id string, r *renderResult) (report.Result, bool) {
	if len(r.images) != 0 {
		return report.Result{}, false
	}
	if r.missingTool {
		return e.res(id, GroupConfig, report.Unknown, "helmfile is not installed, so the configuration was not rendered"), true
	}
	return e.res(id, GroupConfig, report.Unknown, "the configuration did not render; see the render check"), true
}

func render(ctx context.Context, e *Env) report.Result {
	r := e.rendered(ctx)
	switch {
	case len(r.failures) > 0:
		return with(e.res("render", GroupConfig, report.Failed, "the target stack does not render with this configuration: %s", r.failures[0]), append(r.failures, r.notes...)...)
	case r.missingTool:
		return e.res("render", GroupConfig, report.Unknown, "helmfile is not installed, so the configuration was not rendered")
	case r.incomplete:
		return with(e.res("render", GroupConfig, report.Unknown, "the render is incomplete"), append(r.notes, r.parts...)...)
	}
	return e.res("render", GroupConfig, report.Satisfied, "%s; every chart was fetched", strings.Join(r.parts, "; "))
}

// resolve asks the registry for each reference and returns the ones that are
// missing or denied, and the ones the registry gave no answer for.
func (e *Env) resolve(ctx context.Context, refs []string) (missing, unknown []string) {
	type outcome struct {
		result selfhosted.ManifestStatus
		reason string
	}
	results := make([]outcome, len(refs))
	sem := make(chan struct{}, 6)
	var wg sync.WaitGroup
	for i, ref := range refs {
		wg.Add(1)
		go func(i int, ref string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			ctx, cancel := context.WithTimeout(ctx, time.Minute)
			defer cancel()
			results[i].result, results[i].reason = e.Resolve(ctx, ref)
		}(i, ref)
	}
	wg.Wait()
	for i, o := range results {
		switch o.result {
		case selfhosted.Missing:
			missing = append(missing, refs[i]+": "+o.reason)
		case selfhosted.Unreachable, selfhosted.Denied:
			unknown = append(unknown, refs[i]+": "+o.reason)
		}
	}
	return missing, unknown
}

func imagesReachable(ctx context.Context, e *Env) report.Result {
	const id = "images-reachable"
	r := e.rendered(ctx)
	if res, bad := e.renderUnavailable(id, r); bad {
		return res
	}
	missing, unknown := e.resolve(ctx, r.images)

	// Images the control plane hands to workloads are pulled when a function
	// or task starts, not during the upgrade. They are reported, and do not
	// decide this check.
	notes := r.gaps()
	if len(r.handed) > 0 {
		handedMissing, handedUnknown := e.resolve(ctx, r.handed)
		notes = append(notes, fmt.Sprintf("%d further image references outside pod specs (worker and sidecar images handed to workloads): %d resolve",
			len(r.handed), len(r.handed)-len(handedMissing)-len(handedUnknown)))
		for _, m := range handedMissing {
			notes = append(notes, "handed to workloads but "+m)
		}
		for _, u := range handedUnknown {
			notes = append(notes, "handed to workloads, not checked: "+u)
		}
	}
	switch {
	case len(missing) > 0:
		res := e.res(id, GroupConfig, report.Failed, "%d of %d images the upgrade pulls are missing or not accessible", len(missing), len(r.images))
		return with(res, append(append(missing, unknown...), notes...)...)
	case len(unknown) > 0:
		res := e.res(id, GroupConfig, report.Unknown, "%d of %d images the upgrade pulls could not be checked from this workstation", len(unknown), len(r.images))
		return with(res, append(unknown, notes...)...)
	}
	if len(r.gaps()) != 0 {
		return with(e.res(id, GroupConfig, report.Unknown, "only images from rendered stacks could be checked"), notes...)
	}
	return with(e.res(id, GroupConfig, report.Satisfied, "all %d images the upgrade pulls resolve in their registries", len(r.images)), notes...)
}

func imagesMatchRelease(ctx context.Context, e *Env) report.Result {
	r := e.rendered(ctx)
	if res, bad := e.renderUnavailable("images-match-release", r); bad {
		return res
	}
	released := e.Release.ImageVersions()
	if len(released) == 0 {
		return e.res("images-match-release", GroupConfig, report.Unknown, "the release package has no inventories, so released image versions are not known")
	}
	rendered := byRepository(r.images)
	pairs, notes := pairRepositories(rendered, released)
	notes = append(notes, r.gaps()...)
	var mismatched, outside []string
	matched := 0
	for _, ref := range r.images {
		name, tag, ok := release.SplitImage(ref)
		if !ok {
			notes = append(notes, "no comparable tag: "+ref)
			continue
		}
		want, known := released[pairs[name]]
		switch {
		case !known && containsString(e.Rules.ExternalImages, ref):
			outside = append(outside, ref)
		case !known || containsString(want, ""):
			notes = append(notes, "no release inventory version for "+ref)
		case containsString(want, tag):
			matched++
		default:
			mismatched = append(mismatched, fmt.Sprintf("%s: the render pulls %s, NVCF %s ships %s", name, tag, e.Release.Version, strings.Join(want, " or ")))
		}
	}
	incomplete := len(notes) > 0 || matched == 0
	if len(outside) > 0 {
		notes = append(notes, fmt.Sprintf("external images listed in the rules (not compared): %s", strings.Join(outside, ", ")))
	}
	if len(mismatched) > 0 {
		res := e.res("images-match-release", GroupConfig, report.Failed, "%d rendered images differ from NVCF %s; the environment file pins them", len(mismatched), e.Release.Version)
		return with(res, append(mismatched, notes...)...)
	}
	if incomplete {
		return with(e.res("images-match-release", GroupConfig, report.Unknown, "could not compare all tagged release images"), notes...)
	}
	return with(e.res("images-match-release", GroupConfig, report.Satisfied, "%d rendered images have the versions NVCF %s ships", matched, e.Release.Version), notes...)
}

var tagDigits = regexp.MustCompile(`\d+`)

// Match the guide's numeric comparison even when a component exceeds int.
// Keep each zero component as an empty string so it still counts in the key.
func versionKey(tag string) []string {
	parts := tagDigits.FindAllString(tag, -1)
	for i := range parts {
		parts[i] = strings.TrimLeft(parts[i], "0")
	}
	return parts
}

func lessKey(a, b []string) bool {
	for i := 0; i < len(a) && i < len(b); i++ {
		if len(a[i]) != len(b[i]) {
			return len(a[i]) < len(b[i])
		}
		if a[i] != b[i] {
			return a[i] < b[i]
		}
	}
	return len(a) < len(b)
}

// pairRepositories follows the guide's image comparison. Exact matches
// take precedence. A mirror is safe to infer only for a unique pair.
func pairRepositories[T any](left, right map[string][]T) (map[string]string, []string) {
	pairs := map[string]string{}
	unpaired := func(a, b map[string][]T) map[string][]string {
		out := map[string][]string{}
		for repo := range a {
			if _, ok := b[repo]; ok {
				pairs[repo] = repo
				continue
			}
			name := release.ImageName(repo)
			out[name] = append(out[name], repo)
		}
		return out
	}
	a, b := unpaired(left, right), unpaired(right, left)
	var notes []string
	for name, repos := range a {
		if len(b[name]) == 0 {
			continue
		}
		if len(repos) == 1 && len(b[name]) == 1 {
			pairs[repos[0]] = b[name][0]
		} else {
			notes = append(notes, "ambiguous mirror for "+name)
		}
	}
	sort.Strings(notes)
	return pairs, notes
}

func byRepository(refs []string) map[string][]string {
	out := map[string][]string{}
	for _, ref := range refs {
		if name, tag, ok := release.SplitImage(ref); ok && !containsString(out[name], tag) {
			out[name] = append(out[name], tag)
		}
	}
	return out
}

// runningImages lists the images of every Deployment, StatefulSet and
// DaemonSet, including init containers.
func runningImages(ctx context.Context, c kube.Reader) ([]imageUse, error) {
	type container struct{ Name, Image string }
	var out []imageUse
	for _, kind := range []string{"Deployment", "StatefulSet", "DaemonSet"} {
		var part kube.List
		if err := c.Read(ctx, &part, strings.ToLower(kind)+"s", "", "", ""); err != nil {
			return nil, err
		}
		for _, w := range part.Items {
			var spec struct {
				Template struct {
					Spec struct{ InitContainers, Containers []container }
				}
			}
			if json.Unmarshal(w.Spec, &spec) != nil {
				return nil, errors.New("invalid workload specification")
			}
			owner := workload{kind, w.Metadata.Namespace, w.Metadata.Name}
			for _, ct := range spec.Template.Spec.InitContainers {
				out = append(out, imageUse{owner, "initContainers/" + ct.Name, ct.Image})
			}
			for _, ct := range spec.Template.Spec.Containers {
				out = append(out, imageUse{owner, "containers/" + ct.Name, ct.Image})
			}
		}
	}
	return out, nil
}

func noImageMovesBack(ctx context.Context, e *Env) report.Result {
	r := e.rendered(ctx)
	if res, bad := e.renderUnavailable("no-image-moves-back", r); bad {
		return res
	}
	notes := r.gaps()
	var backward []string
	compared := 0
	for _, plane := range r.planes {
		running, err := runningImages(ctx, plane.cluster)
		if err != nil {
			notes = append(notes, fmt.Sprintf("the running images of %s could not be listed: %v", plane.label, shortErr(err)))
			continue
		}
		moves, gaps, count := compareImages(running, plane.images)
		backward = append(backward, moves...)
		notes = append(notes, gaps...)
		compared += count
	}
	switch {
	case len(backward) > 0:
		res := e.res("no-image-moves-back", GroupConfig, report.Failed, "%d images would move to an older version", len(backward))
		return with(res, append(backward, notes...)...)
	case len(notes) > 0:
		return with(e.res("no-image-moves-back", GroupConfig, report.Unknown, "some running images could not be paired"), notes...)
	case compared == 0:
		return e.res("no-image-moves-back", GroupConfig, report.Unknown, "no running image could be compared with the render")
	}
	return e.res("no-image-moves-back", GroupConfig, report.Satisfied, "no image moves to an older version (%d compared)", compared)
}

// Group digest pins with their repository for pairing only. A tag alongside
// a digest never proves the version that Kubernetes will actually pull.
func groupImages(uses []imageUse) map[string][]imageUse {
	groups := map[string][]imageUse{}
	for _, use := range uses {
		base, _, _ := strings.Cut(use.ref, "@")
		if name, _, ok := release.SplitImage(base); ok {
			groups[name] = append(groups[name], use)
		}
	}
	return groups
}

// Match containers before comparing versions. Helm can omit the namespace
// from the template. Resolve that case only when the version is unambiguous.
func matchingImages(target imageUse, candidates []imageUse) []imageUse {
	if target.name == "" { // Operator-managed images can lack a workload name.
		return candidates
	}
	var exact, unnamed []imageUse
	for _, old := range candidates {
		if old.name != target.name || old.kind != target.kind || old.container != target.container {
			continue
		}
		if target.namespace != "" && target.namespace == old.namespace {
			exact = append(exact, old)
		} else if target.namespace == "" || old.namespace == "" {
			unnamed = append(unnamed, old)
		}
	}
	if len(exact) > 0 {
		return exact
	}
	return unnamed
}

func runningTag(matched []imageUse) (string, bool) {
	var tag string
	for _, old := range matched {
		_, v, ok := release.SplitImage(old.ref)
		if !ok || (tag != "" && tag != v) {
			return "", false
		}
		tag = v
	}
	return tag, tag != ""
}

func compareImages(running, images []imageUse) ([]string, []string, int) {
	// Pair repositories within a container. A mirror for one workload can
	// be the current repository of another workload on the same cluster.
	type slot struct {
		workload
		container string
	}
	planned := make(map[slot][]imageUse)
	for _, target := range images {
		key := slot{target.workload, target.container}
		if target.name == "" {
			key = slot{} // Compare references without a workload by repository.
		}
		planned[key] = append(planned[key], target)
	}
	var backward, notes []string
	compared := 0
	for _, targets := range planned {
		target := targets[0]
		current := matchingImages(target, running)
		// An exact repository match cannot identify the intended namespace.
		// Check for conflicting sources before discarding mirror candidates.
		if target.name != "" && target.namespace == "" && ambiguousSources(current) {
			notes = append(notes, fmt.Sprintf("ambiguous running repositories across namespaces for %s %s %s", target.kind, target.name, target.container))
			continue
		}
		moves, gaps, count := compareContainerImages(current, targets)
		backward = append(backward, moves...)
		notes = append(notes, gaps...)
		compared += count
	}
	sort.Strings(backward)
	sort.Strings(notes)
	return backward, notes, compared
}

func ambiguousSources(current []imageUse) bool {
	for i := 1; i < len(current); i++ {
		if current[i].namespace != current[0].namespace {
			return len(groupImages(current)) != 1
		}
	}
	return false
}

func compareContainerImages(running, images []imageUse) ([]string, []string, int) {
	current, planned := groupImages(running), groupImages(images)
	pairs, notes := pairRepositories(planned, current)
	var backward []string
	compared := 0
	for _, target := range images {
		name, newTag, ok := release.SplitImage(target.ref)
		if !ok {
			notes = append(notes, "no comparable tag: "+target.ref)
			continue
		}
		label := name
		if target.name != "" {
			label = fmt.Sprintf("%s %s/%s %s (%s)", target.kind, target.namespace, target.name, target.container, name)
		}
		repo, paired := pairs[name]
		if !paired {
			// Only an existing container establishes a version to compare.
			if target.name != "" && len(running) > 0 {
				notes = append(notes, "cannot pair the running repository for "+label)
			}
			continue
		}
		curTag, ok := runningTag(current[repo])
		if !ok {
			notes = append(notes, "cannot identify a running tag for "+label)
			continue
		}
		curKey, newKey := versionKey(curTag), versionKey(newTag)
		if len(curKey) == 0 || len(newKey) == 0 {
			if curTag != newTag {
				notes = append(notes, "cannot compare image versions for "+label)
			}
			continue
		}
		compared++
		if lessKey(newKey, curKey) {
			backward = append(backward, fmt.Sprintf("%s: running %s, the render pulls %s", label, curTag, newTag))
		}
	}
	return backward, notes, compared
}

func (e *Env) registrationPath(cluster string) string {
	return filepath.Join(e.RegistrationDir, cluster+"-register-values.yaml")
}

// loadRegistration reads the identity fields of a registration values file.
func loadRegistration(path string) (map[string]string, error) {
	m, err := values.Load(path)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, k := range []string{"clusterID", "clusterGroupID", "clusterName", "ncaID"} {
		out[k] = strings.TrimSpace(values.String(m, k))
	}
	if out["clusterID"] == "" {
		return nil, fmt.Errorf("%s has no clusterID", filepath.Base(path))
	}
	return out, nil
}
