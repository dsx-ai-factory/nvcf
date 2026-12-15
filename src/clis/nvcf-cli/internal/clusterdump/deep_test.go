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

package clusterdump

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
)

func TestResourceCaptureWarnsOnUnencodableNumericValue(t *testing.T) {
	object := unstructuredObj("v1", "ConfigMap", "fixture", "invalid-number", map[string]interface{}{"invalid": math.NaN()})
	dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allCoreListKinds(), object)
	pc := &PlaneCollector{Dynamic: dc}
	resources, warnings := pc.collectResourcesIn(context.Background(), []string{"fixture"}, []schema.GroupVersionResource{{Version: "v1", Resource: "configmaps"}})
	assert.Empty(t, resources)
	require.Len(t, warnings, 1)
	assert.Contains(t, warnings[0], "marshal configmaps/invalid-number")
	assert.Contains(t, warnings[0], "NaN")
}

func TestICMSHelmCapturesOnlyRequestNamespace(t *testing.T) {
	object := unstructuredObj("v1", "ConfigMap", "helm-request", "settings", map[string]interface{}{"data": map[string]interface{}{"value": "fixture"}})
	dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allCoreListKinds(), object)
	pc := &PlaneCollector{Role: RoleControlPlane, Dynamic: dc, Kube: k8sfake.NewSimpleClientset()}
	resources, logs, warnings := pc.collectICMSHelmCaptures(context.Background(), []ICMSRequestSummary{{Name: "ignored", Type: "container"}, {Name: "helm-request", Type: "helm"}})
	assert.Empty(t, warnings)
	assert.Empty(t, logs)
	require.Len(t, resources, 1)
	assert.Equal(t, "helm-request", resources[0].Namespace)
	assert.Equal(t, "settings", resources[0].Name)
}

func TestRedactAllMasksConfigMapDataAndBinaryData(t *testing.T) {
	object := unstructuredObj("v1", "ConfigMap", "fixture", "settings", map[string]interface{}{
		"data": map[string]interface{}{"key": "fixture-secret"}, "binaryData": map[string]interface{}{"binary": "fixture-binary"},
	})
	redactObject(object, DumpOptions{Redact: RedactAll})
	data, _, err := unstructured.NestedStringMap(object.Object, "data")
	require.NoError(t, err)
	binary, _, err := unstructured.NestedStringMap(object.Object, "binaryData")
	require.NoError(t, err)
	assert.Equal(t, maskValue("fixture-secret"), data["key"])
	assert.Equal(t, maskValue("fixture-binary"), binary["binary"])
}

func TestResourceCaptureRequiresDynamicClient(t *testing.T) {
	pc := &PlaneCollector{Role: RoleControlPlane}
	resources, warnings, err := pc.collectStackResources(context.Background())
	require.ErrorContains(t, err, "dynamic client unavailable")
	assert.Empty(t, resources)
	assert.Empty(t, warnings)
}

func TestResourceCaptureSortsNamespacesAndObjectNames(t *testing.T) {
	var objects []runtime.Object
	for _, pair := range [][2]string{{"z-namespace", "first"}, {"a-namespace", "z-object"}, {"a-namespace", "a-object"}} {
		objects = append(objects, &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]interface{}{"namespace": pair[0], "name": pair[1]},
		}})
	}
	dc := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), objects...)
	pc := &PlaneCollector{Dynamic: dc}
	rows, warnings := pc.collectResourcesIn(context.Background(), []string{"z-namespace", "a-namespace"}, []schema.GroupVersionResource{{Version: "v1", Resource: "configmaps"}})
	assert.Empty(t, warnings)
	require.Len(t, rows, 3)
	assert.Equal(t, "a-namespace/a-object", rows[0].Namespace+"/"+rows[0].Name)
	assert.Equal(t, "a-namespace/z-object", rows[1].Namespace+"/"+rows[1].Name)
	assert.Equal(t, "z-namespace/first", rows[2].Namespace+"/"+rows[2].Name)
}

func TestDumpOptions(t *testing.T) {
	assert.False(t, DumpOptions{}.Deep())
	o := DumpOptions{Sections: map[string]bool{SectionResources: true}}
	assert.True(t, o.Deep())
	assert.True(t, o.Has(SectionResources))
	assert.False(t, o.Has(SectionLogs))

	all := DumpOptions{Sections: map[string]bool{SectionAll: true}}
	assert.True(t, all.Has(SectionLogs))
	assert.True(t, all.Has(SectionHelm))
	assert.True(t, all.Has("anything"), "SectionAll matches any section name")

	// Redaction defaults: empty mode masks secrets but not "all".
	assert.True(t, DumpOptions{}.redactSecrets())
	assert.False(t, DumpOptions{}.redactAll())
	assert.False(t, DumpOptions{Redact: RedactNone}.redactSecrets())
	assert.True(t, DumpOptions{Redact: RedactAll}.redactAll())
}

func TestMaskValue(t *testing.T) {
	assert.Equal(t, "", maskValue(""))
	assert.Equal(t, "****", maskValue("abcd"))
	// Long values keep a head/tail hint and are clearly marked.
	out := maskValue(strings.Repeat("x", 60))
	assert.True(t, strings.HasPrefix(out, "xxxx"))
	assert.Contains(t, out, "(redacted)")
	assert.NotContains(t, out, strings.Repeat("x", 40))
}

func TestRedactObject_Secret(t *testing.T) {
	secret := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata":   map[string]interface{}{"name": "s", "namespace": "nvcf"},
		"data": map[string]interface{}{
			"token": "c3VwZXItc2VjcmV0LXZhbHVlLXRoYXQtaXMtbG9uZw==",
		},
	}}
	redactObject(secret, DumpOptions{Redact: RedactSecrets})
	masked, _, _ := unstructured.NestedString(secret.Object, "data", "token")
	assert.NotEqual(t, "c3VwZXItc2VjcmV0LXZhbHVlLXRoYXQtaXMtbG9uZw==", masked)
	assert.Contains(t, masked, "(redacted)")

	// redact=none leaves the value intact.
	plain := &unstructured.Unstructured{Object: map[string]interface{}{
		"kind": "Secret",
		"data": map[string]interface{}{"token": "c3VwZXItc2VjcmV0LXZhbHVl"},
	}}
	redactObject(plain, DumpOptions{Redact: RedactNone})
	v, _, _ := unstructured.NestedString(plain.Object, "data", "token")
	assert.Equal(t, "c3VwZXItc2VjcmV0LXZhbHVl", v)
}

// allCoreListKinds maps every captured GVR to its List kind so the fake dynamic
// client can answer List for each.
func allCoreListKinds() map[schema.GroupVersionResource]string {
	return map[schema.GroupVersionResource]string{
		{Group: "", Version: "v1", Resource: "pods"}:                   "PodList",
		{Group: "", Version: "v1", Resource: "services"}:               "ServiceList",
		{Group: "", Version: "v1", Resource: "endpoints"}:              "EndpointsList",
		{Group: "", Version: "v1", Resource: "configmaps"}:             "ConfigMapList",
		{Group: "", Version: "v1", Resource: "secrets"}:                "SecretList",
		{Group: "", Version: "v1", Resource: "persistentvolumeclaims"}: "PersistentVolumeClaimList",
		{Group: "", Version: "v1", Resource: "serviceaccounts"}:        "ServiceAccountList",
		{Group: "apps", Version: "v1", Resource: "deployments"}:        "DeploymentList",
		{Group: "apps", Version: "v1", Resource: "statefulsets"}:       "StatefulSetList",
		{Group: "apps", Version: "v1", Resource: "daemonsets"}:         "DaemonSetList",
		{Group: "apps", Version: "v1", Resource: "replicasets"}:        "ReplicaSetList",
		{Group: "batch", Version: "v1", Resource: "jobs"}:              "JobList",
		{Group: "batch", Version: "v1", Resource: "cronjobs"}:          "CronJobList",
	}
}

func unstructuredObj(apiVersion, kind, ns, name string, extra map[string]interface{}) *unstructured.Unstructured {
	obj := map[string]interface{}{
		"apiVersion": apiVersion,
		"kind":       kind,
		"metadata":   map[string]interface{}{"name": name, "namespace": ns},
	}
	for k, v := range extra {
		obj[k] = v
	}
	return &unstructured.Unstructured{Object: obj}
}

func TestCollectStackResources(t *testing.T) {
	objs := []runtime.Object{
		unstructuredObj("v1", "ConfigMap", "nvcf", "cfg", map[string]interface{}{
			"data": map[string]interface{}{"key": "value"},
		}),
		unstructuredObj("v1", "Secret", "nvcf", "sec", map[string]interface{}{
			"data": map[string]interface{}{"password": "bG9uZy1zZWNyZXQtdmFsdWUtZm9yLXRlc3RpbmctMTIz"},
		}),
	}
	dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allCoreListKinds(), objs...)
	pc := &PlaneCollector{
		Role:       RoleControlPlane,
		Dynamic:    dc,
		Namespaces: []string{"nvcf"},
		Options:    DumpOptions{Sections: map[string]bool{SectionResources: true}, Redact: RedactSecrets},
	}

	got, warns, err := pc.collectStackResources(context.Background())
	require.NoError(t, err)
	assert.Empty(t, warns)
	require.Len(t, got, 2)

	// Deterministic order: configmaps before secrets.
	assert.Equal(t, "configmaps", got[0].Resource)
	assert.Equal(t, "secrets", got[1].Resource)
	// Secret body is redacted.
	assert.NotContains(t, string(got[1].YAML), "bG9uZy1zZWNyZXQtdmFsdWUtZm9yLXRlc3RpbmctMTIz")
	assert.Contains(t, string(got[1].YAML), "redacted")
	// ConfigMap body is captured verbatim under default redaction.
	assert.Contains(t, string(got[0].YAML), "value")
}

func TestCollectPodLogs(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "nvcf"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}},
	}
	kube := k8sfake.NewSimpleClientset(pod)
	pc := &PlaneCollector{
		Role:       RoleControlPlane,
		Kube:       kube,
		Namespaces: []string{"nvcf"},
		Options:    DumpOptions{Sections: map[string]bool{SectionLogs: true}},
	}
	got, _, err := pc.collectPodLogs(context.Background())
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "nvcf", got[0].Namespace)
	assert.Equal(t, "p1", got[0].Pod)
	assert.Equal(t, "main", got[0].Container)
	assert.NotEmpty(t, got[0].Body)
}

func sampleDeepDump() Dump {
	return Dump{
		CollectedAt: time.Date(2026, 6, 17, 0, 0, 0, 0, time.UTC),
		ControlPlane: &PlaneSnapshot{
			Role:    RoleControlPlane,
			Context: "k3d-cp",
			Resources: []CapturedResource{
				{Kind: "Secret", Resource: "secrets", Namespace: "nvcf", Name: "sec", YAML: []byte("kind: Secret\ndata:\n  password: '**** (redacted)'\n")},
			},
			PodLogs: []PodLog{
				{Namespace: "nvcf", Pod: "p1", Container: "main", Body: []byte("hello\n")},
				{Namespace: "nvcf", Pod: "p1", Container: "main", Previous: true, Truncated: true, Body: []byte("old\n")},
			},
			Warnings: []string{"helm: not found"},
		},
	}
}

func TestRenderDirectoryAndArchiveParity(t *testing.T) {
	d := sampleDeepDump()

	dir := t.TempDir()
	require.NoError(t, RenderDirectory(dir, d))

	// Expected files exist with the right content.
	secPath := filepath.Join(dir, "control-plane", "namespaces", "nvcf", "secrets", "sec.yaml")
	body, err := os.ReadFile(secPath)
	require.NoError(t, err)
	assert.Contains(t, string(body), "redacted")

	prevLog := filepath.Join(dir, "control-plane", "namespaces", "nvcf", "pods", "p1", "main.previous.log")
	pl, err := os.ReadFile(prevLog)
	require.NoError(t, err)
	assert.Contains(t, string(pl), "truncated")

	for _, top := range []string{"dump.json", "summary.txt", "upload.txt"} {
		_, err := os.Stat(filepath.Join(dir, top))
		assert.NoError(t, err, top)
	}
	up, err := os.ReadFile(filepath.Join(dir, "upload.txt"))
	require.NoError(t, err)
	assert.Contains(t, string(up), "summary.txt")
	assert.Contains(t, string(up), "helm: not found")

	// Archive contains exactly the same file set.
	var buf bytes.Buffer
	require.NoError(t, RenderArchive(&buf, d))
	archiveSet := map[string]bool{}
	gzr, err := gzip.NewReader(&buf)
	require.NoError(t, err)
	tr := tar.NewReader(gzr)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		archiveSet[h.Name] = true
	}

	dirSet := map[string]bool{}
	require.NoError(t, filepath.Walk(dir, func(p string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		dirSet[filepath.ToSlash(rel)] = true
		return nil
	}))
	assert.Equal(t, dirSet, archiveSet)
}

func TestRenderTextPlaneOptionalSections(t *testing.T) {
	longEvent := "event starts here " + strings.Repeat("detail ", 20)
	dump := Dump{
		ControlPlane: &PlaneSnapshot{
			Role:              RoleControlPlane,
			Context:           "",
			KubernetesVersion: "",
			Nodes:             NodeSummary{Ready: 2, Total: 3, GPUCount: 4},
			NodeDetails: []NodeRow{
				{Name: "not-ready", Ready: false, Schedulable: true, Roles: "worker", Age: HumanDuration(time.Hour)},
				{Name: "cordoned-pressure", Ready: true, Schedulable: false, Pressures: []string{"MemoryPressure"}, Age: HumanDuration(time.Hour)},
				{Name: "gpu-node", Ready: true, Schedulable: true, GPU: 4, KubeletVersion: "v1.30.1"},
				{Name: "cpu-node", Ready: true, Schedulable: true},
			},
			HelmReleases: []HelmRelease{
				{Name: "healthy-release", Status: "deployed"},
				{Name: "failed-release", Status: "failed"},
			},
			NVCFBackends: []NVCFBackendRow{{Name: "backend-a", AgentStatus: "Ready", NVCAVersion: "1.2.3", GPUCapacity: 4}},
			GPU: &GPUReconciliation{
				BackendCapacity: 4, BackendAllocated: 2, NodeAllocatedByPods: 1,
				MiniServiceReserved: 1, BackendAvailable: 2, Match: false,
				Cliques: []CliqueGPU{
					{Clique: "clique-a", Capacity: 2, Allocated: 1, Available: 1, Nodes: 1},
					{Clique: "clique-b", Capacity: 2, Allocated: 0, Available: 2, Nodes: 1},
				},
			},
			ICMSRequests: []ICMSRequestSummary{
				{Name: "request-ok", Type: "container", RequestStatus: "RequestSucceeded"},
				{Name: "request-failed", Type: "helm", RequestStatus: "RequestFailed", Failed: true},
			},
			Pods: []PodRow{
				{Namespace: "nvcf", Name: "healthy-pod", Ready: "1/1", Status: "Running"},
				{Namespace: "nvcf", Name: "unhealthy-pod", Ready: "0/1", Status: "Running"},
			},
			Events:          []EventRow{{Namespace: "nvcf", Object: "pod/test", Reason: "Failed", Message: longEvent}},
			StuckNamespaces: []StuckNamespace{{Name: "stuck-ns", RemainingObjects: []StuckObject{{Kind: "Pod", Name: "held"}}}},
			Warnings:        []string{"probe warning"},
		},
	}

	var out bytes.Buffer
	require.NoError(t, RenderText(&out, dump))
	text := out.String()
	for _, want := range []string{
		"(current context)", "Kubernetes   unknown", "2/3 ready  (4 GPU capacity)",
		"NotReady", "cordoned,MemoryPressure", "gpu-node", "cpu-node",
		"Helm Releases  (1 not deployed)", "failed-release", "backend-a",
		"MISMATCH", "clique-a", "clique-b", "ICMSRequests  2 total, 1 failed",
		"Pods  2 total, 1 unhealthy", "healthy-pod", "unhealthy-pod",
		"event starts here", "Stuck Namespaces (Terminating)",
		"stuck-ns: 1 object(s) holding finalizers", "probe warning",
	} {
		assert.Contains(t, text, want)
	}
	assert.NotContains(t, text, longEvent)
	require.Contains(t, text, "event starts here")
	eventLine := strings.Split(strings.Split(text, "event starts here")[1], "\n")[0]
	assert.LessOrEqual(t, len(eventLine), 80)
}

func TestRenderDirectoryKeepsHostileNamesInsideDumpRoot(t *testing.T) {
	d := Dump{
		CollectedAt: time.Date(2026, 6, 17, 0, 0, 0, 0, time.UTC),
		ControlPlane: &PlaneSnapshot{
			Role: RoleControlPlane,
			Resources: []CapturedResource{
				{Kind: "ConfigMap", Resource: "configmaps", Namespace: "nvcf", Name: "../../../../escape", YAML: []byte("escaped: true\n")},
				{Kind: "ConfigMap", Resource: "..", Namespace: "..", Name: "..", YAML: []byte("dots: true\n")},
			},
			PodLogs: []PodLog{
				{Namespace: "../ns", Pod: "../../pod", Container: "../../../c", Body: []byte("log\n")},
			},
			StuckNamespaces: []StuckNamespace{{Name: "../../stuck"}},
			HelmDetails:     []HelmReleaseDetail{{Namespace: "..", Name: "../../rel", Manifest: "kind: List\n"}},
		},
	}

	parent := t.TempDir()
	dir := filepath.Join(parent, "a", "b", "bundle")
	require.NoError(t, RenderDirectory(dir, d))

	require.NoError(t, filepath.Walk(parent, func(p string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		require.NoError(t, err)
		assert.True(t, filepath.IsLocal(rel), "file written outside the dump root: %s", p)
		return nil
	}))

	var buf bytes.Buffer
	require.NoError(t, RenderArchive(&buf, d))
	gzr, err := gzip.NewReader(&buf)
	require.NoError(t, err)
	tr := tar.NewReader(gzr)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		assert.True(t, filepath.IsLocal(filepath.FromSlash(h.Name)), "archive entry leaves the root: %s", h.Name)
	}
}

func TestRenderDirectoryDoesNotFollowSymlinkOutOfRoot(t *testing.T) {
	outside := t.TempDir()
	dir := t.TempDir()
	require.NoError(t, os.Symlink(outside, filepath.Join(dir, "control-plane")))

	err := RenderDirectory(dir, sampleDeepDump())
	require.Error(t, err)
	entries, readErr := os.ReadDir(outside)
	require.NoError(t, readErr)
	assert.Empty(t, entries)
}

func TestPathSegment(t *testing.T) {
	for in, want := range map[string]string{
		"ok":        "ok",
		"":          "_",
		".":         "_",
		"..":        "__",
		"a/b":       "a_b",
		`a\b`:       "a_b",
		"../x":      ".._x",
		"a\x00b":    "a_b",
		"..yaml.":   "..yaml.",
		"con":       "con_",
		"NUL":       "NUL_",
		"aux.yaml":  "aux_yaml",
		"com1":      "com1_",
		"LPT9":      "LPT9_",
		"com\u00b9": "com\u00b9_",
		"prn .x":    "prn _x",
		"console":   "console",
		"com10":     "com10",
		"nullable":  "nullable",
	} {
		assert.Equal(t, want, pathSegment(in), in)
	}

	// A 250-byte name plus ".yaml" is the 255-byte filename limit; the
	// reserved-name encoding must not push it over.
	long := "con." + strings.Repeat("a", 246)
	assert.Len(t, pathSegment(long), len(long))
	assert.Equal(t, "con_"+strings.Repeat("a", 246), pathSegment(long))
}

func TestDumpTreeOptionalSectionsAndSinkFailures(t *testing.T) {
	compute := &PlaneSnapshot{
		Role:            RoleComputePlane,
		Resources:       []CapturedResource{{Namespace: "unit", Resource: "configmaps", Name: "sample", YAML: []byte("kind: ConfigMap\n")}},
		PodLogs:         []PodLog{{Namespace: "unit", Pod: "pod-1", Container: "main", Previous: true, Truncated: true, Body: []byte("log-body")}},
		ICMSRequests:    []ICMSRequestSummary{{Name: "request-1", Namespace: "unit", Type: "helm", FunctionID: "function-1", RequestStatus: "Failed", Failed: true}},
		GPU:             &GPUReconciliation{NodeCapacity: 4, NodeAllocatedByPods: 1, MiniServiceReserved: 1, BackendCapacity: 4, BackendAllocated: 3, BackendAvailable: 1, Notes: []string{"allocation mismatch"}, Cliques: []CliqueGPU{{Clique: "clique-a", Nodes: 1, Capacity: 4, Allocated: 1, Available: 3}}},
		StuckNamespaces: []StuckNamespace{{Name: "unit", Conditions: []string{"content remains"}, RemainingObjects: []StuckObject{{Kind: "Pod", Name: "pod-1", Finalizers: []string{"example.test/finalizer"}}}}},
		HelmDetails:     []HelmReleaseDetail{{Name: "release-1", Namespace: "unit", Manifest: "kind: ConfigMap\n", Values: map[string]any{"image": "example/image:test"}}},
		Warnings:        []string{"fixture warning"},
	}
	dump := Dump{CollectedAt: fixedNow, ControlPlane: &PlaneSnapshot{Role: RoleControlPlane, GPU: &GPUReconciliation{Match: true}}, ComputePlane: compute}
	files := map[string][]byte{}
	err := writeDumpTree(dump, func(name string, body []byte) error { files[name] = append([]byte(nil), body...); return nil })
	require.NoError(t, err)
	assert.Contains(t, string(files["compute-plane/gpu-reconciliation.txt"]), "Status: MISMATCH")
	assert.Contains(t, string(files["control-plane/gpu-reconciliation.txt"]), "Status: MATCH")
	assert.Contains(t, string(files["upload.txt"]), "allocation mismatch")
	assert.Contains(t, string(files["upload.txt"]), "fixture warning")
	assert.Equal(t, "log-body", string(compute.PodLogs[0].Body), "rendering must not mutate captured logs")
	for name, body := range files {
		if strings.HasSuffix(name, ".previous.log") {
			assert.Contains(t, string(body), truncationNotice)
		}
	}
	sentinel := errors.New("fixture sink failure")
	for name := range files {
		t.Run(name, func(t *testing.T) {
			err := writeDumpTree(dump, func(path string, _ []byte) error {
				if path == name {
					return sentinel
				}
				return nil
			})
			require.ErrorIs(t, err, sentinel)
		})
	}
	bad := Dump{ControlPlane: &PlaneSnapshot{HelmDetails: []HelmReleaseDetail{{Values: map[string]any{"invalid": make(chan int)}}}}}
	err = writeDumpTree(bad, func(string, []byte) error { t.Error("invalid dump must fail before writing"); return nil })
	require.ErrorContains(t, err, "marshal dump.json")
}

type localCoverageHelmDetails struct {
	fakeHelm
	manifestErr, errorValues error
}

func (h *localCoverageHelmDetails) GetManifest(context.Context, string, string, string) (string, error) {
	return "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: sample\n", h.manifestErr
}

func (h *localCoverageHelmDetails) GetValues(context.Context, string, string, string) (map[string]any, error) {
	return map[string]any{"password": "fixture-secret", "replicas": 2}, h.errorValues
}

func TestHelmDetailCollectionLocalFailures(t *testing.T) {
	sentinel := errors.New("fixture detail error")
	for _, tc := range []struct {
		name                            string
		listErr, manifestErr, valuesErr error
		wantWarnings                    int
	}{
		{name: "success"}, {name: "list error", listErr: sentinel, wantWarnings: 1},
		{name: "manifest error", manifestErr: sentinel, wantWarnings: 1},
		{name: "values error", valuesErr: sentinel, wantWarnings: 1},
		{name: "both detail errors", manifestErr: sentinel, valuesErr: sentinel, wantWarnings: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &localCoverageHelmDetails{fakeHelm: fakeHelm{releases: []HelmRelease{{Name: "release-1", Namespace: "unit"}}, err: tc.listErr}, manifestErr: tc.manifestErr, errorValues: tc.valuesErr}
			collector := &PlaneCollector{Helm: h, Context: "local"}
			details, warnings := collector.collectHelmDetails(context.Background())
			require.Len(t, warnings, tc.wantWarnings)
			if tc.listErr != nil {
				require.Empty(t, details)
				return
			}
			require.Len(t, details, 1)
			if tc.manifestErr == nil {
				assert.Contains(t, details[0].Manifest, "ConfigMap")
			}
			if tc.valuesErr == nil {
				assert.NotEqual(t, "fixture-secret", details[0].Values["password"])
				assert.Equal(t, 2, details[0].Values["replicas"])
			}
		})
	}
	collector := &PlaneCollector{Helm: &fakeHelm{}}
	details, warnings := collector.collectHelmDetails(context.Background())
	assert.Empty(t, details)
	assert.Empty(t, warnings)
}

func TestHelmRunnerWithLocalExecutable(t *testing.T) {
	for _, mode := range []string{"success", "invalid", "failure", "missing"} {
		t.Run(mode, func(t *testing.T) {
			bin := t.TempDir()
			t.Setenv("PATH", bin)
			if mode != "missing" {
				script := `#!/bin/sh
if [ "$1" = --kube-context ]; then shift 2; fi
case "$1 $2" in
  "list -A") echo '[{"name":"release","namespace":"fixture","chart":"chart-1","app_version":"1.2","status":"deployed","updated":"now"}]' ;;
  "get manifest") echo 'apiVersion: v1' ;;
  "get values") echo '{"replicas":3}' ;;
  *) exit 2 ;;
esac
`
				if mode == "invalid" {
					script = "#!/bin/sh\necho '{'\n"
				}
				if mode == "failure" {
					script = "#!/bin/sh\nexit 1\n"
				}
				require.NoError(t, os.WriteFile(filepath.Join(bin, "helm"), []byte(script), 0o755))
			}
			runner := &execHelmRunner{}
			for _, kubeCtx := range []string{"", "fixture-context"} {
				releases, listErr := runner.ListReleases(context.Background(), kubeCtx)
				manifest, manifestErr := runner.GetManifest(context.Background(), kubeCtx, "release", "fixture")
				values, valuesErr := runner.GetValues(context.Background(), kubeCtx, "release", "fixture")
				if mode == "success" {
					require.NoError(t, listErr)
					require.Len(t, releases, 1)
					assert.Equal(t, "release", releases[0].Name)
					assert.Equal(t, "1.2", releases[0].AppVersion)
					require.NoError(t, manifestErr)
					assert.Contains(t, manifest, "apiVersion: v1")
					require.NoError(t, valuesErr)
					assert.Equal(t, float64(3), values["replicas"])
				} else {
					require.Error(t, listErr)
					require.Error(t, valuesErr)
					if mode != "invalid" {
						require.Error(t, manifestErr)
					}
				}
			}
		})
	}
}

func TestMiniServiceGPUReservationsMixedRequests(t *testing.T) {
	makeRequest := func(instance map[string]interface{}, count interface{}, includeCount bool) unstructured.Unstructured {
		info := map[string]interface{}{}
		if includeCount {
			info["requestedGPUCount"] = count
		}
		return unstructured.Unstructured{Object: map[string]interface{}{
			"spec":   map[string]interface{}{"creationMsgInfo": info},
			"status": map[string]interface{}{"instances": map[string]interface{}{"instance": instance, "ignored": "not a map"}},
		}}
	}
	requests := []unstructured.Unstructured{
		{},
		makeRequest(map[string]interface{}{"instanceType": "MiniService"}, int64(4), true),
		makeRequest(map[string]interface{}{"type": "MiniService"}, nil, false),
		makeRequest(map[string]interface{}{"type": "MiniService"}, int64(0), true),
		makeRequest(map[string]interface{}{"type": "Function"}, int64(9), true),
	}
	assert.Equal(t, int64(5), miniServiceReservedGPU(requests))
}

func TestHelmRedactionCollectionsAndEmptyDocuments(t *testing.T) {
	got := redactValueTree("password", []interface{}{"dummy", map[string]interface{}{"token": "secret"}})
	require.Len(t, got, 2)
	require.NotContains(t, fmt.Sprint(got), "dummy")
	require.Equal(t, "fixture", redactManifest("fixture", DumpOptions{Redact: RedactNone}))
	require.Empty(t, redactManifest("", DumpOptions{}))
	require.Equal(t, "[", redactYAMLDoc([]byte("["), DumpOptions{}))
	require.Equal(t, "- a\n- b", redactYAMLDoc([]byte("- a\n- b"), DumpOptions{}))
	require.Equal(t, "plain", redactYAMLDoc([]byte("plain"), DumpOptions{}))
}

type archiveFailureWriter struct{}

func (archiveFailureWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestArchiveWriterFailureAndZeroCollectionTime(t *testing.T) {
	require.Error(t, RenderArchive(archiveFailureWriter{}, Dump{}))
	var out bytes.Buffer
	require.NoError(t, RenderArchive(&out, Dump{}))
	gz, err := gzip.NewReader(&out)
	require.NoError(t, err)
	defer gz.Close()
	entry, err := tar.NewReader(gz).Next()
	require.NoError(t, err)
	require.Equal(t, int64(0), entry.ModTime.Unix())
	// Random-looking deterministic content prevents gzip buffering all payload
	// until Close, so an underlying writer error reaches the tar write path.
	var body strings.Builder
	for i := 0; i < 20000; i++ {
		fmt.Fprintf(&body, "%08x", uint32(i)*2654435761)
	}
	d := Dump{ControlPlane: &PlaneSnapshot{Context: body.String()}}
	require.Error(t, RenderArchive(archiveFailureWriter{}, d))
}

func TestGPUReconciliationSkipsCPUNodesAndSortsDistinctCliques(t *testing.T) {
	first, second := readyNode("first", 2), readyNode("second", 3)
	first.Labels = map[string]string{gpuCliqueLabel: "z"}
	second.Labels = map[string]string{gpuCliqueLabel: "a"}
	cpu := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "cpu-only"}}
	pc := &PlaneCollector{Kube: k8sfake.NewSimpleClientset(first, second, cpu), Dynamic: newDynamicFake()}
	result, warnings := pc.collectGPUReconciliation(context.Background())
	require.Empty(t, warnings)
	require.Equal(t, int64(5), result.NodeCapacity)
	require.Len(t, result.Cliques, 2)
	assert.Equal(t, "a", result.Cliques[0].Clique)
	assert.Equal(t, "z", result.Cliques[1].Clique)
}
