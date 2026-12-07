// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
)

// The pods of a disaggregated DeepSeek function as NVCA submitted them
// (testdata/realpods): taken from a live namespace, with status and every
// nvsnap admission patch removed and identifiers replaced.
var realPods = []string{"frontend", "decode-leader", "decode-worker", "prefill", "utils", "smb-server"}

// realPodsNamespace is the namespace the fixtures were taken in; a pod
// loaded into another namespace names that one instead, as a new
// deployment's pods do.
const realPodsNamespace = "sr-00000000-0000-0000-0000-000000000001"

func realPod(t *testing.T, name, ns string) *corev1.Pod {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "realpods", name+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var p corev1.Pod
	if err := json.Unmarshal([]byte(strings.ReplaceAll(string(raw), realPodsNamespace, ns)), &p); err != nil {
		t.Fatal(err)
	}
	return &p
}

func realShape(t *testing.T) nsShape {
	return nsShape{"real", func(ns, _ string) []*corev1.Pod {
		var out []*corev1.Pod
		for _, n := range realPods {
			out = append(out, realPod(t, n, ns))
		}
		return out
	}}
}

// productionMutator configures m as the agent does on a CRIU cluster
// (agent webhook_integration.go): gpushare by default, CRIU capture, the
// liveness budget, the shared Dynamo namespace, the node bundle and the
// node model cache.
func productionMutator(m *Mutator) *Mutator {
	m.CRIUCapture = true
	m.GPUShareByDefault = true
	m.GPUShareIBVByDefault = true
	m.GPUShareHostRoot = "/var/lib/containerd/nvsnap-checkpoints/gpushare-pods"
	m.BundleID = "bundle-1"
	m.CaptureLivenessBudget = 300
	m.CaptureHold = true
	m.CaptureCandidate = func(context.Context, *corev1.Pod) bool { return true }
	m.DynamoNamespace = "nvcf-nvsnap"
	m.Kube = fake.NewSimpleClientset()
	m.NodeModelCache = &NodeModelCache{Root: "/var/lib/nvsnap-model-cache", Wait: 600, PlanWait: 600, Tenants: anyTenant{}}
	return m
}

type anyTenant struct{}

func (anyTenant) Scope(context.Context, string) string { return "tenant:nca=a" }

// flatPod is a pod as path -> value: list entries with a name are keyed by
// it, so one added entry does not shift every later one.
func flatPod(t *testing.T, p *corev1.Pod) map[string]string {
	t.Helper()
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	var walk func(string, any)
	walk = func(path string, v any) {
		switch x := v.(type) {
		case map[string]any:
			for k, e := range x {
				walk(path+"/"+jsonPointerEscape(k), e)
			}
		case []any:
			for i, e := range x {
				key := fmt.Sprint(i)
				if m, ok := e.(map[string]any); ok {
					if n, ok := m["name"].(string); ok {
						key = jsonPointerEscape(n)
					} else if n, ok := m["conditionType"].(string); ok {
						key = jsonPointerEscape(n)
					}
				}
				walk(path+"/"+key, e)
			}
		default:
			b, _ := json.Marshal(x)
			out[path] = string(b)
		}
	}
	walk("", v)
	return out
}

// podDiff lists the leaves where a and b differ, grouped by the entry they
// belong to (a container's env var, a volume, an annotation).
func podDiff(t *testing.T, a, b *corev1.Pod) map[string]bool {
	fa, fb := flatPod(t, a), flatPod(t, b)
	out := map[string]bool{}
	for k, v := range fa {
		if fb[k] != v {
			out[diffEntry(k)] = true
		}
	}
	for k := range fb {
		if _, ok := fa[k]; !ok {
			out[diffEntry(k)] = true
		}
	}
	delete(out, "/status")
	return out
}

var entryOf = regexp.MustCompile(`^(/metadata/(annotations|labels)/[^/]+|/spec/(initContainers|containers)/[^/]+/(env|volumeMounts)/[^/]+|/spec/(initContainers|containers)/[^/]+/[^/]+|/spec/(volumes|readinessGates)/[^/]+|/spec/[^/]+|/metadata/[^/]+)`)

func diffEntry(path string) string {
	if m := entryOf.FindString(path); m != "" {
		return m
	}
	return path
}

// placeholderMechanics are the differences between a restore placeholder
// and a cold admission of the same pod that make it a placeholder, each
// with why. The parity test fails on any other.
var placeholderMechanics = []struct {
	entry *regexp.Regexp
	why   string
}{
	{regexp.MustCompile(`^/metadata/annotations/nvsnap\.io~1(criu-restore|criu-group|criu-group-ordinal|criu-group-size|ns-session|ns-slot|criu-restore-container)$`),
		"names the checkpoint, group, session and slot the agent restores into the pod"},
	{regexp.MustCompile(`^/metadata/labels/nvsnap\.io~1criu-group$`), "nvsnap-server's watch of a restore's pods"},
	{regexp.MustCompile(`^/spec/containers/RESTORED/(command|args)$`), "the restored container idles under nvsnap-idle, with its own argv to start cold in place"},
	{regexp.MustCompile(`^/spec/containers/RESTORED/(livenessProbe|startupProbe)$`), "the restored container's probes would kill it before the restore"},
	{regexp.MustCompile(`^/spec/volumes/nvsnap-(criu-checkpoints|restore-work)$`), "the checkpoint's images and the restore's work directory"},
	{regexp.MustCompile(`^/spec/containers/RESTORED/volumeMounts/nvsnap-(criu-checkpoints|restore-work)$`), "the checkpoint's images and the restore's work directory"},
	{regexp.MustCompile(`^/spec/volumes/nvsnap-gpushare-store$`), "the checkpoint's chunk store, read-only, not the pod's own empty one"},
	{regexp.MustCompile(`^/spec/containers/RESTORED/volumeMounts/nvsnap-gpushare-store$`), "the checkpoint's chunk store, read-only, not the pod's own empty one"},
	{regexp.MustCompile(`^/spec/containers/RESTORED/env/(LD_PRELOAD|NCCL_IBVERBS_LIB|NVSNAP_GPUSHARE_FABRIC|NVSNAP_POD_UID)$`),
		"the restored process keeps the gpushare env it was captured with; one started cold in place runs without the library, which would otherwise write into the checkpoint's store"},
	{regexp.MustCompile(`^/spec/volumes/nvsnap-criu-bundle$`), "the bundle version the checkpoint recorded, on the capture's node, not the companion directory of the current one"},
	{regexp.MustCompile(`^/spec/(volumes|containers/RESTORED/volumeMounts)/nvsnap-helper$`), "nvsnap-idle runs from the helper"},
	{regexp.MustCompile(`^/spec/affinity$`), "the node that holds the checkpoint"},
	{regexp.MustCompile(`^/spec/initContainers/nvsnap-reserve-pids(/.*)?$`), "raises the pid floor so the restored pids are free (shared process namespace)"},
	{regexp.MustCompile(`^(/metadata/annotations/nvsnap\.io~1hold-invocations|/spec/volumes/nvsnap-(hold|worker)|/spec/containers/[^/]+/volumeMounts/nvsnap-(hold|worker))$`),
		"a namespace with a usable capture is not captured again, so its worker is not held for one (nsCaptureAdmission)"},
	{regexp.MustCompile(`^/spec/readinessGates/nvsnap\.io~1(capture-settled|restored)$`), "a placeholder is gated on its restore, not held for a capture"},
}

// mechanicsWhy returns why entry is a placeholder's own, or "": restored
// names the container the checkpoint restores into.
func mechanicsWhy(entry, restored string) string {
	for _, m := range placeholderMechanics {
		re := m.entry
		if restored != "" && strings.Contains(re.String(), "RESTORED") {
			re = regexp.MustCompile(strings.ReplaceAll(re.String(), "RESTORED", regexp.QuoteMeta(jsonPointerEscape(restored))))
		}
		if re.MatchString(entry) {
			return m.why
		}
	}
	return ""
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// checkParity fails on each difference between cold and placeholder that
// is not placeholder mechanics, and logs every difference with its reason.
func checkParity(t *testing.T, cold, placeholder *corev1.Pod) {
	t.Helper()
	restored := placeholder.Annotations[CRIURestoreContainerAnnotation]
	for _, e := range sortedKeys(podDiff(t, cold, placeholder)) {
		if why := mechanicsWhy(e, restored); why != "" {
			t.Logf("  intended  %s: %s", e, why)
			continue
		}
		t.Errorf("unjustified %s: cold %s, placeholder %s", e, leaf(t, cold, e), leaf(t, placeholder, e))
	}
}

// leaf is what pod has under entry, for the failure message.
func leaf(t *testing.T, pod *corev1.Pod, entry string) string {
	var parts []string
	for k, v := range flatPod(t, pod) {
		if k == entry || strings.HasPrefix(k, entry+"/") {
			parts = append(parts, strings.TrimPrefix(k, entry)+"="+v)
		}
	}
	sort.Strings(parts)
	s := strings.Join(parts, " ")
	if s == "" {
		return "(absent)"
	}
	if len(s) > 160 {
		s = s[:160] + "..."
	}
	return s
}

func mutated(t *testing.T, m *Mutator, pod *corev1.Pod) *corev1.Pod {
	t.Helper()
	patches, err := m.Mutate(context.Background(), pod)
	if err != nil {
		t.Fatal(err)
	}
	return applyPatches(t, pod, patches)
}

// Every pod of a real function admitted as a restore placeholder, by each
// path that admits one, differs from its cold admission only by what makes
// it a placeholder.
func TestPlaceholderParityOnRealPods(t *testing.T) {
	t.Run("namespace capture v2", func(t *testing.T) {
		b := newNSBed(t)
		productionMutator(b.m)
		b.labels["sr-cold"] = nsFnLabels
		b.labels["sr-b"] = nsFnLabels
		rec := recordOf(t, realShape(t), "sr-src", b.scale)
		b.records[rec.Key] = rec
		// The cold admission: the same pods in a namespace of another
		// function, which has no capture.
		cold := newNSBed(t)
		productionMutator(cold.m)
		cold.labels["sr-b"] = map[string]string{"function-version-id": "fv-other"}
		for _, n := range realPods {
			t.Run(n, func(t *testing.T) {
				ph := b.admit(t, realPod(t, n, "sr-b"))
				c := cold.admit(t, realPod(t, n, "sr-b"))
				if member := ph.Annotations[nscapture.SessionAnnotation] != ""; member != (n != "utils" && n != "smb-server") {
					t.Fatalf("member %v: the platform's worker and storage pods are left to the platform, every other pod is a member", member)
				}
				// The admission's name and uid are the bed's, not the webhook's.
				ph.Name, ph.UID, c.Name, c.UID = "", "", "", ""
				checkParity(t, c, ph)
			})
		}
	})
	t.Run("v1 group", func(t *testing.T) {
		for _, n := range realPods {
			t.Run(n, func(t *testing.T) {
				pod := realPod(t, n, "sr-b")
				probe, _ := groupMutator(t, CRIUGroup{}, "")
				productionMutator(probe)
				// A capture of the pod's whole instance.
				g := CRIUGroup{GPUShare: true}
				for i := 0; i < probe.groupSize(context.Background(), pod); i++ {
					g.Checkpoints = append(g.Checkpoints, fmt.Sprintf("r%d__1", i))
					g.Nodes = append(g.Nodes, "node-a")
				}
				m, _ := groupMutator(t, g, "")
				productionMutator(m)
				cm, _ := groupMutator(t, g, "")
				productionMutator(cm)
				cm.CRIUGroups = nil
				ph := mutated(t, m, pod)
				if rank := ph.Annotations[CRIURestoreAnnotation] != ""; rank != (gpuRequest(pod) > 0) {
					t.Fatalf("rank %v: every GPU pod of the instance is a rank", rank)
				}
				checkParity(t, mutated(t, cm, realPod(t, n, "sr-b")), ph)
			})
		}
	})
	t.Run("v1 single", func(t *testing.T) {
		for _, n := range realPods {
			t.Run(n, func(t *testing.T) {
				pod := realPod(t, n, "sr-b")
				man := criuCaptureRecord()
				man.SourcePodMeta[checkpointstore.CRIUScopeMetaKey] = CRIUNamespaceScope("sr-b")
				if gpuRequest(pod) > 0 {
					man.SourcePodMeta["gpushare"] = "true" // captured under the library, as the cold admission places it
				}
				m := productionMutator(criuMutator(t, man))
				m.MainContainer = 0
				// The same pod with no capture behind its restore-from stamp.
				cm := productionMutator(&Mutator{Backend: newBackend(t), CheckpointHostRoot: m.CheckpointHostRoot})
				pod.Annotations[RestoreFromAnnotation] = "abc123"
				ph := mutated(t, m, pod)
				if ph.Annotations[CRIURestoreAnnotation] == "" {
					t.Fatal("not admitted as the placeholder")
				}
				checkParity(t, mutated(t, cm, pod), ph)
			})
		}
	})
}

// A pod stamped with restore-from that restores nothing is admitted as a
// cold pod is, by every path that starts it cold: a stamp nothing resolves
// (auto without a composer), and a stamp with no capture behind it.
func TestStampedColdStartIsTheColdAdmission(t *testing.T) {
	for _, n := range realPods {
		t.Run(n, func(t *testing.T) {
			m := productionMutator(&Mutator{Backend: newBackend(t), CheckpointHostRoot: "/var/lib/containerd/nvsnap-checkpoints"})
			cold := mutated(t, m, realPod(t, n, "sr-b"))
			for _, stamp := range []string{"auto", "abc123"} {
				m.Composer = nil
				pod := realPod(t, n, "sr-b")
				pod.Annotations[RestoreFromAnnotation] = stamp
				got := mutated(t, m, pod)
				delete(got.Annotations, RestoreFromAnnotation)
				for _, e := range sortedKeys(podDiff(t, cold, got)) {
					t.Errorf("restore-from %s: %s: cold %s, stamped %s", stamp, e, leaf(t, cold, e), leaf(t, got, e))
				}
			}
		})
	}
}

// No path that admits a pod does without its admission identity, and every
// part a path does without says why.
func TestNoPathReplacesTheIdentity(t *testing.T) {
	for name, table := range map[string]map[planPart]string{"placeholder": placeholderReplaces, "source": sourceReplaces, "cold start": coldStartReplaces} {
		if _, ok := table[partIdentity]; ok {
			t.Errorf("%s replaces the admission identity", name)
		}
		for part, why := range table {
			if why == "" || part >= numPlanParts {
				t.Errorf("%s: part %d without a reason", name, part)
			}
		}
	}
}
