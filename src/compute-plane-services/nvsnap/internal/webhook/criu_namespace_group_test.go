// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/election"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/modelvolume"
)

// cliquePod is GPU pod idx of Grove PodClique clique: a plain PodClique
// pod, an instance of one pod by its own labels.
func cliquePod(clique, idx string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: clique + "-" + idx, Namespace: "sr-new",
			Labels: map[string]string{GroveCliqueLabel: clique, GroveCliquePodIndexLabel: idx}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "engine", Image: "vllm", Command: []string{"vllm"}, Args: []string{"serve", "m"},
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("2")}},
		}}},
	}
}

// nsGroup is a namespace group record of four GPU ranks (decode rank 0
// first) and a frontend.
func nsGroup() CRIUGroup {
	return CRIUGroup{NamespaceGroup: true,
		Checkpoints: []string{"d0__1", "pa0__1", "pa1__1", "pb0__1", "fe__1"},
		Nodes:       []string{"n0", "n1", "n2", "n3", "n4"},
		Companion:   []bool{false, false, false, false, true},
		RankSlots:   []string{"dec-ldr/0", "prefilla/0", "prefilla/1", "prefillb/0", ""},
		GPUShare:    true}
}

// A GPU pod of a namespace group's capture restores the rank of its own
// slot (PodClique and index), claimed, whatever its own group's size, and
// is marked a namespace group's placeholder.
func TestCRIUGroupRestore_NamespaceGroupPlacesBySlot(t *testing.T) {
	m, asked := groupMutator(t, nsGroup(), "")
	var claimed []int
	m.CRIUGroupSlot = func(_ context.Context, _ *corev1.Pod, g CRIUGroup, slots []int) (int, error) {
		if !g.NamespaceGroup {
			t.Error("claim asked without the namespace group")
		}
		claimed = append(claimed, slots...)
		return slots[0], nil
	}
	m.CRIUGroupAdmits = func(context.Context, *corev1.Pod, CRIUGroup) (bool, string) { return true, "" }
	for _, tc := range []struct {
		pod     *corev1.Pod
		ordinal string
		ckpt    string
	}{
		{cliquePod("prefilla", "1"), "2", "pa1__1"},
		{cliquePod("prefillb", "0"), "3", "pb0__1"},
		{cliquePod("dec-ldr", "0"), "0", "d0__1"},
	} {
		patches, err := m.Mutate(context.Background(), tc.pod)
		if err != nil {
			t.Fatal(err)
		}
		a := applyPatches(t, tc.pod, patches).Annotations
		if a[CRIURestoreAnnotation] != tc.ckpt || a[CRIUGroupOrdinalAnnotation] != tc.ordinal || a[CRIUGroupSizeAnnotation] != "5" ||
			a[CRIUGroupAnnotation] != *asked || a[CRIUNamespaceGroupAnnotation] != "true" {
			t.Errorf("%s: annotations %v; want rank %s (%s) of 5, a namespace group's placeholder", tc.pod.Name, a, tc.ordinal, tc.ckpt)
		}
	}
	if len(claimed) != 3 || claimed[0] != 2 || claimed[1] != 3 || claimed[2] != 0 {
		t.Errorf("claimed %v, want each pod's own rank", claimed)
	}
}

// A pod with no rank of its slot in the capture, a slot another pod
// claimed, or no slot claims at all, starts cold; so does a plain
// PodClique pod under a capture that is not a namespace group's (sizes
// differ, as before).
func TestCRIUGroupRestore_NamespaceGroupColdStarts(t *testing.T) {
	ok := func(_ context.Context, _ *corev1.Pod, _ CRIUGroup, slots []int) (int, error) { return slots[0], nil }
	taken := func(context.Context, *corev1.Pod, CRIUGroup, []int) (int, error) {
		return 0, errors.New("every slot is taken")
	}
	plain := nsGroup()
	plain.NamespaceGroup = false
	for name, tc := range map[string]struct {
		g     CRIUGroup
		pod   *corev1.Pod
		claim func(context.Context, *corev1.Pod, CRIUGroup, []int) (int, error)
	}{
		"slot not captured":      {nsGroup(), cliquePod("prefilla", "7"), ok},
		"no PodClique labels":    {nsGroup(), lwsRank("0"), ok},
		"slot taken":             {nsGroup(), cliquePod("prefilla", "0"), taken},
		"no slot claims":         {nsGroup(), cliquePod("prefilla", "0"), nil},
		"not a namespace group":  {plain, cliquePod("prefilla", "0"), ok},
		"companion slot by name": {nsGroup(), cliquePod("", "4"), ok},
	} {
		t.Run(name, func(t *testing.T) {
			m, _ := groupMutator(t, tc.g, "")
			m.CRIUGroupSlot = tc.claim
			m.CRIUGroupAdmits = func(context.Context, *corev1.Pod, CRIUGroup) (bool, string) { return true, "" }
			if p := m.criuGroupRestorePatches(context.Background(), tc.pod); p != nil {
				t.Errorf("want a cold start, got %d patches", len(p))
			}
		})
	}
}

func TestPodCliqueSlot(t *testing.T) {
	for _, tc := range []struct{ clique, idx, want string }{
		{"pa", "3", "pa/3"}, {"pa", "", ""}, {"", "1", ""}, {"pa", "-1", ""}, {"pa", "01", ""}, {"pa", "x", ""},
	} {
		if got := PodCliqueSlot(cliquePod(tc.clique, tc.idx)); got != tc.want {
			t.Errorf("%q/%q: %q, want %q", tc.clique, tc.idx, got, tc.want)
		}
	}
}

// A rank's slot is claimed last: a pod that fails after the checks (here,
// its model landing is not available) holds no claim.
func TestCRIUGroupRestore_NamespaceGroupClaimsLast(t *testing.T) {
	kc := fake.NewSimpleClientset()
	m, _ := mvMutatorReader(t, modelvolume.ModeBlock, "", election.RoleFollower, kc)
	m.CRIUCapture = true
	pod := ngcFunctionPod()
	pod.Labels = map[string]string{GroveCliqueLabel: "prefilla", GroveCliquePodIndexLabel: "0"}
	m.CRIUGroups = func(_ context.Context, ns, uri, _ string) (CRIUGroup, bool) {
		g := nsGroup()
		g.Key = "k"
		return g, true
	}
	m.CRIUGroupAdmits = func(context.Context, *corev1.Pod, CRIUGroup) (bool, string) { return true, "" }
	claimed := 0
	m.CRIUGroupSlot = func(_ context.Context, _ *corev1.Pod, _ CRIUGroup, slots []int) (int, error) {
		claimed++
		return slots[0], nil
	}
	if p := m.criuGroupRestorePatches(context.Background(), pod); p != nil {
		t.Fatalf("admitted as a placeholder without its model landing: %v", p)
	}
	if claimed != 0 {
		t.Errorf("a pod that starts cold claimed its slot %d time(s)", claimed)
	}
}
