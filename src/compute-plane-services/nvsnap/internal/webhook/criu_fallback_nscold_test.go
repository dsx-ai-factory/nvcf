// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/metrics"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
)

// seedCall is one call of Mutator.CachedirSeed.
type seedCall struct {
	ns, uri string
	ordinal int
}

// withSeed gives b's webhook a cachedir seed callback that answers with
// the capture of the asked rank of configuration "k" and bytes, or ok
// false; it returns the calls made.
func withSeed(b *nsBed, bytes int64, capture, ok bool) *[]seedCall {
	var calls []seedCall
	b.m.CachedirSeed = func(_ context.Context, ns, uri string, ordinal int) (CachedirSeed, bool) {
		calls = append(calls, seedCall{ns, uri, ordinal})
		if !capture {
			return CachedirSeed{}, ok
		}
		return CachedirSeed{Capture: FallbackCaptureID("k", ordinal), Bytes: bytes, Gen: testSeedGen}, ok
	}
	return &calls
}

// testSeedGen is the generation withSeed's captures record.
const testSeedGen = "0123456789abcdef"

// nsColdCases are the ways a member of a namespace whose function
// version has a record starts cold.
var nsColdCases = map[string]func(b *nsBed, rec *nscapture.Record){
	"refused": func(_ *nsBed, rec *nscapture.Record) { rec.Refused = "transport" },
	"blocked": func(b *nsBed, rec *nscapture.Record) { b.blocked = rec.Checkpoints[1] },
	"admit-cold (scale mismatch)": func(b *nsBed, _ *nscapture.Record) {
		b.scale["worker"] = 3
	},
}

// coldCaseBed is nsColdBed with the record set up for one cold case.
func coldCaseBed(t *testing.T, set func(b *nsBed, rec *nscapture.Record)) *nsBed {
	t.Helper()
	b := nsColdBed(t)
	for k := range b.records {
		rec := b.records[k]
		rec.Refused = ""
		set(b, &rec)
		b.records[k] = rec
	}
	return b
}

func hasLibrary(c corev1.Container) bool {
	return strings.Contains(fbEnv(c)["LD_PRELOAD"], GPUShareLibPath)
}

// R1, R2, R5: a GPU member admitted cold with a record found gets the v1
// cachedir on its GPU container, the ns-cold stamp, and the seed with a
// deadline scaled to the capture's bytes; it keeps the library and is not
// held. Every cold case.
func TestNSColdGPUPodGetsTheCachedir(t *testing.T) {
	const bytes = 3 << 30 // 60 s + 3 GiB at 100 MiB/s = 90 s
	for name, set := range nsColdCases {
		t.Run(name, func(t *testing.T) {
			b := coldCaseBed(t, set)
			calls := withSeed(b, bytes, true, true)
			before := admissions(t, metrics.AdmitFallback, FallbackNSCold)
			gpu := 0
			for _, p := range nsShapes[0].pods("sr-b", "2") {
				got := b.admit(t, p)
				if got.Annotations[CRIURestoreAnnotation] != "" {
					t.Fatalf("%s restored", p.Name)
				}
				if gpuRequest(p) == 0 {
					continue
				}
				gpu++
				id := FallbackCaptureID("k", podOrdinal(p))
				a := got.Annotations
				if a[FallbackReasonAnnotation] != FallbackNSCold || a[CaptureMethodAnnotation] != "cachedir" || a[FallbackCaptureAnnotation] != id {
					t.Fatalf("%s: annotations %v", p.Name, a)
				}
				main := got.Spec.Containers[0]
				// Only the compile caches: never HOME or a model path.
				env := fbEnv(main)
				if env["TRITON_CACHE_DIR"] != "/opt/nvsnap/cache/.triton/cache" || env["HOME"] != "" || env["HF_HOME"] != "" || env["NIM_CACHE_PATH"] != "" {
					t.Errorf("%s: env %v", p.Name, fbEnv(main))
				}
				if v := volumeNamed(got, cacheDirVolumeName); v == nil || v.EmptyDir == nil {
					t.Errorf("%s: no cachedir emptyDir", p.Name)
				}
				seed := initNamed(got, fallbackSeedInit)
				if seed == nil {
					t.Fatalf("%s: no seed", p.Name)
				}
				if cmd := strings.Join(seed.Command, " "); !strings.Contains(cmd, "--deadline 90 ") {
					t.Errorf("%s: seed %q, want --deadline 90", p.Name, cmd)
				}
				if !hasLibrary(main) {
					t.Errorf("%s: the gpushare library was dropped", p.Name)
				}
				if held(got) {
					t.Errorf("%s: held for a capture", p.Name)
				}
			}
			if len(*calls) != gpu || gpu == 0 {
				t.Fatalf("seed asked %d times for %d GPU pods", len(*calls), gpu)
			}
			for _, c := range *calls {
				if c.ns != "sr-b" || !strings.HasPrefix(c.uri, "cache://") {
					t.Errorf("seed asked for %+v", c)
				}
			}
			if got := admissions(t, metrics.AdmitFallback, FallbackNSCold) - before; got != float64(gpu) {
				t.Errorf("counted %v ns-cold admissions, want %d", got, gpu)
			}
		})
	}
	t.Run("offline model on a claim", checkOfflineModelFromPVC)
}

// R2: a CPU member of a cold namespace (etcd) is admitted exactly as
// without the callback, and the callback is never asked for it.
func TestNSColdCPUMemberUnchanged(t *testing.T) {
	etcd := func() *corev1.Pod { return nsShapes[0].pods("sr-b", "2")[2] }
	if gpuRequest(etcd()) != 0 {
		t.Fatal("the shape's etcd has GPUs")
	}
	plain := nsColdBed(t)
	want, err := plain.m.Mutate(context.Background(), etcd())
	if err != nil {
		t.Fatal(err)
	}
	b := nsColdBed(t)
	calls := withSeed(b, 1<<20, true, true)
	got, err := b.m.Mutate(context.Background(), etcd())
	if err != nil {
		t.Fatal(err)
	}
	wb, _ := json.Marshal(want)
	gb, _ := json.Marshal(got)
	if !slices.Equal(wb, gb) {
		t.Errorf("the CPU member's admission changed\n got: %s\nwant: %s", gb, wb)
	}
	if len(*calls) != 0 {
		t.Errorf("the seed was asked for a CPU member: %+v", *calls)
	}
}

// R2: without the callback a cold GPU member stays plain.
func TestNSColdNilCallbackStaysPlain(t *testing.T) {
	b := nsColdBed(t)
	got := b.admit(t, nsShapes[0].pods("sr-b", "2")[0])
	if got.Annotations[FallbackReasonAnnotation] != "" || volumeNamed(got, cacheDirVolumeName) != nil {
		t.Fatalf("decorated without a callback: %v", got.Annotations)
	}
}

// R1: a placeholder and a held member (no record) are never stamped, and
// the callback is never asked for them.
func TestNSColdNotForPlaceholdersOrHeldPods(t *testing.T) {
	b := newNSBed(t)
	b.labels["sr-b"] = nsFnLabels
	rec := recordOf(t, nsShapes[0], "sr-src", b.scale)
	b.records[rec.Key] = rec
	b.m.CRIUCapture, b.m.CacheDir, b.m.GPUShareByDefault = true, "/opt/nvsnap", true
	b.m.CRIUFallback = func(context.Context, string, string, int, string) (CRIUFallback, bool) { return CRIUFallback{}, false }
	calls := withSeed(b, 1<<20, true, true)
	for _, p := range nsShapes[0].pods("sr-b", "2") {
		got := b.admit(t, p)
		if got.Annotations[CRIURestoreAnnotation] == "" {
			t.Fatalf("%s is not a placeholder", p.Name)
		}
		if got.Annotations[FallbackReasonAnnotation] != "" || volumeNamed(got, cacheDirVolumeName) != nil || initNamed(got, fallbackSeedInit) != nil {
			t.Fatalf("placeholder %s carries a cachedir: %v", p.Name, got.Annotations)
		}
	}
	// Held: no record of the function version yet.
	h := newNSBed(t)
	h.labels["sr-c"] = nsFnLabels
	h.m.CRIUCapture, h.m.CacheDir, h.m.GPUShareByDefault = true, "/opt/nvsnap", true
	h.m.CRIUFallback = b.m.CRIUFallback
	hcalls := withSeed(h, 1<<20, true, true)
	plain := newNSBed(t)
	plain.labels["sr-c"] = nsFnLabels
	plain.m.CRIUCapture, plain.m.CacheDir, plain.m.GPUShareByDefault = true, "/opt/nvsnap", true
	plain.m.CRIUFallback = b.m.CRIUFallback
	plain.m.NamespaceCapture.Now = func() time.Time { return time.Unix(1e9, 0) }
	h.m.NamespaceCapture.Now = plain.m.NamespaceCapture.Now
	for _, p := range nsShapes[0].pods("sr-c", "2") {
		want, err := plain.m.Mutate(context.Background(), p.DeepCopy())
		if err != nil {
			t.Fatal(err)
		}
		got, err := h.m.Mutate(context.Background(), p.DeepCopy())
		if err != nil {
			t.Fatal(err)
		}
		// Review finding 15: a held pod's admission is byte-identical.
		wb, _ := json.Marshal(want)
		gb, _ := json.Marshal(got)
		if !slices.Equal(wb, gb) {
			t.Fatalf("held pod %s: the admission changed\n got: %s\nwant: %s", p.Name, gb, wb)
		}
		if strings.Contains(string(gb), FallbackReasonAnnotation) {
			t.Fatalf("held pod %s stamped", p.Name)
		}
	}
	if len(*calls)+len(*hcalls) != 0 {
		t.Fatalf("the seed was asked: %+v %+v", *calls, *hcalls)
	}
}

// R2: a v1 reason decides first; gpushare-failed still withholds the
// library, and the seed is not asked.
func TestNSColdV1ReasonWins(t *testing.T) {
	b := nsColdBed(t)
	calls := withSeed(b, 1<<20, true, true)
	b.m.CRIUFallback = func(context.Context, string, string, int, string) (CRIUFallback, bool) {
		return CRIUFallback{Reason: FallbackGPUShareFailed}, true
	}
	got := b.admit(t, nsShapes[0].pods("sr-b", "2")[0])
	if got.Annotations[FallbackReasonAnnotation] != FallbackGPUShareFailed {
		t.Fatalf("annotations %v", got.Annotations)
	}
	if hasLibrary(got.Spec.Containers[0]) {
		t.Error("gpushare-failed kept the library")
	}
	if len(*calls) != 0 {
		t.Errorf("the seed was asked: %+v", *calls)
	}
}

// R2: a scope the agent cannot read leaves the pod plain; a record it
// cannot read stamps the pod with no seed.
func TestNSColdReadErrors(t *testing.T) {
	b := nsColdBed(t)
	withSeed(b, 0, false, false)
	got := b.admit(t, nsShapes[0].pods("sr-b", "2")[0])
	if got.Annotations[FallbackReasonAnnotation] != "" || volumeNamed(got, cacheDirVolumeName) != nil {
		t.Fatalf("scope unreadable, yet decorated: %v", got.Annotations)
	}
	b = nsColdBed(t)
	withSeed(b, 0, false, true)
	got = b.admit(t, nsShapes[0].pods("sr-b", "2")[0])
	if got.Annotations[FallbackReasonAnnotation] != FallbackNSCold || volumeNamed(got, cacheDirVolumeName) == nil {
		t.Fatalf("record unreadable: want stamped with the cachedir: %v", got.Annotations)
	}
	if got.Annotations[FallbackCaptureAnnotation] != "" || initNamed(got, fallbackSeedInit) != nil {
		t.Fatalf("record unreadable: seeded anyway: %v", got.Annotations)
	}
}

// R2 (review 4 P2-7): the template goes on the GPU container, not on
// container 0, and the seed runs in the GPU container's image.
func TestNSColdTargetsTheGPUContainer(t *testing.T) {
	b := nsColdBed(t)
	withSeed(b, 1<<20, true, true)
	p := nsShapes[0].pods("sr-b", "2")[0]
	p.Spec.Containers = append([]corev1.Container{{Name: "proxy", Image: "registry.example/proxy:1",
		Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"cpu": resource.MustParse("1")}}}}, p.Spec.Containers...)
	got := b.admit(t, p)
	if got.Annotations[FallbackReasonAnnotation] != FallbackNSCold {
		t.Fatalf("annotations %v", got.Annotations)
	}
	if env := fbEnv(got.Spec.Containers[0]); env["TRITON_CACHE_DIR"] != "" {
		t.Errorf("the sidecar got the template: %v", env)
	}
	gpu := got.Spec.Containers[1]
	if fbEnv(gpu)["TRITON_CACHE_DIR"] != "/opt/nvsnap/cache/.triton/cache" {
		t.Errorf("the GPU container lacks the template: %v", fbEnv(gpu))
	}
	mounted := false
	for _, vm := range gpu.VolumeMounts {
		mounted = mounted || (vm.Name == cacheDirVolumeName && vm.MountPath == "/opt/nvsnap")
	}
	if !mounted {
		t.Errorf("the GPU container does not mount the cachedir: %v", gpu.VolumeMounts)
	}
	if seed := initNamed(got, fallbackSeedInit); seed == nil || seed.Image != gpu.Image {
		t.Errorf("seed %+v, want the GPU container's image", seed)
	}
}

// R5: the seed waits 60 s plus the bytes at 100 MiB/s, at most 900 s.
func TestNSColdSeedDeadline(t *testing.T) {
	for _, tc := range []struct {
		bytes int64
		want  int
	}{{0, 60}, {-1, 60}, {100 << 20, 61}, {3 << 30, 90}, {840 * (100 << 20), 900}, {1 << 40, 900}} {
		if got := nsColdSeedDeadline(tc.bytes); got != tc.want {
			t.Errorf("%d bytes: %d s, want %d", tc.bytes, got, tc.want)
		}
	}
	if strconv.Itoa(fallbackSeedDeadline) != "900" {
		t.Error("the v1 deadline moved")
	}
}
