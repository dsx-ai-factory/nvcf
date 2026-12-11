// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

// A configuration CRIU cannot serve falls back to the caches
// (docs/design/CRIU-CAPTURE-FALLBACK.md §2.2 and §2.7). Its group record
// says why: the capture failed, its restore failed, or the workload does
// not start under the gpushare library. Its GPU pods then get the
// cachedir a cluster without CRIU gives them, the agent on each rank's
// node captures that rank's cachedir into the checkpoint directory, and a
// later pod of the rank is seeded from the capture, fetched to its node
// the way a checkpoint is.

import (
	"context"
	"path"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/metrics"
)

const (
	// CaptureMethodAnnotation names how a pod of a CRIU cluster is captured
	// when it is not by CRIU: "cachedir" for a fallback pod.
	CaptureMethodAnnotation = "nvsnap.io/capture-method"
	// FallbackReasonAnnotation is the group record state that made the pod
	// fall back; the agent captures the cachedir of a pod that carries it.
	FallbackReasonAnnotation = "nvsnap.io/fallback-reason"
	// FallbackCaptureAnnotation names the cachedir capture a fallback pod
	// is seeded from; the agent on its node fetches it.
	FallbackCaptureAnnotation = "nvsnap.io/fallback-capture"

	// FallbackGPUShareFailed is the reason under which the gpushare library
	// is left out: the workload does not start under it.
	FallbackGPUShareFailed = "gpushare-failed"
	// FallbackDriver is the reason of a configuration the cluster's GPU
	// drivers keep from CRIU (the agent's driver gate): too old, or more
	// than one major. The gpushare library is left out too: nothing is
	// captured with it.
	FallbackDriver = "driver"
	// FallbackNSCold is the reason of a GPU pod that namespace capture
	// admitted cold although its function version has a record (refused,
	// blocked, no session, or left out of a restore): it gets the
	// cachedir its configuration's v1 fallback would, and keeps the
	// gpushare library.
	FallbackNSCold = metrics.FallbackNSCold

	// FallbackCapturePrefix starts the name of every cachedir capture in
	// the checkpoint directory: cachedir-<configuration key>-<rank>.
	FallbackCapturePrefix = "cachedir-"
	// FallbackReadySubdir holds, under the checkpoint directory, one
	// directory per capture; the agent writes FallbackReadyFile in it once
	// the capture is whole on the node. A pod mounts only its own.
	FallbackReadySubdir = ".cachedir-ready"
	// FallbackReadyFile is the marker in it.
	FallbackReadyFile = "ready"
	// FallbackManifestFile is the file beside a capture's tree listing
	// what it holds: its files, directories and symbolic links, which the
	// seed makes.
	FallbackManifestFile = "nvsnap-cachedir.json"
	// FallbackCaptureTree is the cachedir's copy inside a capture, beside
	// the capture's manifest.
	FallbackCaptureTree = "tree"

	fallbackCaptureVolume = "nvsnap-fallback-capture"
	fallbackReadyVolume   = "nvsnap-fallback-ready"
	fallbackCaptureMount  = "/nvsnap-fallback-capture"
	fallbackReadyMount    = "/nvsnap-fallback-ready"
	fallbackSeedInit      = "nvsnap-seed-fallback"
	// fallbackSeedDeadline bounds the wait for the capture to reach the
	// node, in seconds: past it the engine starts as it would have,
	// compiling.
	fallbackSeedDeadline = 900
	// nsColdSeedBase and nsColdSeedRate bound the wait of a FallbackNSCold
	// pod's seed by its capture's recorded bytes (nsColdSeedDeadline): the
	// base, plus the bytes at the rate in bytes per second. The rate is a
	// placeholder until the gate measures the fetch rate.
	nsColdSeedBase = 60
	nsColdSeedRate = 100 << 20
)

// CRIUFallback is why a configuration falls back, and the capture of the
// pod's rank to seed it from.
type CRIUFallback struct {
	// Reason is the group record state (failed, restore-failed or
	// gpushare-failed), or FallbackDriver.
	Reason string
	// Capture is the complete cachedir capture of the pod's rank, a
	// directory of the checkpoint directory; "" for none yet.
	Capture string
	// Bytes is what Capture recorded; set for FallbackNSCold only, where
	// it bounds the seed's wait (nsColdSeedDeadline).
	Bytes int64
	// Gen is the generation of Capture the record names; set for
	// FallbackNSCold only. The seed waits for that generation's marker
	// (FallbackReadyGenFile): a node's copy of an earlier generation of
	// the capture never seeds the pod.
	Gen string
}

// CachedirSeed is a FallbackNSCold pod's capture (Mutator.CachedirSeed).
type CachedirSeed struct {
	Capture string
	Bytes   int64
	Gen     string
}

// FallbackGenerationAnnotation names, on a FallbackNSCold pod seeded from
// a capture, the generation of the capture it waits for.
const FallbackGenerationAnnotation = "nvsnap.io/fallback-generation"

// FallbackReadyGenFile is the ready marker of generation gen of a
// capture: the agent writes it only once the node's copy is that
// generation, checked against its allowlist.
func FallbackReadyGenFile(gen string) string { return FallbackReadyFile + "-" + gen }

// ValidFallbackGen reports a generation a marker name may be made of:
// 16 to 64 lowercase hex digits.
func ValidFallbackGen(gen string) bool {
	if len(gen) < 16 || len(gen) > 64 {
		return false
	}
	for _, c := range gen {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// FallbackCaptureID is the name of the cachedir capture of rank ordinal of
// the configuration whose group record key is key.
func FallbackCaptureID(key string, ordinal int) string {
	return FallbackCapturePrefix + key + "-" + strconv.Itoa(ordinal)
}

// validFallbackCapture reports a capture name the webhook may turn into a
// host path: one segment, of the capture prefix.
func validFallbackCapture(id string) bool {
	return strings.HasPrefix(id, FallbackCapturePrefix) && !strings.ContainsAny(id, "/\x00") && id != "." && id != ".."
}

// criuFallback reports whether pod's configuration falls back, and how.
// Only a GPU pod admitted fresh on a CRIU cluster can: a restore
// placeholder is CRIU's. nsCold is set for a pod namespace capture
// admitted cold although its function version has a record: with no v1
// reason, it falls back as FallbackNSCold, seeded from its rank's capture
// when there is one (Mutator.CachedirSeed).
func (m *Mutator) criuFallback(ctx context.Context, pod *corev1.Pod, nsCold bool) (CRIUFallback, bool) {
	if !m.CRIUCapture || m.CRIUFallback == nil || m.CacheDir == "" || gpuRequest(pod) == 0 {
		return CRIUFallback{}, false
	}
	if pod.Annotations[RestoreFromAnnotation] != "" || pod.Annotations[CRIUGroupAnnotation] != "" {
		return CRIUFallback{}, false
	}
	uri, ok := m.cacheURI(pod)
	if !ok {
		return CRIUFallback{}, false
	}
	fb, ok := m.CRIUFallback(ctx, pod.Namespace, CRIUURI(uri, pod), podOrdinal(pod), ProcessConfig(pod))
	if !ok || fb.Reason == "" {
		if !nsCold || m.CachedirSeed == nil {
			return CRIUFallback{}, false
		}
		// The v1 reason decides first; with none, a cold namespace's GPU
		// pod gets the cachedir. An unreadable scope leaves it plain.
		seed, ok := m.CachedirSeed(ctx, pod.Namespace, CRIUURI(uri, pod), podOrdinal(pod))
		if !ok {
			return CRIUFallback{}, false
		}
		fb = CRIUFallback{Reason: FallbackNSCold, Capture: seed.Capture, Bytes: seed.Bytes, Gen: seed.Gen}
		// A capture with no valid generation could not be told from an
		// earlier copy on the node: the pod gets the cachedir unseeded.
		if !ValidFallbackGen(fb.Gen) {
			fb.Capture, fb.Bytes, fb.Gen = "", 0, ""
		}
	}
	if fb.Capture != "" && !validFallbackCapture(fb.Capture) {
		fb.Capture = ""
	}
	return fb, true
}

type criuFallbackKey struct{}

// withCRIUFallback carries the admission's fallback decision to the
// branches that decorate the pod's cachedir.
func withCRIUFallback(ctx context.Context, fb CRIUFallback) context.Context {
	return context.WithValue(ctx, criuFallbackKey{}, fb)
}

// criuFallbackOf returns the admission's fallback decision, if any.
func criuFallbackOf(ctx context.Context) (CRIUFallback, bool) {
	fb, ok := ctx.Value(criuFallbackKey{}).(CRIUFallback)
	return fb, ok
}

// fallbackPatches stamps a fallback pod and, when its rank has a complete
// capture, seeds its cachedir from it: the capture's directory on the node
// and its ready directory are mounted into an init container that waits
// for the agent to have the capture whole on the node, then copies it into
// the cachedir. The pod's containers never see the checkpoint directory.
// The cachedir volume and its mount are the caller's.
func (m *Mutator) fallbackPatches(pod *corev1.Pod, main *corev1.Container, fb CRIUFallback) []PatchOp {
	mp := newMetaPatcher(pod)
	patches := mp.annotation(CaptureMethodAnnotation, "cachedir")
	patches = append(patches, mp.annotation(FallbackReasonAnnotation, fb.Reason)...)
	if fb.Capture == "" {
		return patches
	}
	root := m.CheckpointHostRoot
	if root == "" {
		return patches
	}
	patches = append(patches, mp.annotation(FallbackCaptureAnnotation, fb.Capture)...)
	marker := FallbackReadyFile
	if fb.Reason == FallbackNSCold {
		// The agent marks the generation only once this node's copy is
		// that generation (it refetches any other), so the seed never
		// copies an earlier capture of the rank left on the node.
		if !ValidFallbackGen(fb.Gen) {
			return patches
		}
		patches = append(patches, mp.annotation(FallbackGenerationAnnotation, fb.Gen)...)
		marker = FallbackReadyGenFile(fb.Gen)
	}
	orCreate := corev1.HostPathDirectoryOrCreate
	vols := []corev1.Volume{
		{Name: fallbackCaptureVolume, VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{
			Path: path.Join(root, fb.Capture), Type: &orCreate}}},
		{Name: fallbackReadyVolume, VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{
			Path: path.Join(root, FallbackReadySubdir, fb.Capture), Type: &orCreate}}},
	}
	for i := range vols {
		patches = append(patches, PatchOp{Op: "add", Path: "/spec/volumes/-", Value: vols[i]})
	}
	// Root reads the capture whatever owners the fetch left; a v1 copy is
	// the pod's scratch and is opened to the engine's user. A
	// FallbackNSCold capture seeds pods of other namespaces: its copy
	// keeps the owner and mode the engine left (the agent gives a fetched
	// capture the ones its manifest records), never wider.
	seed := seedStep(fallbackSeedInit, main, volumeAt{Volume: fallbackCaptureVolume, Path: fallbackCaptureMount}, FallbackCaptureTree,
		volumeAt{Volume: cacheDirVolumeName, Path: m.CacheDir}, "", "fallback cache "+fb.Capture, rootPosture, fb.Reason == FallbackNSCold)
	deadline := fallbackSeedDeadline
	if fb.Reason == FallbackNSCold {
		deadline = nsColdSeedDeadline(fb.Bytes)
	}
	seed.Command = append(seed.Command, "--marker", path.Join(fallbackReadyMount, marker),
		"--deadline", strconv.Itoa(deadline), "--links", path.Join(fallbackCaptureMount, FallbackManifestFile))
	// A cold namespace seed that fails verification fails its init once,
	// only where the init is retried; a pod that never restarts (and v1)
	// starts cold at once.
	if fb.Reason == FallbackNSCold && pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
		seed.Command = append(seed.Command, "--fail-once")
	}
	seed.VolumeMounts = append(seed.VolumeMounts, corev1.VolumeMount{Name: fallbackReadyVolume, MountPath: fallbackReadyMount, ReadOnly: true})
	return m.withHelperVolume(pod, appendInits(pod, patches, seed))
}

// nsColdSeedDeadline is the seed wait of a FallbackNSCold pod whose
// capture recorded bytes, in seconds: nsColdSeedBase plus the bytes at
// nsColdSeedRate, at most fallbackSeedDeadline. A capture is copied only
// once its marker is there, so past this the engine starts compiling, as
// a v1 pod does past its 900 s.
func nsColdSeedDeadline(bytes int64) int {
	if bytes <= 0 {
		return nsColdSeedBase
	}
	if bytes/nsColdSeedRate >= fallbackSeedDeadline-nsColdSeedBase {
		return fallbackSeedDeadline
	}
	return nsColdSeedBase + int(bytes/nsColdSeedRate)
}
