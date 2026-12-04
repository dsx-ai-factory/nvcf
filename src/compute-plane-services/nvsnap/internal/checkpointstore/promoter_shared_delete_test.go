// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package checkpointstore

import (
	"context"
	"errors"
	"testing"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// SharedVolumePromoter.Delete hands a checkpoint's primary PV back to its
// provisioner (reclaim Delete), which deletes the backing volume. It must
// pick exactly that checkpoint's primary, and only once nothing else still
// mounts the volume: Kubernetes does not know the views share it.

const delHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func csiPV(name, driver, handle string, labels map[string]string) *corev1.PersistentVolume {
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{Driver: driver, VolumeHandle: handle},
			},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	}
}

// legacyView is a capture-namespace view as promotes before the
// nvsnap.io/source-pv label minted it.
func legacyView(hash, ns, driver, handle string) *corev1.PersistentVolume {
	v := csiPV(secondaryPVName(hash), driver, handle, map[string]string{
		"app.kubernetes.io/managed-by": "nvsnap", "nvsnap.io/per-capture": "true", "nvsnap.io/role": "reader-shared",
	})
	v.Spec.ClaimRef = &corev1.ObjectReference{Kind: "PersistentVolumeClaim", Namespace: ns, Name: sharedROXName(hash)}
	v.Status.Phase = corev1.VolumeBound
	return v
}

func reclaimPolicy(t *testing.T, kc *fake.Clientset, name string) corev1.PersistentVolumeReclaimPolicy {
	t.Helper()
	pv, err := kc.CoreV1().PersistentVolumes().Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get PV %s: %v", name, err)
	}
	return pv.Spec.PersistentVolumeReclaimPolicy
}

func efsPromoter(kc *fake.Clientset) *SharedVolumePromoter {
	tx, _ := LookupVolumeHandleTransform("none")
	return &SharedVolumePromoter{KubeClient: kc, StorageClass: "efs-sc", Transform: tx, Log: logrus.New()}
}

// On EFS (transform none) every handle on a filesystem shares the prefix
// "fs-X::". The primary of a deleted checkpoint must be found by its exact
// handle; another checkpoint's (or a model volume's) primary on the same
// filesystem must never be handed back.
func TestSharedVolumeDelete_EFSNeverReclaimsAnotherVolumeOnTheFilesystem(t *testing.T) {
	const ns, driver = "fn-efs", "efs.csi.aws.com"
	kc := fake.NewSimpleClientset(
		legacyView(delHash, ns, driver, "fs-1::fsap-aaa"),
		csiPV("pv-own", driver, "fs-1::fsap-aaa", nil),
		csiPV("pv-other-checkpoint", driver, "fs-1::fsap-bbb", nil),
		csiPV("pv-model-volume", driver, "fs-1::fsap-ccc", map[string]string{"nvsnap.io/role": "writer"}),
	)
	if err := efsPromoter(kc).Delete(context.Background(), delHash, ns); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if got := reclaimPolicy(t, kc, "pv-own"); got != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("own primary reclaim=%s, want Delete", got)
	}
	for _, other := range []string{"pv-other-checkpoint", "pv-model-volume"} {
		if got := reclaimPolicy(t, kc, other); got != corev1.PersistentVolumeReclaimRetain {
			t.Errorf("%s reclaim=%s: another volume on the same filesystem was handed back", other, got)
		}
	}
}

// The primary may already be gone (an earlier delete, an operator): a
// view's handle must then match nothing, not the first PV that shares its
// prefix.
func TestSharedVolumeDelete_EFSPrimaryGoneReclaimsNothing(t *testing.T) {
	const ns, driver = "fn-efs", "efs.csi.aws.com"
	kc := fake.NewSimpleClientset(
		legacyView(delHash, ns, driver, "fs-1::fsap-aaa"),
		csiPV("pv-other-checkpoint", driver, "fs-1::fsap-bbb", nil),
	)
	if err := efsPromoter(kc).Delete(context.Background(), delHash, ns); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if got := reclaimPolicy(t, kc, "pv-other-checkpoint"); got != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("another checkpoint's primary reclaim=%s, want Retain", got)
	}
}

// Two PVs that both match a legacy view's handle exactly: the primary is
// not uniquely determined, so nothing is handed back (a leak is
// recoverable, a deleted volume is not).
func TestSharedVolumeDelete_AmbiguousLegacyPrimaryReclaimsNothing(t *testing.T) {
	const ns, driver = "fn-efs", "efs.csi.aws.com"
	kc := fake.NewSimpleClientset(
		legacyView(delHash, ns, driver, "fs-1::fsap-aaa"),
		csiPV("pv-a", driver, "fs-1::fsap-aaa", nil),
		csiPV("pv-b", driver, "fs-1::fsap-aaa", nil),
	)
	_ = efsPromoter(kc).Delete(context.Background(), delHash, ns)
	for _, n := range []string{"pv-a", "pv-b"} {
		if got := reclaimPolicy(t, kc, n); got != corev1.PersistentVolumeReclaimRetain {
			t.Errorf("%s reclaim=%s with an ambiguous primary, want Retain", n, got)
		}
	}
}

// Every view records the primary it was minted from, so Delete names the
// primary exactly instead of searching for it.
func TestSharedVolumeViewsRecordTheirPrimary(t *testing.T) {
	kc := sharedFixture(delHash, "capture-ns")
	p := sharedPromoter(kc)
	ctx := context.Background()
	if _, err := p.Promote(ctx, PromoteInput{Hash: delHash, Namespace: "capture-ns", WriterPVCName: "rwx-" + ShortHash(delHash)}); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	if err := p.EnsureClaim(ctx, delHash, "fn-ns"); err != nil {
		t.Fatalf("EnsureClaim: %v", err)
	}
	for _, name := range []string{secondaryPVName(delHash), namespacedSecondaryPVName(delHash, "fn-ns")} {
		v, err := kc.CoreV1().PersistentVolumes().Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("view %s: %v", name, err)
		}
		if got := v.Labels[labelSourcePV]; got != "pv-primary" {
			t.Errorf("view %s %s=%q, want pv-primary", name, labelSourcePV, got)
		}
		if got := v.Labels[labelHashShort]; got != ShortHash(delHash) {
			t.Errorf("view %s %s=%q, want %s", name, labelHashShort, got, ShortHash(delHash))
		}
	}
}

// A view whose recorded primary does not hold the volume the view
// attaches (another driver, another handle) is not trusted: nothing is
// handed back.
func TestSharedVolumeDelete_InconsistentRecordedPrimaryReclaimsNothing(t *testing.T) {
	const ns, driver = "fn-efs", "efs.csi.aws.com"
	v := legacyView(delHash, ns, driver, "fs-1::fsap-aaa")
	v.Labels[labelSourcePV] = "pv-wrong"
	kc := fake.NewSimpleClientset(v, csiPV("pv-wrong", driver, "fs-1::fsap-zzz", nil))
	_ = efsPromoter(kc).Delete(context.Background(), delHash, ns)
	if got := reclaimPolicy(t, kc, "pv-wrong"); got != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("recorded primary with another handle reclaim=%s, want Retain", got)
	}
}

// promotedWithReader promotes delHash in capture-ns and mints a reader
// claim in fn-ns, through the code under test.
func promotedWithReader(t *testing.T) (*fake.Clientset, *SharedVolumePromoter) {
	t.Helper()
	kc := sharedFixture(delHash, "capture-ns")
	p := sharedPromoter(kc)
	ctx := context.Background()
	if _, err := p.Promote(ctx, PromoteInput{Hash: delHash, Namespace: "capture-ns", WriterPVCName: "rwx-" + ShortHash(delHash)}); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	if err := p.EnsureClaim(ctx, delHash, "fn-ns"); err != nil {
		t.Fatalf("EnsureClaim: %v", err)
	}
	return kc, p
}

// A view still in use (a pod mounts its claim, so the PV's protection
// finalizer holds its deletion) keeps the primary Retain: the primary is
// handed back only once every view and rox claim of the hash is gone, and
// a later Delete (retry, reaper sweep) does that.
func TestSharedVolumeDelete_WaitsForEveryViewBeforeReclaim(t *testing.T) {
	kc, p := promotedWithReader(t)
	ctx := context.Background()
	held := namespacedSecondaryPVName(delHash, "fn-ns")
	inUse := true
	kc.PrependReactor("delete", "persistentvolumes", func(a k8stesting.Action) (bool, runtime.Object, error) {
		// The fake client runs no finalizers: model the pending deletion
		// by keeping the object.
		return inUse && a.(k8stesting.DeleteAction).GetName() == held, nil, nil
	})

	err := p.Delete(ctx, delHash, "capture-ns")
	if err == nil {
		t.Error("Delete returned nil while a view still holds the volume; a retry would never be scheduled")
	}
	if got := reclaimPolicy(t, kc, "pv-primary"); got != corev1.PersistentVolumeReclaimRetain {
		t.Fatalf("primary reclaim=%s while view %s is still there, want Retain", got, held)
	}

	// The pod goes, the view's deletion completes; the retry finds the
	// primary although no view is left to point at it.
	inUse = false
	if err := kc.CoreV1().PersistentVolumes().Delete(ctx, held, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := p.Delete(ctx, delHash, "capture-ns"); err != nil {
		t.Fatalf("retry Delete: %v", err)
	}
	if got := reclaimPolicy(t, kc, "pv-primary"); got != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("primary reclaim=%s after the last view went, want Delete", got)
	}
}

// A rox claim still there in another namespace (deletion pending) also
// keeps the primary.
func TestSharedVolumeDelete_WaitsForEveryClaimBeforeReclaim(t *testing.T) {
	kc, p := promotedWithReader(t)
	kc.PrependReactor("delete", "persistentvolumeclaims", func(a k8stesting.Action) (bool, runtime.Object, error) {
		return a.GetNamespace() == "fn-ns", nil, nil
	})
	if err := p.Delete(context.Background(), delHash, "capture-ns"); err == nil {
		t.Error("Delete returned nil while a rox claim still exists")
	}
	if got := reclaimPolicy(t, kc, "pv-primary"); got != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("primary reclaim=%s while a rox claim is still there, want Retain", got)
	}
}

// A failure to clean up the views and claims in other namespaces keeps the
// primary: the views it could not list may still mount it.
func TestSharedVolumeDelete_CleanupErrorKeepsThePrimary(t *testing.T) {
	kc, p := promotedWithReader(t)
	kc.PrependReactor("list", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver unavailable")
	})
	if err := p.Delete(context.Background(), delHash, "capture-ns"); err == nil {
		t.Error("Delete returned nil although listing the rox claims failed")
	}
	if got := reclaimPolicy(t, kc, "pv-primary"); got != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("primary reclaim=%s after a failed cleanup, want Retain", got)
	}
}

// The full path still frees the storage: every view and claim goes, then
// the primary is handed back.
func TestSharedVolumeDelete_ReclaimsAfterFullCleanup(t *testing.T) {
	kc, p := promotedWithReader(t)
	ctx := context.Background()
	if err := p.Delete(ctx, delHash, "capture-ns"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if got := reclaimPolicy(t, kc, "pv-primary"); got != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("primary reclaim=%s, want Delete", got)
	}
}

// EnsureClaim finds the primary the same exact way: on EFS a prefix match
// would mint a reader claim over another checkpoint's volume.
func TestSharedVolumeEnsureClaim_EFSNeverMintsOverAnotherVolume(t *testing.T) {
	const ns, driver = "fn-efs", "efs.csi.aws.com"
	kc := fake.NewSimpleClientset(
		legacyView(delHash, ns, driver, "fs-1::fsap-aaa"),
		csiPV("pv-other-checkpoint", driver, "fs-1::fsap-bbb", nil),
	)
	if err := efsPromoter(kc).EnsureClaim(context.Background(), delHash, "fn-reader"); err == nil {
		t.Error("EnsureClaim succeeded with the promote's primary gone")
	}
	if _, err := kc.CoreV1().PersistentVolumes().Get(context.Background(), namespacedSecondaryPVName(delHash, "fn-reader"), metav1.GetOptions{}); err == nil {
		t.Error("a view was minted over another checkpoint's volume")
	}
}
