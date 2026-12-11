// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
)

// The L2 storage class keeps volumes (reclaim Retain), so deleting an L2
// claim leaves its PV Released and its storage allocated. A checkpoint
// delete must hand that storage back: on a dev cluster the leftovers
// filled NVMesh until 2 GiB claims could not be allocated.

func l2PV(name, handle string, policy corev1.PersistentVolumeReclaimPolicy, labels map[string]string, claimNS, claim string) *corev1.PersistentVolume {
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
			PersistentVolumeReclaimPolicy: policy,
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{Driver: "nvmesh-csi.excelero.com", VolumeHandle: handle},
			},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	}
	if claim != "" {
		// Provisioned for that claim, as the external provisioner does.
		pv.Spec.ClaimRef = &corev1.ObjectReference{Kind: "PersistentVolumeClaim", Namespace: claimNS, Name: claim, UID: claimUID(claimNS, claim)}
		pv.Annotations = map[string]string{annProvisionedBy: "csi.example.com"}
		pv.Status.Phase = corev1.VolumeBound
	}
	return pv
}

func claimUID(ns, name string) types.UID { return types.UID("uid-" + ns + "-" + name) }

// boundClaim is an nvsnap claim (managed-by label) naming volume.
func boundClaim(ns, name, volume string, labels map[string]string) *corev1.PersistentVolumeClaim {
	l := map[string]string{"app.kubernetes.io/managed-by": "nvsnap"}
	for k, v := range labels {
		l[k] = v
	}
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: l, UID: claimUID(ns, name)},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: volume},
	}
}

func mustCreate(t *testing.T, s *Server, objs ...any) {
	t.Helper()
	ctx := context.Background()
	for _, o := range objs {
		var err error
		switch v := o.(type) {
		case *corev1.PersistentVolume:
			_, err = s.kubeClient.CoreV1().PersistentVolumes().Create(ctx, v, metav1.CreateOptions{})
		case *corev1.PersistentVolumeClaim:
			_ = s.kubeClient.CoreV1().PersistentVolumeClaims(v.Namespace).Delete(ctx, v.Name, metav1.DeleteOptions{})
			_, err = s.kubeClient.CoreV1().PersistentVolumeClaims(v.Namespace).Create(ctx, v, metav1.CreateOptions{})
		}
		if err != nil {
			t.Fatalf("create %T: %v", o, err)
		}
	}
}

func pvState(t *testing.T, s *Server, name string) (exists bool, policy corev1.PersistentVolumeReclaimPolicy) {
	t.Helper()
	pv, err := s.kubeClient.CoreV1().PersistentVolumes().Get(context.Background(), name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, ""
	}
	if err != nil {
		t.Fatalf("get PV %s: %v", name, err)
	}
	return true, pv.Spec.PersistentVolumeReclaimPolicy
}

func TestDeleteL2Artifacts_ReclaimsSharedVolumeStorage(t *testing.T) {
	hash := "ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12"
	short := checkpointstore.ShortHash(hash)
	const ns, readerNS = "fn-a", "nvsnap-system"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})

	// A promoted capture: the writer claim is gone, its primary PV kept
	// (Retain); a view in the capture namespace and one in another
	// namespace share the primary's volume.
	viewLabels := map[string]string{"app.kubernetes.io/managed-by": "nvsnap", "nvsnap.io/per-capture": "true", "nvsnap.io/role": "reader-shared"}
	nsViewLabels := map[string]string{"app.kubernetes.io/managed-by": "nvsnap", "nvsnap.io/per-capture": "true", "nvsnap.io/role": "reader-shared", "nvsnap.io/hash-short": short, "nvsnap.io/namespace": readerNS}
	mustCreate(t, s,
		l2PV("pvc-primary", "zone:csi-primary:uuid1:"+ns, corev1.PersistentVolumeReclaimRetain, nil, ns, "rwx-"+short),
		l2PV("nvsnap-ro-pv-"+short, "zone:csi-primary:uuid1:"+ns, corev1.PersistentVolumeReclaimRetain, viewLabels, ns, "rox-"+short),
		l2PV("nvsnap-ro-pv-"+short+"-reader", "zone:csi-primary:uuid1:"+readerNS, corev1.PersistentVolumeReclaimRetain, nsViewLabels, readerNS, "rox-"+short),
		boundClaim(ns, "rox-"+short, "nvsnap-ro-pv-"+short, nil),
		boundClaim(readerNS, "rox-"+short, "nvsnap-ro-pv-"+short+"-reader", map[string]string{"nvsnap.io/hash-short": short}),
		// Another checkpoint's volume: must stay as it is.
		l2PV("pvc-other", "zone:csi-other:uuid2:"+ns, corev1.PersistentVolumeReclaimRetain, nil, "", ""),
	)
	// No unpromoted writer in this case.
	_ = s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Delete(context.Background(), "rwx-"+short, metav1.DeleteOptions{})

	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)

	for _, c := range []struct{ ns, name string }{{ns, "rox-" + short}, {readerNS, "rox-" + short}} {
		if _, err := s.kubeClient.CoreV1().PersistentVolumeClaims(c.ns).Get(context.Background(), c.name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Errorf("claim %s/%s survived (err=%v)", c.ns, c.name, err)
		}
	}
	for _, v := range []string{"nvsnap-ro-pv-" + short, "nvsnap-ro-pv-" + short + "-reader"} {
		if ok, _ := pvState(t, s, v); ok {
			t.Errorf("view PV %s survived", v)
		}
	}
	// The fake client runs no provisioner: a reclaimed PV is still there,
	// with policy Delete. Gone would mean its object was deleted, which
	// leaves a Retain volume's storage allocated.
	if ok, policy := pvState(t, s, "pvc-primary"); !ok || policy != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("primary PV: exists=%v reclaim=%s, want it kept with Delete so the provisioner frees its storage", ok, policy)
	}
	if ok, policy := pvState(t, s, "pvc-other"); !ok || policy != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("another checkpoint's PV changed: exists=%v reclaim=%s", ok, policy)
	}
	if len(res.Errors) > 0 {
		t.Errorf("errors: %v", res.Errors)
	}
}

func TestDeleteL2Artifacts_ReclaimsUnpromotedWriterStorage(t *testing.T) {
	hash := "cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34"
	short := checkpointstore.ShortHash(hash)
	const ns = "fn-b"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
	// A capture whose promote never ran: the writer claim holds a
	// provisioned volume under a Retain storage class.
	mustCreate(t, s,
		l2PV("pvc-writer", "zone:csi-writer:uuid3:"+ns, corev1.PersistentVolumeReclaimRetain, nil, ns, "rwx-"+short),
		boundClaim(ns, "rwx-"+short, "pvc-writer", nil),
	)

	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)

	if _, err := s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Get(context.Background(), "rwx-"+short, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("writer claim survived (err=%v)", err)
	}
	if ok, policy := pvState(t, s, "pvc-writer"); !ok || policy != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("writer PV: exists=%v reclaim=%s, want it kept with Delete so the provisioner frees its storage", ok, policy)
	}
	if res.L2PVCs < 1 {
		t.Errorf("L2PVCs=%d, want the writer claim counted", res.L2PVCs)
	}
}

// A delete interrupted after the views went (the promoter finds the
// primary only through a view) is retried: the Released primary still
// names the writer claim it was bound to, and is handed back.
func TestDeleteL2Artifacts_RetryReclaimsAnOrphanedPrimary(t *testing.T) {
	hash := "ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56"
	short := checkpointstore.ShortHash(hash)
	const ns = "fn-c"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
	_ = s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Delete(context.Background(), "rwx-"+short, metav1.DeleteOptions{})
	_ = s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Delete(context.Background(), "rox-"+short, metav1.DeleteOptions{})
	primary := l2PV("pvc-orphan", "zone:csi-orphan:uuid4:"+ns, corev1.PersistentVolumeReclaimRetain, nil, ns, "rwx-"+short)
	primary.Status.Phase = corev1.VolumeReleased
	other := l2PV("pvc-elsewhere", "zone:csi-x:uuid5:other", corev1.PersistentVolumeReclaimRetain, nil, "other", "rwx-"+short)
	other.Status.Phase = corev1.VolumeReleased
	mustCreate(t, s, primary, other)

	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)

	if ok, policy := pvState(t, s, "pvc-orphan"); !ok || policy != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("orphaned primary: exists=%v reclaim=%s, want Delete", ok, policy)
	}
	if _, policy := pvState(t, s, "pvc-elsewhere"); policy != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("a PV of another namespace's claim of that name changed to %s", policy)
	}
}

// A lookup failure must not lose the volumes: the claims stay (and the
// catalog row with them, through the error) so the delete can be retried.
func TestDeleteL2Artifacts_LookupFailureKeepsTheClaims(t *testing.T) {
	hash := "12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd"
	short := checkpointstore.ShortHash(hash)
	const ns = "fn-d"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
	mustCreate(t, s,
		l2PV("pvc-w", "zone:csi-w:uuid6:"+ns, corev1.PersistentVolumeReclaimRetain, nil, ns, "rwx-"+short),
		boundClaim(ns, "rwx-"+short, "pvc-w", nil),
	)
	s.kubeClient.(*kubefake.Clientset).PrependReactor("get", "persistentvolumes", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver unavailable")
	})

	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)

	if len(res.Errors) == 0 {
		t.Error("no error reported: the catalog row would be dropped with the volume still allocated")
	}
	if _, err := s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Get(context.Background(), "rwx-"+short, metav1.GetOptions{}); err != nil {
		t.Errorf("writer claim deleted although its volume could not be read: %v", err)
	}
}

// The writer claim is still bound to the primary (the promote could not
// delete it) while a view in another namespace is still mounted. The
// primary must stay Retain: setting it to Delete and deleting the writer
// claim would let the provisioner delete the volume under that view.
func TestDeleteL2Artifacts_BoundWriterKeepsPrimaryWhileAViewRemains(t *testing.T) {
	hash := "34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef"
	short := checkpointstore.ShortHash(hash)
	const ns, readerNS = "fn-e", "fn-reader"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
	_ = s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Delete(context.Background(), "rox-"+short, metav1.DeleteOptions{})
	heldView := "nvsnap-ro-pv-" + short + "-reader"
	nsViewLabels := map[string]string{"app.kubernetes.io/managed-by": "nvsnap", "nvsnap.io/per-capture": "true", "nvsnap.io/role": "reader-shared",
		"nvsnap.io/hash-short": short, "nvsnap.io/namespace": readerNS, "nvsnap.io/source-pv": "pvc-primary"}
	mustCreate(t, s,
		l2PV("pvc-primary", "zone:csi-p:uuid7:"+ns, corev1.PersistentVolumeReclaimRetain, nil, ns, "rwx-"+short),
		boundClaim(ns, "rwx-"+short, "pvc-primary", nil),
		l2PV(heldView, "zone:csi-p:uuid7:"+readerNS, corev1.PersistentVolumeReclaimRetain, nsViewLabels, readerNS, "rox-"+short),
	)
	// A pod still mounts the reader claim: the view's deletion stays
	// pending (the fake client runs no finalizers, so keep the object).
	s.kubeClient.(*kubefake.Clientset).PrependReactor("delete", "persistentvolumes", func(a k8stesting.Action) (bool, runtime.Object, error) {
		return a.(k8stesting.DeleteAction).GetName() == heldView, nil, nil
	})

	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)

	if _, policy := pvState(t, s, "pvc-primary"); policy != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("primary reclaim=%s while view %s still mounts it, want Retain", policy, heldView)
	}
	if _, err := s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Get(context.Background(), "rwx-"+short, metav1.GetOptions{}); err != nil {
		t.Errorf("writer claim deleted while the primary could not be handed back yet: %v", err)
	}
	if len(res.Errors) == 0 {
		t.Error("no error reported: the catalog row would be dropped and the primary never handed back")
	}
}

// When the shared-volume cleanup fails partway, the Released primary that
// still names the writer claim stays Retain: views the cleanup could not
// reach may still mount it. The error keeps the catalog row for a retry.
func TestDeleteL2Artifacts_CleanupFailureKeepsReleasedPrimary(t *testing.T) {
	hash := "56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab"
	short := checkpointstore.ShortHash(hash)
	const ns = "fn-f"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
	_ = s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Delete(context.Background(), "rwx-"+short, metav1.DeleteOptions{})
	_ = s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Delete(context.Background(), "rox-"+short, metav1.DeleteOptions{})
	primary := l2PV("pvc-released", "zone:csi-r:uuid8:"+ns, corev1.PersistentVolumeReclaimRetain, nil, ns, "rwx-"+short)
	primary.Status.Phase = corev1.VolumeReleased
	mustCreate(t, s, primary)
	s.kubeClient.(*kubefake.Clientset).PrependReactor("list", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver unavailable")
	})

	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)

	if _, policy := pvState(t, s, "pvc-released"); policy != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("primary reclaim=%s after a failed shared-volume cleanup, want Retain", policy)
	}
	if len(res.Errors) == 0 {
		t.Error("no error reported for the failed cleanup")
	}
}

// A retry after an interrupted delete: the claims and views are gone, but
// the primary still reports Bound (the PV controller has not yet marked it
// Released). The Released-by-claim fallback skips it; the reclaim-pending
// label the first attempt set before removing any view must still find it
// and hand it back, so the catalog row never goes with the primary Retain.
func TestDeleteL2Artifacts_RetryReclaimsAPendingPrimaryStillBound(t *testing.T) {
	hash := "78cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd"
	short := checkpointstore.ShortHash(hash)
	const ns = "fn-g"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
	_ = s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Delete(context.Background(), "rwx-"+short, metav1.DeleteOptions{})
	_ = s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Delete(context.Background(), "rox-"+short, metav1.DeleteOptions{})
	primary := l2PV("pvc-pending", "zone:csi-g:uuid9:"+ns, corev1.PersistentVolumeReclaimRetain,
		map[string]string{"nvsnap.io/reclaim-pending": short}, ns, "rwx-"+short)
	if primary.Status.Phase != corev1.VolumeBound {
		t.Fatalf("fixture: primary phase %s, want Bound", primary.Status.Phase)
	}
	mustCreate(t, s, primary)

	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)

	if len(res.Errors) != 0 {
		t.Errorf("unexpected errors: %v", res.Errors)
	}
	if ok, policy := pvState(t, s, "pvc-pending"); !ok || policy != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("Bound reclaim-pending primary: exists=%v reclaim=%s, want Delete", ok, policy)
	}
}

// A restore in another namespace got a rox claim cloned from the snapshot
// (SnapshotClonePromoter.EnsureClaim): a provisioned volume under the same
// Retain class. The delete removes that claim, so it must hand the volume
// back first; a reader claim bound to a static view is left to the
// shared-volume delete.
func TestDeleteL2Artifacts_ReclaimsClonesInOtherNamespaces(t *testing.T) {
	hash := "9a0b1c2d3e4f9a0b1c2d3e4f9a0b1c2d3e4f9a0b1c2d3e4f9a0b1c2d3e4f9a0b"
	short := checkpointstore.ShortHash(hash)
	const ns, cloneNS = "fn-h", "fn-restore"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
	_ = s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Delete(context.Background(), "rwx-"+short, metav1.DeleteOptions{})
	mustCreate(t, s,
		l2PV("pvc-clone", "zone:csi-clone:uuid10:"+cloneNS, corev1.PersistentVolumeReclaimRetain, nil, cloneNS, "rox-"+short),
		boundClaim(cloneNS, "rox-"+short, "pvc-clone", map[string]string{"nvsnap.io/hash-short": short, "nvsnap.io/namespace": cloneNS}),
	)

	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)

	if len(res.Errors) != 0 {
		t.Errorf("unexpected errors: %v", res.Errors)
	}
	if _, err := s.kubeClient.CoreV1().PersistentVolumeClaims(cloneNS).Get(context.Background(), "rox-"+short, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("clone claim survived (err=%v)", err)
	}
	if ok, policy := pvState(t, s, "pvc-clone"); !ok || policy != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("clone PV: exists=%v reclaim=%s, want it kept with Delete so the provisioner frees its storage", ok, policy)
	}
}

// A clone volume that cannot be handed back keeps its claim (the only
// pointer to it) and reports the error, so the catalog row stays.
func TestDeleteL2Artifacts_CloneReclaimFailureKeepsTheClaim(t *testing.T) {
	hash := "1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e"
	short := checkpointstore.ShortHash(hash)
	const ns, cloneNS = "fn-i", "fn-restore"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
	mustCreate(t, s,
		l2PV("pvc-clone", "zone:csi-clone:uuid11:"+cloneNS, corev1.PersistentVolumeReclaimRetain, nil, cloneNS, "rox-"+short),
		boundClaim(cloneNS, "rox-"+short, "pvc-clone", map[string]string{"nvsnap.io/hash-short": short, "nvsnap.io/namespace": cloneNS}),
	)
	s.kubeClient.(*kubefake.Clientset).PrependReactor("patch", "persistentvolumes", func(a k8stesting.Action) (bool, runtime.Object, error) {
		return a.(k8stesting.PatchAction).GetName() == "pvc-clone", nil, errors.New("apiserver unavailable")
	})

	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)

	if len(res.Errors) == 0 {
		t.Error("no error reported: the catalog row would go with the clone volume still allocated")
	}
	if _, err := s.kubeClient.CoreV1().PersistentVolumeClaims(cloneNS).Get(context.Background(), "rox-"+short, metav1.GetOptions{}); err != nil {
		t.Errorf("clone claim deleted although its volume could not be handed back: %v", err)
	}
}

// Another namespace's own promote of the same hash (its rox carries no
// nvsnap.io/namespace) is not a clone of this checkpoint: its volume is
// never set to Delete from here.
func TestDeleteL2Artifacts_LeavesAnotherNamespacesPromoteVolume(t *testing.T) {
	hash := "2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d"
	short := checkpointstore.ShortHash(hash)
	const ns, otherNS = "fn-j", "fn-other"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
	mustCreate(t, s,
		l2PV("pvc-their-rox", "zone:csi-o:uuid12:"+otherNS, corev1.PersistentVolumeReclaimRetain, nil, otherNS, "rox-"+short),
		boundClaim(otherNS, "rox-"+short, "pvc-their-rox", map[string]string{"nvsnap.io/hash-short": short}),
	)
	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)
	if _, policy := pvState(t, s, "pvc-their-rox"); policy != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("another namespace's promote volume reclaim=%s, want Retain", policy)
	}
}

// Two namespaces promoted the same checkpoint independently (snapshot
// clone): deleting the record in one must leave the other's reader claim,
// and its volume, exactly as they were.
func TestDeleteL2Artifacts_LeavesAnotherNamespacesPromoteClaim(t *testing.T) {
	hash := "3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c"
	short := checkpointstore.ShortHash(hash)
	const ns, otherNS = "fn-k", "fn-other"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
	mustCreate(t, s,
		l2PV("pvc-own-rox", "zone:csi-a:uuid13:"+ns, corev1.PersistentVolumeReclaimRetain, nil, ns, "rox-"+short),
		boundClaim(ns, "rox-"+short, "pvc-own-rox", map[string]string{"nvsnap.io/hash-short": short}),
		l2PV("pvc-their-rox", "zone:csi-b:uuid14:"+otherNS, corev1.PersistentVolumeReclaimRetain, nil, otherNS, "rox-"+short),
		boundClaim(otherNS, "rox-"+short, "pvc-their-rox", map[string]string{"nvsnap.io/hash-short": short}),
	)
	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)

	if len(res.Errors) != 0 {
		t.Errorf("unexpected errors: %v", res.Errors)
	}
	if _, err := s.kubeClient.CoreV1().PersistentVolumeClaims(otherNS).Get(context.Background(), "rox-"+short, metav1.GetOptions{}); err != nil {
		t.Errorf("another namespace's own reader claim was deleted: %v", err)
	}
	if _, policy := pvState(t, s, "pvc-their-rox"); policy != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("another namespace's promote volume reclaim=%s, want Retain", policy)
	}
	if _, err := s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Get(context.Background(), "rox-"+short, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("own reader claim survived (err=%v)", err)
	}
	if _, policy := pvState(t, s, "pvc-own-rox"); policy != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("own rox volume reclaim=%s, want Delete", policy)
	}
}

// With another namespace's own promote present, a clone minted in a third
// namespace may have come from either snapshot: it and its volume stay.
func TestDeleteL2Artifacts_KeepsClonesWhileAnotherNamespaceHasItsPromote(t *testing.T) {
	hash := "4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b"
	short := checkpointstore.ShortHash(hash)
	const ns, otherNS, cloneNS = "fn-l", "fn-other", "fn-restore"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
	mustCreate(t, s,
		l2PV("pvc-their-rox", "zone:csi-b:uuid15:"+otherNS, corev1.PersistentVolumeReclaimRetain, nil, otherNS, "rox-"+short),
		boundClaim(otherNS, "rox-"+short, "pvc-their-rox", map[string]string{"nvsnap.io/hash-short": short}),
		l2PV("pvc-clone", "zone:csi-c:uuid16:"+cloneNS, corev1.PersistentVolumeReclaimRetain, nil, cloneNS, "rox-"+short),
		boundClaim(cloneNS, "rox-"+short, "pvc-clone", map[string]string{"nvsnap.io/hash-short": short, "nvsnap.io/namespace": cloneNS}),
	)
	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)
	if len(res.Errors) != 0 {
		t.Errorf("unexpected errors: %v", res.Errors)
	}
	for _, c := range []struct{ ns, pv string }{{otherNS, "pvc-their-rox"}, {cloneNS, "pvc-clone"}} {
		if _, err := s.kubeClient.CoreV1().PersistentVolumeClaims(c.ns).Get(context.Background(), "rox-"+short, metav1.GetOptions{}); err != nil {
			t.Errorf("claim %s/rox deleted: %v", c.ns, err)
		}
		if _, policy := pvState(t, s, c.pv); policy != corev1.PersistentVolumeReclaimRetain {
			t.Errorf("%s reclaim=%s, want Retain", c.pv, policy)
		}
	}
}

// A restore clones the snapshot into another namespace while the delete
// runs (after it listed the clones): that clone is not removed with its
// storage Retain; its claim stays, still pointing at the volume.
func TestDeleteL2Artifacts_CloneMintedDuringDeleteKeepsItsClaim(t *testing.T) {
	hash := "5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a"
	short := checkpointstore.ShortHash(hash)
	const ns, cloneNS, lateNS = "fn-m", "fn-restore", "fn-late"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
	mustCreate(t, s,
		l2PV("pvc-clone", "zone:csi-c:uuid17:"+cloneNS, corev1.PersistentVolumeReclaimRetain, nil, cloneNS, "rox-"+short),
		boundClaim(cloneNS, "rox-"+short, "pvc-clone", map[string]string{"nvsnap.io/hash-short": short, "nvsnap.io/namespace": cloneNS}),
	)
	kc := s.kubeClient.(*kubefake.Clientset)
	late := false
	kc.PrependReactor("patch", "persistentvolumes", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if late || a.(k8stesting.PatchAction).GetName() != "pvc-clone" {
			return false, nil, nil
		}
		late = true
		pv := l2PV("pvc-late", "zone:csi-l:uuid18:"+lateNS, corev1.PersistentVolumeReclaimRetain, nil, lateNS, "rox-"+short)
		c := boundClaim(lateNS, "rox-"+short, "pvc-late", map[string]string{"nvsnap.io/hash-short": short, "nvsnap.io/namespace": lateNS})
		if err := kc.Tracker().Add(pv); err != nil {
			return true, nil, err
		}
		return false, nil, kc.Tracker().Add(c)
	})

	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)

	if !late {
		t.Fatal("fixture: the late clone was never minted")
	}
	_, err := s.kubeClient.CoreV1().PersistentVolumeClaims(lateNS).Get(context.Background(), "rox-"+short, metav1.GetOptions{})
	_, policy := pvState(t, s, "pvc-late")
	if apierrors.IsNotFound(err) && policy != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("late clone's claim removed with its volume still %s: the storage has no pointer left", policy)
	}
}

// A checkpoint claim that is still Pending names, in spec.volumeName, a PV
// another service's claim is bound to. That PV is not the checkpoint's:
// its reclaim policy must not change, or releasing the owner's claim
// would destroy the owner's storage.
func TestDeleteL2Artifacts_NeverReclaimsAPVBoundToAnotherClaim(t *testing.T) {
	hash := "6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f"
	short := checkpointstore.ShortHash(hash)
	const ns = "fn-n"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
	mustCreate(t, s,
		l2PV("pvc-service", "zone:csi-s:uuid19:svc", corev1.PersistentVolumeReclaimRetain, nil, "svc-ns", "data"),
		boundClaim("svc-ns", "data", "pvc-service", nil),
	)
	for _, name := range []string{"rwx-" + short, "rox-" + short} {
		c := boundClaim(ns, name, "pvc-service", map[string]string{"app.kubernetes.io/managed-by": "nvsnap"})
		c.Status.Phase = corev1.ClaimPending
		mustCreate(t, s, c)
	}

	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)

	if _, policy := pvState(t, s, "pvc-service"); policy != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("another service's PV reclaim=%s, want Retain", policy)
	}
	if len(res.Errors) == 0 {
		t.Error("no error reported: the claim named a volume it does not hold")
	}
}

// Each provenance check on its own keeps the volume and reports an error:
// a stale UID (the claim was recreated), a claim nvsnap did not make, a PV
// no provisioner created, a PV of another storage class.
func TestDeleteL2Artifacts_ReclaimsOnlyAVolumeProvisionedForTheClaim(t *testing.T) {
	sc, other := "l2-sc", "other-sc"
	cases := map[string]func(c *corev1.PersistentVolumeClaim, pv *corev1.PersistentVolume){
		"stale UID": func(c *corev1.PersistentVolumeClaim, _ *corev1.PersistentVolume) { c.UID = "uid-recreated" },
		"not nvsnap's": func(c *corev1.PersistentVolumeClaim, _ *corev1.PersistentVolume) {
			delete(c.Labels, "app.kubernetes.io/managed-by")
		},
		"static PV": func(_ *corev1.PersistentVolumeClaim, pv *corev1.PersistentVolume) { pv.Annotations = nil },
		"another class": func(c *corev1.PersistentVolumeClaim, pv *corev1.PersistentVolume) {
			c.Spec.StorageClassName = &sc
			pv.Spec.StorageClassName = other
		},
	}
	for name, spoil := range cases {
		t.Run(name, func(t *testing.T) {
			hash := "7f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e"
			short := checkpointstore.ShortHash(hash)
			const ns = "fn-o"
			s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
			pv := l2PV("pvc-w", "zone:csi-w:uuid20:"+ns, corev1.PersistentVolumeReclaimRetain, nil, ns, "rwx-"+short)
			c := boundClaim(ns, "rwx-"+short, "pvc-w", nil)
			spoil(c, pv)
			mustCreate(t, s, pv, c)

			var res cascadeDeleteResult
			s.deleteL2Artifacts(context.Background(), ns, hash, &res)

			if _, policy := pvState(t, s, "pvc-w"); policy != corev1.PersistentVolumeReclaimRetain {
				t.Errorf("reclaim=%s, want Retain", policy)
			}
			if len(res.Errors) == 0 {
				t.Error("no error reported")
			}
			if _, err := s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Get(context.Background(), "rwx-"+short, metav1.GetOptions{}); err != nil {
				t.Errorf("claim deleted: %v", err)
			}
		})
	}
}

// A clone claim elsewhere that names another service's PV: kept.
func TestDeleteL2Artifacts_CloneNamingAnotherClaimsPVKeepsIt(t *testing.T) {
	hash := "8e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d"
	short := checkpointstore.ShortHash(hash)
	const ns, cloneNS = "fn-p", "fn-restore"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
	mustCreate(t, s,
		l2PV("pvc-service", "zone:csi-s:uuid21:svc", corev1.PersistentVolumeReclaimRetain, nil, "svc-ns", "data"),
		boundClaim(cloneNS, "rox-"+short, "pvc-service", map[string]string{"nvsnap.io/hash-short": short, "nvsnap.io/namespace": cloneNS}),
	)
	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)
	if _, policy := pvState(t, s, "pvc-service"); policy != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("another service's PV reclaim=%s, want Retain", policy)
	}
	if len(res.Errors) == 0 {
		t.Error("no error reported")
	}
}

// The Released-volume sweep hands back only a dynamically provisioned PV.
func TestDeleteL2Artifacts_ReleasedSweepSkipsAStaticPV(t *testing.T) {
	hash := "9d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c5b6a1f2e3d4c"
	short := checkpointstore.ShortHash(hash)
	const ns = "fn-q"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
	_ = s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Delete(context.Background(), "rwx-"+short, metav1.DeleteOptions{})
	static := l2PV("pv-static", "zone:csi-x:uuid22:"+ns, corev1.PersistentVolumeReclaimRetain, nil, ns, "rwx-"+short)
	static.Annotations = nil
	static.Status.Phase = corev1.VolumeReleased
	mustCreate(t, s, static)
	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)
	if _, policy := pvState(t, s, "pv-static"); policy != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("static PV reclaim=%s, want Retain", policy)
	}
}

// Third-pass review P1, through nvsnap-server's delete: a reader view in
// another namespace minted before views recorded their primary or
// transform, on a driver whose nvmesh transform came from a storage-profile
// overlay. On a99df632b the server could not attribute that view and set
// the primary to Delete while the reader's claim was bound. While a pod
// holds that claim (its deletion pending) the primary must stay Retain and
// the error keep the record; once the reader is gone the retried delete
// must hand the primary back.
func TestDeleteL2Artifacts_LegacyReaderUnderOverlayTransformKeepsThePrimary(t *testing.T) {
	hash := "77aa12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef56ab12cd34ef5677"
	short := checkpointstore.ShortHash(hash)
	const ns, readerNS, driver = "fn-legacy", "fn-reader", "block.csi.example.com"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
	onDriver := func(pv *corev1.PersistentVolume) *corev1.PersistentVolume {
		pv.Spec.CSI.Driver = driver
		return pv
	}
	viewLabels := map[string]string{"app.kubernetes.io/managed-by": "nvsnap", "nvsnap.io/per-capture": "true", "nvsnap.io/role": "reader-shared"}
	readerLabels := map[string]string{"app.kubernetes.io/managed-by": "nvsnap", "nvsnap.io/role": "reader-shared", "nvsnap.io/hash-short": short, "nvsnap.io/namespace": readerNS}
	primary := onDriver(l2PV("pvc-primary", "zone:csi-primary:uuid1:"+ns, corev1.PersistentVolumeReclaimRetain, nil, ns, "rwx-"+short))
	primary.Status.Phase = corev1.VolumeReleased
	readerView := "nvsnap-ro-pv-" + short + "-reader"
	mustCreate(t, s,
		primary,
		onDriver(l2PV("nvsnap-ro-pv-"+short, "zone:csi-primary:uuid1:"+ns, corev1.PersistentVolumeReclaimRetain, viewLabels, ns, "rox-"+short)),
		onDriver(l2PV(readerView, "zone:csi-primary:uuid1:"+readerNS, corev1.PersistentVolumeReclaimRetain, readerLabels, readerNS, "rox-"+short)),
		boundClaim(ns, "rox-"+short, "nvsnap-ro-pv-"+short, nil),
		boundClaim(readerNS, "rox-"+short, readerView, map[string]string{"nvsnap.io/hash-short": short}),
	)
	_ = s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Delete(context.Background(), "rwx-"+short, metav1.DeleteOptions{})
	inUse := true
	kc := s.kubeClient.(*kubefake.Clientset)
	// The fake client runs no finalizers: model the pending deletions.
	kc.PrependReactor("delete", "persistentvolumeclaims", func(a k8stesting.Action) (bool, runtime.Object, error) {
		d := a.(k8stesting.DeleteAction)
		return inUse && d.GetNamespace() == readerNS, nil, nil
	})
	kc.PrependReactor("delete", "persistentvolumes", func(a k8stesting.Action) (bool, runtime.Object, error) {
		return inUse && a.(k8stesting.DeleteAction).GetName() == readerView, nil, nil
	})

	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)
	if _, policy := pvState(t, s, "pvc-primary"); policy != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("primary reclaim=%s while reader claim %s/rox-%s is bound to a view of it, want Retain", policy, readerNS, short)
	}
	if len(res.Errors) == 0 {
		t.Error("no error reported: the record would be dropped with its primary still in use")
	}

	// The reader's pod exits: the retry itself must remove its claim and
	// view (nothing else will) and then hand the primary back.
	inUse = false
	var retry cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &retry)
	if _, policy := pvState(t, s, "pvc-primary"); policy != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("primary reclaim=%s after the reader went, want Delete (errors %v)", policy, retry.Errors)
	}
	if len(retry.Errors) > 0 {
		t.Errorf("retry errors: %v", retry.Errors)
	}
}

// A clone claim in another namespace whose PV is already gone holds no
// storage: the delete removes it instead of leaving it Pending or Lost.
func TestDeleteL2Artifacts_RemovesACloneClaimWhosePVIsGone(t *testing.T) {
	hash := "5c6d7e8f9a0b5c6d7e8f9a0b5c6d7e8f9a0b5c6d7e8f9a0b5c6d7e8f9a0b5c6d"
	short := checkpointstore.ShortHash(hash)
	const ns, cloneNS = "fn-gone", "fn-restore"
	s := newCascadeTestServer(t, hash, ns, []string{"row-1"})
	_ = s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Delete(context.Background(), "rwx-"+short, metav1.DeleteOptions{})
	mustCreate(t, s, boundClaim(cloneNS, "rox-"+short, "pvc-gone", map[string]string{"nvsnap.io/hash-short": short, "nvsnap.io/namespace": cloneNS}))

	var res cascadeDeleteResult
	s.deleteL2Artifacts(context.Background(), ns, hash, &res)

	if len(res.Errors) != 0 {
		t.Errorf("unexpected errors: %v", res.Errors)
	}
	if _, err := s.kubeClient.CoreV1().PersistentVolumeClaims(cloneNS).Get(context.Background(), "rox-"+short, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("clone claim of a gone PV survived (err=%v)", err)
	}
}
