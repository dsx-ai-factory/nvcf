// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package checkpointstore

import (
	"context"
	"errors"
	"testing"

	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// overlayPromoteWithLegacyReader promotes delHash in capture-ns on a
// driver given the nvmesh transform by a storage-profile overlay, mints a
// reader in fn-ns, and strips the reader of what views minted before
// labelSourcePV and annVolumeHandleTransform do not carry.
func overlayPromoteWithLegacyReader(t *testing.T) *fake.Clientset {
	t.Helper()
	const driver = "block.csi.example.com"
	kc := nvmeshFixtureElsewhere(driver)
	p, err := NewPromoterFromProfile(StorageProfile{Strategy: StrategySharedVolume, VolumeHandleTransform: "nvmesh"}, "sc", kc, nil, logrus.New())
	if err != nil {
		t.Fatal(err)
	}
	sp := p.(*SharedVolumePromoter)
	ctx := context.Background()
	if _, err := sp.Promote(ctx, PromoteInput{Hash: delHash, Namespace: "capture-ns", WriterPVCName: "rwx-" + ShortHash(delHash)}); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	if err := sp.EnsureClaim(ctx, delHash, "fn-ns"); err != nil {
		t.Fatalf("EnsureClaim: %v", err)
	}
	makeLegacy(t, kc, namespacedSecondaryPVName(delHash, "fn-ns"))
	return kc
}

// Third-pass review P1: a reader view minted in another namespace before
// views recorded their primary or transform, on a driver whose nvmesh
// transform came from an overlay. nvsnap-server deletes with no profile;
// on a99df632b it did not attribute the view and set the primary to
// Delete while the reader's claim was bound. The delete now resolves the
// view through the transforms nvsnap knows: while a pod holds the reader's
// claim (its deletion pending) the primary stays Retain and the delete
// reports it in use; once the reader is gone a retry hands it back.
func TestSharedVolumeDelete_LegacyReaderUnderOverlayTransformKeepsThePrimary(t *testing.T) {
	kc := overlayPromoteWithLegacyReader(t)
	ctx := context.Background()
	reader := namespacedSecondaryPVName(delHash, "fn-ns")
	inUse := true
	// The fake client runs no finalizers: model the pending deletions of
	// the reader's claim and view by keeping the objects.
	kc.PrependReactor("delete", "persistentvolumeclaims", func(a k8stesting.Action) (bool, runtime.Object, error) {
		d := a.(k8stesting.DeleteAction)
		return inUse && d.GetNamespace() == "fn-ns" && d.GetName() == sharedROXName(delHash), nil, nil
	})
	kc.PrependReactor("delete", "persistentvolumes", func(a k8stesting.Action) (bool, runtime.Object, error) {
		return inUse && a.(k8stesting.DeleteAction).GetName() == reader, nil, nil
	})

	err := (&SharedVolumePromoter{KubeClient: kc}).Delete(ctx, delHash, "capture-ns")
	if !errors.Is(err, ErrSharedVolumeInUse) {
		t.Errorf("Delete err=%v, want ErrSharedVolumeInUse while a reader claim mounts the volume", err)
	}
	if got := reclaimPolicy(t, kc, "pv-primary"); got != corev1.PersistentVolumeReclaimRetain {
		t.Fatalf("primary reclaim=%s while reader claim fn-ns/%s is bound to a view of it, want Retain", got, sharedROXName(delHash))
	}

	// The reader's pod exits: the retry itself must remove its claim and
	// view (nothing else will) and then hand the primary back.
	inUse = false
	if err := (&SharedVolumePromoter{KubeClient: kc}).Delete(ctx, delHash, "capture-ns"); err != nil {
		t.Fatalf("retry Delete after the reader went: %v", err)
	}
	if got := reclaimPolicy(t, kc, "pv-primary"); got != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("primary reclaim=%s after the reader went, want Delete", got)
	}
	assertViewGone(t, kc, reader)
}

// With nothing holding it, the same legacy reader is the record's: one
// delete removes its claim and view and hands the primary back.
func TestSharedVolumeDelete_LegacyReaderUnderOverlayTransformIsCleanedUp(t *testing.T) {
	kc := overlayPromoteWithLegacyReader(t)
	ctx := context.Background()
	if err := (&SharedVolumePromoter{KubeClient: kc}).Delete(ctx, delHash, "capture-ns"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	assertViewGone(t, kc, namespacedSecondaryPVName(delHash, "fn-ns"))
	if _, err := kc.CoreV1().PersistentVolumeClaims("fn-ns").Get(ctx, sharedROXName(delHash), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("reader claim left (err=%v)", err)
	}
	if got := reclaimPolicy(t, kc, "pv-primary"); got != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("primary reclaim=%s, want Delete", got)
	}
}

// What no delete scope can attribute: a static PV made by hand over the
// primary's volume (no nvsnap labels), bound to a claim. The guard finds
// it and the primary stays Retain.
func TestSharedVolumeDelete_UnattributedStaticPVKeepsThePrimary(t *testing.T) {
	kc, p := promotedWithReader(t)
	ctx := context.Background()
	primary, err := kc.CoreV1().PersistentVolumes().Get(ctx, "pv-primary", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	static := guardView("hand-made", primary.Spec.CSI.VolumeHandle, "team-ns")
	static.Spec.CSI.Driver = primary.Spec.CSI.Driver
	if _, err := kc.CoreV1().PersistentVolumes().Create(ctx, static, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := kc.CoreV1().PersistentVolumeClaims("team-ns").Create(ctx, guardClaim("team-ns", "rox", "hand-made"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := p.Delete(ctx, delHash, "capture-ns"); !errors.Is(err, ErrSharedVolumeInUse) {
		t.Errorf("Delete err=%v, want ErrSharedVolumeInUse", err)
	}
	if got := reclaimPolicy(t, kc, "pv-primary"); got != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("primary reclaim=%s with a hand-made PV of its volume bound, want Retain", got)
	}
}

// A Promote that mints its view after a reclaim marked the primary backs
// out: it removes its view and claim and keeps the writer claim, so the
// reclaim never hands back storage a fresh view mounts.
func TestSharedVolumePromote_BacksOutOfAPrimaryBeingReclaimed(t *testing.T) {
	ctx := context.Background()
	for _, when := range []string{"before Promote", "while Promote mints its view"} {
		t.Run(when, func(t *testing.T) {
			kc := sharedFixture(delHash, "capture-ns")
			pvs := corev1.SchemeGroupVersion.WithResource("persistentvolumes")
			mark := func() { // through the tracker: a reactor must not call the client
				o, err := kc.Tracker().Get(pvs, "", "pv-primary")
				if err != nil {
					t.Error(err)
					return
				}
				pv := o.(*corev1.PersistentVolume).DeepCopy()
				pv.Labels[labelReclaimPending] = ShortHash(delHash)
				if err := kc.Tracker().Update(pvs, pv, ""); err != nil {
					t.Error(err)
				}
			}
			if when == "before Promote" {
				mark()
			} else {
				kc.PrependReactor("create", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
					mark() // the reclaim marks it between the view and the check
					return false, nil, nil
				})
			}
			_, err := sharedPromoter(kc).Promote(ctx, PromoteInput{Hash: delHash, Namespace: "capture-ns", WriterPVCName: "rwx-" + ShortHash(delHash)})
			if !errors.Is(err, ErrNotFound) {
				t.Fatalf("Promote err=%v, want ErrNotFound", err)
			}
			assertViewGone(t, kc, secondaryPVName(delHash))
			if when == "before Promote" {
				// The early guard refuses before Promote touches the primary.
				if got := reclaimPolicy(t, kc, "pv-primary"); got != corev1.PersistentVolumeReclaimDelete {
					t.Errorf("primary reclaim=%s after a Promote that found it reclaim-pending, want Delete", got)
				}
			}
			if _, err := kc.CoreV1().PersistentVolumeClaims("capture-ns").Get(ctx, sharedROXName(delHash), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Errorf("rox claim left (err=%v)", err)
			}
			if _, err := kc.CoreV1().PersistentVolumeClaims("capture-ns").Get(ctx, "rwx-"+ShortHash(delHash), metav1.GetOptions{}); err != nil {
				t.Errorf("writer claim removed: %v", err)
			}
		})
	}
}

// ReclaimVolume marks the PV reclaim-pending before it judges, also when
// it then refuses, so a later Promote or EnsureClaim backs out.
func TestReclaimVolume_MarksBeforeJudging(t *testing.T) {
	kc := fake.NewSimpleClientset(guardPrimary(), guardClaim("other-ns", "data", "pv-p"))
	if err := ReclaimVolume(context.Background(), kc, "pv-p", guardOwner, "abc", logrus.New()); !errors.Is(err, ErrSharedVolumeInUse) {
		t.Fatalf("err=%v, want ErrSharedVolumeInUse", err)
	}
	pv, _ := kc.CoreV1().PersistentVolumes().Get(context.Background(), "pv-p", metav1.GetOptions{})
	if pv.Labels[labelReclaimPending] != "abc" || pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		t.Errorf("labels=%v reclaim=%s, want reclaim-pending=abc and Retain", pv.Labels, pv.Spec.PersistentVolumeReclaimPolicy)
	}
}

// makeLegacy strips what views minted before labelSourcePV and
// annVolumeHandleTransform do not carry.
func makeLegacy(t *testing.T, kc *fake.Clientset, name string) {
	t.Helper()
	v, err := kc.CoreV1().PersistentVolumes().Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	delete(v.Labels, labelSourcePV)
	delete(v.Annotations, annVolumeHandleTransform)
	if _, err := kc.CoreV1().PersistentVolumes().Update(context.Background(), v, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

const (
	guardDriver = "block.csi.example.com"
	guardHandle = "vol-1:proj:capture-ns"
)

var guardOwner = types.NamespacedName{Namespace: "capture-ns", Name: "rwx-x"}

// guardPrimary is a provisioned, Released, Retain PV whose claim was
// guardOwner.
func guardPrimary() *corev1.PersistentVolume {
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-p", Annotations: map[string]string{annProvisionedBy: guardDriver}},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{Driver: guardDriver, VolumeHandle: guardHandle},
			},
			ClaimRef: &corev1.ObjectReference{Kind: "PersistentVolumeClaim", Namespace: guardOwner.Namespace, Name: guardOwner.Name},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	}
}

func guardClaim(ns, name, volume string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: volume},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
}

// guardView is a static PV on handle, pre-bound to ns/rox, with no nvsnap
// labels (a view minted by an older release, or by hand).
func guardView(name, handle, ns string) *corev1.PersistentVolume {
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{Driver: guardDriver, VolumeHandle: handle},
			},
			ClaimRef: &corev1.ObjectReference{Kind: "PersistentVolumeClaim", Namespace: ns, Name: "rox"},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	}
}

func deleting[T metav1.Object](o T) T {
	now := metav1.Now()
	o.SetDeletionTimestamp(&now)
	o.SetFinalizers([]string{"kubernetes.io/pv-protection"})
	return o
}

// ReclaimVolume sets Delete only when it proves nothing but the owner
// claim uses the volume. Each case adds one other user (or makes the proof
// impossible): the PV must be left exactly as it was, and the reason
// logged.
func TestReclaimVolume_AnyOtherUserLeavesThePVUntouched(t *testing.T) {
	sourced := guardView("view-src", "vol-1:proj:elsewhere-ns", "fn-ns")
	sourced.Labels = map[string]string{labelSourcePV: "pv-p"}
	cases := []struct {
		name   string
		objs   []runtime.Object
		mutate func(pv *corev1.PersistentVolume)
		fail   string // "list persistentvolumeclaims" etc.: the proof read fails
		inUse  bool   // else: proof impossible (an error not wrapping ErrSharedVolumeInUse)
	}{
		{name: "claim in another namespace names the PV", inUse: true,
			objs: []runtime.Object{guardClaim("other-ns", "data", "pv-p")}},
		{name: "PV bound to another service's claim", inUse: true,
			mutate: func(pv *corev1.PersistentVolume) {
				pv.Spec.ClaimRef = &corev1.ObjectReference{Namespace: "svc-ns", Name: "data"}
				pv.Status.Phase = corev1.VolumeBound
			},
			objs: []runtime.Object{guardClaim("svc-ns", "data", "pv-p")}},
		{name: "PV provisioned for another claim, now Released", inUse: true,
			mutate: func(pv *corev1.PersistentVolume) { pv.Spec.ClaimRef.Name = "data" }},
		{name: "owner's claim name in another namespace names the PV", inUse: true,
			objs: []runtime.Object{guardClaim("other-ns", guardOwner.Name, "pv-p")}},
		{name: "pending claim names the PV", inUse: true,
			objs: []runtime.Object{func() runtime.Object {
				c := guardClaim("other-ns", "data", "pv-p")
				c.Status.Phase = corev1.ClaimPending
				return c
			}()}},
		{name: "claim bound to a view recording the PV as its source", inUse: true,
			objs: []runtime.Object{sourced, guardClaim("fn-ns", "rox", "view-src")}},
		{name: "claim bound to a legacy view with the same handle", inUse: true,
			objs: []runtime.Object{guardView("view-same", guardHandle, "fn-ns"), guardClaim("fn-ns", "rox", "view-same")}},
		{name: "claim bound to a legacy view with the handle rewritten for its namespace", inUse: true,
			objs: []runtime.Object{guardView("view-nv", "vol-1:proj:fn-ns", "fn-ns"), guardClaim("fn-ns", "rox", "view-nv")}},
		{name: "claim being deleted still bound to a legacy view", inUse: true,
			objs: []runtime.Object{guardView("view-nv", "vol-1:proj:fn-ns", "fn-ns"), deleting(guardClaim("fn-ns", "rox", "view-nv"))}},
		{name: "view pre-bound to a claim not created yet", inUse: true,
			objs: []runtime.Object{guardView("view-nv", "vol-1:proj:fn-ns", "fn-ns")}},
		{name: "view still being deleted", inUse: true,
			objs: []runtime.Object{deleting(sourced)}},
		{name: "static EFS PV of the same access point under another subpath", inUse: true,
			mutate: func(pv *corev1.PersistentVolume) {
				pv.Spec.CSI.Driver, pv.Spec.CSI.VolumeHandle = efsDriver, "fs-1234::fsap-0a1"
			},
			objs: []runtime.Object{func() runtime.Object {
				v := guardView("efs-static", "fs-1234:/models:fsap-0a1", "team-ns")
				v.Spec.CSI.Driver = efsDriver
				return v
			}()}},
		{name: "EFS handle does not parse", mutate: func(pv *corev1.PersistentVolume) {
			pv.Spec.CSI.Driver, pv.Spec.CSI.VolumeHandle = efsDriver, "not-an-efs-handle"
		}},
		{name: "PV is a view", mutate: func(pv *corev1.PersistentVolume) {
			pv.Labels = map[string]string{"nvsnap.io/role": "reader-shared"}
		}},
		{name: "PV is not CSI", mutate: func(pv *corev1.PersistentVolume) {
			pv.Spec.CSI = nil
			pv.Spec.NFS = &corev1.NFSVolumeSource{Server: "nfs", Path: "/x"}
		}},
		{name: "claims cannot be listed", fail: "persistentvolumeclaims"},
		{name: "PVs cannot be listed", fail: "persistentvolumes"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pv := guardPrimary()
			if tc.mutate != nil {
				tc.mutate(pv)
			}
			kc := fake.NewSimpleClientset(append([]runtime.Object{pv}, tc.objs...)...)
			if tc.fail != "" {
				kc.PrependReactor("list", tc.fail, func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewServiceUnavailable("injected")
				})
			}
			before, _ := kc.CoreV1().PersistentVolumes().Get(context.Background(), "pv-p", metav1.GetOptions{})
			log, hook := logtest.NewNullLogger()
			err := ReclaimVolume(context.Background(), kc, "pv-p", guardOwner, "", log)
			if err == nil {
				t.Fatal("ReclaimVolume returned nil with another user of the volume")
			}
			if got := errors.Is(err, ErrSharedVolumeInUse); got != tc.inUse {
				t.Errorf("errors.Is(err, ErrSharedVolumeInUse)=%v, want %v (err %v)", got, tc.inUse, err)
			}
			after, _ := kc.CoreV1().PersistentVolumes().Get(context.Background(), "pv-p", metav1.GetOptions{})
			if after.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain || after.ResourceVersion != before.ResourceVersion {
				t.Errorf("PV changed: reclaim=%s rv %s->%s", after.Spec.PersistentVolumeReclaimPolicy, before.ResourceVersion, after.ResourceVersion)
			}
			if e := hook.LastEntry(); e == nil || e.Level != logrus.WarnLevel {
				t.Errorf("no warning logged for a PV left untouched")
			}
		})
	}
}

// Nothing else uses the volume: the owner's claim may still be bound, and
// other volumes on the same driver or filesystem are not users.
func TestReclaimVolume_ProvenUnusedIsHandedBack(t *testing.T) {
	cases := []struct {
		name string
		efs  bool // the PV is the EFS access point fs-1234::fsap-0a1
		objs []runtime.Object
	}{
		{name: "nothing else"},
		{name: "owner claim still bound", objs: []runtime.Object{guardClaim(guardOwner.Namespace, guardOwner.Name, "pv-p")}},
		{name: "another volume's view on the same driver",
			objs: []runtime.Object{guardView("view-2", "vol-2:proj:fn-ns", "fn-ns"), guardClaim("fn-ns", "rox", "view-2")}},
		{name: "another EFS access point on the same file system", efs: true,
			objs: []runtime.Object{func() runtime.Object {
				v := guardView("efs-other", "fs-1234:/models:fsap-0b2", "fn-ns")
				v.Spec.CSI.Driver = efsDriver
				return v
			}(), guardClaim("fn-ns", "rox", "efs-other")}},
		{name: "another access point on the same filesystem",
			objs: []runtime.Object{guardView("view-efs", "vol-1:proj:capture-ns-b", "fn-ns"), guardClaim("fn-ns", "rox", "view-efs")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pv := guardPrimary()
			if tc.efs {
				pv.Spec.CSI.Driver, pv.Spec.CSI.VolumeHandle = efsDriver, "fs-1234::fsap-0a1"
			}
			kc := fake.NewSimpleClientset(append([]runtime.Object{pv}, tc.objs...)...)
			if err := ReclaimVolume(context.Background(), kc, "pv-p", guardOwner, "", logrus.New()); err != nil {
				t.Fatalf("ReclaimVolume: %v", err)
			}
			if got := reclaimPolicy(t, kc, "pv-p"); got != corev1.PersistentVolumeReclaimDelete {
				t.Errorf("reclaim=%s, want Delete", got)
			}
		})
	}
	if err := ReclaimVolume(context.Background(), fake.NewSimpleClientset(), "gone", guardOwner, "", nil); err != nil {
		t.Errorf("ReclaimVolume of a PV already gone: %v", err)
	}
}
