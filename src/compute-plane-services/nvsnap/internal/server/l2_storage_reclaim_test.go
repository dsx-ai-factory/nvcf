// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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
		pv.Spec.ClaimRef = &corev1.ObjectReference{Kind: "PersistentVolumeClaim", Namespace: claimNS, Name: claim}
		pv.Status.Phase = corev1.VolumeBound
	}
	return pv
}

func boundClaim(ns, name, volume string, labels map[string]string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: labels},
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
		l2PV("pvc-primary", "zone:csi-primary:uuid1:"+ns, corev1.PersistentVolumeReclaimRetain, nil, "", ""),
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
	if ok, policy := pvState(t, s, "pvc-primary"); ok && policy != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("primary PV kept with reclaim %s: its storage is never freed", policy)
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
	if ok, policy := pvState(t, s, "pvc-writer"); ok && policy != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("writer PV kept with reclaim %s: its storage is never freed", policy)
	}
	if res.L2PVCs < 1 {
		t.Errorf("L2PVCs=%d, want the writer claim counted", res.L2PVCs)
	}
}
