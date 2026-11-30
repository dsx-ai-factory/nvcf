// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// A record recaptured at the same key while the restore waited for the
// previous holder (awaitHolderGone) is not claimed: the restore read the
// old capture's lease and keys, which the new record does not hold. An
// unchanged record is claimed as before.
func TestClaimIdentityOf_BoundToTheCaptureRead(t *testing.T) {
	ctx := context.Background()
	p := idWorker("worker-0", "10.0.0.10")
	p.Annotations[webhook.CRIURestoreAnnotation] = "ck"
	slots := []*corev1.Pod{p}
	read := &capturedIdentity{Lease: 101}

	for _, tc := range []struct {
		name   string
		mutate func(map[string]string)
		want   string
	}{
		{"unchanged", func(map[string]string) {}, ""},
		{"recaptured: another lease", func(d map[string]string) { d[identityLeaseKey] = "202" }, identityRefusedError},
		{"recaptured: another checkpoint", func(d map[string]string) { d["checkpoint.0"] = "ck2" }, identityRefusedError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := etcdSlot(t, 0, 101, nil)
			tc.mutate(rec.Data)
			kc := fake.NewSimpleClientset(rec, p)
			c := idAgent(kc, true).criuRestorer()
			err := c.claimIdentityOf(ctx, "cfg", p, sameIdentityCapture(read, slots))
			if got := identityDecision(err); got != tc.want {
				t.Fatalf("claim: %v (%q), want %q", err, got, tc.want)
			}
			cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, rec.Name, metav1.GetOptions{})
			holder := cm.Data[identityHolderKey]
			if tc.want == "" && holder != holderOf(p) {
				t.Errorf("unchanged record: holder %q, want the pod", holder)
			}
			if tc.want != "" && holder != "" {
				t.Errorf("recaptured record claimed: holder %q", holder)
			}
		})
	}
}
