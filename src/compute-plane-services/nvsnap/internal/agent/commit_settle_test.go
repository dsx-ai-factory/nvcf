// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// markedWithClaim marks leader restored with attempt token's restoring
// claim kept: a rank whose claim release, after its commit, failed.
func markedWithClaim(t *testing.T, kc *k8sfake.Clientset, leader *corev1.Pod, token string) *corev1.Pod {
	t.Helper()
	ctx := context.Background()
	p, err := kc.CoreV1().Pods(leader.Namespace).Get(ctx, leader.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	p.Annotations[restoreClaimAnnotation] = claimRestoring + " " + token
	p.Annotations[webhook.CRIURestoredAnnotation] = "c0"
	p, err = kc.CoreV1().Pods(p.Namespace).Update(ctx, p, metav1.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// sweepAsAnotherAgent runs the claim sweep on pod p as an agent that runs
// no attempt, every lease seen to expire.
func sweepAsAnotherAgent(t *testing.T, c *criuAutoRestorer, kc *k8sfake.Clientset, p *corev1.Pod) {
	t.Helper()
	saved := claimLeaseTTL
	claimLeaseTTL = time.Millisecond
	defer func() { claimLeaseTTL = saved }()
	other := &criuAutoRestorer{a: c.a}
	for i := 0; i < 3; i++ {
		other.claimSweptAt.Range(func(k, _ any) bool { other.claimSweptAt.Delete(k); return true })
		if cur, err := kc.CoreV1().Pods(p.Namespace).Get(context.Background(), p.Name, metav1.GetOptions{}); err == nil {
			other.considerRestoringClaim(context.Background(), cur)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Review of 2de5a983d, F1: every path that deletes a record that can hold
// a commit entry keeps one that holds a recent entry. The attempt's own
// end (retireAttemptRecord) retired its attempt record with the entry,
// and the sweep then deleted the committed rank whose claim release had
// failed; the records' retirement (retireRecord) would do the same to a
// group record.
func TestRestoreClaim_EveryRetirementKeepsARecentCommit(t *testing.T) {
	ctx := context.Background()
	t.Run("the attempt's end", func(t *testing.T) {
		c, kc, leader, token, home := homedOnItsAttemptRecord(t)
		if err := c.commitGroupRestore(ctx, "k1", leader, token); err != nil {
			t.Fatal(err)
		}
		p := markedWithClaim(t, kc, leader, token)
		c.retireAttemptRecord(ctx, "k1", logrus.NewEntry(logrus.New()))
		if _, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, home, metav1.GetOptions{}); err != nil {
			t.Errorf("the attempt record holding a recent commit was retired: %v", err)
		}
		sweepAsAnotherAgent(t, c, kc, p)
		after, err := kc.CoreV1().Pods(p.Namespace).Get(ctx, p.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("the committed rank was deleted by the sweep: %v", err)
		}
		if after.DeletionTimestamp != nil || after.Annotations[restoreClaimAnnotation] != "" || after.Annotations[webhook.CRIURestoredAnnotation] == "" {
			t.Errorf("the committed rank after the sweep: deleting=%v claim %q restored %q; want restored, its claim released",
				after.DeletionTimestamp != nil, after.Annotations[restoreClaimAnnotation], after.Annotations[webhook.CRIURestoredAnnotation])
		}
	})
	t.Run("the records' retirement", func(t *testing.T) {
		c, kc, _ := groupFixture(t)
		setRecord(t, kc, map[string]string{committedKey("t"): time.Now().UTC().Format(time.RFC3339)})
		r, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if c.a.retireRecord(ctx, r, "idle", nil) {
			t.Error("a group record holding a recent commit was retired")
		}
		if _, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, r.Name, metav1.GetOptions{}); err != nil {
			t.Errorf("the group record is gone: %v", err)
		}
		setRecord(t, kc, map[string]string{committedKey("t"): time.Now().Add(-2 * committedKeep).UTC().Format(time.RFC3339)})
		r, _ = kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
		if !c.a.retireRecord(ctx, r, "idle", nil) {
			t.Error("a group record whose commit expired was kept")
		}
	})
}
