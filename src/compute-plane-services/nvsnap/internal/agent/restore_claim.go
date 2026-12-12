// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// A group restore attempt's claim on the pods it restores into, kept on
// the pods themselves (pass-19 design, PR body): whether a pod is free to
// restore into is never told from the absence of a restored mark alone,
// which a pod mid-restore or restored but not yet marked also lacks.
//
//   - claimed <token>: the attempt chose the pod (after it recorded its
//     ranks on its attempt entry).
//   - restoring <token>: written just before the restore runs into the
//     pod. From then on the pod may hold the attempt's engine: it is never
//     a restore target (criuRestoreTarget), and once the attempt is not
//     current it is deleted by its UID (endGroup, considerRestoringClaim).
//   - the restored mark replaces the claim on success (markRestoredConfirmed).
//
// The token is the attempt entry's head (beginAttempt), fresh on every
// attempt, so a driver that restarts makes its earlier claims stale.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

const (
	// restoreClaimAnnotation is a group restore attempt's claim on a pod it
	// chose ("claimed") or restores into ("restoring"), with its token.
	restoreClaimAnnotation = "nvsnap.io/criu-restore-claim"
	claimChosen            = "claimed"
	claimRestoring         = "restoring"
	// claimSweepEvery bounds how often one pod's restoring claim is
	// checked on its events (considerRestoringClaim).
	claimSweepEvery = 30 * time.Second
)

// podClaim splits pod's restore claim into its phase and token, "" when
// it has none.
func podClaim(p *corev1.Pod) (phase, token string) {
	phase, token, _ = strings.Cut(p.Annotations[restoreClaimAnnotation], " ")
	return phase, token
}

// attemptToken is the token of attempt entry v: its head, without the
// ranks.
func attemptToken(v string) string {
	head, _, _ := strings.Cut(v, ";")
	return head
}

// claimDriver is the UID of the driver pod (the leader) of the attempt
// whose token is token: <ns>/<uid>@<start>#<nonce>.
func claimDriver(token string) types.UID {
	who, _, _ := strings.Cut(token, "@")
	_, uid, _ := strings.Cut(who, "/")
	return types.UID(uid)
}

// newAttemptHead is a fresh attempt entry head for leader:
// <ns>/<uid>@<start>#<nonce>.
func newAttemptHead(leader *corev1.Pod) string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return leader.Namespace + "/" + string(leader.UID) + "@" + time.Now().UTC().Format(time.RFC3339) + "#" + hex.EncodeToString(b[:])
}

// patchClaim sets pod p's claim to value (nil: removes it), bound to p's
// UID and, when known, its resourceVersion: a pod changed since p was read
// is a conflict. It returns the pod as written.
func (a *Agent) patchClaim(ctx context.Context, p *corev1.Pod, value *string) (*corev1.Pod, error) {
	md := map[string]any{"uid": string(p.UID), "annotations": map[string]any{restoreClaimAnnotation: value}}
	if p.ResourceVersion != "" {
		md["resourceVersion"] = p.ResourceVersion
	}
	b, err := json.Marshal(map[string]any{"metadata": md})
	if err != nil {
		return nil, err
	}
	return a.kubeClient.CoreV1().Pods(p.Namespace).Patch(ctx, p.Name, types.MergePatchType, b, metav1.PatchOptions{})
}

// claimRanks writes phase under token on every rank, in place: each rank
// becomes the pod as written. Each write is bound to the pod as the
// attempt last read or wrote it (UID and resourceVersion), and the pod is
// read again only on a conflict (the kubelet writes the pod's status). A rank that was replaced, or whose
// claim forbids it, fails the claim: claimChosen never takes over another
// attempt's restoring claim; claimRestoring needs the rank still chosen
// under token. The ranks claimed before a failure keep their claim, which
// the attempt's end handles.
func (c *criuAutoRestorer) claimRanks(ctx context.Context, ranks []*corev1.Pod, phase, token string) error {
	v := phase + " " + token
	for i, p := range ranks {
		cur := p
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			if cur == nil {
				var err error
				if cur, err = c.a.kubeClient.CoreV1().Pods(p.Namespace).Get(ctx, p.Name, metav1.GetOptions{}); err != nil {
					return err
				}
			}
			if cur.UID != p.UID {
				return fmt.Errorf("replaced since it was chosen")
			}
			was, by := podClaim(cur)
			switch {
			case phase == claimChosen && was == claimRestoring && by != token:
				return fmt.Errorf("another attempt restores into it")
			case phase == claimRestoring && (was != claimChosen || by != token):
				return fmt.Errorf("no longer chosen by this attempt (claim %q)", cur.Annotations[restoreClaimAnnotation])
			}
			np, err := c.a.patchClaim(ctx, cur, &v)
			if err != nil {
				cur = nil // read it again
				return err
			}
			ranks[i] = np
			return nil
		})
		if err != nil {
			return fmt.Errorf("claim pod %s/%s %s: %w", p.Namespace, p.Name, phase, err)
		}
	}
	return nil
}

// unclaim removes pod p's claim if it is still claimChosen under token,
// read again and bound to that read: a pod another attempt claimed since,
// or one that is restoring, keeps its claim.
func (c *criuAutoRestorer) unclaim(ctx context.Context, p *corev1.Pod, token string) error {
	cur, err := c.a.kubeClient.CoreV1().Pods(p.Namespace).Get(ctx, p.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if cur.UID != p.UID {
		return nil
	}
	if phase, t := podClaim(cur); phase != claimChosen || t != token {
		return nil
	}
	_, err = c.a.patchClaim(ctx, cur, nil)
	if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
		return nil // gone, or changed: no longer this attempt's to undo
	}
	return err
}

// claimCurrent reports whether token's attempt is still its instance's,
// for pod p. An attempt this agent drives now is. Otherwise its driver
// (the leader) must be there and not being deleted, and not on this
// node: a leader of this node is driven by this agent only, so an
// attempt of it that this agent does not run now was ended or cut short
// by a restart. For a driver on another node, the attempt entry on p's
// group record must have the token's head (with no entry, the driver's
// agent is trusted to end it).
func (c *criuAutoRestorer) claimCurrent(ctx context.Context, p *corev1.Pod, token string) (bool, error) {
	if _, running := c.runningTokens.Load(token); running {
		return true, nil
	}
	pods, err := c.a.kubeClient.CoreV1().Pods(p.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return false, err
	}
	var driver *corev1.Pod
	for i := range pods.Items {
		if pods.Items[i].UID == claimDriver(token) {
			driver = &pods.Items[i]
		}
	}
	if driver == nil || driver.DeletionTimestamp != nil || driver.Spec.NodeName == c.a.config.NodeName {
		return false, nil
	}
	if key := p.Annotations[webhook.CRIUGroupAnnotation]; key != "" {
		cm, err := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace()).Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{})
		switch {
		case err == nil:
			if v, ok := cm.Data[groupAttemptKey(p)]; ok {
				return attemptToken(v) == token, nil
			}
		case !apierrors.IsNotFound(err):
			return false, err
		}
	}
	return true, nil
}

// considerRestoringClaim deletes pod, by its UID, when it carries a
// restoring claim of an attempt that is no longer current: the restore
// that ran into it was superseded, ended, or cut short by an agent
// restart, and it may hold that attempt's engine. It runs on the pod's
// events, the informer's start and resync included, at most once per
// claimSweepEvery for one pod, so a superseded end that could not list
// the pods still has an exit.
func (c *criuAutoRestorer) considerRestoringClaim(ctx context.Context, pod *corev1.Pod) {
	phase, token := podClaim(pod)
	if phase != claimRestoring || pod.DeletionTimestamp != nil {
		return
	}
	if last, ok := c.claimSweptAt.Load(pod.UID); ok && time.Since(last.(time.Time)) < claimSweepEvery {
		return
	}
	c.claimSweptAt.Store(pod.UID, time.Now())
	log := c.a.log.WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "claim": token})
	current, err := c.claimCurrent(ctx, pod, token)
	if err != nil {
		log.WithError(err).Info("CRIU group restore: cannot tell whether a restoring pod's attempt is current; asking again on a later event")
		return
	}
	if current {
		return
	}
	log.Warn("CRIU group restore: a pod restored into by an attempt that is no longer current; deleting it, its replacement restores again")
	c.a.unregisterRestoredPods(ctx, []*corev1.Pod{pod})
	if err := c.a.deletePodRetrying(ctx, pod.Namespace, pod.Name, pod.UID); err != nil {
		log.WithError(err).Error("CRIU group restore: could not delete a restoring pod of an attempt that is no longer current")
	}
}
