// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// A group restore attempt's claim on the pods it restores into, kept on
// the pods themselves (PR body, pass-19/20 design): whether a pod is free
// to restore into is never told from the absence of a restored mark
// alone, which a pod mid-restore or restored but not yet marked also
// lacks.
//
//   - claimed <token>: the attempt chose the pod (after it recorded its
//     ranks on its attempt entry). Never written over the claim of
//     another live attempt.
//   - restoring <token>: a restore has started in the pod, and nothing
//     else: written only once every check before the restore passed,
//     just before restoreInstance. Every exit before that releases the
//     claims. From then on the pod may hold the attempt's engine: it is
//     never a restore target (criuRestoreTarget), and once the attempt is
//     not live it is deleted by its UID (endGroup, considerRestoringClaim).
//   - the restored mark replaces the claim on success (markRestoredConfirmed).
//
// Liveness is a lease, not an inference: the running attempt renews
// lease.<hash of its token> on its group record every claimLeaseRenew
// (restoreGroup), and drops it when it ends or finds itself superseded.
// Each renewal writes a new value. A reader never compares the value
// with its own clock (no clock skew): as client-go's leader election
// does, it times how long it has seen the same value, on its own
// monotonic clock (leaseLive). An attempt is live while this agent runs
// it, or while its lease value changed less than claimLeaseTTL ago as
// this agent saw it; no lease is not live. No record is not live for a
// pod only claimed; for a restoring pod it is live while the attempt's
// driver pod is (claimLive). The running attempt stops itself once its
// last successful renewal is older than claimLeaseTTL less
// claimLeaseMargin (attemptStillCurrent): it stops before any reader can
// see its lease expire. The token is the attempt entry's head
// (beginAttempt), fresh on every attempt.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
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
	// claimSweepEvery bounds how often one pod's claim is checked on its
	// events (considerRestoringClaim).
	claimSweepEvery = 30 * time.Second
	// claimLeasePrefix names an attempt's lease on its group record.
	claimLeasePrefix = "lease."
	// endedTokenTag marks a token no attempt runs under: its claim is
	// never live, so the sweep ends the pod (endClaims).
	endedTokenTag = "@ended#"
)

// claimLeaseRenew and claimLeaseTTL time an attempt's lease: renewed every
// claimLeaseRenew while the attempt runs, it is live while a reader has
// seen its value change within claimLeaseTTL. The TTL is six renewals, so
// a few failed record writes do not end a restore; a restore may take
// longer than the TTL, as the renewals run beside it.
var claimLeaseRenew, claimLeaseTTL = 10 * time.Second, 60 * time.Second

// claimLeaseMargin: the running attempt stops once its last successful
// renewal is older than claimLeaseTTL - claimLeaseMargin. A reader first
// sees a value no earlier than it was written, so the writer stops at
// least claimLeaseMargin before any reader takes its lease as expired.
func claimLeaseMargin() time.Duration { return claimLeaseTTL / 4 }

// errLeaseLapsed: the running attempt's lease was not renewed in time;
// readers may soon take the attempt as not live, so it publishes nothing
// more and ends.
var errLeaseLapsed = errors.New("the attempt's lease was not renewed in time")

// leaseSighting is a lease value and when this agent first read it.
type leaseSighting struct {
	v  string
	at time.Time
}

// leaseRenewal is the token of the attempt a leader drives here and when
// its lease was last written.
type leaseRenewal struct {
	token string
	at    time.Time
}

// leaseKey is the group record key of the lease of the attempt whose token
// is token.
func leaseKey(token string) string {
	sum := sha256.Sum256([]byte(token))
	return claimLeasePrefix + hex.EncodeToString(sum[:8])
}

// leaseValue is a new lease value: unique per write, so a reader sees
// every renewal as a change. The time in it is for people only.
func leaseValue() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return time.Now().UTC().Format(time.RFC3339Nano) + "#" + hex.EncodeToString(b[:])
}

// leaseLive reports whether lease lk on group record key, read as v, is
// live as this agent sees it: v is not empty and this agent first read v
// less than claimLeaseTTL ago (a value read for the first time is live).
// Only this agent's monotonic clock is used.
func (c *criuAutoRestorer) leaseLive(key, lk, v string) bool {
	id := key + "\x00" + lk
	if v == "" {
		c.leaseSeen.Delete(id)
		return false
	}
	now := time.Now()
	if o, ok := c.leaseSeen.Load(id); ok && o.(leaseSighting).v == v {
		return now.Sub(o.(leaseSighting).at) < claimLeaseTTL
	}
	c.leaseSeen.Store(id, leaseSighting{v: v, at: now})
	// Sightings of leases long gone go: one read again starts anew, which
	// only delays its expiry.
	c.leaseSeen.Range(func(k, o any) bool {
		if now.Sub(o.(leaseSighting).at) > 10*claimLeaseTTL {
			c.leaseSeen.Delete(k)
		}
		return true
	})
	return true
}

// renewed records that leader's attempt token wrote its lease, at being
// when the write was sent (before it: a reader sees the value no earlier
// than that). A lapse is final: a token whose previous write is older
// than the lapse bound at at is not renewed again, as a reader may have
// ended its pods already.
func (c *criuAutoRestorer) renewed(leader types.UID, token string, at time.Time) {
	if o, ok := c.leaseRenewed.Load(leader); ok {
		if r := o.(leaseRenewal); r.token == token && at.Sub(r.at) > claimLeaseTTL-claimLeaseMargin() {
			return
		}
	}
	c.leaseRenewed.Store(leader, leaseRenewal{token: token, at: at})
}

// leaseLapsed reports whether the attempt leader drives here last wrote
// its lease longer than claimLeaseTTL - claimLeaseMargin() ago. An attempt
// that wrote none (no record) is judged by its driver pod instead.
func (c *criuAutoRestorer) leaseLapsed(leader types.UID) bool {
	o, ok := c.leaseRenewed.Load(leader)
	return ok && time.Since(o.(leaseRenewal).at) > claimLeaseTTL-claimLeaseMargin()
}

// endedToken is a token of driver ns/leader that no attempt runs under.
func endedToken(ns string, leader types.UID) string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return ns + "/" + string(leader) + endedTokenTag + hex.EncodeToString(b[:])
}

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
			case phase == claimChosen && was == claimChosen && by != token:
				// Another attempt's choice is taken over only once that
				// attempt is not live (a stale attempt never takes a live
				// one's).
				live, err := c.claimLive(ctx, cur, by)
				if err != nil {
					return fmt.Errorf("cannot tell whether the attempt that chose it is live: %w", err)
				}
				if live {
					return fmt.Errorf("chosen by another live attempt")
				}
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

// unclaim removes pod p's claim if it is still claimChosen under token: a
// pod another attempt claimed since, or one that is restoring, keeps its
// claim.
func (c *criuAutoRestorer) unclaim(ctx context.Context, p *corev1.Pod, token string) error {
	return c.releaseClaim(ctx, p, func(phase, t string) bool { return phase == claimChosen && t == token })
}

// releaseClaims removes, from each pod, any claim of token's attempt,
// chosen or restoring: for an attempt that ends before its restore
// started, in which no restore ran.
func (c *criuAutoRestorer) releaseClaims(ctx context.Context, pods []*corev1.Pod, token string, log *logrus.Entry) {
	for _, p := range pods {
		if p == nil {
			continue
		}
		if err := c.releaseClaim(ctx, p, func(_, t string) bool { return t == token }); err != nil {
			log.WithError(err).WithField("placeholder", p.Name).Warn("CRIU group restore: could not release a pod's claim; the claim ends with the attempt's lease")
		}
	}
}

// releaseClaim removes pod p's claim if mine says it is still the one to
// remove, read again (and again on a conflict) and bound to that read: a
// replaced pod, or one claimed anew, keeps its claim.
func (c *criuAutoRestorer) releaseClaim(ctx context.Context, p *corev1.Pod, mine func(phase, token string) bool) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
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
		if phase, t := podClaim(cur); t == "" || !mine(phase, t) {
			return nil
		}
		_, err = c.a.patchClaim(ctx, cur, nil)
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	})
}

// claimLive reports whether token's attempt is live, for pod p of its
// instance: this agent runs it now, or its lease on p's group record is
// live as this agent sees it (leaseLive). No group key, an ended token or
// no lease: not live. No record: a pod only claimed is not live (releasing
// it fails the attempt safe); a restoring pod is live while the attempt's
// driver pod is there and not being deleted, as an attempt that wrote no
// lease, or whose record went, is told by its driver (its own agent by
// runningTokens). An error when the record or the driver cannot be read:
// the caller decides nothing.
func (c *criuAutoRestorer) claimLive(ctx context.Context, p *corev1.Pod, token string) (bool, error) {
	if _, running := c.runningTokens.Load(token); running {
		return true, nil
	}
	key := p.Annotations[webhook.CRIUGroupAnnotation]
	if key == "" || strings.Contains(token, endedTokenTag) {
		return false, nil
	}
	cm, err := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace()).Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if phase, _ := podClaim(p); phase != claimRestoring {
			return false, nil
		}
		return c.driverRunsIt(ctx, p.Namespace, claimDriver(token))
	}
	if err != nil {
		return false, err
	}
	return c.leaseLive(key, leaseKey(token), cm.Data[leaseKey(token)]), nil
}

// driverRunsIt tells, without a group record, whether the attempt driven
// by pod driver of namespace ns may still run: its driver is there, not
// being deleted, and on another node. The driver's own node's agent runs
// every attempt of that driver; one this agent does not run (claimLive
// read runningTokens first) ended with an agent restart.
func (c *criuAutoRestorer) driverRunsIt(ctx context.Context, ns string, driver types.UID) (bool, error) {
	pods, err := c.a.kubeClient.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return false, err
	}
	for i := range pods.Items {
		if d := &pods.Items[i]; d.UID == driver {
			return d.DeletionTimestamp == nil && (d.Spec.NodeName == "" || d.Spec.NodeName != c.a.config.NodeName), nil
		}
	}
	return false, nil
}

// renewLease keeps the lease of leader's attempt token on group record key
// fresh until ctx ends: every claimLeaseRenew, fenced on the attempt entry
// still having that head. Superseded, it drops the lease and stops, so
// the attempt's claims stop being live at once. Expired leases of other
// attempts go with each renewal.
func (c *criuAutoRestorer) renewLease(ctx context.Context, key string, leader *corev1.Pod, token string, log *logrus.Entry) {
	k, lk := groupAttemptKey(leader), leaseKey(token)
	t := time.NewTicker(claimLeaseRenew)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		stop, lapsed := false, false
		var at time.Time
		// Each write within the margin: one that lands later could renew
		// a lease a reader has taken as expired.
		wctx, cancel := context.WithTimeout(ctx, claimLeaseMargin())
		err := c.updateGroupRecord(wctx, key, func(d map[string]string) bool {
			at = time.Now() // before the write is sent
			stop = attemptToken(d[k]) != token
			if stop {
				_, had := d[lk]
				delete(d, lk)
				return had
			}
			if lapsed = c.leaseLapsed(leader.UID); lapsed {
				// Final: a reader may have ended the attempt's pods; a new
				// value would make them live again to the rest. The
				// attempt stops at its next check (attemptStillCurrent).
				return false
			}
			c.pruneLeases(key, d)
			d[lk] = leaseValue()
			return true
		})
		cancel()
		if err != nil {
			log.WithError(err).Warn("CRIU group restore: cannot renew the attempt's lease; trying again")
			continue
		}
		if lapsed {
			log.Warn("CRIU group restore: the attempt's lease lapsed; not renewing it")
		}
		if stop || lapsed {
			return
		}
		c.renewed(leader.UID, token, at)
	}
}

// pruneLeases drops, from data d of group record key, every lease this
// agent has seen unchanged for claimLeaseTTL (leaseLive): its attempt is
// not live.
func (c *criuAutoRestorer) pruneLeases(key string, d map[string]string) {
	for k, v := range d {
		if strings.HasPrefix(k, claimLeasePrefix) && !c.leaseLive(key, k, v) {
			delete(d, k)
		}
	}
}

// dropLease removes the lease of token's attempt from group record key:
// the attempt has ended, and its claims are not live from now on.
func (c *criuAutoRestorer) dropLease(ctx context.Context, key, token string, log *logrus.Entry) {
	lk := leaseKey(token)
	err := c.updateGroupRecord(ctx, key, func(d map[string]string) bool {
		_, had := d[lk]
		delete(d, lk)
		return had
	})
	if err != nil && !apierrors.IsNotFound(err) {
		log.WithError(err).Warn("CRIU group restore: cannot drop the attempt's lease; it expires")
	}
}

// deletePodAt deletes pod p by its UID and resourceVersion, retrying
// within deleteRetryBounds: a pod changed since p was read (a conflict) or
// gone is not deleted, and reported so (deleted false, no error).
func (a *Agent) deletePodAt(ctx context.Context, p *corev1.Pod) (bool, error) {
	uid, rv := p.UID, p.ResourceVersion
	opts := metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}
	if rv != "" {
		opts.Preconditions.ResourceVersion = &rv
	}
	deleted := false
	b := deleteRetryBounds()
	err := retryUntil(ctx, b.first, b.max, b.total, func() (bool, error) {
		err := a.kubeClient.CoreV1().Pods(p.Namespace).Delete(ctx, p.Name, opts)
		switch {
		case err == nil:
			deleted = true
			return true, nil
		case apierrors.IsNotFound(err) || apierrors.IsConflict(err):
			return true, nil
		}
		return false, err
	})
	return deleted, err
}

// considerRestoringClaim ends pod's claim when its attempt is not live: a
// restoring pod may hold that attempt's engine and is deleted by its UID
// and resourceVersion, then its routes go; a pod only claimed is released.
// It acts on the pod as read now, never on the event's object, and never
// deletes a pod started cold (its claim is released). It runs on the
// pod's events, the informer's start and resync included, at most once
// per claimSweepEvery for one pod, so an attempt that ended without
// cleaning up (an agent restart, a failed List) still has an exit.
func (c *criuAutoRestorer) considerRestoringClaim(ctx context.Context, pod *corev1.Pod) {
	if phase, _ := podClaim(pod); phase == "" || pod.DeletionTimestamp != nil {
		return
	}
	if last, ok := c.claimSweptAt.Load(pod.UID); ok && time.Since(last.(time.Time)) < claimSweepEvery {
		return
	}
	c.claimSweptAt.Store(pod.UID, time.Now())
	cur, err := c.a.kubeClient.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil || cur.UID != pod.UID || cur.DeletionTimestamp != nil {
		return
	}
	phase, token := podClaim(cur)
	if phase == "" {
		return
	}
	log := c.a.log.WithFields(logrus.Fields{"pod": cur.Namespace + "/" + cur.Name, "claim": cur.Annotations[restoreClaimAnnotation]})
	if coldStarted(cur) {
		if err := c.releaseClaim(ctx, cur, func(_, t string) bool { return t == token }); err != nil {
			log.WithError(err).Info("CRIU group restore: cannot release the claim on a pod started cold; asking again on a later event")
		}
		return
	}
	live, err := c.claimLive(ctx, cur, token)
	if err != nil {
		log.WithError(err).Info("CRIU group restore: cannot tell whether a claimed pod's attempt is live; asking again on a later event")
		return
	}
	if live {
		return
	}
	if phase != claimRestoring {
		log.Info("CRIU group restore: releasing a pod chosen by an attempt that is no longer live")
		if err := c.unclaim(ctx, cur, token); err != nil {
			log.WithError(err).Info("CRIU group restore: cannot release the pod yet; asking again on a later event")
		}
		return
	}
	log.Warn("CRIU group restore: a pod restored into by an attempt that is no longer live; deleting it, its replacement restores again")
	deleted, err := c.a.deletePodAt(ctx, cur)
	if err != nil {
		log.WithError(err).Error("CRIU group restore: could not delete a restoring pod of an attempt that is no longer live; asking again on a later event")
		return
	}
	if deleted {
		c.a.unregisterRestoredPods(ctx, []*corev1.Pod{cur})
	}
}
