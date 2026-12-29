// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"sync/atomic"
	"time"

	coordv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
)

// The namespace lock (nscapture.NamespaceLocks): one Lease per function
// namespace in the agent's namespace, held by the attempt deciding it.
const (
	nsLockPrefix    = "nvsnap-ns-"
	nsLockComponent = "namespace-lock"
)

var (
	// nsLockDuration is the Lease's duration: another agent takes a lock
	// over only after seeing its renew time stand still this long. It
	// covers the holder's validity (nsLockLostAfter: no write is sent
	// after it) plus the longest a write already sent can take to be
	// applied: the API server ends a request after its request timeout
	// (apiserverRequestTimeout), so a release the old holder sent cannot
	// land after another took the lock over.
	nsLockDuration = 120 * time.Second
	// nsLockRenewEvery is how often the holder renews it.
	nsLockRenewEvery = 10 * time.Second
	// nsLockLostAfter: a holder that has not renewed for this long counts
	// the lock lost, well before another may take it (nsLockDuration).
	nsLockLostAfter = 30 * time.Second
	// nsLockStaleAfter: a lock not renewed for this long is left by an
	// agent that died holding it; any agent deletes it (sweepLocks).
	nsLockStaleAfter = 10 * time.Minute
	// nsLockSweepEvery bounds how often an agent sweeps stale locks.
	nsLockSweepEvery = 10 * time.Minute
)

// apiserverRequestTimeout is the API server's default request timeout
// (kube-apiserver --request-timeout): the longest a non-watch request is
// served before the server ends it.
const apiserverRequestTimeout = 60 * time.Second

func nsLockName(ns string) string { return nsLockPrefix + ns }

// lockIdentity is this agent process's part of a lock holder: its node
// and a nonce, so a restarted agent never takes its predecessor's lock
// for its own.
func (n *nsCapture) lockIdentity() string {
	n.lockOnce.Do(func() {
		b := make([]byte, 6)
		_, _ = rand.Read(b)
		n.lockID = n.a.config.NodeName + "/" + hex.EncodeToString(b)
	})
	return n.lockID
}

type lockObs struct {
	holder, renew string
	at            time.Time
}

// LockNamespace takes ns's lock for owner (nscapture.NamespaceLocks). A
// lock another holds is taken over only once this agent has seen its
// renew time stand still for nsLockDuration, judged on this agent's own
// clock as client-go's leader election does, never by comparing clocks.
func (e *nsEngine) LockNamespace(ctx context.Context, ns, owner string) (nscapture.NamespaceLock, string, error) {
	n := e.n
	leases := n.a.kubeClient.CoordinationV1().Leases(n.a.criuFailedNamespace())
	me := n.lockIdentity() + "/" + owner
	dur := int32(nsLockDuration / time.Second)
	// sent: before the write that takes it, the time its validity runs
	// from (a write that lands later only makes it safer).
	sent := time.Now()
	now := metav1.NewMicroTime(sent)
	l, err := leases.Get(ctx, nsLockName(ns), metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		l, err = leases.Create(ctx, &coordv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: nsLockName(ns), Namespace: n.a.criuFailedNamespace(),
				Labels: map[string]string{"app.kubernetes.io/component": nsLockComponent}},
			Spec: coordv1.LeaseSpec{HolderIdentity: &me, LeaseDurationSeconds: &dur, AcquireTime: &now, RenewTime: &now},
		}, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			return nil, "another agent", nil
		}
		if err != nil {
			return nil, "", err
		}
	case err != nil:
		return nil, "", err
	default:
		holder, renew := "", ""
		if l.Spec.HolderIdentity != nil {
			holder = *l.Spec.HolderIdentity
		}
		if l.Spec.RenewTime != nil {
			renew = l.Spec.RenewTime.String()
		}
		if holder != "" {
			o, seen := n.lockSeen.Load(ns)
			if ob, _ := o.(lockObs); !seen || ob.holder != holder || ob.renew != renew {
				n.lockSeen.Store(ns, lockObs{holder: holder, renew: renew, at: time.Now()})
				return nil, holder, nil
			} else if time.Since(ob.at) <= nsLockDuration {
				return nil, holder, nil
			}
		}
		l.Spec.HolderIdentity, l.Spec.LeaseDurationSeconds, l.Spec.AcquireTime, l.Spec.RenewTime = &me, &dur, &now, &now
		if l, err = leases.Update(ctx, l, metav1.UpdateOptions{}); err != nil {
			if apierrors.IsConflict(err) {
				return nil, holder, nil
			}
			return nil, "", err
		}
		e.log.WithField("previousHolder", holder).Info("namespace capture: took over a namespace lock its holder stopped renewing")
	}
	n.lockSeen.Delete(ns)
	h := &heldLock{ns: ns, holder: me, uid: string(l.UID), lost: make(chan struct{}), stop: make(chan struct{}), done: make(chan struct{})}
	h.renewed.Store(&sent)
	e.lock = h
	go e.renewLock(h)
	return h, "", nil
}

// heldLock is the namespace lock an attempt (its nsEngine) holds
// (nscapture.NamespaceLock).
type heldLock struct {
	ns, holder, uid  string
	lost, stop, done chan struct{}
	// renewed: when the last write that took or renewed it was sent.
	renewed atomic.Pointer[time.Time]
}

func (h *heldLock) Lost() <-chan struct{} { return h.lost }

// ValidUntil is nsLockLostAfter past the last renewal's send, on this
// process's monotonic clock; another agent takes the lock over only once
// it has seen it unrenewed for nsLockDuration.
func (h *heldLock) ValidUntil() time.Time { return h.renewed.Load().Add(nsLockLostAfter) }

// renewLock keeps the lock until stop, and closes lost once it has not
// been renewed for nsLockLostAfter, or another holds it. Lost is final: a
// renewal is not sent once the lock has run out.
func (e *nsEngine) renewLock(h *heldLock) {
	ns, me, lost, stop := h.ns, h.holder, h.lost, h.stop
	defer close(h.done)
	leases := e.n.a.kubeClient.CoordinationV1().Leases(e.n.a.criuFailedNamespace())
	t := time.NewTicker(nsLockRenewEvery)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
		}
		ctx, cancel := context.WithTimeout(context.Background(), nsLockRenewEvery)
		l, err := leases.Get(ctx, nsLockName(ns), metav1.GetOptions{})
		if err == nil && (l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity != me) {
			cancel()
			e.log.Warn("namespace capture: another agent holds the namespace lock now; this attempt stops")
			close(lost)
			return
		}
		sent := time.Now()
		if err == nil && !sent.Before(h.ValidUntil()) {
			// Lapsed: writes in the gap were refused as lost; a later
			// renewal must not make the lock valid again.
			cancel()
			e.log.Warn("namespace capture: the namespace lock ran out before it was renewed; this attempt stops")
			close(lost)
			return
		}
		if err == nil {
			now := metav1.NewMicroTime(sent)
			l.Spec.RenewTime = &now
			_, err = leases.Update(ctx, l, metav1.UpdateOptions{})
		}
		cancel()
		if err == nil {
			h.renewed.Store(&sent)
			continue
		}
		if apierrors.IsNotFound(err) || !time.Now().Before(h.ValidUntil()) {
			e.log.WithError(err).Warn("namespace capture: cannot renew the namespace lock; this attempt stops")
			close(lost)
			return
		}
	}
}

// UnlockNamespace stops renewing owner's lock of ns and deletes it,
// bound to the Lease this attempt holds (its UID, and the holder read
// just before): a lock another took over is left to it.
func (e *nsEngine) UnlockNamespace(ctx context.Context, ns, owner string) {
	h := e.lock
	if h == nil || h.ns != ns {
		return
	}
	e.lock = nil
	close(h.stop)
	<-h.done
	leases := e.n.a.kubeClient.CoordinationV1().Leases(e.n.a.criuFailedNamespace())
	l, err := leases.Get(ctx, nsLockName(ns), metav1.GetOptions{})
	if err != nil || string(l.UID) != h.uid || l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity != h.holder {
		return
	}
	rv := l.ResourceVersion
	uid := l.UID
	if err := leases.Delete(ctx, nsLockName(ns), metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv}}); err != nil &&
		!apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		e.log.WithError(err).Warn("namespace capture: cannot delete the namespace lock; it is taken over once it expires")
	}
}

// LeaveNamespace stops renewing owner's lock of ns and leaves the Lease
// in place: a write made under it may still be in flight (its context
// ended before it returned), so the lock is not given up but left to
// expire. Another agent takes it over only once it has seen it unrenewed
// for nsLockDuration, after any such write has been applied or dropped.
func (e *nsEngine) LeaveNamespace(ns, owner string) {
	h := e.lock
	if h == nil || h.ns != ns {
		return
	}
	e.lock = nil
	close(h.stop)
	<-h.done
	e.log.Info("namespace capture: left the namespace lock to expire; a write made under it may still be in flight")
}

// sweepLocks deletes namespace locks no agent renewed for
// nsLockStaleAfter: left by an agent that died holding them. Staleness is
// judged by this agent's own observation, as a takeover is: a Lease is
// deleted only once this agent has seen it unchanged (same UID and
// resource version) for nsLockStaleAfter on its own clock, never by
// comparing the Lease's renew time, written on another node's clock, with
// this one's. The delete is bound to the Lease seen (UID and resource
// version), so a renewal in between keeps it. At most once per
// nsLockSweepEvery.
func (n *nsCapture) sweepLocks(ctx context.Context) {
	now := time.Now()
	if last, ok := n.lockSwept.Load().(time.Time); ok && now.Sub(last) < nsLockSweepEvery {
		return
	}
	n.lockSwept.Store(now)
	leases := n.a.kubeClient.CoordinationV1().Leases(n.a.criuFailedNamespace())
	list, err := leases.List(ctx, metav1.ListOptions{LabelSelector: "app.kubernetes.io/component=" + nsLockComponent})
	if err != nil {
		return
	}
	listed := map[string]bool{}
	for i := range list.Items {
		l := &list.Items[i]
		listed[l.Name] = true
		cur := lockSighting{uid: l.UID, rv: l.ResourceVersion, since: now}
		if v, ok := n.lockSightings.Load(l.Name); ok {
			if seen := v.(lockSighting); seen.uid == cur.uid && seen.rv == cur.rv {
				if now.Sub(seen.since) < nsLockStaleAfter {
					continue
				}
				rv, uid := l.ResourceVersion, l.UID
				if err := leases.Delete(ctx, l.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv}}); err == nil {
					n.a.log.WithField("lock", l.Name).Info("namespace capture: deleted a namespace lock no agent renewed")
				}
				n.lockSightings.Delete(l.Name)
				continue
			}
		}
		n.lockSightings.Store(l.Name, cur)
	}
	n.lockSightings.Range(func(k, _ any) bool {
		if !listed[k.(string)] {
			n.lockSightings.Delete(k)
		}
		return true
	})
}

// lockSighting is a namespace lock as sweepLocks last saw it changed.
type lockSighting struct {
	uid   types.UID
	rv    string
	since time.Time
}
