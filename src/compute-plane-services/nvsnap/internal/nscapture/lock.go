// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
)

// NamespaceLocks is a CaptureEngine that keeps one attempt at a time
// deciding a namespace, whichever agents take the lead (agents that read
// the placement differently both can): every write that removes a hold or
// a mark, marks the edge, or claims or refuses the record is made only
// under the namespace's lock, while it is valid.
type NamespaceLocks interface {
	// LockNamespace takes namespace ns's lock for owner, one attempt, and
	// keeps it until UnlockNamespace. When another holds it, the lock is
	// nil and holder names who.
	LockNamespace(ctx context.Context, ns, owner string) (lock NamespaceLock, holder string, err error)
	// UnlockNamespace gives up owner's lock of ns, if it still holds it.
	UnlockNamespace(ctx context.Context, ns, owner string)
}

// NamespaceLock is a held namespace lock.
type NamespaceLock interface {
	// Lost is closed once the lock can no longer be kept.
	Lost() <-chan struct{}
	// ValidUntil is when the lock stops being this holder's for certain,
	// from its last renewal, on this process's clock: well before any
	// other agent may take it over. A write is made only before it, and
	// bounded by it, so none lands under another holder.
	ValidUntil() time.Time
}

// attemptSeq makes each attempt's lock owner unique in the process.
var attemptSeq atomic.Uint64

// nsLock is one attempt's hold of its namespace's lock, carried in the
// attempt's context.
type nsLock struct {
	ns, owner string
	// locks is the engine's NamespaceLocks; nil: the engine has none,
	// and every write is made as before.
	locks NamespaceLocks
	// held is the lock once taken.
	held   NamespaceLock
	cancel context.CancelFunc
	// live: when the lock was taken, a capture of the namespace ran
	// under a claim (its agent lost the lock while it dumps).
	live bool
	// lost latches the lock's loss: once lost (or run out), every later
	// write is refused, though a late renewal extends ValidUntil.
	lost atomic.Bool
}

type nsLockKey struct{}

func lockOf(ctx context.Context) *nsLock {
	lk, _ := ctx.Value(nsLockKey{}).(*nsLock)
	return lk
}

func (l *nsLock) isLost() bool {
	if l.held == nil {
		return false
	}
	if l.lost.Load() {
		return true
	}
	select {
	case <-l.held.Lost():
	default:
		if time.Now().Before(l.held.ValidUntil()) {
			return false
		}
	}
	l.lost.Store(true)
	return true
}

// withLock starts attempt ns's lock state in ctx; release ends it.
func (c *Capturer) withLock(ctx context.Context, ns string) (context.Context, func()) {
	lk := &nsLock{ns: ns, owner: fmt.Sprintf("%s#%d", c.Node, attemptSeq.Add(1))}
	lk.locks, _ = c.Engine.(NamespaceLocks)
	return context.WithValue(ctx, nsLockKey{}, lk), func() {
		if lk.cancel != nil {
			lk.cancel()
		}
		if lk.held != nil {
			uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), unlockTimeout)
			defer cancel()
			lk.locks.UnlockNamespace(uctx, ns, lk.owner)
		}
	}
}

// unlockTimeout bounds giving the lock up: one not deleted expires.
const unlockTimeout = 10 * time.Second

// lead takes the namespace's lock for the attempt in ctx, once it knows
// it leads (or decides without leading). It returns the context the rest
// of the attempt runs in, cancelled when the lock is lost; !ok with a
// wait when another holds it or it cannot be taken. Taking it, the
// attempt first ends the capturing marks no live capture backs (pods,
// the namespace as read; nil: read now): only a holder of the lock
// marks, so a mark found now is one an attempt that lost the lock, or
// whose agent died, could not end. It also notes whether a capture of
// the namespace runs (LiveCaptures, under any record key; liveCapture):
// the capture path treats it as a busy record.
func (c *Capturer) lead(ctx context.Context, key string, pods []corev1.Pod) (context.Context, CaptureResult, bool) {
	lk := lockOf(ctx)
	if lk == nil || lk.locks == nil || lk.held != nil {
		return ctx, CaptureResult{}, true
	}
	held, holder, err := lk.locks.LockNamespace(ctx, lk.ns, lk.owner)
	if err != nil {
		return ctx, CaptureResult{Outcome: CaptureWait, Key: key, Detail: "cannot take the namespace's lock: " + err.Error()}, false
	}
	if held == nil {
		return ctx, CaptureResult{Outcome: CaptureWait, Key: key, Detail: fmt.Sprintf("%s decides the namespace now (it holds its lock)", holder)}, false
	}
	lk.held = held
	cctx, cancel := context.WithCancel(ctx)
	lk.cancel = cancel
	go func() {
		select {
		case <-held.Lost():
			cancel()
		case <-cctx.Done():
		}
	}()
	claims, known := []string(nil), false
	if lc, ok := c.Engine.(LiveCaptures); ok {
		var err error
		if claims, err = lc.LiveClaims(cctx, lk.ns); err != nil {
			return cctx, CaptureResult{Outcome: CaptureWait, Key: key, Detail: "cannot read whether a capture of the namespace runs: " + err.Error()}, false
		}
		known = true
	}
	lk.live = len(claims) > 0
	if r, ok := c.endStaleMarks(cctx, key, pods, claims, known); !ok {
		return cctx, r, false
	}
	return cctx, CaptureResult{}, true
}

// endStaleMarks unmarks the pods of the attempt's namespace marked as
// being captured, unless a capture of it under a claim runs (claims, of
// LiveCaptures under any record key: one whose agent lost the lock while
// it dumps), whose marks they are, or that cannot be told (!known: no
// LiveCaptures; left to the agent's capturing hold limit).
func (c *Capturer) endStaleMarks(ctx context.Context, key string, pods []corev1.Pod, claims []string, known bool) (CaptureResult, bool) {
	if !known || len(claims) > 0 {
		return CaptureResult{}, true
	}
	ns := lockOf(ctx).ns
	if pods == nil {
		_, read, _, err := c.Engine.Read(ctx, ns)
		if err != nil {
			return CaptureResult{Outcome: CaptureWait, Key: key, Detail: "cannot read the namespace: " + err.Error()}, false
		}
		pods = read
	}
	var marked []*corev1.Pod
	for i := range pods {
		if p := &pods[i]; p.DeletionTimestamp == nil && !Terminal(p) && capturing(p) {
			marked = append(marked, p)
		}
	}
	if len(marked) > 0 {
		c.unmarkCapturing(ctx, marked)
	}
	return CaptureResult{}, true
}

// mayWrite reports whether the attempt in ctx may remove a hold or a
// mark, mark the edge, or claim or refuse the record: it holds the
// namespace's lock, valid now (or the engine has no locks).
func (c *Capturer) mayWrite(ctx context.Context) bool {
	lk := lockOf(ctx)
	return lk == nil || lk.locks == nil || (lk.held != nil && !lk.isLost())
}

// lockLost reports whether the attempt in ctx took the namespace's lock
// and lost it (or let it run out) since.
func lockLost(ctx context.Context) bool {
	lk := lockOf(ctx)
	return lk != nil && lk.isLost()
}

// writeCtx bounds a write by the lock's validity: one that cannot finish
// before it fails rather than land under the next holder. done releases
// it.
func writeCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	if lk := lockOf(ctx); lk != nil && lk.held != nil {
		return context.WithDeadline(ctx, lk.held.ValidUntil())
	}
	return ctx, func() {}
}

// releaseEdge, unmarkCapturing and releaseWorkers are the engine's,
// made only under the namespace's lock (mayWrite), bounded by it.
func (c *Capturer) releaseEdge(ctx context.Context, edge []*corev1.Pod, reason, message string) {
	if c.mayWrite(ctx) {
		wctx, done := writeCtx(ctx)
		defer done()
		c.Engine.ReleaseEdge(wctx, edge, reason, message)
	}
}

func (c *Capturer) unmarkCapturing(ctx context.Context, edge []*corev1.Pod) {
	if c.mayWrite(ctx) {
		wctx, done := writeCtx(ctx)
		defer done()
		c.Engine.UnmarkCapturing(wctx, edge)
	}
}

func (c *Capturer) releaseWorkers(ctx context.Context, ns string) error {
	if !c.mayWrite(ctx) {
		return errLockLost
	}
	wctx, done := writeCtx(ctx)
	defer done()
	return c.Engine.ReleaseWorkers(wctx, ns)
}

var errLockLost = errors.New("the attempt does not hold the namespace's lock")

// liveCapture reports whether the attempt in ctx found, when it took the
// namespace's lock, a capture of the namespace still running under a
// claim of any record key.
func liveCapture(ctx context.Context) bool {
	lk := lockOf(ctx)
	return lk != nil && lk.live
}
