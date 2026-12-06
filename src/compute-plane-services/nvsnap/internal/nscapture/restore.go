// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
)

// RestoreEngine is what the restore driver needs from the agent.
type RestoreEngine interface {
	// Running reports a placeholder ready to be restored into.
	Running(p *corev1.Pod) bool
	// Restore restores every placeholder from its slot's checkpoint, as
	// one group; an error leaves none of them serving.
	Restore(ctx context.Context, rec Record, placeholders []*corev1.Pod) error
	// Delete deletes a placeholder that will not be restored, bound to
	// its UID; its controller replaces it, and the replacement is
	// admitted cold by the session.
	Delete(ctx context.Context, p *corev1.Pod) error
}

// Restore outcomes.
const (
	OutcomeRestored = "restored"
	OutcomeCold     = "cold"
	// OutcomeElsewhere: another driver decided, or the session is gone.
	OutcomeElsewhere = "elsewhere"
)

// RestoreDriver restores a namespace from its capture once every slot's
// placeholder runs, or ends its session cold.
type RestoreDriver struct {
	Sessions *Sessions
	Pods     func(ctx context.Context, ns string) ([]corev1.Pod, error)
	Engine   RestoreEngine
	Poll     time.Duration
}

// Drive runs namespace ns's restore from rec. It is run by the agent of
// the slot 0 placeholder's node; a second driver finds the session no
// longer pending and returns.
func (d *RestoreDriver) Drive(ctx context.Context, ns string, rec Record) (outcome, detail string, err error) {
	poll := d.Poll
	if poll == 0 {
		poll = 5 * time.Second
	}
	for {
		sess, err := d.Sessions.Get(ctx, ns)
		if err != nil {
			return "", "", err
		}
		if sess == nil || sess.Record != rec.Key {
			return OutcomeElsewhere, "no session for this record", nil
		}
		switch sess.State {
		case SessionCold:
			d.deletePlaceholders(ctx, ns, rec)
			return OutcomeCold, sess.Reason, nil
		case SessionPending:
		default:
			return OutcomeElsewhere, "session " + sess.State, nil
		}
		if d.Sessions.Expired(sess) {
			return d.cold(ctx, ns, rec, fmt.Sprintf("not every slot had a running placeholder within %s", d.Sessions.Config.RestoreWait))
		}
		pods, err := d.Pods(ctx, ns)
		if err != nil {
			return "", "", err
		}
		ph, waiting, perr := Placeholders(pods, rec, d.Engine.Running)
		if perr != nil {
			return d.cold(ctx, ns, rec, perr.Error())
		}
		if waiting != "" {
			select {
			case <-ctx.Done():
				return "", "", ctx.Err()
			case <-time.After(poll):
			}
			continue
		}
		moved, err := d.Sessions.Mark(ctx, ns, SessionPending, SessionRestoring)
		if err != nil {
			return "", "", err
		}
		if !moved {
			continue // decided meanwhile: read it again
		}
		if rerr := d.Engine.Restore(ctx, rec, ph); rerr != nil {
			return d.cold(ctx, ns, rec, "the restore failed: "+rerr.Error())
		}
		if _, err := d.Sessions.Mark(ctx, ns, SessionRestoring, SessionRestored); err != nil {
			return OutcomeRestored, "restored; the session could not be marked: " + err.Error(), nil
		}
		return OutcomeRestored, "", nil
	}
}

// cold ends the session cold, once, and deletes its placeholders.
func (d *RestoreDriver) cold(ctx context.Context, ns string, rec Record, why string) (string, string, error) {
	if _, err := d.Sessions.FlipCold(context.WithoutCancel(ctx), ns, why); err != nil {
		return "", "", err
	}
	d.deletePlaceholders(ctx, ns, rec)
	return OutcomeCold, why, nil
}

// deletePlaceholders deletes the session's live placeholders; the engine
// leaves any that were restored.
func (d *RestoreDriver) deletePlaceholders(ctx context.Context, ns string, rec Record) {
	pods, err := d.Pods(context.WithoutCancel(ctx), ns)
	if err != nil {
		return
	}
	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp != nil || Terminal(p) || p.Annotations[SessionAnnotation] != rec.Key {
			continue
		}
		_ = d.Engine.Delete(context.WithoutCancel(ctx), p)
	}
}
