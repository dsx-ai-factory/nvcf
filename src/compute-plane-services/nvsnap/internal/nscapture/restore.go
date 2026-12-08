// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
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
	// Restored reports a placeholder its restore was recorded on: it
	// serves, and is never deleted by the driver.
	Restored(p *corev1.Pod) bool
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
	// Poll is the first wait between looks while placeholders come up
	// (default 5 s); it doubles while nothing advances, up to MaxPoll
	// (default 6 Poll), which is also the wait between looks while
	// another driver restores. Each look lists the namespace's pods and
	// reads its session from the API: on every placeholder's node.
	Poll    time.Duration
	MaxPoll time.Duration
	// Sleep waits d, or until ctx ends; nil is a timer.
	Sleep func(ctx context.Context, d time.Duration) error
	// Report, when set, is told what the restore waits on whenever a
	// placeholder advances, and every ReportEvery (default a minute)
	// otherwise.
	Report      func(waiting string, advanced bool)
	ReportEvery time.Duration
	// Unfilled, when set, is told once per session, by the driver that
	// ended it cold, that not every slot got a running placeholder within
	// the session's wait (ExpiredWhy): a placeholder that never came,
	// whatever kept it away (a controller that never creates it, a pod
	// that never schedules).
	Unfilled func(ctx context.Context, ns string, rec Record, why string)
}

// Drive runs namespace ns's restore from rec. It is run by the agent of
// every placeholder's node, whichever slots are there: the first to move
// the session to restoring restores; the others wait for the outcome. A
// session found restoring (by another driver, or by one that stopped: an
// agent restart) is waited on until it is decided, or ended cold once it
// is past its bound (ExpiredWhy), so its placeholders never sit idle.
func (d *RestoreDriver) Drive(ctx context.Context, ns string, rec Record) (outcome, detail string, err error) {
	poll := d.Poll
	if poll == 0 {
		poll = 5 * time.Second
	}
	maxPoll := d.MaxPoll
	if maxPoll == 0 {
		maxPoll = 6 * poll
	}
	wait := poll
	every := d.ReportEvery
	if every == 0 {
		every = time.Minute
	}
	prog := newProgress()
	var reported, worked time.Time
	lastOn := "\x00"
	for first := true; ; first = false {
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
		case SessionRestoring:
			// A restore that finished but was never marked (its driver
			// stopped between the two): every slot's placeholder carries
			// its restore, so the session is restored.
			pods, err := d.Pods(ctx, ns)
			if err != nil {
				return "", "", err
			}
			if d.allRestored(pods, rec) {
				moved, err := d.Sessions.Mark(ctx, ns, SessionRestoring, SessionRestored)
				if err != nil {
					return "", "", err
				}
				if moved {
					return OutcomeRestored, "every slot's placeholder was restored; the session is marked now", nil
				}
				continue
			}
			if why := d.Sessions.ExpiredWhy(sess); why != "" {
				if out, detail, done, err := d.cold(ctx, ns, rec, SessionRestoring, why); done {
					return out, detail, err
				}
				continue
			}
			if err := d.sleep(ctx, maxPoll); err != nil {
				return "", "", err
			}
			continue
		default:
			return OutcomeElsewhere, "session " + sess.State, nil
		}
		pods, err := d.Pods(ctx, ns)
		if err != nil {
			return "", "", err
		}
		// What the restore waits on, and whether any placeholder advanced
		// since the last look. The first look counts as a step: a driver
		// that starts late (its placeholder scheduled last) or again (an agent
		// restart) did not see what came before; RestoreLimit bounds it.
		on := strings.Join(Waiting(pods, rec, d.Engine.Running), "; ")
		advanced := prog.advance(pods, rec, d.Engine.Running) || first
		now := d.Sessions.now()
		// An init that runs without restarting (a long model download) is
		// work under way: it keeps the wait open, recorded once per
		// ReportEvery.
		working := !advanced && prog.busy(pods, rec) && now.Sub(worked) >= every
		if advanced || working {
			worked, wait = now, poll
		}
		if advanced || working || now.Sub(reported) >= every {
			reported = now
			if d.Report != nil {
				d.Report(on, advanced || working)
			}
			if advanced || working || on != lastOn {
				lastOn = on
				if err := d.Sessions.Progress(ctx, ns, rec.Key, on, advanced || working); err != nil {
					return "", "", err
				}
			}
			if advanced || working {
				continue // read the session again, with its progress
			}
		}
		if why := d.Sessions.ExpiredWhy(sess); why != "" {
			if out, detail, done, err := d.cold(ctx, ns, rec, SessionPending, "not every slot had a running placeholder: "+withWaiting(why, on)); done {
				if err == nil && out == OutcomeCold && d.Unfilled != nil {
					d.Unfilled(context.WithoutCancel(ctx), ns, rec, detail)
				}
				return out, detail, err
			}
			continue
		}
		ph, waiting, perr := Placeholders(pods, rec, d.Engine.Running)
		if perr != nil {
			if out, detail, done, err := d.cold(ctx, ns, rec, SessionPending, perr.Error()); done {
				return out, detail, err
			}
			continue
		}
		if waiting != "" {
			if err := d.sleep(ctx, wait); err != nil {
				return "", "", err
			}
			wait = min(2*wait, maxPoll)
			continue
		}
		// A placeholder without its member's admission identity would
		// restore into a pod whose cold-started containers read another
		// one: cold, never restored (nor, in the verify restore, verified).
		if why := IdentityDrift(rec, ns, d.Sessions.Config.IdentityValues, ph); why != "" {
			if out, detail, done, err := d.cold(ctx, ns, rec, SessionPending, "admission identity drift: "+why); done {
				return out, detail, err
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
			if out, detail, done, err := d.cold(ctx, ns, rec, SessionRestoring, "the restore failed: "+rerr.Error()); done {
				return out, detail, err
			}
			continue
		}
		if _, err := d.Sessions.Mark(ctx, ns, SessionRestoring, SessionRestored); err != nil {
			return OutcomeRestored, "restored; the session could not be marked: " + err.Error(), nil
		}
		return OutcomeRestored, "", nil
	}
}

func (d *RestoreDriver) sleep(ctx context.Context, t time.Duration) error {
	if d.Sleep != nil {
		return d.Sleep(ctx, t)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(t):
		return nil
	}
}

// cold ends the session cold from state from, the state the decision was
// made on, and deletes its placeholders. done is false when the session
// had moved on from from (another driver decided, or started the
// restore): nothing is deleted, and the session is read again.
func (d *RestoreDriver) cold(ctx context.Context, ns string, rec Record, from, why string) (outcome, detail string, done bool, err error) {
	flipped, err := d.Sessions.FlipColdFrom(context.WithoutCancel(ctx), ns, from, why)
	if err != nil {
		return "", "", true, err
	}
	if !flipped {
		return "", "", false, nil
	}
	d.deletePlaceholders(ctx, ns, rec)
	return OutcomeCold, why, true, nil
}

// allRestored reports whether every slot of rec has a live placeholder
// among pods whose restore was recorded (RestoreEngine.Restored).
func (d *RestoreDriver) allRestored(pods []corev1.Pod, rec Record) bool {
	done := make([]bool, len(rec.Slots))
	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp != nil || Terminal(p) || p.Annotations[SessionAnnotation] != rec.Key || !d.Engine.Restored(p) {
			continue
		}
		if n, err := strconv.Atoi(p.Annotations[SlotAnnotation]); err == nil && n >= 0 && n < len(done) {
			done[n] = true
		}
	}
	for _, ok := range done {
		if !ok {
			return false
		}
	}
	return len(done) > 0
}

// deletePlaceholders deletes the session's live placeholders, never one
// that was restored.
func (d *RestoreDriver) deletePlaceholders(ctx context.Context, ns string, rec Record) {
	pods, err := d.Pods(context.WithoutCancel(ctx), ns)
	if err != nil {
		return
	}
	marked := false
	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp != nil || Terminal(p) || p.Annotations[SessionAnnotation] != rec.Key || d.Engine.Restored(p) {
			continue
		}
		if !marked {
			// Before the first delete: what replaces them is created after
			// (Sessions.MembersDeleted).
			_ = d.Sessions.MembersDeleted(context.WithoutCancel(ctx), ns, Deletion{Record: rec.Key})
			marked = true
		}
		_ = d.Engine.Delete(context.WithoutCancel(ctx), p)
	}
}

// progress is how far each placeholder (by slot and pod UID) has come
// (placeholderProgress), the furthest seen, and the restart count each
// of their inits was first seen with.
type progress struct {
	best     map[string]int
	restarts map[string]int32
}

func newProgress() progress {
	return progress{best: map[string]int{}, restarts: map[string]int32{}}
}

// busy reports whether a placeholder of the session has an init running
// that has not restarted since the driver first saw it: setup under way,
// not a crash loop. A native sidecar is not setup.
func (pr progress) busy(pods []corev1.Pod, rec Record) bool {
	busy := false
	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp != nil || Terminal(p) || p.Annotations[SessionAnnotation] != rec.Key {
			continue
		}
		sidecar := map[string]bool{}
		for _, c := range p.Spec.InitContainers {
			sidecar[c.Name] = c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways
		}
		for _, st := range p.Status.InitContainerStatuses {
			if sidecar[st.Name] {
				continue
			}
			k := p.Annotations[SlotAnnotation] + "/" + string(p.UID) + "/" + st.Name
			first, seen := pr.restarts[k]
			if !seen {
				pr.restarts[k], first = st.RestartCount, st.RestartCount
			}
			busy = busy || (st.State.Running != nil && st.RestartCount == first)
		}
	}
	return busy
}

// advance records how far the session's placeholders among pods have
// come, and reports whether any came further than before: a new
// placeholder, or one scheduled, starting or finishing an init, or getting
// its restore container running. An init that fails and restarts comes no
// further.
func (pr progress) advance(pods []corev1.Pod, rec Record, running func(*corev1.Pod) bool) bool {
	advanced := false
	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp != nil || Terminal(p) || p.Annotations[SessionAnnotation] != rec.Key {
			continue
		}
		k := p.Annotations[SlotAnnotation] + "/" + string(p.UID)
		n := placeholderProgress(p, running(p))
		if best, seen := pr.best[k]; !seen || n > best {
			pr.best[k] = n
			advanced = true
		}
	}
	return advanced
}

// placeholderProgress ranks how far placeholder p has come: scheduled,
// then two for each init finished and one for an init running, then its
// restore container running.
func placeholderProgress(p *corev1.Pod, running bool) int {
	n := 0
	if p.Spec.NodeName != "" {
		n = 1
	}
	for _, st := range p.Status.InitContainerStatuses {
		switch {
		case st.State.Terminated != nil && st.State.Terminated.ExitCode == 0:
			n += 2
		case st.State.Running != nil:
			n++
		}
	}
	if running {
		n += 1 << 16
	}
	return n
}

// Waiting describes, slot by slot, what the restore of rec still waits on
// among pods: a slot with no placeholder, or a placeholder not scheduled,
// in an init, or whose restore container does not run yet. The least
// advanced come first, so a truncated reason keeps them.
func Waiting(pods []corev1.Pod, rec Record, running func(*corev1.Pod) bool) []string {
	bySlot := make([]*corev1.Pod, len(rec.Slots))
	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp != nil || Terminal(p) || p.Annotations[SessionAnnotation] != rec.Key {
			continue
		}
		if n, err := strconv.Atoi(p.Annotations[SlotAnnotation]); err == nil && n >= 0 && n < len(bySlot) && bySlot[n] == nil {
			bySlot[n] = p
		}
	}
	type entry struct {
		rank int
		what string
	}
	var es []entry
	for i, p := range bySlot {
		switch {
		case p == nil:
			es = append(es, entry{-1, fmt.Sprintf("slot %d: no placeholder", i)})
		case !running(p):
			es = append(es, entry{placeholderProgress(p, false), fmt.Sprintf("slot %d pod %s: %s", i, p.Name, placeholderPhase(p))})
		}
	}
	sort.SliceStable(es, func(a, b int) bool { return es[a].rank < es[b].rank })
	out := make([]string, len(es))
	for i, e := range es {
		out[i] = e.what
	}
	return out
}

// placeholderPhase says where placeholder p, not running yet, is.
func placeholderPhase(p *corev1.Pod) string {
	if p.Spec.NodeName == "" {
		for _, c := range p.Status.Conditions {
			if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason != "" {
				return "not scheduled (" + c.Reason + ")"
			}
		}
		return "not scheduled"
	}
	status := map[string]corev1.ContainerStatus{}
	for _, st := range p.Status.InitContainerStatuses {
		status[st.Name] = st
	}
	inits := p.Spec.InitContainers
	for i, c := range inits {
		st, ok := status[c.Name]
		if ok && st.State.Terminated != nil && st.State.Terminated.ExitCode == 0 {
			continue
		}
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways && ok && st.State.Running != nil {
			continue // a native sidecar, started
		}
		return fmt.Sprintf("init %s (%d of %d) %s", c.Name, i+1, len(inits), containerPhase(st, ok))
	}
	for _, st := range p.Status.ContainerStatuses {
		if st.State.Running == nil {
			return fmt.Sprintf("container %s %s", st.Name, containerPhase(st, true))
		}
	}
	return "restore container not running yet"
}

func containerPhase(st corev1.ContainerStatus, known bool) string {
	switch {
	case !known:
		return "not started"
	case st.State.Running != nil && st.State.Running.StartedAt.IsZero():
		return "running"
	case st.State.Running != nil:
		return "running since " + st.State.Running.StartedAt.UTC().Format(time.RFC3339)
	case st.State.Terminated != nil:
		return fmt.Sprintf("exited %d (%s), restarts %d", st.State.Terminated.ExitCode, st.State.Terminated.Reason, st.RestartCount)
	case st.State.Waiting != nil:
		return "waiting (" + st.State.Waiting.Reason + ")"
	}
	return "pending"
}
