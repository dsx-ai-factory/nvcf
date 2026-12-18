/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package mscontroller

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
)

// The metering grant simulation drives the real NVCA grant logic (ensureMeteringLeader, the workload config apply and
// the final status patch, against the fake API server) and a model of the worker gate, on a controlled clock in 1 s
// ticks. The worker model mirrors leaderGate in src/libraries/go/worker/metering/leader.go: simNextInterval is its
// nextInterval, and the poll, refresh and decide methods of grantSim are its poll, refresh and decide. That package
// runs the real gate against a randomized grant sequence (TestGateSimulation). NVCA cannot import the worker module,
// so the rules are mirrored here.

const (
	simEventInterval = 10 * time.Second // LeaderEventInterval of the worker
	simFinalizer     = "sim.nvcf.nvidia.io/keep"
)

// simNextInterval mirrors the worker's nextInterval: [max(c, from), min(now, to)] when not empty and flush is set, it
// ends at to, or it is at least the event interval long.
func simNextInterval(c time.Time, g meteringGrant, now time.Time, flush bool) (start, end time.Time, ok bool) {
	if g.To.IsZero() {
		return time.Time{}, time.Time{}, false
	}
	start, end = latest(c, g.From), now
	if g.To.Before(end) {
		end = g.To
	}
	if !end.After(start) {
		return time.Time{}, time.Time{}, false
	}
	return start, end, flush || end.Equal(g.To) || end.Sub(start) >= simEventInterval
}

type simConfig struct {
	faults bool
	// maxDelay bounds the kubelet's delivery of a pod annotation change to the pod's file; dropP drops one.
	maxDelay time.Duration
	dropP    float64
}

// simDelivery is a pod annotation value on its way to the pod's file. seq orders the writes: the kubelet writes from
// its pod cache, so the file never goes back to an older value.
type simDelivery struct {
	at    time.Time
	value string
	seq   int
}

type simProc struct {
	pod   *simPod
	init  bool
	start time.Time
	// cursor is the end of what the process sent, zero for from the grant's start. cursor0 is the cursor the process
	// decided on: its start, or zero when it created the pod's marker.
	cursor, cursor0 time.Time
	grant, pending  meteringGrant
	decided         bool
	markerFailed    bool      // a marker creation of this process failed
	exitAt          time.Time // zero: runs until stopped
}

type simPod struct {
	name    string
	uid     types.UID
	created time.Time
	inAPI   bool
	// deleting: graceful deletion started; removeAt is when the pod leaves the API server.
	deleting   bool
	removeAt   time.Time
	nodeUp     bool
	notReadyAt time.Time // node loss: when the node controller marks the pod not ready
	file       string
	deliveries []simDelivery
	// fileSeq is the seq of the value in file; apiSeq is the seq of the value in the API server.
	fileSeq, apiSeq int
	nextResync      time.Time
	proc            *simProc
	nextProcAt      time.Time
	nextIsInit      bool
	marker          bool
	readyAt         time.Time
	unready         time.Time // not ready until then (a live handoff)
	apiReady        bool
	apiRunning      time.Time
	// markerFailUntil: the pod's state directory fails marker creations until then. markerFailedProcs counts the
	// processes of the pod with a failed marker creation.
	markerFailUntil   time.Time
	markerFailedProcs int
}

type simInterval struct {
	proc       *simProc
	start, end time.Time
}

type grantSim struct {
	t      *testing.T
	seed   int64
	cfg    simConfig
	rng    *rand.Rand
	now    time.Time
	ctx    context.Context
	c      client.Client
	r      *Reconciler
	ms     *v1alpha1.MiniService
	pods   []*simPod
	podSeq int
	// patchSeq counts pod grant writes; see simDelivery.
	patchSeq int
	created  time.Time // pending replica creation
	// records is every grant the MiniService held, in order; snaps the stored MiniService after each write.
	records   []meteringGrant
	snaps     []*v1alpha1.MiniService
	podSnaps  [][]*corev1.Pod
	sent      []simInterval // sorted by start
	queueDue  time.Time
	eventPass time.Time
	downUntil time.Time
	passes    int
	failed    string
	// createdAfterFailure counts markers created by a process after another process of the pod failed to create it.
	createdAfterFailure int
}

func (s *grantSim) fail(format string, args ...any) {
	if s.failed == "" {
		s.failed = fmt.Sprintf("seed %d at %s: ", s.seed, s.now.Format("15:04:05")) + fmt.Sprintf(format, args...)
	}
}

func (s *grantSim) chance(p float64) bool { return s.rng.Float64() < p }

func (s *grantSim) within(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return time.Duration(s.rng.Int63n(int64(d/time.Second)+1)) * time.Second
}

// newGrantSim starts an instance with two serving replicas, no grant yet.
func newGrantSim(t *testing.T, seed int64, cfg simConfig) *grantSim {
	s := &grantSim{t: t, seed: seed, cfg: cfg, rng: rand.New(rand.NewSource(seed)), ctx: context.Background(),
		now: time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)}
	ms := haMS()
	funcs := interceptor.Funcs{SubResourcePatch: s.statusPatch, Patch: s.podPatch}
	s.c, _ = newFakeClientWithInterceptors(mgrScheme, funcs, ms)
	q := &simQueue{s: s}
	// HA instances exist only on an agent with worker identity.
	s.r = &Reconciler{Client: s.c, leaseRenewals: &leaseRenewalQueue{queue: q},
		ControllerOptions: ControllerOptions{WorkerIdentityEnabled: true}}
	s.snapshotMS()
	for range 2 {
		p := s.newPod()
		// Already running and serving; an earlier process of the pod created the marker.
		p.created = s.now.Add(-time.Hour)
		p.nextProcAt = time.Time{}
		p.proc = &simProc{pod: p, start: s.now.Add(-50 * time.Minute)}
		p.proc.cursor = p.proc.start
		p.marker, p.readyAt = true, s.now
	}
	return s
}

// simQueue is the controller work queue as the renewal queue sees it.
type simQueue struct {
	recordingQueue
	s *grantSim
}

func (q *simQueue) AddAfter(_ reconcile.Request, d time.Duration) {
	if due := q.s.now.Add(d); q.s.queueDue.IsZero() || due.Before(q.s.queueDue) {
		q.s.queueDue = due
	}
}

func (s *grantSim) newPod() *simPod {
	s.podSeq++
	name := "utils-" + strconv.Itoa(s.podSeq)
	p := &simPod{name: name, uid: types.UID("uid-" + name), created: s.now, inAPI: true, nodeUp: true,
		nextProcAt: s.now.Add(2*time.Second + s.within(15*time.Second)), nextIsInit: true,
		nextResync: s.now.Add(s.within(60 * time.Second))}
	obj := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: haNS, UID: p.uid,
		Finalizers: []string{simFinalizer}},
		Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: common.UtilsContainerName}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	if err := s.c.Create(s.ctx, obj); err != nil {
		s.t.Fatalf("seed %d: create pod: %v", s.seed, err)
	}
	s.pods = append(s.pods, p)
	s.podEvent()
	return p
}

func (s *grantSim) podEvent() {
	if at := s.now.Add(s.within(2 * time.Second)); s.eventPass.IsZero() || at.Before(s.eventPass) {
		s.eventPass = at
	}
}

func (s *grantSim) snapshotMS() {
	ms := &v1alpha1.MiniService{}
	if err := s.c.Get(s.ctx, client.ObjectKeyFromObject(haMS()), ms); err != nil {
		s.t.Fatalf("seed %d: get MiniService: %v", s.seed, err)
	}
	s.snaps = append(s.snaps, ms)
	g, ok := meteringGrantOf(ms)
	n := len(s.records)
	switch {
	case !ok && n > 0:
		s.fail("the stored MiniService lost its metering grant, the last recorded is %s", s.records[n-1])
		return
	case !ok || (n > 0 && s.records[n-1].equal(g)):
		return
	}
	// I1: a grant only grows its to; a new grant starts at or after every recorded to.
	if n > 0 && g.Pod == s.records[n-1].Pod && g.From.Equal(s.records[n-1].From) {
		if g.To.Before(s.records[n-1].To) {
			s.fail("I1: the recorded to went back from %s to %s", s.records[n-1], g)
		}
	} else {
		for _, r := range s.records {
			if g.From.Before(r.To) {
				s.fail("I1: new grant %s starts before the recorded %s", g, r)
				break
			}
		}
		// I5: a new grant starts at most a lease after it is recorded, so grants do not stack into the future.
		if g.From.After(s.now.Add(meteringLease)) {
			s.fail("I5: new grant %s starts more than %s after it was recorded", g, meteringLease)
		}
	}
	s.records = append(s.records, g)
}

// statusPatch is the API server's status write with injected failures, some after the write applied.
func (s *grantSim) statusPatch(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch,
	opts ...client.SubResourcePatchOption) error {
	gr := schema.GroupResource{Resource: "miniservices"}
	if s.cfg.faults && s.chance(0.04) {
		if s.chance(0.5) {
			return apierrors.NewConflict(gr, obj.GetName(), fmt.Errorf("injected"))
		}
		return apierrors.NewServiceUnavailable("injected")
	}
	err := c.SubResource(sub).Patch(ctx, obj, patch, opts...)
	if err == nil {
		s.snapshotMS()
		if s.cfg.faults && s.chance(0.03) {
			return apierrors.NewServiceUnavailable("injected after the write")
		}
	}
	return err
}

// podPatch is the API server's pod write: I2 is checked on every grant written to a pod, and the kubelet delivers it.
// The workload config apply of the MiniService gets a new resourceVersion, which the informer then delivers.
func (s *grantSim) podPatch(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch,
	opts ...client.PatchOption) error {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		if err := applyMovesVersion(ctx, c, obj, patch, opts...); err != nil {
			return err
		}
		s.snapshotMS()
		return nil
	}
	data, err := patch.Data(obj)
	if err != nil {
		s.t.Fatalf("seed %d: read the patch of pod %s: %v", s.seed, pod.Name, err)
	}
	var body struct {
		Metadata struct {
			UID         types.UID         `json:"uid"`
			Annotations map[string]string `json:"annotations"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(data, &body); err != nil {
		s.t.Fatalf("seed %d: decode the patch of pod %s: %v", s.seed, pod.Name, err)
	}
	if body.Metadata.UID != pod.UID {
		s.fail("the grant copy to pod %s names uid %q, not the pod's", pod.Name, body.Metadata.UID)
	}
	v := body.Metadata.Annotations[MeteringGrantAnnotation]
	recorded := false
	for _, r := range s.records {
		recorded = recorded || (r.Pod == pod.UID && r.podValue() == v)
	}
	if !recorded {
		s.fail("I2: pod %s gets %q, which was never recorded for it", pod.Name, v)
	}
	if s.cfg.faults && s.chance(0.04) {
		return apierrors.NewServiceUnavailable("injected")
	}
	if err := c.Patch(ctx, obj, patch, opts...); err != nil {
		return err
	}
	if p := s.pod(pod.UID); p != nil {
		s.patchSeq++
		p.apiSeq = s.patchSeq
		if p.nodeUp && !(s.cfg.dropP > 0 && s.chance(s.cfg.dropP)) {
			p.deliveries = append(p.deliveries, simDelivery{at: s.now.Add(s.within(s.cfg.maxDelay)), value: v, seq: p.apiSeq})
		}
	}
	if s.cfg.faults && s.chance(0.03) {
		return apierrors.NewServiceUnavailable("injected after the write")
	}
	return nil
}

func (s *grantSim) pod(uid types.UID) *simPod {
	for _, p := range s.pods {
		if p.uid == uid {
			return p
		}
	}
	return nil
}

// meter records an interval a process sent and checks it: inside a recorded grant of its own pod (I2, I3), not
// before the process's start cursor (I4), and no instant metered twice.
func (s *grantSim) meter(proc *simProc, start, end time.Time) {
	if start.Before(proc.cursor0) && !proc.cursor0.IsZero() {
		s.fail("I4: %s metered from %s, before its start %s", proc.pod.name, start, proc.cursor0)
	}
	inside := false
	for _, r := range s.records {
		if r.Pod == proc.pod.uid && !start.Before(r.From) && !end.After(s.maxTo(r)) {
			inside = true
			break
		}
	}
	if !inside {
		s.fail("I3: %s metered [%s, %s] outside its recorded grants", proc.pod.name, start, end)
	}
	i := sort.Search(len(s.sent), func(i int) bool { return !s.sent[i].start.Before(start) })
	for _, j := range []int{i - 1, i} {
		if j >= 0 && j < len(s.sent) && s.sent[j].start.Before(end) && start.Before(s.sent[j].end) {
			o := s.sent[j]
			s.fail("double metering: %s [%s, %s] and %s [%s, %s]", proc.pod.name, start.Format(time.RFC3339),
				end.Format(time.RFC3339), o.proc.pod.name, o.start.Format(time.RFC3339), o.end.Format(time.RFC3339))
		}
	}
	s.sent = append(s.sent, simInterval{})
	copy(s.sent[i+1:], s.sent[i:])
	s.sent[i] = simInterval{proc: proc, start: start, end: end}
}

// maxTo is the latest to recorded for the grant r belongs to.
func (s *grantSim) maxTo(r meteringGrant) time.Time {
	to := r.To
	for _, o := range s.records {
		if o.Pod == r.Pod && o.From.Equal(r.From) && o.To.After(to) {
			to = o.To
		}
	}
	return to
}

// poll mirrors leaderGate.poll: read the grant, decide where the cursor starts, then send what is due, moving to the
// pending grant once the current one is sent up to its to.
func (s *grantSim) poll(proc *simProc, flush bool) {
	s.refresh(proc)
	if !s.decide(proc) {
		return
	}
	for {
		if !proc.pending.To.IsZero() && !proc.cursor.Before(proc.grant.To) {
			proc.grant, proc.pending = proc.pending, meteringGrant{}
		}
		start, end, ok := simNextInterval(proc.cursor, proc.grant, s.now, flush)
		if !ok {
			return
		}
		s.meter(proc, start, end)
		proc.cursor = end
	}
}

// refresh mirrors leaderGate.refresh: a grant with the current one's from replaces it, a grant with a later from waits
// as pending (only the newest one), an older one is ignored.
func (s *grantSim) refresh(proc *simProc) {
	g, ok := parseMeteringGrant("pod=" + string(proc.pod.uid) + ";" + proc.pod.file)
	switch {
	case !ok:
	case proc.grant.To.IsZero(), g.From.Equal(proc.grant.From):
		proc.grant = g
	case g.From.After(proc.grant.From) && (proc.pending.To.IsZero() || !g.From.Before(proc.pending.From)):
		proc.pending = g
	}
}

// decide mirrors leaderGate.decide. At the first poll with a grant the process creates the pod's marker exclusively:
// the creator meters from the grant's start, and a process that finds the marker keeps its own start. A failed
// creation leaves no marker, and the process sends nothing until a later poll decides. Only the first process of the
// pod to send may create the marker.
func (s *grantSim) decide(proc *simProc) bool {
	if proc.decided {
		return true
	}
	if proc.grant.To.IsZero() {
		return false
	}
	p := proc.pod
	switch {
	case s.now.Before(p.markerFailUntil) || (s.cfg.faults && s.chance(0.05)):
		if !proc.markerFailed {
			proc.markerFailed = true
			p.markerFailedProcs++
		}
		return false
	case p.marker:
		proc.cursor0 = proc.cursor
	default:
		if len(s.metered(p)) > 0 {
			s.fail("marker: %s creates the marker after a process of the pod sent events", p.name)
		}
		if p.markerFailedProcs > 1 || (p.markerFailedProcs == 1 && !proc.markerFailed) {
			s.createdAfterFailure++
		}
		p.marker = true
		proc.cursor, proc.cursor0 = time.Time{}, time.Time{}
	}
	proc.decided = true
	return true
}

// stop ends the pod's process: a SIGTERM or a normal exit flushes, a crash does not.
func (s *grantSim) stop(p *simPod, flush bool) {
	if p.proc == nil {
		return
	}
	if flush {
		s.poll(p.proc, true)
	}
	p.proc = nil
}

// startProc starts a worker-init or utils process of the pod. It starts at its own start and decides at its first
// poll with a grant (decide).
func (s *grantSim) startProc(p *simPod) {
	proc := &simProc{pod: p, init: p.nextIsInit, start: s.now, cursor: s.now}
	if s.cfg.faults && s.chance(0.1) {
		p.markerFailUntil = s.now.Add(s.within(60 * time.Second)) // the state directory fails for a while
	}
	if proc.init {
		proc.exitAt = s.now.Add(3*time.Second + s.within(15*time.Second))
	} else if p.readyAt.Before(s.now) {
		p.readyAt = s.now.Add(2*time.Second + s.within(8*time.Second))
	}
	p.proc = proc
}

// syncAPI writes the pod status the kubelet or the node controller would show.
func (s *grantSim) syncAPI(p *simPod) {
	if !p.inAPI {
		return
	}
	running := time.Time{}
	if p.proc != nil && !p.proc.init {
		running = p.proc.start
	}
	ready := !running.IsZero() && !s.now.Before(p.readyAt) && !s.now.Before(p.unready) && !p.deleting
	if !p.nodeUp {
		// The kubelet stopped reporting; the node controller marks the pod not ready after a while.
		running, ready = p.apiRunning, p.apiReady && s.now.Before(p.notReadyAt)
	}
	if ready == p.apiReady && running.Equal(p.apiRunning) {
		return
	}
	obj := &corev1.Pod{}
	if err := s.c.Get(s.ctx, client.ObjectKey{Namespace: haNS, Name: p.name}, obj); err != nil {
		return
	}
	cs := corev1.ContainerStatus{Name: common.UtilsContainerName, Ready: ready}
	if !running.IsZero() {
		cs.State.Running = &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(running)}
	}
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	obj.Status.ContainerStatuses = []corev1.ContainerStatus{cs}
	obj.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: status}}
	if err := s.c.Status().Update(s.ctx, obj); err != nil {
		s.t.Fatalf("seed %d: update pod status: %v", s.seed, err)
	}
	p.apiReady, p.apiRunning = ready, running
	s.podEvent()
}

// remove takes the pod out of the API server; its process, if any, keeps running with its file as it is. A failed
// removal fails the seed before the model changes. Removing the finalizer of a pod in graceful deletion removes it, so
// the delete then finds no pod.
func (s *grantSim) remove(p *simPod) {
	if !p.inAPI {
		return
	}
	obj := &corev1.Pod{}
	if err := s.c.Get(s.ctx, client.ObjectKey{Namespace: haNS, Name: p.name}, obj); err != nil {
		s.t.Fatalf("seed %d: get pod %s to remove it: %v", s.seed, p.name, err)
	}
	obj.Finalizers = nil
	if err := s.c.Update(s.ctx, obj); err != nil {
		s.t.Fatalf("seed %d: remove the finalizer of pod %s: %v", s.seed, p.name, err)
	}
	if err := s.c.Delete(s.ctx, obj); err != nil && !apierrors.IsNotFound(err) {
		s.t.Fatalf("seed %d: delete pod %s: %v", s.seed, p.name, err)
	}
	p.inAPI, p.deliveries = false, nil
	s.podEvent()
}

// deleteGracefully starts the graceful deletion of the pod. A failed deletion fails the seed before the model changes.
func (s *grantSim) deleteGracefully(p *simPod) {
	obj := &corev1.Pod{}
	if err := s.c.Get(s.ctx, client.ObjectKey{Namespace: haNS, Name: p.name}, obj); err != nil {
		s.t.Fatalf("seed %d: get pod %s to delete it: %v", s.seed, p.name, err)
	}
	if err := s.c.Delete(s.ctx, obj); err != nil {
		s.t.Fatalf("seed %d: delete pod %s: %v", s.seed, p.name, err)
	}
	p.deleting, p.removeAt = true, s.now.Add(5*time.Second+s.within(25*time.Second))
	if p.proc != nil {
		p.proc.exitAt = s.now.Add(s.within(10 * time.Second)) // SIGTERM handled
	}
	s.podEvent()
}

func (s *grantSim) loseNode(p *simPod) {
	p.nodeUp, p.deliveries, p.notReadyAt = false, nil, s.now.Add(40*time.Second)
	if s.chance(0.5) {
		s.stop(p, false) // the process dies with the node
	}
}

func (s *grantSim) faults(p *simPod) {
	if !p.inAPI || p.deleting {
		return
	}
	switch x := s.rng.Float64(); {
	case x < 0.0015:
		s.deleteGracefully(p)
	case x < 0.0025:
		s.remove(p) // force delete
	case x < 0.0035:
		s.loseNode(p)
	case x < 0.0065 && p.proc != nil && !p.proc.init && p.nodeUp:
		s.stop(p, s.chance(0.5)) // container restart
		p.nextProcAt, p.nextIsInit = s.now.Add(2*time.Second+s.within(18*time.Second)), false
	case x < 0.0075 && p.nodeUp:
		s.stop(p, false) // pod sandbox restart: worker-init runs again
		p.nextProcAt, p.nextIsInit = s.now.Add(2*time.Second+s.within(10*time.Second)), true
	case x < 0.0125 && p.nodeUp:
		p.unready = s.now.Add(5*time.Second + s.within(90*time.Second)) // not ready, still running
	}
}

// step advances the clock by one second.
func (s *grantSim) step() {
	s.now = s.now.Add(time.Second)
	for _, p := range s.pods {
		kept := p.deliveries[:0]
		for _, d := range p.deliveries {
			if s.now.Before(d.at) {
				kept = append(kept, d)
				continue
			}
			if d.seq > p.fileSeq {
				p.file, p.fileSeq = d.value, d.seq
			}
		}
		p.deliveries = kept
		if p.inAPI && p.nodeUp && !s.now.Before(p.nextResync) {
			// The kubelet's periodic sync writes the current value.
			p.nextResync = s.now.Add(60 * time.Second)
			obj := &corev1.Pod{}
			if err := s.c.Get(s.ctx, client.ObjectKey{Namespace: haNS, Name: p.name}, obj); err == nil {
				p.file, p.fileSeq = obj.Annotations[MeteringGrantAnnotation], p.apiSeq
			}
		}
		if p.proc != nil && !p.proc.exitAt.IsZero() && !s.now.Before(p.proc.exitAt) {
			s.stop(p, true)
			p.nextProcAt, p.nextIsInit = s.now.Add(s.within(3*time.Second)), false
		}
		if p.proc == nil && !p.nextProcAt.IsZero() && !s.now.Before(p.nextProcAt) && p.inAPI && p.nodeUp &&
			!p.deleting {
			p.nextProcAt = time.Time{}
			s.startProc(p)
		}
		if p.proc != nil {
			s.poll(p.proc, false)
		}
		if p.deleting && p.inAPI && !s.now.Before(p.removeAt) {
			s.stop(p, true)
			s.remove(p)
		}
		s.syncAPI(p)
		if s.cfg.faults {
			s.faults(p)
		}
	}
	live := 0
	for _, p := range s.pods {
		if p.inAPI && !p.deleting {
			live++
		}
	}
	switch {
	case live >= 2:
		s.created = time.Time{}
	case s.created.IsZero():
		s.created = s.now.Add(time.Second + s.within(4*time.Second))
	case !s.now.Before(s.created):
		s.created = time.Time{}
		s.newPod()
	}
	if s.cfg.faults && s.now.After(s.downUntil) && s.chance(0.002) {
		// NVCA restarts: no passes meanwhile, and the queued renewal is lost.
		s.downUntil, s.queueDue = s.now.Add(5*time.Second+s.within(55*time.Second)), time.Time{}
		s.eventPass = s.downUntil
	}
	due := func(t time.Time) bool { return !t.IsZero() && !s.now.Before(t) }
	if s.now.Before(s.downUntil) || !(due(s.queueDue) || due(s.eventPass) || (s.cfg.faults && s.chance(0.01))) {
		return
	}
	if due(s.queueDue) {
		s.queueDue = time.Time{}
	}
	if due(s.eventPass) {
		s.eventPass = time.Time{}
	}
	s.pass()
}

// pass is one reconcile of the instance: the grant step on a possibly stale view, then the final status patch from the
// start-of-pass object, with the status base in the context, as Reconcile does. Some passes apply a new workload
// config before or after the grant step, which moves the pass's resourceVersion but not its status base.
func (s *grantSim) pass() {
	s.passes++
	view := s.snaps[len(s.snaps)-1].DeepCopy()
	if s.cfg.faults && s.chance(0.2) {
		view = s.snaps[max(0, len(s.snaps)-1-s.rng.Intn(5))].DeepCopy()
	}
	ctx := withMeteringStatusBase(s.ctx, view)
	list := &corev1.PodList{}
	if err := s.c.List(s.ctx, list, client.InNamespace(haNS)); err != nil {
		s.t.Fatalf("seed %d: list pods: %v", s.seed, err)
	}
	pods := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		pods = append(pods, &list.Items[i])
	}
	s.podSnaps = append(s.podSnaps, pods)
	if s.cfg.faults && s.chance(0.2) {
		pods = s.podSnaps[max(0, len(s.podSnaps)-1-s.rng.Intn(5))]
	}
	cp := make([]*corev1.Pod, len(pods))
	for i, p := range pods {
		cp[i] = p.DeepCopy()
	}
	msCopy := view.DeepCopy()
	apply := s.cfg.faults && s.chance(0.1)
	applyFirst := apply && s.chance(0.5)
	if applyFirst {
		s.applyWorkloadConfig(ctx, msCopy)
	}
	s.r.queueMeteringRenewal(msCopy) // as haUtilsView and the install gate do first
	_ = s.r.ensureMeteringLeader(ctx, msCopy, cp, make([]ObjectStatus, len(cp)), false)
	if apply && !applyFirst {
		s.applyWorkloadConfig(ctx, msCopy)
	}
	if s.chance(0.5) {
		// The pass changed another condition too, so the final patch carries the conditions array.
		setCond(msCopy, metav1.Condition{Type: "SimPass", Status: metav1.ConditionTrue, Reason: "Pass",
			Message: strconv.Itoa(s.passes)})
	}
	_ = s.r.patchMiniService(ctx, view, msCopy)
}

// applyWorkloadConfig applies a new workload config to ms as the pass's install or update does (saveWorkloadConfig).
func (s *grantSim) applyWorkloadConfig(ctx context.Context, ms *v1alpha1.MiniService) {
	desired := &v1alpha1.WorkloadConfig{FeatureFlags: map[string]bool{"sim-pass-" + strconv.Itoa(s.passes): true}}
	if err := s.r.saveWorkloadConfig(ctx, ms, desired); err != nil {
		s.t.Fatalf("seed %d: apply the workload config: %v", s.seed, err)
	}
}

// calm ends the faults: lost nodes' pods are evicted (their processes keep running), deliveries are prompt, state
// directories work.
func (s *grantSim) calm() {
	s.cfg = simConfig{maxDelay: 3 * time.Second}
	s.downUntil = s.now
	for _, p := range s.pods {
		p.unready, p.markerFailUntil = time.Time{}, time.Time{}
		if !p.nodeUp {
			s.remove(p)
		}
	}
}

// gaps returns the unmetered stretches within [from, to].
func (s *grantSim) gaps(from, to time.Time) [][2]time.Time {
	var out [][2]time.Time
	at := from
	for _, iv := range s.sent {
		if iv.end.Before(at) || !iv.end.After(at) {
			continue
		}
		if iv.start.After(at) {
			if iv.start.After(to) {
				break
			}
			out = append(out, [2]time.Time{at, iv.start})
		}
		at = iv.end
	}
	if at.Before(to) {
		out = append(out, [2]time.Time{at, to})
	}
	return out
}

func simSeeds(t *testing.T, def int) int {
	if v, err := strconv.Atoi(os.Getenv("NVCA_METERING_SIM_SEEDS")); err == nil && v > 0 {
		return v
	}
	if testing.Short() {
		return def / 5
	}
	return def
}

// TestMeteringGrantSimulation runs seeded random histories with failures: status write conflicts and transient errors
// (also after the write applied), pod write failures, stale MiniService and pod views, workload config applies that
// move the pass's resourceVersion, graceful and force deletion, node loss with the process running or dead, container
// and pod sandbox restarts, marker creations that fail, delivery delayed up to 90 s or dropped, NVCA restarts that lose
// the queued renewal pass. After every step: no instant metered twice (across the processes of a pod and across pods),
// every metered instant inside a recorded grant of the process's pod, no grant on a pod before it was recorded, the
// grant never lost, grants only move forward and never start more than a lease ahead. Then the faults stop: after a
// settling time every instant is metered. Set NVCA_METERING_SIM_SEEDS to run more seeds; a failure prints its seed.
func TestMeteringGrantSimulation(t *testing.T) {
	prev := meteringNow
	t.Cleanup(func() { meteringNow = prev })
	createdAfterFailure := 0
	t.Cleanup(func() { t.Logf("markers created after another process failed to: %d", createdAfterFailure) })
	for seed := int64(1); seed <= int64(simSeeds(t, 300)); seed++ {
		s := newGrantSim(t, seed, simConfig{faults: true, maxDelay: 90 * time.Second, dropP: 0.1})
		meteringNow = func() time.Time { return s.now }
		for range 8 * 60 {
			s.step()
		}
		s.calm()
		calmFrom := s.now
		for range 4 * 60 {
			s.step()
		}
		if s.failed != "" {
			t.Fatal(s.failed)
		}
		createdAfterFailure += s.createdAfterFailure
		// Settling: an old holder's grant runs out (L), a replacement starts and is granted, its grant is delivered.
		const settle = 2 * time.Minute
		if gaps := s.gaps(calmFrom.Add(settle), s.now.Add(-simEventInterval-5*time.Second)); len(gaps) > 0 {
			t.Fatalf("seed %d: unmetered after the faults stopped: %v", seed, gaps)
		}
	}
}

// metered returns the intervals sent by the processes of pod p.
func (s *grantSim) metered(p *simPod) []simInterval {
	var out []simInterval
	for _, iv := range s.sent {
		if iv.proc.pod == p {
			out = append(out, iv)
		}
	}
	return out
}

// TestMeteringGrantGapTable checks the gaps of the design table on seeded runs without other faults, for delivery
// delays D up to 90 s (the kubelet's periodic sync bounds a late delivery to 60 s):
//   - live handoff (the holder stops serving and keeps running): no gap;
//   - graceful delete (SIGTERM, flush, exit): at most D + L, from the end of the last to the holder read (its exit
//     when that to was current) to the recorded to;
//   - lost leader (force delete, the process keeps running without updates): at most D + L + H.
//
// The successor always starts exactly at the old holder's last recorded to.
func TestMeteringGrantGapTable(t *testing.T) {
	prev := meteringNow
	t.Cleanup(func() { meteringNow = prev })
	delays := []time.Duration{0, 3 * time.Second, 30 * time.Second, 90 * time.Second}
	for seed := int64(1); seed <= int64(simSeeds(t, 40)); seed++ {
		maxDelay := delays[seed%int64(len(delays))]
		d := min(maxDelay, 60*time.Second)
		for _, tc := range []struct {
			name   string
			lose   func(s *grantSim, p *simPod)
			maxGap time.Duration
		}{
			{"live handoff", func(s *grantSim, p *simPod) { p.unready = s.now.Add(time.Hour) }, 0},
			{"graceful delete", (*grantSim).deleteGracefully, d + meteringLease},
			{"lost leader", (*grantSim).remove, d + meteringLease + simEventInterval + time.Second},
		} {
			s := newGrantSim(t, seed, simConfig{maxDelay: maxDelay})
			meteringNow = func() time.Time { return s.now }
			for range 3 * 60 {
				s.step()
			}
			last := s.records[len(s.records)-1]
			holder := s.pod(last.Pod)
			t0 := s.now
			tc.lose(s, holder)
			for range 5 * 60 {
				s.step()
			}
			if s.failed != "" {
				t.Fatalf("%s (D=%s): %s", tc.name, maxDelay, s.failed)
			}
			var held meteringGrant
			for _, r := range s.records {
				if r.Pod == holder.uid {
					held = r
				}
			}
			var successor *simInterval
			for i := range s.sent {
				if s.sent[i].proc.pod != holder && !s.sent[i].start.Before(t0.Add(-time.Minute)) {
					successor = &s.sent[i]
					break
				}
			}
			if successor == nil {
				t.Fatalf("seed %d %s (D=%s): no successor metered", seed, tc.name, maxDelay)
			}
			if !successor.start.Equal(held.To) {
				t.Errorf("seed %d %s (D=%s): the successor starts at %s, not at the holder's recorded to %s", seed,
					tc.name, maxDelay, successor.start, held.To)
			}
			old := s.metered(holder)
			gap := successor.start.Sub(old[len(old)-1].end)
			if gap > tc.maxGap {
				t.Errorf("seed %d %s (D=%s): gap %s, want at most %s", seed, tc.name, maxDelay, gap, tc.maxGap)
			}
			if gaps := s.gaps(successor.start, t0.Add(2*time.Minute)); len(gaps) > 0 {
				t.Errorf("seed %d %s (D=%s): unmetered after the successor started: %v", seed, tc.name, maxDelay, gaps)
			}
		}
	}
}

// TestMeteringGrantFlappingHandoffs: the serving replica changes every 4 s for 48 s, so the passes hand the grant back
// and forth. A grant that has not started stays with its replica (nextMeteringGrant), so grants do not stack into the
// future: every new grant starts at most a lease after it is recorded (I5, checked on every write), and the instance
// stays metered. Then the last holder is lost. No gap is longer than that of a lost leader (TestMeteringGrantGapTable).
func TestMeteringGrantFlappingHandoffs(t *testing.T) {
	prev := meteringNow
	t.Cleanup(func() { meteringNow = prev })
	delays := []time.Duration{0, 3 * time.Second, 30 * time.Second, 90 * time.Second}
	for seed := int64(1); seed <= int64(simSeeds(t, 20)); seed++ {
		maxDelay := delays[seed%int64(len(delays))]
		s := newGrantSim(t, seed, simConfig{maxDelay: maxDelay})
		meteringNow = func() time.Time { return s.now }
		for range 3 * 60 {
			s.step()
		}
		t0, first := s.now, len(s.records)
		for turn := range 12 {
			// Only the other replica serves during this turn.
			s.pods[turn%2].unready = s.now.Add(4 * time.Second)
			for range 4 {
				s.step()
			}
		}
		handoffs := 0
		for i := first; i < len(s.records); i++ {
			if s.records[i].Pod != s.records[i-1].Pod {
				handoffs++
			}
		}
		s.remove(s.pod(s.records[len(s.records)-1].Pod))
		for range 5 * 60 {
			s.step()
		}
		if s.failed != "" {
			t.Fatalf("D=%s: %s", maxDelay, s.failed)
		}
		if handoffs < 2 {
			t.Fatalf("seed %d (D=%s): %d handoffs while the serving replica flapped", seed, maxDelay, handoffs)
		}
		maxGap := min(maxDelay, 60*time.Second) + meteringLease + simEventInterval + time.Second
		for _, g := range s.gaps(t0, s.now.Add(-simEventInterval-5*time.Second)) {
			if gap := g[1].Sub(g[0]); gap > maxGap {
				t.Errorf("seed %d (D=%s): unmetered for %s from %s, want at most %s", seed, maxDelay, gap,
					g[0].Format(time.RFC3339), maxGap)
			}
		}
	}
}

// TestMeteringGrantFailedMarkerSendsNothing: a new replica gets the grant while its state directory fails, so its
// process cannot create the pod's marker. It sends nothing, also when it stops. The next process creates the marker and
// meters from the grant's start, which the failed process would otherwise have metered too.
func TestMeteringGrantFailedMarkerSendsNothing(t *testing.T) {
	prev := meteringNow
	t.Cleanup(func() { meteringNow = prev })
	s := newGrantSim(t, 1, simConfig{maxDelay: 3 * time.Second})
	meteringNow = func() time.Time { return s.now }
	stepUntil := func(what string, done func() bool) {
		t.Helper()
		for range 5 * 60 {
			if done() {
				return
			}
			s.step()
		}
		t.Fatalf("%s: not within 5 min (%s)", what, s.failed)
	}
	stepUntil("the first grant", func() bool { return len(s.records) > 0 })
	holder := s.pod(s.records[len(s.records)-1].Pod)
	other := s.pods[0]
	if other == holder {
		other = s.pods[1]
	}
	// The replica without the grant is replaced. The new pod has no marker, and no grant yet.
	s.remove(other)
	stepUntil("a new serving replica", func() bool { return len(s.pods) == 3 && s.pods[2].apiReady })
	fresh := s.pods[2]
	fresh.markerFailUntil = s.now.Add(time.Hour)
	// The holder stops serving and keeps running: the grant moves to the new replica.
	holder.unready = s.now.Add(time.Hour)
	var granted meteringGrant
	stepUntil("the new replica's grant started 25 s ago", func() bool {
		for _, r := range s.records {
			if r.Pod == fresh.uid {
				granted = r
				return !s.now.Before(r.From.Add(25 * time.Second))
			}
		}
		return false
	})
	failed := fresh.proc
	if failed == nil {
		t.Fatal("the new replica runs no process")
	}
	s.stop(fresh, true)
	sentByFailed := len(s.metered(fresh))
	// The state directory works again, and the next process starts.
	fresh.markerFailUntil = time.Time{}
	fresh.nextProcAt, fresh.nextIsInit = s.now.Add(2*time.Second), false
	for range 2 * 60 {
		s.step()
	}
	if s.failed != "" {
		t.Fatal(s.failed)
	}
	if !failed.markerFailed || failed.decided || sentByFailed > 0 {
		t.Fatalf("the failed process: marker failed %t, decided %t, sent %d intervals", failed.markerFailed,
			failed.decided, sentByFailed)
	}
	if s.createdAfterFailure != 1 {
		t.Fatalf("markers created after another process failed to: %d, want 1", s.createdAfterFailure)
	}
	sent := s.metered(fresh)
	if len(sent) == 0 || sent[0].proc == failed || !sent[0].start.Equal(granted.From) {
		t.Fatalf("the next process meters from the grant's start %s: %v", granted.From.Format(time.RFC3339), sent)
	}
	if gaps := s.gaps(granted.From, s.now.Add(-simEventInterval-5*time.Second)); len(gaps) > 0 {
		t.Fatalf("unmetered after the grant's start: %v", gaps)
	}
}
