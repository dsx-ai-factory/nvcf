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

package metering

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type sentInterval struct{ start, end time.Time }

func (iv sentInterval) String() string {
	return "[" + iv.start.Format("15:04:05") + ", " + iv.end.Format("15:04:05") + "]"
}

// testGate is a gate on a controlled clock whose events are recorded. It has no state directory unless the test sets
// createMarker.
type testGate struct {
	*leaderGate
	clock time.Time
	sent  []sentInterval
	fail  bool
}

func newTestGate(start time.Time, read GrantReader) *testGate {
	tg := &testGate{}
	tg.leaderGate = &leaderGate{read: read, now: func() time.Time { return tg.clock }, cursor: start,
		log: zap.NewNop(), done: make(chan struct{}),
		emit: func(s, e time.Time) error {
			if tg.fail {
				return errors.New("injected")
			}
			tg.sent = append(tg.sent, sentInterval{s, e})
			return nil
		}}
	return tg
}

var t0 = time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)

func at(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }

func TestNextInterval(t *testing.T) {
	g := Grant{From: at(0), To: at(20)}
	for name, tc := range map[string]struct {
		c, now     time.Time
		flush      bool
		start, end time.Time
		ok         bool
	}{
		"shorter than H waits":         {c: at(0), now: at(9)},
		"H long is sent":               {c: at(0), now: at(10), start: at(0), end: at(10), ok: true},
		"from the cursor":              {c: at(5), now: at(15), start: at(5), end: at(15), ok: true},
		"not before from":              {c: at(-30), now: at(10), start: at(0), end: at(10), ok: true},
		"ending at to is sent at once": {c: at(15), now: at(30), start: at(15), end: at(20), ok: true},
		"never past to":                {c: at(0), now: at(90), start: at(0), end: at(20), ok: true},
		"nothing after to":             {c: at(20), now: at(90)},
		"flush sends what is left":     {c: at(10), now: at(13), flush: true, start: at(10), end: at(13), ok: true},
		"flush sends nothing past to":  {c: at(20), now: at(25), flush: true},
		"grant not started yet":        {c: at(-5), now: at(-1), flush: true},
		"no cursor: grant's start":     {now: at(10), start: at(0), end: at(10), ok: true},
	} {
		t.Run(name, func(t *testing.T) {
			s, e, ok := nextInterval(tc.c, g, tc.now, tc.flush)
			require.Equal(t, tc.ok, ok)
			if ok {
				assert.Equal(t, []time.Time{tc.start, tc.end}, []time.Time{s, e})
			}
		})
	}
	_, _, ok := nextInterval(at(0), Grant{}, at(30), true)
	assert.False(t, ok, "no grant read: nothing")
}

// TestLateRenewalIsCaughtUp: a leader whose renewal is delivered late pauses at the to it has read and catches up
// from its cursor when the renewal arrives.
func TestLateRenewalIsCaughtUp(t *testing.T) {
	value := grantValue(at(0), at(20))
	g := newTestGate(at(0), func() (string, error) { return value, nil })
	for s := 1; s <= 45; s++ {
		g.clock = at(s)
		g.poll(false)
	}
	assert.Equal(t, []sentInterval{{at(0), at(10)}, {at(10), at(20)}}, g.sent, "paused at the to it read")
	value = grantValue(at(0), at(65)) // the renewal arrives 25 s late
	g.clock = at(46)
	g.poll(false)
	assert.Equal(t, sentInterval{at(20), at(46)}, g.sent[len(g.sent)-1], "caught up from the cursor")
}

// TestNeverMetersPastTheSeenTo: a process that stops reading updates (pod force deleted, node lost) stops at the
// last to it read, also when it flushes later.
func TestNeverMetersPastTheSeenTo(t *testing.T) {
	g := newTestGate(at(0), func() (string, error) { return grantValue(at(0), at(20)), nil })
	for s := 1; s <= 300; s++ {
		g.clock = at(s)
		g.poll(false)
	}
	g.poll(true)
	require.NotEmpty(t, g.sent)
	assert.Equal(t, at(20), g.sent[len(g.sent)-1].end)
	var total time.Duration
	for _, iv := range g.sent {
		total += iv.end.Sub(iv.start)
	}
	assert.Equal(t, 20*time.Second, total)
}

// TestUnreadableFileKeepsTheLastGrant: a failed read, a missing value and a malformed one each keep the grant read
// last. Each runs on a fresh gate while an interval is due, so an outcome that cleared the grant would send nothing.
func TestUnreadableFileKeepsTheLastGrant(t *testing.T) {
	for name, outcome := range map[string]GrantReader{
		"read error":      func() (string, error) { return "", errors.New("unreadable") },
		"missing value":   func() (string, error) { return "", nil },
		"malformed value": func() (string, error) { return "garbage", nil },
	} {
		t.Run(name, func(t *testing.T) {
			read := GrantReader(func() (string, error) { return grantValue(at(0), at(60)), nil })
			g := newTestGate(at(0), func() (string, error) { return read() })
			g.clock = at(1)
			g.poll(false)
			require.Empty(t, g.sent, "nothing is due yet")
			read = outcome
			g.clock = at(10)
			g.poll(false)
			assert.Equal(t, []sentInterval{{at(0), at(10)}}, g.sent, "the due interval is sent under the last grant")
			g.clock = at(70)
			g.poll(true)
			assert.Equal(t, []sentInterval{{at(0), at(10)}, {at(10), at(60)}}, g.sent, "up to its to, not past it")
		})
	}
}

// TestFailedEventIsSentAgain: an event that could not be sent leaves the cursor, so the next poll covers it.
func TestFailedEventIsSentAgain(t *testing.T) {
	g := newTestGate(at(0), func() (string, error) { return grantValue(at(0), at(60)), nil })
	g.fail, g.clock = true, at(10)
	g.poll(false)
	g.fail, g.clock = false, at(11)
	g.poll(false)
	assert.Equal(t, []sentInterval{{at(0), at(11)}}, g.sent)
}

// TestSigtermFlush: on stop the process sends what is left up to min(now, to), even shorter than H.
func TestSigtermFlush(t *testing.T) {
	g := newTestGate(at(0), func() (string, error) { return grantValue(at(-60), at(20)), nil })
	for s := 1; s <= 13; s++ {
		g.clock = at(s)
		g.poll(false)
	}
	g.poll(true)
	assert.Equal(t, []sentInterval{{at(0), at(10)}, {at(10), at(13)}}, g.sent)
}

// TestOwnStart: a process starts at its start time, and not later than now.
func TestOwnStart(t *testing.T) {
	now := time.Now().UTC()
	started := now.Add(-3 * time.Second)
	assert.Equal(t, started, ownStart(&Config{StartupTime: started}, now))
	assert.Equal(t, now, ownStart(&Config{}, now), "no start time: now")
	assert.Equal(t, now, ownStart(&Config{StartupTime: now.Add(time.Hour)}, now), "a start in the future: now")
}

// TestMarkerIsCreatedAtTheFirstPollWithAGrant: a worker-init run that never sees a grant sends nothing and leaves no
// marker, so utils, the first process with a grant, creates it and meters the pod's startup from the grant's start.
func TestMarkerIsCreatedAtTheFirstPollWithAGrant(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, meteringStartedMarker)
	value := ""
	read := func() (string, error) { return value, nil }

	workerInit := newTestGate(at(0), read)
	workerInit.createMarker = markerCreator(dir)
	for s := 1; s <= 15; s++ {
		workerInit.clock = at(s)
		workerInit.poll(false)
	}
	workerInit.poll(true) // it exits before its grant is visible
	assert.Empty(t, workerInit.sent)
	assert.NoFileExists(t, marker, "no marker without a grant")

	value = grantValue(at(-5), at(60))
	utils := newTestGate(at(20), read)
	utils.createMarker = markerCreator(dir)
	utils.clock = at(21)
	utils.poll(false)
	assert.FileExists(t, marker, "created at the first poll with a grant")
	assert.Equal(t, []sentInterval{{at(-5), at(21)}}, utils.sent, "the startup is metered from the grant's start")
}

// TestExistingMarkerKeepsTheOwnStart: a process that finds the marker meters from its own start, since an earlier
// process of the pod may have sent the time before.
func TestExistingMarkerKeepsTheOwnStart(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, meteringStartedMarker), nil, 0o600))
	g := newTestGate(at(5), func() (string, error) { return grantValue(at(-30), at(60)), nil })
	g.createMarker = markerCreator(dir)
	g.clock = at(15)
	g.poll(false)
	assert.Equal(t, []sentInterval{{at(5), at(15)}}, g.sent)
}

// TestMarkerCreateErrorSendsNothingAndRetries: any other failure to create the marker keeps the decision open. The
// process sends nothing, also when it stops, logs the failure once and tries again at every poll.
func TestMarkerCreateErrorSendsNothingAndRetries(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	dir := filepath.Join(t.TempDir(), "state") // missing: creating the marker fails, and not with EEXIST
	read := func() (string, error) { return grantValue(at(-30), at(60)), nil }

	g := newTestGate(at(5), read)
	g.createMarker, g.log = markerCreator(dir), zap.New(core)
	for s := 6; s <= 30; s++ {
		g.clock = at(s)
		g.poll(false)
	}
	assert.Empty(t, g.sent, "nothing is sent before the decision")
	warning := "Cannot create the metering marker, sending no metering event until it is created"
	assert.Len(t, logs.FilterMessage(warning).All(), 1, "logged once")

	stopping := newTestGate(at(5), read)
	stopping.createMarker = markerCreator(dir)
	stopping.clock = at(30)
	stopping.poll(true)
	assert.Empty(t, stopping.sent, "nor at the flush")

	require.NoError(t, os.Mkdir(dir, 0o700))
	g.clock = at(31)
	g.poll(false)
	assert.FileExists(t, filepath.Join(dir, meteringStartedMarker))
	assert.Equal(t, []sentInterval{{at(-30), at(31)}}, g.sent, "created at the retry: no process of the pod had sent")
}

// TestBackfillAfterAnEarlierProcessFailedToCreateTheMarker: a worker-init run that cannot create the marker sends
// nothing, so utils, which creates it later, meters the whole grant from its start, and nothing is metered twice.
func TestBackfillAfterAnEarlierProcessFailedToCreateTheMarker(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	read := func() (string, error) { return grantValue(at(0), at(120)), nil }

	workerInit := newTestGate(at(2), read)
	workerInit.createMarker = markerCreator(dir) // the directory is missing
	for s := 3; s <= 20; s++ {
		workerInit.clock = at(s)
		workerInit.poll(false)
	}
	workerInit.poll(true)

	require.NoError(t, os.Mkdir(dir, 0o700))
	utils := newTestGate(at(25), read)
	utils.createMarker = markerCreator(dir)
	for s := 26; s <= 40; s++ {
		utils.clock = at(s)
		utils.poll(false)
	}
	pod := append(append([]sentInterval{}, workerInit.sent...), utils.sent...)
	assert.Equal(t, []sentInterval{{at(0), at(26)}, {at(26), at(36)}}, pod, "the pod meters each instant once")
}

// TestRestartInPlaceStartsAtItsOwnStart: a utils process that restarts in the same pod under the same grant starts at
// its own start, so the time its predecessor may have metered is never metered again.
func TestRestartInPlaceStartsAtItsOwnStart(t *testing.T) {
	read := func() (string, error) { return grantValue(at(-60), at(120)), nil }
	first := newTestGate(at(0), read)
	for s := 1; s <= 25; s++ {
		first.clock = at(s)
		first.poll(false)
	} // crashes at 25 s without a flush; it had sent up to 20 s
	second := newTestGate(at(30), read)
	for s := 31; s <= 45; s++ {
		second.clock = at(s)
		second.poll(false)
	}
	assert.Equal(t, sentInterval{at(10), at(20)}, first.sent[len(first.sent)-1])
	assert.Equal(t, []sentInterval{{at(30), at(40)}}, second.sent)
}

// TestPendingGrantKeepsTheRestOfTheCurrentGrant: a newer grant read before the current one is sent up to its to
// waits. The gate sends the rest of the current grant first, also when it is shorter than LeaderEventInterval, and
// then meters the newer one. A failed send keeps both.
func TestPendingGrantKeepsTheRestOfTheCurrentGrant(t *testing.T) {
	value := grantValue(at(0), at(20))
	g := newTestGate(at(0), func() (string, error) { return value, nil })
	for _, s := range []int{1, 12} {
		g.clock = at(s)
		g.poll(false)
	}
	g.fail, g.clock = true, at(20)
	g.poll(false)
	value = grantValue(at(20), at(50)) // NVCA's next grant for this pod starts at the last to
	g.clock = at(24)
	g.poll(false)
	g.fail, g.clock = false, at(25)
	g.poll(false)
	assert.Equal(t, []sentInterval{{at(0), at(12)}, {at(12), at(20)}}, g.sent, "the rest of the current grant first")
	g.clock = at(30)
	g.poll(false)
	assert.Equal(t, sentInterval{at(20), at(30)}, g.sent[len(g.sent)-1], "then the newer grant")
}

// TestFlushFinishesTheCurrentGrantThenThePendingOne: on stop the gate sends the rest of the current grant and, as
// that finishes it, the pending grant up to now.
func TestFlushFinishesTheCurrentGrantThenThePendingOne(t *testing.T) {
	value := grantValue(at(0), at(20))
	g := newTestGate(at(0), func() (string, error) { return value, nil })
	g.clock = at(12)
	g.poll(false)
	g.fail, g.clock = true, at(21)
	g.poll(false)
	value = grantValue(at(20), at(50))
	g.fail, g.clock = false, at(26)
	g.poll(true)
	assert.Equal(t, []sentInterval{{at(0), at(12)}, {at(12), at(20)}, {at(20), at(26)}}, g.sent)
}

// TestNewestPendingGrantWins: of the grants read while the current one is unfinished, the gate keeps the one with the
// latest from. Its renewal replaces it; an older grant delivered late, a missing and a malformed value change nothing.
func TestNewestPendingGrantWins(t *testing.T) {
	value := grantValue(at(0), at(20))
	g := newTestGate(at(0), func() (string, error) { return value, nil })
	g.clock = at(1)
	g.poll(false)
	g.fail = true
	for i, v := range []string{grantValue(at(30), at(40)), grantValue(at(50), at(60)), grantValue(at(30), at(45)),
		grantValue(at(50), at(70)), grantValue(at(-40), at(-20)), "", "garbage"} {
		value, g.clock = v, at(70+i)
		g.poll(false)
	}
	g.fail, g.clock = false, at(80)
	g.poll(true)
	assert.Equal(t, []sentInterval{{at(0), at(20)}, {at(50), at(70)}}, g.sent)
}

// TestGateSimulation runs the real gate of the processes of one pod on a controlled clock against a randomized grant
// history from a model of NVCA's nextMeteringGrant: renewals while the pod leads and its grant has not run out, and a
// new grant from the last to after a late NVCA pass or a move to another replica and back. Deliveries of the
// annotation file are delayed up to 90 s, out of order or dropped (the kubelet's periodic sync writes the current
// value). Faults: unreadable files, failed and stalled event sends, stalled polls, marker creations that fail without
// a marker, crashes without a flush, SIGTERM flushes and worker-init runs again in the pod. After every poll: no
// process sends before its marker decision, nor before its own start unless it created the marker; the marker is
// created only while the pod has sent nothing; every sent interval is inside a grant of this pod and ends no later
// than the latest to its process had read; a gate sends its grant up to its to before it switches to a newer one; and
// no instant is sent twice by the pod's processes. When the faults stop and the pod keeps the grant, everything after
// a settling time is sent. Set METERING_SIM_SEEDS to run more seeds; a failure names its seed.
func TestGateSimulation(t *testing.T) {
	seeds := 300
	if v, err := strconv.Atoi(os.Getenv("METERING_SIM_SEEDS")); err == nil && v > 0 {
		seeds = v
	}
	var createdAfterFailure, finishedThenSwitched int
	for seed := int64(1); seed <= int64(seeds); seed++ {
		msg, reached := runGateSimulation(seed)
		if msg != "" {
			t.Fatalf("seed %d: %s", seed, msg)
		}
		if reached.createdAfterFailure {
			createdAfterFailure++
		}
		if reached.finishedThenSwitched {
			finishedThenSwitched++
		}
	}
	t.Logf("%d seeds: %d created the marker after an earlier process had failed to, %d finished a grant while a newer "+
		"one waited", seeds, createdAfterFailure, finishedThenSwitched)
	if seeds >= 100 {
		assert.Positive(t, createdAfterFailure, "no seed created the marker after an earlier process had failed to")
		assert.Positive(t, finishedThenSwitched, "no seed finished a grant while a newer one waited")
	}
}

// simReached records the histories a seed reached, so the test can tell that its seeds cover them.
type simReached struct {
	// createdAfterFailure: a process created the marker after an earlier process of the pod had failed to.
	createdAfterFailure bool
	// finishedThenSwitched: a gate held a newer grant while its current one was unfinished, then finished it first.
	finishedThenSwitched bool
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func earlier(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

type simGrant struct {
	pod      bool // this pod, or another replica
	from, to time.Time
}

// simProc is a process of the pod, worker-init or utils, with its gate.
type simProc struct {
	*testGate
	ownStart, seenTo time.Time
	// outcome of the marker decision: "created", "exists", or "" while it is open.
	outcome string
	// failedCreate: it failed to create the marker while there was none.
	failedCreate bool
	// failing reads, marker creations that fail while the faults last, stalled polls and failing sends.
	failing, markerBroken   bool
	stallUntil, outageUntil time.Time
	// lastRead is what the read returned in the current poll, "" when it failed.
	lastRead string
	// waited: the gate held a newer grant while its current one was unfinished.
	waited bool
}

func runGateSimulation(seed int64) (string, simReached) {
	rng := rand.New(rand.NewSource(seed))
	chance := func(p float64) bool { return rng.Float64() < p }
	within := func(d time.Duration) time.Duration {
		return time.Duration(rng.Int63n(int64(d/time.Second)+1)) * time.Second
	}
	var reached simReached
	now := t0
	var grants []simGrant // NVCA's records in order; a renewal grows the to of the last one
	type delivery struct {
		at    time.Time
		value string
	}
	var deliveries []delivery
	file, current := "", "" // current is the latest grant NVCA copied to this pod
	faults := true
	deliver := func() {
		if !faults || !chance(0.1) {
			d := 2 * time.Second
			if faults {
				d = within(90 * time.Second)
			}
			deliveries = append(deliveries, delivery{now.Add(d), current})
		}
	}
	grants = append(grants, simGrant{pod: true, from: now.Add(-20 * time.Second), to: now.Add(20 * time.Second)})
	current = grantValue(grants[0].from, grants[0].to)
	deliver()
	// An NVCA pass, as nextMeteringGrant: the holder's grant is renewed while the holder leads and the grant has not
	// run out; otherwise the leader gets a new grant from max(last to, now-30s). A late pass lets the grant run out.
	leads := true
	nvcaPass := func() {
		if faults && chance(0.15) {
			return
		}
		switch {
		case !faults:
			leads = true
		case leads:
			leads = !chance(0.1)
		default:
			leads = chance(0.3)
		}
		g := &grants[len(grants)-1]
		if g.pod == leads && g.to.After(now) {
			if g.to.Sub(now) < 12*time.Second {
				g.to = later(g.to, now.Add(20*time.Second)) // a renewal never shrinks the to
			}
		} else {
			from := later(g.to, now.Add(-30*time.Second))
			grants = append(grants, simGrant{pod: leads, from: from, to: later(from, now).Add(20 * time.Second)})
			g = &grants[len(grants)-1]
		}
		if g.pod {
			current = grantValue(g.from, g.to)
			deliver()
		}
	}

	var p *simProc
	var all []sentInterval // what the pod's processes sent, by start
	marker, failedBefore := false, false
	noStateDir := chance(0.1)
	violation := ""
	nextStart, nextInit := now.Add(3*time.Second), true
	var exitAt time.Time
	start := func() {
		np := &simProc{ownStart: now, markerBroken: faults && chance(0.3)}
		np.testGate = newTestGate(now, func() (string, error) {
			np.lastRead = ""
			if np.failing {
				return "", errors.New("unreadable")
			}
			if g, ok := ParseGrant(file); ok && g.To.After(np.seenTo) {
				np.seenTo = g.To
			}
			np.lastRead = file
			return file, nil
		})
		if !noStateDir {
			np.createMarker = func() error {
				switch {
				case faults && (np.markerBroken || chance(0.1)):
					np.failedCreate = np.failedCreate || !marker
					return errors.New("injected: cannot create the marker")
				case marker:
					np.outcome = "exists"
					return fmt.Errorf("open the marker: %w", os.ErrExist)
				}
				if len(all) > 0 && violation == "" {
					violation = fmt.Sprintf("created the marker after the pod had sent %v", all[0])
				}
				marker, np.outcome = true, "created"
				reached.createdAfterFailure = reached.createdAfterFailure || failedBefore
				return nil
			}
		}
		np.clock = now
		p, exitAt = np, time.Time{}
		if nextInit {
			exitAt = now.Add(3*time.Second + within(15*time.Second))
		}
	}
	check := func(before int) string {
		for _, iv := range p.sent[before:] {
			switch {
			case !noStateDir && p.outcome == "":
				return fmt.Sprintf("sent %v before its marker decision", iv)
			case p.outcome != "created" && iv.start.Before(p.ownStart):
				return fmt.Sprintf("sent %v before the process start %s", iv, p.ownStart.Format("15:04:05"))
			case iv.end.After(p.seenTo):
				return fmt.Sprintf("sent %v past the to it read, %s", iv, p.seenTo.Format("15:04:05"))
			}
			inside := false
			for _, g := range grants {
				inside = inside || (g.pod && !iv.start.Before(g.from) && !iv.end.After(g.to))
			}
			if !inside {
				return fmt.Sprintf("sent %v outside this pod's grants", iv)
			}
			i := sort.Search(len(all), func(i int) bool { return !all[i].start.Before(iv.start) })
			for _, j := range []int{i - 1, i} {
				if j >= 0 && j < len(all) && all[j].start.Before(iv.end) && iv.start.Before(all[j].end) {
					return fmt.Sprintf("sent %v twice, also in %v", iv, all[j])
				}
			}
			all = append(all, sentInterval{})
			copy(all[i+1:], all[i:])
			all[i] = iv
		}
		return ""
	}
	// checkSwitch: a gate that switched to a newer grant in this poll had sent its grant, as this poll read it, up to
	// its to. pre, cursor and decided are the gate's state before the poll.
	checkSwitch := func(pre Grant, cursor time.Time, decided bool, before int) string {
		if pre.To.IsZero() || p.grant.From.Equal(pre.From) {
			p.waited = p.waited || (!p.pending.To.IsZero() && p.cursor.Before(p.grant.To))
			return ""
		}
		cur := pre
		if g, ok := ParseGrant(p.lastRead); ok && g.From.Equal(pre.From) {
			cur = g
		}
		if !decided && p.outcome == "created" {
			cursor = time.Time{} // decided in this poll: from the grant's start
		}
		for _, iv := range p.sent[before:] {
			if !iv.end.After(cur.To) {
				cursor = later(cursor, iv.end)
			}
		}
		if cursor.Before(cur.To) {
			return fmt.Sprintf("switched to %v with %v sent up to %s only", sentInterval{p.grant.From, p.grant.To},
				sentInterval{cur.From, cur.To}, cursor.Format("15:04:05"))
		}
		reached.finishedThenSwitched = reached.finishedThenSwitched || p.waited
		p.waited = !p.pending.To.IsZero() && p.cursor.Before(p.grant.To)
		return ""
	}

	calmAt := t0.Add(10 * time.Minute)
	for now.Before(t0.Add(14 * time.Minute)) {
		now = now.Add(time.Second)
		if faults && !now.Before(calmAt) {
			faults = false
			deliver() // the current value, promptly
		}
		if now.Second()%10 == 0 {
			nvcaPass()
		}
		kept := deliveries[:0]
		for _, d := range deliveries {
			if now.Before(d.at) {
				kept = append(kept, d)
			} else {
				file = d.value
			}
		}
		deliveries = kept
		if now.Second() == 0 {
			file = current // the kubelet's periodic sync
		}
		if p == nil && !nextStart.IsZero() && !now.Before(nextStart) {
			start()
		}
		if p == nil {
			continue
		}
		p.clock = now
		p.failing = faults && chance(0.02)
		if faults && chance(0.01) {
			p.outageUntil = now.Add(within(20 * time.Second))
		}
		if faults && chance(0.01) {
			p.stallUntil = now.Add(within(20 * time.Second))
		}
		p.fail = faults && (chance(0.02) || now.Before(p.outageUntil))
		stop, flush := false, false
		switch {
		case !exitAt.IsZero() && !now.Before(exitAt):
			stop, flush, nextInit = true, true, false // worker-init exits
		case faults && chance(0.005):
			stop, flush, nextInit = true, chance(0.5), chance(0.2) // crash or SIGTERM; sometimes the init runs again
		}
		if flush || !now.Before(p.stallUntil) { // a stalled process skips its polls, but flushes when it stops
			p.fail = p.fail && !flush
			n, pre, cursor, decided := len(p.sent), p.grant, p.cursor, p.decided
			p.poll(flush)
			msg := check(n)
			if msg == "" {
				msg = checkSwitch(pre, cursor, decided, n)
			}
			if msg == "" {
				msg = violation
			}
			if msg != "" {
				return fmt.Sprintf("at %s: %s", now.Format("15:04:05"), msg), reached
			}
		}
		if stop {
			failedBefore = failedBefore || (p.failedCreate && !marker)
			p, nextStart = nil, now.Add(within(10*time.Second))
		}
	}
	// After the faults the pod leads and gets prompt deliveries, so every instant of its last grant from a settling
	// time on is sent, except the last event interval. That grant can start after the settling time: a new grant
	// starts at the last to, which leadership moves can push ahead of now. The gap check runs while the covered part
	// ends before the cutoff.
	last := grants[len(grants)-1]
	if !last.pod {
		return "the faults stopped, but another replica holds the grant", reached
	}
	covered, cutoff := later(calmAt.Add(time.Minute), last.from), now.Add(-15*time.Second)
	for _, iv := range all {
		if !covered.Before(cutoff) {
			break
		}
		if iv.start.After(covered) {
			return fmt.Sprintf("unsent [%s, %s] after the faults stopped", covered.Format("15:04:05"),
				earlier(iv.start, cutoff).Format("15:04:05")), reached
		}
		covered = later(covered, iv.end)
	}
	if covered.Before(cutoff) {
		return fmt.Sprintf("unsent [%s, %s] after the faults stopped", covered.Format("15:04:05"),
			cutoff.Format("15:04:05")), reached
	}
	return "", reached
}
