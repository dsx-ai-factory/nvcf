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
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"
)

// Leader-only metering for utils HA. NVCA grants one replica of an HA instance a metering interval and copies it to
// that replica's pod as MeteringGrantAnnotation, after it recorded the grant on the MiniService. NVCA sets HAReplicaEnv
// on the replicas' worker-init and utils containers and mounts the pod's annotations as a downward API file
// (PodInfoAnnotationsFile), which the kubelet refreshes within seconds of a change, at worst on its periodic sync. A
// process with HAReplicaEnv sends infrastructure metering events only inside the grants it has read and only after
// its own cursor, so it never meters past the end of a grant it has seen. The replica needs no Kubernetes API access.
// Without HAReplicaEnv nothing changes. The names are shared with NVCA
// (internal/miniservice/utils_metering_leader.go).
const (
	HAReplicaEnv = "NVCF_UTILS_HA_REPLICA"
	// MeteringGrantAnnotation is "from=<RFC3339Nano>;to=<RFC3339Nano>": the interval this pod may meter.
	MeteringGrantAnnotation = "nvca.nvcf.nvidia.io/metering-grant"
	// PodInfoAnnotationsFile is the downward API file with this pod's annotations.
	PodInfoAnnotationsFile = "/var/run/nvcf/pod-info/annotations"
	// LeaderPollInterval is how often a replica reads the file. It is a local read, so it can be frequent.
	LeaderPollInterval = time.Second
	// LeaderEventInterval is the shortest interval a leader sends, except the one that ends at the grant's end and the
	// last one before the process stops.
	LeaderEventInterval = 10 * time.Second
	// finalCheckTimeout bounds how long Close waits for the last event.
	finalCheckTimeout = 2 * time.Second
	// meteringStartedMarker, in the pod's shared state directory, records that a process of this pod may have sent
	// infrastructure metering events.
	meteringStartedMarker = ".nvcf-metering-started"
)

// Grant is the metering interval NVCA granted this pod.
type Grant struct {
	From, To time.Time
}

// ParseGrant parses a MeteringGrantAnnotation value. ok is false for an empty or malformed value.
func ParseGrant(v string) (g Grant, ok bool) {
	from, to, found := strings.Cut(v, ";")
	if !found {
		return Grant{}, false
	}
	from, okFrom := strings.CutPrefix(from, "from=")
	to, okTo := strings.CutPrefix(to, "to=")
	if !okFrom || !okTo {
		return Grant{}, false
	}
	var errFrom, errTo error
	g.From, errFrom = time.Parse(time.RFC3339Nano, from)
	g.To, errTo = time.Parse(time.RFC3339Nano, to)
	if errFrom != nil || errTo != nil || !g.To.After(g.From) {
		return Grant{}, false
	}
	return g, true
}

// GrantReader returns this pod's MeteringGrantAnnotation value, "" when it has none.
type GrantReader func() (string, error)

// FileGrantReader reads the grant from the downward API annotations file at path.
func FileGrantReader(path string) GrantReader {
	return func() (string, error) {
		v, err := ReadAnnotation(path, MeteringGrantAnnotation)
		if err != nil {
			return "", fmt.Errorf("read the metering grant: %w", err)
		}
		return v, nil
	}
}

// ReadAnnotation returns the value of key from a downward API annotations file, "" when it is not set. The kubelet
// writes one key="value" line per annotation, with the value quoted as a Go string literal.
func ReadAnnotation(path, key string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(b), "\n") {
		k, v, found := strings.Cut(line, "=")
		if !found || k != key {
			continue
		}
		val, err := strconv.Unquote(v)
		if err != nil {
			return "", fmt.Errorf("decode %s in %s: %w", key, path, err)
		}
		return val, nil
	}
	return "", nil
}

// HAReplicaFromEnv reports whether this process runs in an HA utils replica.
func HAReplicaFromEnv() bool {
	return os.Getenv(HAReplicaEnv) == "true"
}

// NewInfraMeteringForReplica returns today's infrastructure metering when the process is not an HA replica, and
// leader-only metering from the process's own start when it is. worker-init and utils use it alike.
func NewInfraMeteringForReplica(ctx context.Context, workload Workload, config *Config, status InfraStatus) *InfraMetering {
	if !HAReplicaFromEnv() {
		return NewInfraMetering(ctx, workload, config, status)
	}
	return NewLeaderInfraMetering(ctx, workload, config, status, ownStart(config, time.Now().UTC()),
		FileGrantReader(PodInfoAnnotationsFile), LeaderPollInterval)
}

// ownStart is the cursor a process starts with: its start time, and not later than now. Processes of one pod run one
// after another, so a process that starts there never meters what an earlier process of the pod may have metered.
func ownStart(config *Config, now time.Time) time.Time {
	started := config.StartupTime.UTC()
	if started.IsZero() || started.After(now) {
		started = now
	}
	return started
}

// markerCreator returns a function that creates the metering marker in dir exclusively, nil when dir is empty.
func markerCreator(dir string) func() error {
	if dir == "" {
		return nil
	}
	path := filepath.Join(dir, meteringStartedMarker)
	return func() error {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		_ = f.Close() // the exclusive create succeeded, so the marker exists
		return nil
	}
}

// NewLeaderInfraMetering sends infrastructure metering events only inside the grants read, and only after the
// process's cursor, which starts at start, the process's own start. At the first poll with a grant, before any event,
// the process decides once whether it may meter from the grant's start instead (see leaderGate.decide). Each poll
// sends [max(cursor, from), min(now, to)] when it is not empty and either at least LeaderEventInterval long or ends
// at to, then moves the cursor to its end. A newer grant waits until the current one is sent up to its to. When the
// process stops it sends what is left up to min(now, to). A renewal that arrives late is caught up from the cursor;
// nothing past a to that was read is ever sent.
func NewLeaderInfraMetering(ctx context.Context, workload Workload, config *Config, status InfraStatus,
	start time.Time, read GrantReader, pollEvery time.Duration) *InfraMetering {
	return newLeaderInfraMetering(ctx, workload, config, status, start, read, pollEvery,
		func() time.Time { return time.Now().UTC() })
}

// newLeaderInfraMetering is NewLeaderInfraMetering on the clock now.
func newLeaderInfraMetering(ctx context.Context, workload Workload, config *Config, status InfraStatus,
	start time.Time, read GrantReader, pollEvery time.Duration, now func() time.Time) *InfraMetering {
	ctx, cancel := context.WithCancel(ctx)
	im := &InfraMetering{
		status:       status,
		workloadType: workload,
		config:       config,
		ctx:          ctx,
		cancel:       cancel,
		lock:         &sync.RWMutex{},
		lastEvent:    start,
	}
	g := &leaderGate{read: read, now: now, cursor: start, createMarker: markerCreator(config.StateDir),
		done: make(chan struct{}), log: zap.L().With(zap.String("function_id", config.FunctionId),
			zap.String("nca_id", config.NcaId))}
	g.emit = func(start, end time.Time) error {
		im.lastEvent = start
		return im.logEventUntil(end)
	}
	im.stopped = g.done
	g.poll(false) // know the grant before the first interval
	go g.run(im.ctx, pollEvery)
	return im
}

type leaderGate struct {
	read GrantReader
	now  func() time.Time
	// emit sends the event for [start, end].
	emit func(start, end time.Time) error
	// createMarker creates the pod's metering marker exclusively. It is nil when the pod has no state directory.
	createMarker func() error
	log          *zap.Logger
	// cursor is the end of what this process has sent; zero means from the grant's start.
	cursor time.Time
	// grant is the grant being metered. pending is a newer grant, metered once the cursor reached grant.To.
	grant, pending Grant
	// decided is set once the process knows where its cursor starts. It sends nothing before.
	decided bool
	// failing and markerFailing keep a failing read and a failing marker logged once.
	failing, markerFailing bool
	done                   chan struct{}
}

// nextInterval returns the interval to send at now under grant g from cursor c: [max(c, from), min(now, to)], when it
// is not empty and flush is set, it ends at to, or it is at least LeaderEventInterval long.
func nextInterval(c time.Time, g Grant, now time.Time, flush bool) (start, end time.Time, ok bool) {
	if g.To.IsZero() {
		return time.Time{}, time.Time{}, false
	}
	start, end = c, now
	if g.From.After(start) {
		start = g.From
	}
	if g.To.Before(end) {
		end = g.To
	}
	if !end.After(start) {
		return time.Time{}, time.Time{}, false
	}
	return start, end, flush || end.Equal(g.To) || end.Sub(start) >= LeaderEventInterval
}

// poll reads the grant and sends what is due. flush sends what is left (the process stops): the rest of the current
// grant up to min(now, to) and, once that finishes it, of the pending grant.
func (g *leaderGate) poll(flush bool) {
	g.refresh()
	if !g.decide() {
		return
	}
	now := g.now() // one now per poll, so the loop ends: each event ends at now or at a to
	for {
		g.advance()
		start, end, ok := nextInterval(g.cursor, g.grant, now, flush)
		if !ok {
			return
		}
		if err := g.emit(start, end); err != nil {
			if !errors.Is(err, errEncodeEvent) { // an encoding failure is already logged by logEventUntil
				g.log.Error("Cannot send the infrastructure metering event", zap.Error(err))
			}
			return
		}
		g.cursor = end
	}
}

// decide takes, at the first poll with a grant, the decision where the process's cursor starts. Only the process that
// creates the marker meters from the grant's start. No process sends before its decision, so no process of the pod
// has sent an event yet, and the pod's startup is metered once. A marker that exists keeps the process's own start, as
// does a pod without a state directory. Any other failure to create the marker leaves the decision open: the process
// sends nothing and tries again at the next poll. decide reports whether the decision is taken.
func (g *leaderGate) decide() bool {
	if g.decided {
		return true
	}
	if g.grant.To.IsZero() {
		return false
	}
	if g.createMarker != nil {
		switch err := g.createMarker(); {
		case err == nil:
			g.cursor = time.Time{}
			g.log.Info("No process of this pod has sent metering events yet, metering from the grant's start",
				zap.Time("from", g.grant.From))
		case errors.Is(err, os.ErrExist):
			g.log.Info("A process of this pod may have sent metering events, metering from this process's start",
				zap.Time("start", g.cursor))
		default:
			if !g.markerFailing {
				g.log.Warn("Cannot create the metering marker, sending no metering event until it is created",
					zap.Error(err))
			}
			g.markerFailing = true
			return false
		}
	}
	g.decided = true
	return true
}

// refresh reads the grant. A grant with the current one's from replaces it: a renewal, or a late write with a smaller
// to. A grant with a later from is newer, as NVCA starts a new grant at or after every earlier to. It waits as pending
// until the current one is sent up to its to, so the current one's rest is not lost. Only the newest pending grant is
// kept, and an older grant delivered late is ignored. A failed read, a missing or a malformed value keeps the grants
// read: every grant this pod got was recorded for it, and the cursor keeps anything from being sent twice.
func (g *leaderGate) refresh() {
	v, err := g.read()
	if err != nil {
		if !g.failing {
			g.log.Warn("Cannot read the metering grant, keeping the last one read", zap.Error(err))
		}
		g.failing = true
		return
	}
	g.failing = false
	gr, ok := ParseGrant(v)
	switch {
	case !ok:
	case g.grant.To.IsZero():
		g.grant = gr
		g.log.Info("This utils replica has a metering grant", zap.Time("from", gr.From), zap.Time("to", gr.To))
	case gr.From.Equal(g.grant.From):
		g.grant = gr
	case gr.From.After(g.grant.From) && (g.pending.To.IsZero() || !gr.From.Before(g.pending.From)):
		g.pending = gr
	}
}

// advance makes the pending grant the current one once the cursor has reached the current one's to.
func (g *leaderGate) advance() {
	if g.pending.To.IsZero() || g.cursor.Before(g.grant.To) {
		return
	}
	g.grant, g.pending = g.pending, Grant{}
	g.log.Info("This utils replica has a metering grant", zap.Time("from", g.grant.From), zap.Time("to", g.grant.To))
}

func (g *leaderGate) run(ctx context.Context, pollEvery time.Duration) {
	defer close(g.done)
	poller := time.NewTicker(pollEvery)
	defer poller.Stop()
	for {
		select {
		case <-ctx.Done():
			// Read the grant once more: a short-lived process (worker-init) can exit just after its grant arrived.
			g.poll(true)
			return
		case <-poller.C:
			g.poll(false)
		}
	}
}
