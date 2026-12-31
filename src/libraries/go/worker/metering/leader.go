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
	"strconv"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"
)

// Metering leader for utils HA. NVCA marks one replica of an HA instance with MeteringLeaderAnnotation and
// sets HAReplicaEnv on the replicas' worker-init and utils containers. It also mounts the pod's annotations as a
// downward API file (PodInfoAnnotationsFile). The kubelet refreshes that file on its periodic sync, so a new mark can
// take up to about a minute to appear. A process with HAReplicaEnv sends infrastructure metering events only while the
// file carries a mark for it. The replica needs no Kubernetes API access. Without HAReplicaEnv nothing changes. The
// names are shared with NVCA (internal/miniservice/utils_metering_leader.go).
const (
	HAReplicaEnv             = "NVCF_UTILS_HA_REPLICA"
	MeteringLeaderAnnotation = "nvca.nvcf.nvidia.io/metering-leader"
	// PodInfoAnnotationsFile is the downward API file with this pod's annotations.
	PodInfoAnnotationsFile = "/var/run/nvcf/pod-info/annotations"
	// LeaderPollInterval is how often a replica reads the file. It is a local read, so it can be frequent.
	LeaderPollInterval = time.Second
	// finalCheckTimeout bounds the last read of the mark when the process stops.
	finalCheckTimeout = 2 * time.Second
)

// ReplicaProcess says which process of an HA replica meters: worker-init (the init container) or utils.
type ReplicaProcess int

const (
	// UtilsProcess is the utils container. It is the leader only while the mark names its own container start.
	UtilsProcess ReplicaProcess = iota
	// InitProcess is worker-init. It is the leader while the pod is marked and the utils container has not started.
	InitProcess
)

// LeaderState is what a replica learned from its mark.
type LeaderState struct {
	// Leader is true while this process is the metering leader.
	Leader bool
	// Since is where the leader's metered interval starts (the pod's creation for an instance's first leader,
	// otherwise the designation time).
	Since time.Time
	// Until, when set, is when NVCA ended this replica's lead.
	Until time.Time
}

// LeaderCheck reads this replica's metering leader state.
type LeaderCheck func(ctx context.Context) (LeaderState, error)

// leaderMark is a parsed metering leader mark value. The format is shared with NVCA
// (internal/miniservice/utils_metering_leader.go): "utils=<start>;since=<RFC3339Nano>" for the leader, where start is the
// RFC3339 start time of the utils container it was given to, or "init" before that container runs, and
// "until=<RFC3339Nano>" for a former leader. Any other value, including the earlier "true" and the restart-count form
// "utils=<n>", means not the leader.
type leaderMark struct {
	leader bool
	// utilsStarted is the marked utils container's start; zero means "init".
	utilsStarted time.Time
	since, until time.Time
}

func parseLeaderMark(v string) (leaderMark, bool) {
	fields := map[string]string{}
	for _, part := range strings.Split(v, ";") {
		k, val, found := strings.Cut(strings.TrimSpace(part), "=")
		if !found {
			return leaderMark{}, false
		}
		fields[k] = val
	}
	if u, has := fields["until"]; has && len(fields) == 1 {
		t, err := time.Parse(time.RFC3339Nano, u)
		return leaderMark{until: t}, err == nil
	}
	since, err := time.Parse(time.RFC3339Nano, fields["since"])
	if len(fields) != 2 || err != nil {
		return leaderMark{}, false
	}
	m := leaderMark{leader: true, since: since}
	if u := fields["utils"]; u != "init" {
		started, err := time.Parse(time.RFC3339, u)
		if err != nil {
			return leaderMark{}, false
		}
		m.utilsStarted = started
	}
	return m, true
}

// startMatchTolerance is how far this process's start may be from the container start in the mark: the mark keeps
// whole seconds, the process starts just after its container, and the start read from /proc is accurate to about a
// second. A container restarted within a few seconds of the marked start is taken as the marked one. Its predecessor's
// time is still not billed twice: NVCA re-marks on the container start it observes, and utils starts its interval no
// earlier than its own process start.
const startMatchTolerance = 3 * time.Second

// leaderStateOf decides the state of process from the mark value. worker-init runs only before the utils container,
// so it leads only while the pod carries an init mark. A mark that names a utils container start was written for a
// utils process that ran before; worker-init running again (a pod sandbox restart) must not take over its since and
// count that process's time again. NVCA gives it an init mark of its own. utils leads only while the mark names its own
// container start (procStart, zero when unknown, which never matches): a restarted utils process waits until NVCA
// marks it again.
func leaderStateOf(mark string, process ReplicaProcess, procStart time.Time) LeaderState {
	m, ok := parseLeaderMark(mark)
	if !ok {
		return LeaderState{}
	}
	if !m.leader {
		return LeaderState{Until: m.until}
	}
	if process == InitProcess {
		return LeaderState{Leader: m.utilsStarted.IsZero(), Since: m.since}
	}
	if m.utilsStarted.IsZero() || procStart.IsZero() {
		return LeaderState{}
	}
	d := procStart.Sub(m.utilsStarted)
	return LeaderState{Leader: d > -startMatchTolerance && d < startMatchTolerance, Since: m.since}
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

// readProcessStart is processStartTime, replaced in tests.
var readProcessStart = processStartTime

// processStartTime returns when this process started, from /proc (start ticks after boot plus the boot time), or the
// zero time when it cannot be read.
func processStartTime() time.Time {
	stat, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return time.Time{}
	}
	// The command name in field 2 can hold spaces; the fields after it follow the closing parenthesis.
	i := strings.LastIndexByte(string(stat), ')')
	if i < 0 {
		return time.Time{}
	}
	fields := strings.Fields(string(stat)[i+1:])
	if len(fields) < 20 {
		return time.Time{}
	}
	ticks, err := strconv.ParseInt(fields[19], 10, 64) // field 22 of the whole line: starttime
	if err != nil {
		return time.Time{}
	}
	procStat, err := os.ReadFile("/proc/stat")
	if err != nil {
		return time.Time{}
	}
	for _, line := range strings.Split(string(procStat), "\n") {
		if v, found := strings.CutPrefix(line, "btime "); found {
			boot, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil {
				return time.Time{}
			}
			const clockTicksPerSecond = 100 // /proc reports USER_HZ, fixed at 100 on amd64 and arm64
			return processStartFromTicks(boot, ticks, clockTicksPerSecond)
		}
	}
	return time.Time{}
}

// processStartFromTicks converts a start time in clock ticks after boot to a time. Whole seconds and the remaining
// ticks are converted separately, so a long uptime cannot overflow the intermediate duration.
func processStartFromTicks(bootUnix, ticks, ticksPerSecond int64) time.Time {
	secs, rest := ticks/ticksPerSecond, ticks%ticksPerSecond
	return time.Unix(bootUnix+secs, rest*int64(time.Second)/ticksPerSecond).UTC()
}

// HAReplicaFromEnv reports whether this process runs in an HA utils replica.
func HAReplicaFromEnv() bool {
	return os.Getenv(HAReplicaEnv) == "true"
}

// NewInfraMeteringForReplica is NewInfraMeteringForProcess for the utils container.
func NewInfraMeteringForReplica(ctx context.Context, workload Workload, config *Config, status InfraStatus) *InfraMetering {
	return NewInfraMeteringForProcess(ctx, workload, config, status, UtilsProcess)
}

// NewInfraMeteringForProcess returns today's infrastructure metering when the process is not an HA replica, and
// leader-only metering when it is. A replica that cannot read its mark never meters: with two replicas, metering
// without knowing who leads would count the instance's time twice.
func NewInfraMeteringForProcess(ctx context.Context, workload Workload, config *Config, status InfraStatus,
	process ReplicaProcess) *InfraMetering {
	if !HAReplicaFromEnv() {
		return NewInfraMetering(ctx, workload, config, status)
	}
	log := zap.L().With(zap.String("function_id", config.FunctionId), zap.String("nca_id", config.NcaId))
	return NewLeaderInfraMetering(ctx, workload, config, status, process,
		FileLeaderCheck(PodInfoAnnotationsFile, process, log), LeaderPollInterval)
}

// NewLeaderInfraMetering sends infrastructure metering events only while check reports this process as the leader.
// The state starts unknown, which counts as not leader; a failed check keeps the last known state.
//
// Interval rules, so the instance's time is counted once:
//   - On becoming leader the interval starts at the mark's since. worker-init uses it as is, so the first leader meters
//     the instance's startup from pod creation. utils starts at the later of since and its own start, so it never
//     re-bills what worker-init (or an earlier utils process) metered. A process that leads again never starts
//     before the end of the last event it sent.
//   - On losing the lead it sends one final event that ends at the mark's until (when NVCA set one in the interval),
//     otherwise now. It then sends nothing until it is designated again.
func NewLeaderInfraMetering(ctx context.Context, workload Workload, config *Config, status InfraStatus,
	process ReplicaProcess, check LeaderCheck, pollEvery time.Duration) *InfraMetering {
	ctx, cancel := context.WithCancel(ctx)
	now := time.Now().UTC()
	started := config.StartupTime.UTC()
	if started.IsZero() || started.After(now) {
		started = now
	}
	im := &InfraMetering{
		status:       status,
		workloadType: workload,
		config:       config,
		ctx:          ctx,
		cancel:       cancel,
		lock:         &sync.RWMutex{},
		ticker:       time.NewTicker(config.InfraHeartbeatInterval),
		lastEvent:    now,
	}
	g := &leaderGate{im: im, check: check, process: process, started: started, now: func() time.Time { return time.Now().UTC() },
		done: make(chan struct{})}
	im.stopped = g.done
	g.poll(ctx) // know the state before the first heartbeat
	go g.run(pollEvery)
	return im
}

type leaderGate struct {
	im      *InfraMetering
	check   LeaderCheck
	process ReplicaProcess
	started time.Time
	now     func() time.Time
	leader  bool
	// led is set once this process has led; from then on lastEvent holds the end of the last event it sent.
	led bool
	// since is the designation this process leads under.
	since   time.Time
	failing bool
	done    chan struct{}
}

// log returns the logger for leader-state changes, with the function and account the replica meters for.
func (g *leaderGate) log() *zap.Logger {
	if g.im == nil || g.im.config == nil {
		return zap.L()
	}
	return zap.L().With(zap.String("function_id", g.im.config.FunctionId), zap.String("nca_id", g.im.config.NcaId))
}

func (g *leaderGate) poll(ctx context.Context) {
	st, err := g.check(ctx)
	if err != nil {
		if !g.failing {
			g.log().Warn("Cannot read the metering leader mark, keeping the last known state",
				zap.Bool("leader", g.leader), zap.Error(err))
		}
		g.failing = true
		return
	}
	g.failing = false
	now := g.now()
	switch {
	case st.Leader && !g.leader && st.Since.After(now):
		// NVCA starts the interval a little in the future after a previous leader vanished; take the lead once it has
		// passed (the interval still starts at since).
	case st.Leader && !g.leader:
		start := st.Since
		if start.IsZero() {
			start = now // no since: count from now, never backdate
		} else if g.process == UtilsProcess && g.started.After(start) {
			start = g.started
		}
		// lastEvent is the end of the last event this process sent once it has led: a grant it held before and gets
		// again must not bill that time twice. Only the first grant may start before it, at the mark's since.
		if g.led && g.im.lastEvent.After(start) {
			start = g.im.lastEvent
		}
		g.im.lastEvent = start
		g.leader, g.led, g.since = true, true, st.Since
		g.log().Info("This utils replica is the metering leader, sending infrastructure metering events",
			zap.Time("since", start))
	case st.Leader && g.leader && !st.Since.Equal(g.since) && !st.Since.After(now):
		// A new designation while this process still leads: it missed the until= of a handoff and was designated again.
		// The new interval starts at the new since. Time up to lastEvent was already sent and is not sent again; the gap
		// before since was led by another replica and is skipped.
		if st.Since.After(g.im.lastEvent) {
			g.im.lastEvent = st.Since
		}
		g.since = st.Since
		g.log().Info("This utils replica was designated the metering leader again", zap.Time("since", st.Since))
	case st.Leader && g.leader && !st.Since.Equal(g.since):
		// A new designation from a later time while this process still leads: it missed the until= of a handoff, and
		// another replica leads until since. Its own interval ended at an unknown time; stop without sending (a short
		// gap is accepted, counting time twice is not). The case above takes the lead again once since has passed.
		g.leader = false
		g.log().Info("This utils replica was designated the metering leader again from a later time, waiting for it",
			zap.Time("since", st.Since))
	case !st.Leader && g.leader:
		end := now
		if !st.Until.IsZero() && st.Until.Before(end) {
			end = st.Until
		}
		if end.After(g.im.lastEvent) {
			g.send(end) // close the interval this replica led
		}
		g.leader = false
		g.log().Info("This utils replica is no longer the metering leader, stopped sending infrastructure metering events",
			zap.Time("until", end))
	}
}

// send logs the metering event for the interval up to until. An encoding failure is already logged by logEventUntil.
func (g *leaderGate) send(until time.Time) {
	if err := g.im.logEventUntil(until); err != nil && !errors.Is(err, errEncodeEvent) {
		g.log().Error("Cannot send the infrastructure metering event", zap.Error(err))
	}
}

func (g *leaderGate) run(pollEvery time.Duration) {
	defer close(g.done)
	poller := time.NewTicker(pollEvery)
	defer poller.Stop()
	for {
		select {
		case <-g.im.ctx.Done():
			g.im.ticker.Stop()
			// Read the mark once more, best effort: a short-lived process (worker-init) can exit just after NVCA marked
			// it, and its interval since the mark's since would otherwise go unmetered. The file may not show the mark
			// yet, since the kubelet refreshes it only on its periodic sync.
			final, cancel := context.WithTimeout(context.Background(), finalCheckTimeout)
			g.poll(final)
			cancel()
			if g.leader {
				g.send(time.Now().UTC())
			}
			return
		case <-poller.C:
			g.poll(g.im.ctx)
		case <-g.im.ticker.C:
			if g.leader {
				g.send(time.Now().UTC())
			}
		}
	}
}

// FileLeaderCheck reads the mark from the downward API annotations file at path and reports the metering leader state
// of process. It uses only a local file: the replica needs no Kubernetes API access.
func FileLeaderCheck(path string, process ReplicaProcess, log *zap.Logger) LeaderCheck {
	var procStart time.Time
	if process == UtilsProcess {
		procStart = readProcessStart()
		if procStart.IsZero() {
			log.Error("Cannot read this process's start time: this HA utils replica will not send infrastructure " +
				"metering events")
		}
	}
	return func(context.Context) (LeaderState, error) {
		mark, err := ReadAnnotation(path, MeteringLeaderAnnotation)
		if err != nil {
			return LeaderState{}, fmt.Errorf("read the metering leader mark: %w", err)
		}
		return leaderStateOf(mark, process, procStart), nil
	}
}
