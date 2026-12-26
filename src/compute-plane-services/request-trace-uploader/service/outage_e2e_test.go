// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package service_test

import (
	"context"
	"encoding/base64"
	"errors"
	"math/rand/v2"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/backend"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/config"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/internal/diskguard"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/internal/retry"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/service"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/telemetry"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/uploadertest"
)

// bubbleListener is a health listener nothing connects to. Accept waits on a
// channel and not on the network, so the clock of a synctest bubble moves
// while Run serves health on it.
type bubbleListener struct {
	once   sync.Once
	closed chan struct{}
}

func newBubbleListener() *bubbleListener { return &bubbleListener{closed: make(chan struct{})} }

func (l *bubbleListener) Accept() (net.Conn, error) { <-l.closed; return nil, net.ErrClosed }
func (l *bubbleListener) Close() error              { l.once.Do(func() { close(l.closed) }); return nil }
func (l *bubbleListener) Addr() net.Addr            { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)} }

// downBackend writes every segment to two destinations and answers every
// create with create.
type downBackend struct {
	dualBackend
	create func(context.Context) (string, error)
}

func (b downBackend) Submit(ctx context.Context, _ backend.SubmitRequest) (string, error) {
	return b.create(ctx)
}

// refuseAuth refuses the credentials of a create.
func refuseAuth(context.Context) (string, error) {
	return "", &backend.Fault{Class: backend.ClassRetryable, Scope: backend.ScopeBackend, Reason: backend.ReasonAuth, Err: errors.New("refused")}
}

// neverAnswer holds a create until the uploader gives up on it.
func neverAnswer(ctx context.Context) (string, error) {
	<-ctx.Done()
	return "", ctx.Err()
}

// bulkySegment is a segment of about 100 KiB. Its members repeat one line
// that does not compress, so its transports and its journal entry are small
// beside it and what fills the spool is segments.
func bulkySegment() []byte {
	raw := make([]byte, 6<<10)
	_, _ = rand.NewChaCha8([32]byte{}).Read(raw)
	line := uploadertest.RequestPayload("r", 1, map[string]string{"x-filler": base64.StdEncoding.EncodeToString(raw)})
	segment := uploadertest.NewSegment()
	for range 16 {
		segment.Member(line)
	}
	return segment.Bytes()
}

// A backend that is down must never let the spool fill past its budget: for
// that the kubelet evicts the whole pod, with the frontend the uploader runs
// beside. The frontend keeps closing segments, so deletion has to go on for
// as long as the outage does, whatever the backend does with a create. The
// holds and retries are the production ones, on the bubble's clock.
func TestABackendOutageNeverFillsTheSpoolPastItsBudget(t *testing.T) {
	for _, tc := range []struct {
		name   string
		lanes  int
		create func(context.Context) (string, error)
	}{
		{"every create is refused", 1, refuseAuth},
		{"a create never returns", 1, neverAnswer},
		{"a create never returns in either of two lanes", 2, neverAnswer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { runOutage(t, tc.lanes, tc.create) })
		})
	}
}

func runOutage(t *testing.T, lanes int, create func(context.Context) (string, error)) {
	// The outage finds the spool 30% full, and what the frontend closes
	// would fill the rest in about 9 hours. That backlog makes the spool
	// cross its watermark while waiting batches are sent again, which is
	// when a pass that waits out holds runs longest.
	const (
		capacity = 80
		backlog  = 24
		every    = 10 * time.Minute
		outage   = 24 * time.Hour
	)
	spool := uploadertest.NewSpool(t, config.DefaultSegmentPrefix)
	segment := bulkySegment()
	spool.Roll(segment)
	_, size, err := diskguard.SpoolBudget(1, spool.Dir).Held()
	if err != nil {
		t.Fatal(err)
	}
	for range backlog {
		spool.Roll(segment)
	}
	client := downBackend{newDualBackend(false, ""), create}
	caps := client.Capabilities()
	caps.MaxBatchFiles = 4
	client.SetCapabilities(caps)
	metrics, err := telemetry.NewMemory("fake")
	if err != nil {
		t.Fatal(err)
	}
	cfg := loadEnv(t, spoolEnv(t, spool.Dir, map[string]string{
		config.EnvScanInterval:       "5m",
		config.EnvStatusInterval:     "5m",
		config.EnvSpoolCheckInterval: "5m",
		config.EnvDrainTimeout:       "1s",
	}))
	cfg.LaneConcurrency = lanes
	cfg.SpoolBudgetBytes = capacity * size
	uploader, err := service.NewUploader(cfg, client, service.Options{Metrics: metrics, Listener: newBubbleListener(), Volume: roomyVolume(spool.Dir)})
	if err != nil {
		t.Fatalf("NewUploader() error = %v", err)
	}
	startRun(t, uploader)

	reliefs, evicted := 0, 0.0
	for at := every; at <= outage; at += every {
		time.Sleep(every)
		spool.Roll(segment)
		budget, held, err := diskguard.SpoolBudget(cfg.SpoolBudgetBytes, spool.Dir).Held()
		if err != nil {
			t.Fatal(err)
		}
		if n, _ := metrics.Value(telemetry.SegmentsEvicted, nil); n > evicted {
			reliefs, evicted = reliefs+1, n
		}
		if held > budget {
			t.Fatalf("%v into the outage the spool holds %d%% of its budget after %d reliefs that evicted %v segments, want it kept under the budget", at, 100*held/budget, reliefs, evicted)
		}
	}
	if reliefs < 3 {
		t.Errorf("the spool was relieved %d times over the outage, want deletion to go on", reliefs)
	}
}

// A create can wait a long time for its turn when the create budget is low.
// An eviction that comes due meanwhile runs during that wait.
func TestAFullSpoolIsRelievedWhileACreateWaitsForItsBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		spool, _ := spoolWith(t, []string{uploadertest.RequestEnd("a", 1)})
		client := steppedBackend{dualBackend: newDualBackend(false, ""), entered: make(chan struct{}, 16), step: make(chan struct{})}
		close(client.step)
		metrics, err := telemetry.NewMemory("fake")
		if err != nil {
			t.Fatal(err)
		}
		volume := roomyVolume(spool.Dir)
		cfg := loadEnv(t, spoolEnv(t, spool.Dir, map[string]string{
			config.EnvCreatesPerMinute: "1",
			config.EnvDrainTimeout:     "1s",
		}))
		uploader, err := service.NewUploader(cfg, client, service.Options{Metrics: metrics, Listener: newBubbleListener(), Volume: volume})
		if err != nil {
			t.Fatalf("NewUploader() error = %v", err)
		}
		startRun(t, uploader)

		// The first destination takes the minute's one create, so the second
		// waits a minute. Two more segments close and the spool fills.
		time.Sleep(time.Second)
		for _, id := range []string{"b", "c"} {
			spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd(id, 2)).Bytes())
		}
		volume.total.Store(volume.segmentBytes() * 20 / 19)
		time.Sleep(3 * config.DefaultSpoolCheckInterval)
		if got := len(client.entered); got != 1 {
			t.Fatalf("creates = %d after half a minute, want the second still waiting", got)
		}
		if evicted, _ := metrics.Value(telemetry.SegmentsEvicted, nil); evicted == 0 {
			t.Error("segments_evicted = 0 on a full spool while a create waited for its budget")
		}
	})
}

// steppedBackend holds every create until the test lets one through.
type steppedBackend struct {
	dualBackend
	entered, step chan struct{}
}

func (b steppedBackend) Submit(ctx context.Context, request backend.SubmitRequest) (string, error) {
	b.entered <- struct{}{}
	select {
	case <-b.step:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	return b.dualBackend.Submit(ctx, request)
}

// An upload can last longer than the spool has room for, and it may never
// end. An eviction that comes due meanwhile runs beside it and leaves the
// segment that is being sent alone.
func TestAFullSpoolIsRelievedWhileAnUploadIsInFlight(t *testing.T) {
	spool, closed := spoolWith(t, []string{uploadertest.RequestEnd("a", 1)})
	client := steppedBackend{dualBackend: newDualBackend(false, ""), entered: make(chan struct{}, 16), step: make(chan struct{})}
	metrics, err := telemetry.NewMemory("fake")
	if err != nil {
		t.Fatal(err)
	}
	volume := roomyVolume(spool.Dir)
	listener, _ := listen(t)
	uploader := newUploader(t, spool, client, service.Options{Metrics: metrics, Listener: listener, Volume: volume}, map[string]string{
		config.EnvDrainTimeout: "1s",
	}, func(cfg *config.Config) {
		cfg.ScanInterval = 20 * time.Millisecond
		cfg.StatusInterval = 20 * time.Millisecond
		cfg.Spool.CheckInterval = 20 * time.Millisecond
	})
	startRun(t, uploader)
	letGo := sync.OnceFunc(func() { close(client.step) })
	t.Cleanup(letGo)

	awaitGate(client.entered)
	for _, id := range []string{"b", "c"} {
		spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd(id, 2)).Bytes())
	}
	volume.total.Store(volume.segmentBytes() * 20 / 19)
	waitFor(t, "an eviction while the upload is in flight", func() bool {
		evicted, _ := metrics.Value(telemetry.SegmentsEvicted, nil)
		return evicted > 0
	})
	if gone(closed[0]) {
		t.Fatal("the segment that is being sent was deleted")
	}

	letGo()
	waitFor(t, "the upload in flight to land and be cleaned up", func() bool { return gone(closed[0]) })
	for _, lane := range []backend.Destination{"primary", "secondary"} {
		if got := confirmedIn(client.Fake, lane); got == 0 {
			t.Errorf("%s confirmed nothing, want the segment that was being sent", lane)
		}
	}
}

// Preparing pauses for as long as a hold lasts once enough segments wait to
// be sent. Passes go on meanwhile, every few seconds, so the pause is logged
// when it starts and not on every pass.
func TestAPauseThatOutlastsManyPassesIsLoggedOnce(t *testing.T) {
	logs := captureLogs(t)
	// The first create takes one segment and 16 more wait, which leaves two
	// that are not prepared.
	var closed [][]string
	for i := range 19 {
		closed = append(closed, []string{uploadertest.RequestEnd(strconv.Itoa(i), uint64(i+1))})
	}
	spool, _ := spoolWith(t, closed...)
	faults := fastFaults()
	faults.Auth = retry.Backoff{Base: time.Hour, Max: time.Hour}
	uploader := newUploader(t, spool, downBackend{newDualBackend(false, ""), refuseAuth}, service.Options{Faults: faults}, nil)
	for range 5 {
		_ = uploader.Pass(context.Background())
	}
	if got := strings.Count(logs.String(), "preparing paused"); got != 1 {
		t.Errorf("the pause was logged %d times over 5 passes, want once", got)
	}
}
