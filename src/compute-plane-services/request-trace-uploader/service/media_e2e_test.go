// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package service_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/backend/backendtest"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/config"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/journal"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/record"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/service"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/telemetry"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/transform"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/transform/jsonvalue"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/transform/redact"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/uploadertest"
)

// mediaPNG is a PNG header padded past the size redaction looks at.
var mediaPNG = append([]byte("\x89PNG\r\n\x1a\n"), make([]byte, 2048)...)

var mediaURL = "data:image/png;base64," + base64.StdEncoding.EncodeToString(mediaPNG)

func mediaLine(requestID string) string {
	return `{"schema":"` + record.Schema + `","event_type":"request_payload","event_time_unix_ms":2,"payload":{"request_id":"` + requestID + `",` +
		`"endpoint":"openai.chat_completion","model":"test-model","request":{"messages":[{"role":"user","content":[` +
		`{"type":"text","text":"what is it"},{"type":"image_url","image_url":{"url":"` + mediaURL + `"}}]}]},"payload_complete":true}}`
}

// heldDecider holds every record until it is released. Once released, or
// while draining, it decides: the image is covered only once released.
type heldDecider struct {
	released atomic.Bool
	// done counts Done calls for the held record.
	done atomic.Int32
	// onVerify, when set, runs when the held record is verified.
	onVerify func()
	mu       sync.Mutex
	draining []bool
}

func (d *heldDecider) Decide(record *jsonvalue.Value, draining bool) transform.MediaDecision {
	held := false
	if id, ok := record.Get("payload").Get("request_id").String(); ok && id == "held" {
		held = true
	}
	d.mu.Lock()
	d.draining = append(d.draining, draining)
	d.mu.Unlock()
	return transform.MediaDecision{Verify: func() redact.Coverage {
		if held && d.onVerify != nil {
			d.onVerify()
		}
		switch {
		case d.released.Load():
			sum := sha256.Sum256(mediaPNG)
			return redact.Coverage{Covered: map[string]string{hex.EncodeToString(sum[:]): "image"}, KeptReason: "screened"}
		case draining:
			return redact.Coverage{}
		}
		return redact.Coverage{Hold: true, HoldFor: time.Minute}
	}, Done: func() {
		if held {
			d.done.Add(1)
		}
	}}
}

func (d *heldDecider) calls() []bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]bool(nil), d.draining...)
}

// decisionLog sums the media decisions of every prepared segment.
type decisionLog struct {
	mu  sync.Mutex
	sum map[redact.Decision]int
}

func (l *decisionLog) add(decisions map[redact.Decision]int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.sum == nil {
		l.sum = map[redact.Decision]int{}
	}
	for d, n := range decisions {
		l.sum[d] += n
	}
}

func (l *decisionLog) total() map[redact.Decision]int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return maps.Clone(l.sum)
}

func mediaOptions(decider transform.MediaDecider) *transform.MediaConfig {
	return &transform.MediaConfig{
		Decider:        decider,
		Policy:         "test",
		Keep:           true,
		Modalities:     []string{"image"},
		MaxRecordBytes: 1 << 20,
	}
}

func exportedWith(lines []string, part string) int {
	n := 0
	for _, line := range lines {
		if strings.Contains(line, part) {
			n++
		}
	}
	return n
}

// A segment whose media decision is not ready is skipped without failing
// the pass, the segments after it are still exported, and it is exported
// with its media kept once the decision is ready.
func TestAHeldSegmentIsSkippedAndExportedOnceItsMediaIsDecided(t *testing.T) {
	spool, closed := spoolWith(t,
		[]string{mediaLine("held")},
		[]string{uploadertest.RequestEnd("after", 3)},
	)
	decider := &heldDecider{}
	exporter := newCapture(t, backendtest.NewFake())
	metrics := newMetrics(t)
	decisions := &decisionLog{}
	uploader := newUploader(t, spool, exporter, service.Options{Metrics: metrics, Extension: service.Extension{Media: mediaOptions(decider), MediaDecisions: decisions.add}}, nil)

	if err := uploader.Pass(context.Background()); err != nil {
		t.Fatalf("Pass() with a held segment error = %v, want nil", err)
	}
	if gone(closed[0]) {
		t.Fatal("held segment deleted, want it kept on the spool")
	}
	if !gone(closed[1]) || exportedWith(exporter.exported(), `"after"`) != 1 {
		t.Fatalf("segment after the held one not exported; exported = %q", exporter.exported())
	}
	if got, _ := metrics.Value(telemetry.SegmentsHeld, nil); got != 1 {
		t.Fatalf("segments_held = %v, want 1", got)
	}
	if got := decisions.total(); len(got) != 0 {
		t.Fatalf("decisions of a held segment = %v, want none", got)
	}
	if got := decider.done.Load(); got != 0 {
		t.Fatalf("Done ran %d times for a held pass, want none", got)
	}

	decider.released.Store(true)
	if err := uploader.Pass(context.Background()); err != nil {
		t.Fatalf("Pass() after release error = %v", err)
	}
	if !gone(closed[0]) {
		t.Fatal("held segment still on the spool after its decision was ready")
	}
	if got := exportedWith(exporter.exported(), mediaURL); got != 1 {
		t.Fatalf("exported %d records with the image kept, want 1", got)
	}
	want := map[redact.Decision]int{{Outcome: redact.OutcomeKept, Modality: "image", Reason: "screened"}: 1}
	if got := decisions.total(); !maps.Equal(got, want) {
		t.Fatalf("decisions = %v, want %v", got, want)
	}
	if got := decider.done.Load(); got != 1 {
		t.Fatalf("Done ran %d times once the segment was prepared, want 1", got)
	}
	for _, draining := range decider.calls() {
		if draining {
			t.Fatal("decider told it was draining during a normal pass")
		}
	}
}

// The drain's final intake tells the decider it is draining, so a decision
// that would hold is made at once and the segment is exported.
func TestTheDrainDecidesMediaWithoutHolding(t *testing.T) {
	spool, closed := spoolWith(t, []string{mediaLine("held")})
	decider := &heldDecider{}
	exporter := newCapture(t, backendtest.NewFake())
	listener, _ := listen(t)
	uploader := newUploader(t, spool, exporter, service.Options{Listener: listener, Extension: service.Extension{Media: mediaOptions(decider)}}, map[string]string{
		config.EnvScanInterval:   "1h",
		config.EnvStatusInterval: "1h",
		config.EnvDrainTimeout:   "10s",
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	exited := make(chan struct{})
	go func() { defer close(exited); done <- uploader.Run(ctx) }()
	// Stop Run and wait for it even when the test fails before it does.
	t.Cleanup(func() { cancel(); <-exited })
	waitFor(t, "the first decision", func() bool { return len(decider.calls()) > 0 })
	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v", err)
	}

	calls := decider.calls()
	if !calls[len(calls)-1] {
		t.Fatalf("draining per decision = %v, want the last one draining", calls)
	}
	if !gone(closed[0]) {
		t.Fatal("held segment left on the spool after the drain")
	}
	lines := exporter.exported()
	if exportedWith(lines, mediaURL) != 0 || exportedWith(lines, `"multimodal_redacted_parts":1`) != 1 {
		t.Fatalf("exported = %q, want the image redacted", lines)
	}
}

// A held segment is not being prepared, so the disk guard may evict it like
// any other segment waiting to be read.
func TestAHeldSegmentCanBeEvictedAboveTheHighWatermark(t *testing.T) {
	spool, closed := spoolWith(t,
		[]string{mediaLine("held")},
		[]string{uploadertest.RequestEnd("after", 3)},
	)
	volume := roomyVolume(spool.Dir)
	metrics, err := telemetry.NewMemory("fake")
	if err != nil {
		t.Fatal(err)
	}
	uploader := newUploader(t, spool, backendtest.NewFake(), service.Options{Metrics: metrics, Volume: volume, Extension: service.Extension{Media: mediaOptions(&heldDecider{})}}, nil)
	if err := uploader.Pass(context.Background()); err != nil {
		t.Fatalf("Pass() with a held segment error = %v, want nil", err)
	}
	if gone(closed[0]) || !gone(closed[1]) {
		t.Fatalf("after the first pass: held gone = %v, next gone = %v; want the held one kept and the next exported", gone(closed[0]), gone(closed[1]))
	}

	// The spool now fills 95% of the volume, above the high watermark.
	volume.total.Store(volume.segmentBytes() * 20 / 19)
	_ = uploader.Pass(context.Background())

	if !gone(closed[0]) {
		t.Fatal("held segment kept above the high watermark, want it evicted")
	}
	if got, _ := metrics.Value(telemetry.SegmentsEvicted, nil); got != 1 {
		t.Fatalf("segments_evicted = %v, want 1", got)
	}
}

// Done runs only once the journal records the segment: a journal write that
// fails leaves the record uncounted, and the retry that records it counts it
// once.
func TestDoneWaitsUntilTheJournalRecordsThePreparedSegment(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores file permissions")
	}
	spool, closed := spoolWith(t, []string{mediaLine("held")})
	segments := filepath.Join(spool.Dir, "request-trace-uploader-state", "segments")
	decider := &heldDecider{}
	decider.released.Store(true)
	var broken atomic.Bool
	decider.onVerify = func() {
		if broken.CompareAndSwap(false, true) {
			if err := os.Chmod(segments, 0o500); err != nil {
				t.Error(err)
			}
		}
	}
	t.Cleanup(func() { _ = os.Chmod(segments, 0o700) })
	var reported atomic.Int64
	uploader := newUploader(t, spool, newCapture(t, backendtest.NewFake()), service.Options{Extension: service.Extension{
		Media:          mediaOptions(decider),
		MediaDecisions: func(map[redact.Decision]int) { reported.Add(1) },
	}}, nil)

	_ = uploader.Pass(context.Background())
	if !broken.Load() {
		t.Fatal("the record was never verified")
	}
	if got := decider.done.Load(); got != 0 {
		t.Fatalf("Done ran %d times though the journal did not record the segment, want none", got)
	}
	if got := reported.Load(); got != 0 {
		t.Fatalf("decisions reported %d times though the journal did not record the segment, want none", got)
	}
	if err := os.Chmod(segments, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := uploader.Pass(context.Background()); err != nil {
		t.Fatalf("Pass() after the journal recovered error = %v", err)
	}
	if !gone(closed[0]) {
		t.Fatal("segment still on the spool after the retry")
	}
	if got := decider.done.Load(); got != 1 {
		t.Fatalf("Done ran %d times after the retry, want 1", got)
	}
	if got := reported.Load(); got != 1 {
		t.Fatalf("decisions reported %d times after the retry, want 1", got)
	}
}

// A segment quarantined after its records were decided exports nothing, so
// Done never runs for them.
func TestDoneDoesNotRunForAQuarantinedSegment(t *testing.T) {
	damaged := uploadertest.NewSegment().Member(uploadertest.RequestEnd("tail", 3)).Bytes()
	damaged[len(damaged)-8] ^= 0xff // the member's CRC-32
	spool := uploadertest.NewSpool(t, config.DefaultSegmentPrefix)
	closed := spool.Roll(append(uploadertest.NewSegment().Member(mediaLine("held")).Bytes(), damaged...))
	spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("active", 1)).Bytes())
	decider := &heldDecider{}
	decider.released.Store(true)
	var reported atomic.Int64
	uploader := newUploader(t, spool, newCapture(t, backendtest.NewFake()), service.Options{Extension: service.Extension{
		Media:          mediaOptions(decider),
		MediaDecisions: func(map[redact.Decision]int) { reported.Add(1) },
	}}, nil)

	_ = uploader.Pass(context.Background())
	if err := uploader.Close(); err != nil {
		t.Fatal(err)
	}
	if state := journalStates(t, spool)[filepath.Base(closed)]; state != journal.StateQuarantined {
		t.Fatalf("state = %q, want quarantined", state)
	}
	if got := decider.done.Load(); got != 0 {
		t.Fatalf("Done ran %d times for a quarantined segment, want none", got)
	}
	if got := reported.Load(); got != 0 {
		t.Fatalf("decisions reported %d times for a quarantined segment, want none", got)
	}
}
