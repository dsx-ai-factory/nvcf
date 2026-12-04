// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package journalfs

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/journal"
)

// preparedSegments discovers and prepares n segments for the fake backend.
func preparedSegments(t *testing.T, h *harness, store *Store, n int, destinations ...string) ([]string, []map[string]journal.Transport) {
	t.Helper()
	ids := make([]string, 0, n)
	transports := make([]map[string]journal.Transport, 0, n)
	for i := 1; i <= n; i++ {
		id := discover(t, store, h.writeSegment(i, "segment "+itoa(i)))
		transports = append(transports, prepare(t, store, id, "fake", destinations...))
		ids = append(ids, id)
	}
	return ids, transports
}

func batchFor(id, destination string, ids []string, transports []map[string]journal.Transport) journal.Batch {
	b := journal.Batch{ID: id, Backend: "fake", Destination: destination}
	for i, segID := range ids {
		tr := transports[i][destination]
		b.Members = append(b.Members, journal.Member{SegmentID: segID, Path: tr.Path, SHA256: tr.SHA256, Bytes: tr.Bytes, Rows: tr.Rows})
	}
	return b
}

func createBatch(t *testing.T, store *Store, b journal.Batch) {
	t.Helper()
	if err := store.CreateBatch(b); err != nil {
		t.Fatalf("CreateBatch: %v", err)
	}
}

func mustBatch(t *testing.T, store *Store, id string, want journal.State) journal.Batch {
	t.Helper()
	b, ok := store.Batch(id)
	if !ok {
		t.Fatalf("batch %s missing", id)
	}
	if b.State != want {
		t.Fatalf("batch %s state = %s, want %s", id, b.State, want)
	}
	return b
}

func TestCreateBatchWritesBatchBeforeMembers(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 2, "primary")

	var order []string
	store.hooks.beforeRename = func(file string) error {
		order = append(order, file)
		return nil
	}
	createBatch(t, store, batchFor("b1", "primary", ids, transports))

	if len(order) != 3 || order[0] != "b1.json" {
		t.Fatalf("write order = %v, want the batch file first, then 2 members", order)
	}
	store = h.restart(store)
	b := mustBatch(t, store, "b1", journal.StateSubmitting)
	if b.Backend != "fake" || b.Destination != "primary" || len(b.Members) != 2 || b.Receipt != nil || b.Attempts != 1 {
		t.Fatalf("batch = %+v, want 2 members, no receipt, attempt 1", b)
	}
	if b.Members[0].Path != transports[0]["primary"].Path || b.Members[0].SHA256 != transports[0]["primary"].SHA256 {
		t.Fatalf("member = %+v, want the transport path and sha256", b.Members[0])
	}
	for _, id := range ids {
		seg := mustState(t, store, id, journal.StateSubmitting)
		if dest := seg.Destinations["primary"]; dest.BatchID != "b1" || dest.State != journal.StateSubmitting {
			t.Fatalf("member destination = %+v, want it to point to b1", dest)
		}
	}
}

func TestCreateBatchRejectsInvalidBatches(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 2, "primary")
	discovered := discover(t, store, h.writeSegment(9, "not prepared"))
	createBatch(t, store, batchFor("taken", "primary", ids[1:], transports[1:]))

	cases := []struct {
		name  string
		batch journal.Batch
	}{
		{"no members", journal.Batch{ID: "b2", Backend: "fake", Destination: "primary"}},
		{"bad id", batchFor("../b2", "primary", ids[:1], transports[:1])},
		{"duplicate id", batchFor("taken", "primary", ids[:1], transports[:1])},
		{"member not prepared", journal.Batch{ID: "b2", Backend: "fake", Destination: "primary",
			Members: []journal.Member{{SegmentID: discovered, Path: "x"}}}},
		{"member already in a batch", batchFor("b2", "primary", ids[1:], transports[1:])},
		{"unknown destination", batchFor("b2", "legacy", ids[:1], []map[string]journal.Transport{{"legacy": transports[0]["primary"]}})},
		{"other backend", func() journal.Batch {
			b := batchFor("b2", "primary", ids[:1], transports[:1])
			b.Backend = "other"
			return b
		}()},
		{"path does not match the transport", func() journal.Batch {
			b := batchFor("b2", "primary", ids[:1], transports[:1])
			b.Members[0].Path = "/elsewhere"
			return b
		}()},
		{"member listed twice", func() journal.Batch {
			b := batchFor("b2", "primary", ids[:1], transports[:1])
			b.Members = append(b.Members, b.Members[0])
			return b
		}()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := store.CreateBatch(tc.batch); err == nil {
				t.Fatalf("CreateBatch accepted %s", tc.name)
			}
		})
	}
	if exists(filepath.Join(h.cfg.StateDir, "batches", "b2.json")) {
		t.Fatal("a rejected batch was written")
	}
	mustState(t, store, ids[0], journal.StatePrepared)
}

func TestReceiptIsWrittenOnceIntoTheBatch(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 2, "primary")
	createBatch(t, store, batchFor("b1", "primary", ids, transports))

	receipt := journal.Receipt{Backend: "fake", ID: "job-1"}
	if err := store.SetReceipt("b1", receipt); err != nil {
		t.Fatalf("SetReceipt: %v", err)
	}
	if err := store.SetReceipt("b1", receipt); err != nil {
		t.Fatalf("SetReceipt with the same id is not idempotent: %v", err)
	}
	if err := store.SetReceipt("b1", journal.Receipt{Backend: "fake", ID: "job-2"}); !errors.Is(err, journal.ErrReceiptExists) {
		t.Fatalf("SetReceipt with another id error = %v, want ErrReceiptExists", err)
	}
	if err := store.SetReceipt("b1", journal.Receipt{Backend: "other", ID: "job-1"}); err == nil {
		t.Fatal("SetReceipt accepted a receipt from another backend")
	}

	store = h.restart(store)
	b := mustBatch(t, store, "b1", journal.StateSubmitted)
	if b.Receipt == nil || b.Receipt.ID != "job-1" || b.Receipt.Backend != "fake" || b.SubmittedAt.IsZero() {
		t.Fatalf("batch receipt = %+v, want job-1 from fake with a submit time", b.Receipt)
	}
	for _, id := range ids {
		raw, err := os.ReadFile(filepath.Join(h.cfg.StateDir, "segments", segmentName(indexOf(ids, id)+1)+"."+id+".json"))
		if err != nil {
			t.Fatalf("read member: %v", err)
		}
		if strings.Contains(string(raw), "job-1") {
			t.Fatal("a member entry holds the receipt; it belongs to the batch only")
		}
	}
}

func TestBatchRetryAndAmbiguityFollowTheStateMachine(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 1, "primary")
	createBatch(t, store, batchFor("b1", "primary", ids, transports))

	next := h.clock.Now().Add(time.Minute)
	if err := store.RetryBatch("b1", next, "backend_transient"); err != nil {
		t.Fatalf("RetryBatch: %v", err)
	}
	b := mustBatch(t, store, "b1", journal.StateRetryWait)
	if !b.NextRetryAt.Equal(next) || b.LastErrorClass != "backend_transient" {
		t.Fatalf("retry state = %+v, want next %s and the error class", b, next)
	}
	if err := store.ResumeBatch("b1"); err != nil {
		t.Fatalf("ResumeBatch: %v", err)
	}
	if b = mustBatch(t, store, "b1", journal.StateSubmitting); b.Attempts != 2 {
		t.Fatalf("attempts = %d, want 2", b.Attempts)
	}
	if err := store.MarkBatchAmbiguous("b1", "timeout"); err != nil {
		t.Fatalf("MarkBatchAmbiguous: %v", err)
	}
	if err := store.ResumeBatch("b1"); err != nil {
		t.Fatalf("ResumeBatch from Ambiguous: %v", err)
	}
	if err := store.SetReceipt("b1", journal.Receipt{Backend: "fake", ID: "job-1"}); err != nil {
		t.Fatalf("SetReceipt: %v", err)
	}
	if err := store.MarkBatchAmbiguous("b1", "temp_upload_failed"); err != nil {
		t.Fatalf("MarkBatchAmbiguous with a receipt: %v", err)
	}
	if err := store.ResumeBatch("b1"); !errors.Is(err, journal.ErrReceiptExists) {
		t.Fatalf("ResumeBatch with a receipt error = %v, want ErrReceiptExists: resubmit is a new batch", err)
	}
	// The receipt is polled after a restart; a late SUCCESS confirms it.
	if err := store.ConfirmBatch("b1"); err != nil {
		t.Fatalf("ConfirmBatch of an ambiguous batch with a receipt: %v", err)
	}
	mustState(t, store, ids[0], journal.StateConfirmed)
}

func TestABatchRemembersASubmitThatMayHaveLanded(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 1, "primary")
	createBatch(t, store, batchFor("b1", "primary", ids, transports))

	if err := store.RetryBatch("b1", h.clock.Now(), "backend_transient"); err != nil {
		t.Fatalf("RetryBatch: %v", err)
	}
	if b := mustBatch(t, store, "b1", journal.StateRetryWait); b.MayHaveLanded {
		t.Fatal("a refused batch is marked as possibly landed")
	}
	if err := store.ResumeBatch("b1"); err != nil {
		t.Fatalf("ResumeBatch: %v", err)
	}
	if err := store.MarkBatchAmbiguous("b1", "timeout"); err != nil {
		t.Fatalf("MarkBatchAmbiguous: %v", err)
	}
	if err := store.RetryBatch("b1", h.clock.Now(), "backend_transient"); err != nil {
		t.Fatalf("RetryBatch from Ambiguous: %v", err)
	}
	if b := mustBatch(t, h.restart(store), "b1", journal.StateRetryWait); !b.MayHaveLanded {
		t.Fatal("a batch whose submit may have landed lost that mark after a restart")
	}
}

func TestRetryBatchRefusesABatchWithAReceipt(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 1, "primary")
	createBatch(t, store, batchFor("b1", "primary", ids, transports))
	if err := store.MarkBatchAmbiguous("b1", "timeout"); err != nil {
		t.Fatalf("MarkBatchAmbiguous: %v", err)
	}
	if err := store.RetryBatch("b1", h.clock.Now(), "retained"); err != nil {
		t.Fatalf("RetryBatch of an ambiguous batch with no receipt: %v", err)
	}
	if err := store.ResumeBatch("b1"); err != nil {
		t.Fatalf("ResumeBatch: %v", err)
	}
	if err := store.SetReceipt("b1", journal.Receipt{Backend: "fake", ID: "job-1"}); err != nil {
		t.Fatalf("SetReceipt: %v", err)
	}
	if err := store.MarkBatchAmbiguous("b1", "job_ambiguous"); err != nil {
		t.Fatalf("MarkBatchAmbiguous with a receipt: %v", err)
	}
	if err := store.RetryBatch("b1", h.clock.Now(), "retained"); !errors.Is(err, journal.ErrReceiptExists) {
		t.Fatalf("RetryBatch with a receipt error = %v, want ErrReceiptExists: a known job is polled", err)
	}
}

func TestConfirmBatchNeedsAReceipt(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 1, "primary")
	createBatch(t, store, batchFor("b1", "primary", ids, transports))
	if err := store.MarkBatchAmbiguous("b1", "timeout"); err != nil {
		t.Fatalf("MarkBatchAmbiguous: %v", err)
	}
	if err := store.ConfirmBatch("b1"); !errors.Is(err, journal.ErrInvalidTransition) {
		t.Fatalf("ConfirmBatch with no receipt error = %v, want ErrInvalidTransition", err)
	}
}

func TestConfirmBatchConfirmsEveryMember(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 3, "primary")
	createBatch(t, store, batchFor("b1", "primary", ids, transports))
	if err := store.SetReceipt("b1", journal.Receipt{Backend: "fake", ID: "job-1"}); err != nil {
		t.Fatalf("SetReceipt: %v", err)
	}
	if err := store.MarkBatchStranded("b1"); err != nil {
		t.Fatalf("MarkBatchStranded: %v", err)
	}
	// A late SUCCESS on a stranded batch still confirms it.
	if err := store.ConfirmBatch("b1"); err != nil {
		t.Fatalf("ConfirmBatch: %v", err)
	}

	store = h.restart(store)
	mustBatch(t, store, "b1", journal.StateConfirmed)
	for _, id := range ids {
		seg := mustState(t, store, id, journal.StateConfirmed)
		if seg.ConfirmedAt.IsZero() || seg.Destinations["primary"].State != journal.StateConfirmed {
			t.Fatalf("member = %+v, want confirmed with a time", seg)
		}
	}
}

func TestSettleBatchesDoesNotRewriteADestinationAlreadySettled(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 1, "primary", "secondary")
	createBatch(t, store, batchFor("b1", "primary", ids, transports))
	createBatch(t, store, batchFor("b2", "secondary", ids, transports))
	if err := store.SetReceipt("b1", journal.Receipt{Backend: "fake", ID: "job-1"}); err != nil {
		t.Fatalf("SetReceipt: %v", err)
	}
	if err := store.ConfirmBatch("b1"); err != nil {
		t.Fatalf("ConfirmBatch: %v", err)
	}
	// The segment stays in flight while its other destination is pending.
	before := mustState(t, store, ids[0], journal.StateSubmitting).UpdatedAt

	h.clock.Advance(time.Minute)
	if err := store.SettleBatches(); err != nil {
		t.Fatalf("SettleBatches: %v", err)
	}
	if after := mustState(t, store, ids[0], journal.StateSubmitting).UpdatedAt; !after.Equal(before) {
		t.Fatalf("segment rewritten at %s, want no write for a destination already settled", after)
	}
}

func TestSegmentConfirmedOnlyWhenEveryDestinationIsConfirmed(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 1, "primary", "legacy")
	createBatch(t, store, batchFor("p1", "primary", ids, transports))
	createBatch(t, store, batchFor("l1", "legacy", ids, transports))
	for _, id := range []string{"p1", "l1"} {
		if err := store.SetReceipt(id, journal.Receipt{Backend: "fake", ID: "job-" + id}); err != nil {
			t.Fatalf("SetReceipt: %v", err)
		}
	}

	if err := store.ConfirmBatch("p1"); err != nil {
		t.Fatalf("ConfirmBatch: %v", err)
	}
	mustState(t, store, ids[0], journal.StateSubmitting)
	if err := store.ConfirmBatch("l1"); err != nil {
		t.Fatalf("ConfirmBatch: %v", err)
	}
	mustState(t, store, ids[0], journal.StateConfirmed)
}

func TestReleaseBatchReturnsMembersToPrepared(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 2, "primary")
	createBatch(t, store, batchFor("b1", "primary", ids, transports))
	if err := store.SetReceipt("b1", journal.Receipt{Backend: "fake", ID: "job-1"}); err != nil {
		t.Fatalf("SetReceipt: %v", err)
	}
	if err := store.Quarantine(ids[1], "ingestion_failed"); err != nil {
		t.Fatalf("Quarantine: %v", err)
	}

	if err := store.ReleaseBatch("b1"); err != nil {
		t.Fatalf("ReleaseBatch: %v", err)
	}
	store = h.restart(store)
	mustBatch(t, store, "b1", journal.StateReleased)
	seg := mustState(t, store, ids[0], journal.StatePrepared)
	if dest := seg.Destinations["primary"]; dest.BatchID != "" || dest.State != journal.StatePrepared {
		t.Fatalf("released member destination = %+v, want prepared with no batch", dest)
	}
	mustState(t, store, ids[1], journal.StateQuarantined)
	// The member can be batched again, alone.
	createBatch(t, store, batchFor("solo1", "primary", ids[:1], transports[:1]))
}

func indexOf(list []string, item string) int {
	for i, v := range list {
		if v == item {
			return i
		}
	}
	return -1
}

func TestReprepareResetsOnlyAnUnbatchedPreparedSegment(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 2, "primary")
	createBatch(t, store, batchFor("b1", "primary", ids[1:], transports[1:]))

	if err := store.Reprepare(ids[0]); err != nil {
		t.Fatalf("Reprepare of an unbatched segment: %v", err)
	}
	seg := mustState(t, store, ids[0], journal.StateDiscovered)
	if len(seg.Destinations) != 0 {
		t.Fatalf("destinations = %v, want the transports dropped", seg.Destinations)
	}
	if _, err := os.Stat(transports[0]["primary"].Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("transport stat = %v, want it removed", err)
	}
	if err := store.Reprepare(ids[1]); !errors.Is(err, journal.ErrInvalidTransition) {
		t.Fatalf("Reprepare of a batched segment error = %v, want ErrInvalidTransition", err)
	}
	mustState(t, store, ids[1], journal.StateSubmitting)
}

// A confirmed destination's batch is finished, so the segment can be
// prepared again as a whole, for example after a record policy change.
func TestRepreparePreparesAgainASegmentWithAConfirmedDestination(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 1, "primary", "secondary")
	createBatch(t, store, batchFor("b1", "primary", ids, transports))
	if err := store.SetReceipt("b1", journal.Receipt{Backend: "fake", ID: "job-1"}); err != nil {
		t.Fatalf("SetReceipt: %v", err)
	}
	if err := store.ConfirmBatch("b1"); err != nil {
		t.Fatalf("ConfirmBatch: %v", err)
	}
	mustState(t, store, ids[0], journal.StatePrepared)

	if err := store.Reprepare(ids[0]); err != nil {
		t.Fatalf("Reprepare with a confirmed destination: %v", err)
	}
	seg := mustState(t, store, ids[0], journal.StateDiscovered)
	if len(seg.Destinations) != 0 {
		t.Fatalf("destinations = %v, want the transports dropped", seg.Destinations)
	}
	for _, lane := range []string{"primary", "secondary"} {
		if _, err := os.Stat(transports[0][lane].Path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s transport stat = %v, want it removed", lane, err)
		}
	}
}

func TestReleaseForResendCountsTheResendOnEveryMember(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 2, "primary")
	createBatch(t, store, batchFor("b1", "primary", ids, transports))
	if err := store.SetReceipt("b1", journal.Receipt{Backend: "fake", ID: "job-1"}); err != nil {
		t.Fatalf("SetReceipt: %v", err)
	}

	if err := store.ReleaseForResend("b1"); err != nil {
		t.Fatalf("ReleaseForResend: %v", err)
	}
	store = h.restart(store)
	mustBatch(t, store, "b1", journal.StateReleased)
	for _, id := range ids {
		seg := mustState(t, store, id, journal.StatePrepared)
		if dest := seg.Destinations["primary"]; dest.BatchID != "" || seg.UnconfirmedResends != 1 {
			t.Fatalf("member = %+v, destination %+v, want released with one counted resend", seg, dest)
		}
	}
}

// A resend counts for the destination it was for, so another destination's
// work, sent once, still gets its one resend. The segment-wide count is
// still written, so an older version that reads only it, and drops the
// per-destination counts when it rewrites the record, still treats the
// work as sent again.
func TestAResendIsCountedForItsDestinationOnly(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 1, "primary", "secondary")
	createBatch(t, store, batchFor("b1", "primary", ids, transports))
	if err := store.SetReceipt("b1", journal.Receipt{Backend: "fake", ID: "job-1"}); err != nil {
		t.Fatalf("SetReceipt: %v", err)
	}

	if err := store.ReleaseForResend("b1"); err != nil {
		t.Fatalf("ReleaseForResend: %v", err)
	}
	store = h.restart(store)
	seg, _ := store.Segment(ids[0])
	if got := seg.ResendsTo("primary"); got != 1 {
		t.Fatalf("primary resends = %d, want 1", got)
	}
	if got := seg.ResendsTo("secondary"); got != 0 {
		t.Fatalf("secondary resends = %d, want none: only the primary job was sent again", got)
	}

	// An older version reads only the segment-wide count and drops the
	// per-destination counts when it rewrites the record.
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	h.rewrite(h.segmentFile(seg.Name, seg.ID), func(record map[string]any) {
		if got, _ := record["unconfirmed_resends"].(float64); got != 1 {
			t.Errorf("segment-wide count = %v, want 1 for an older version to read", record["unconfirmed_resends"])
		}
		delete(record, "destination_resends")
		// The older version also sent the work again once more.
		record["unconfirmed_resends"] = 2
	})
	store = h.open()
	seg, _ = store.Segment(ids[0])
	for _, lane := range []string{"primary", "secondary"} {
		if got := seg.ResendsTo(lane); got != 2 {
			t.Fatalf("%s resends = %d after an older version rewrote the record, want 2 for every destination", lane, got)
		}
	}
}

func TestTheResendCountSurvivesPreparingTheSegmentAgain(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 1, "primary", "secondary")
	createBatch(t, store, batchFor("b1", "primary", ids, transports))
	if err := store.SetReceipt("b1", journal.Receipt{Backend: "fake", ID: "job-1"}); err != nil {
		t.Fatalf("SetReceipt: %v", err)
	}
	if err := store.ReleaseForResend("b1"); err != nil {
		t.Fatalf("ReleaseForResend: %v", err)
	}

	// A changed record policy prepares the released segment again, which
	// rebuilds its destinations.
	if err := store.Reprepare(ids[0]); err != nil {
		t.Fatalf("Reprepare: %v", err)
	}
	prepare(t, store, ids[0], "fake", "primary", "secondary")
	store = h.restart(store)
	seg, _ := store.Segment(ids[0])
	if seg.UnconfirmedResends != 1 || seg.ResendsTo("primary") != 1 || seg.ResendsTo("secondary") != 0 {
		t.Fatalf("resends = %d, primary %d, secondary %d after preparing again, want the one primary resend kept", seg.UnconfirmedResends, seg.ResendsTo("primary"), seg.ResendsTo("secondary"))
	}
}

// releasesForResend are the two releases that count a resend: the
// automatic one of a job past the pending limit or failed in a way that may
// have landed, and an operator's release of a stranded job.
var releasesForResend = []struct {
	name    string
	from    journal.State
	release func(*Store, string) error
}{
	{"resend", journal.StateSubmitted, (*Store).ReleaseForResend},
	{"operator release", journal.StateStranded, (*Store).ReleaseStranded},
}

// submittedForResend creates batch b1 over n segments for primary, with a
// receipt, in the state the release starts from.
func submittedForResend(t *testing.T, h *harness, store *Store, n int, from journal.State) ([]string, []map[string]journal.Transport) {
	t.Helper()
	ids, transports := preparedSegments(t, h, store, n, "primary", "secondary")
	createBatch(t, store, batchFor("b1", "primary", ids, transports))
	if err := store.SetReceipt("b1", journal.Receipt{Backend: "fake", ID: "job-1"}); err != nil {
		t.Fatalf("SetReceipt: %v", err)
	}
	if from == journal.StateStranded {
		if err := store.MarkBatchStranded("b1"); err != nil {
			t.Fatalf("MarkBatchStranded: %v", err)
		}
	}
	return ids, transports
}

// A stop before the release of a resend is written leaves no resend
// counted, so the job is sent again later instead of being kept for an
// operator as work already sent again.
func TestAStopBeforeAResendIsReleasedCountsNoResend(t *testing.T) {
	for _, tc := range releasesForResend {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			store := h.open()
			ids, _ := submittedForResend(t, h, store, 2, tc.from)
			store.hooks.beforeRename = func(file string) error {
				if file == batchFileName("b1") {
					return errCrash
				}
				return nil
			}
			if err := tc.release(store, "b1"); err == nil {
				t.Fatal("release hid the failed batch write")
			}

			store = h.restart(store)
			if err := store.SettleBatches(); err != nil {
				t.Fatalf("SettleBatches: %v", err)
			}
			mustBatch(t, store, "b1", tc.from)
			for _, id := range ids {
				seg, _ := store.Segment(id)
				if got := seg.ResendsTo("primary"); got != 0 {
					t.Fatalf("primary resends = %d with the release not written, want none", got)
				}
			}
			if err := tc.release(store, "b1"); err != nil {
				t.Fatalf("release after restart: %v", err)
			}
			for _, id := range ids {
				seg, _ := store.Segment(id)
				if got := seg.ResendsTo("primary"); got != 1 {
					t.Fatalf("primary resends = %d after the release, want 1", got)
				}
			}
		})
	}
}

// A stop after the release of a resend is written and before its members
// are updated leaves the members held by the released batch, so none is
// batched again before its resend is counted. Settling the batch counts
// the resend once, however often it runs.
func TestAStopAfterAResendIsReleasedCountsTheResendOnce(t *testing.T) {
	for _, tc := range releasesForResend {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			store := h.open()
			ids, transports := submittedForResend(t, h, store, 2, tc.from)
			store.hooks.beforeRename = func(file string) error {
				if file != batchFileName("b1") {
					return errCrash
				}
				return nil
			}
			if err := tc.release(store, "b1"); err == nil {
				t.Fatal("release hid the failed member writes")
			}

			store = h.restart(store)
			mustBatch(t, store, "b1", journal.StateReleased)
			if err := store.CreateBatch(batchFor("b2", "primary", ids, transports)); err == nil {
				t.Fatal("a member was batched again before its resend was counted")
			}
			for range 2 {
				if err := store.SettleBatches(); err != nil {
					t.Fatalf("SettleBatches: %v", err)
				}
			}
			store = h.restart(store)
			for _, id := range ids {
				seg := mustState(t, store, id, journal.StatePrepared)
				if seg.Destinations["primary"].BatchID != "" || seg.ResendsTo("primary") != 1 || seg.ResendsTo("secondary") != 0 || seg.UnconfirmedResends != 1 {
					t.Fatalf("member %+v, want released with one primary resend counted", seg)
				}
			}
		})
	}
}

// An operator release is the one way out of Stranded other than a late
// success: it counts one more resend on every member and releases the
// batch, so its members are batched and sent again.
func TestReleaseStrandedSendsAStrandedBatchAgain(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 2, "primary")
	createBatch(t, store, batchFor("b1", "primary", ids, transports))
	if err := store.SetReceipt("b1", journal.Receipt{Backend: "fake", ID: "job-1"}); err != nil {
		t.Fatalf("SetReceipt: %v", err)
	}
	if err := store.MarkBatchStranded("b1"); err != nil {
		t.Fatalf("MarkBatchStranded: %v", err)
	}

	if err := store.ReleaseStranded("b1"); err != nil {
		t.Fatalf("ReleaseStranded: %v", err)
	}
	store = h.restart(store)
	mustBatch(t, store, "b1", journal.StateReleased)
	for _, id := range ids {
		seg := mustState(t, store, id, journal.StatePrepared)
		if dest := seg.Destinations["primary"]; dest.BatchID != "" || seg.UnconfirmedResends != 1 {
			t.Fatalf("member = %+v, destination %+v, want released with one counted resend", seg, dest)
		}
	}
}

// Only a stranded batch is released this way. A batch still polled, already
// released or confirmed is left as it is, so a repeated or late request
// changes nothing.
func TestReleaseStrandedRefusesABatchThatIsNotStranded(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 1, "primary")
	createBatch(t, store, batchFor("b1", "primary", ids, transports))
	if err := store.SetReceipt("b1", journal.Receipt{Backend: "fake", ID: "job-1"}); err != nil {
		t.Fatalf("SetReceipt: %v", err)
	}
	if err := store.ReleaseStranded("b1"); !errors.Is(err, journal.ErrInvalidTransition) {
		t.Fatalf("ReleaseStranded of a submitted batch error = %v, want ErrInvalidTransition", err)
	}
	mustBatch(t, store, "b1", journal.StateSubmitted)
	if seg, _ := store.Segment(ids[0]); seg.UnconfirmedResends != 0 {
		t.Fatalf("UnconfirmedResends = %d, want no resend counted for a refused release", seg.UnconfirmedResends)
	}
	if err := store.ReleaseStranded("missing"); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("ReleaseStranded of an unknown batch error = %v, want ErrNotFound", err)
	}
}

// A batch whose member attach failed still lists that member. The member
// must not join a second live batch; recovery reattaches it to the first.
func TestASegmentListedByALiveBatchCannotJoinAnother(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 2, "primary")
	failNthRename(store, 3)
	if err := store.CreateBatch(batchFor("b1", "primary", ids, transports)); err == nil {
		t.Fatal("CreateBatch succeeded although the second attach failed")
	}
	store.hooks.beforeRename = nil

	if err := store.CreateBatch(batchFor("b2", "primary", ids[1:], transports[1:])); err == nil {
		t.Fatal("a segment listed by live batch b1 joined batch b2")
	}

	store = h.restart(store)
	recoverFake(t, store)
	if seg := mustState(t, store, ids[1], journal.StateSubmitting); seg.Destinations["primary"].BatchID != "b1" {
		t.Fatalf("member batch = %q, want reattached to b1", seg.Destinations["primary"].BatchID)
	}
}

// confirmedIn prepares one segment for primary and legacy and confirms it
// in legacy only.
func confirmedIn(t *testing.T, h *harness, store *Store) (string, []map[string]journal.Transport) {
	t.Helper()
	ids, transports := preparedSegments(t, h, store, 1, "primary", "legacy")
	createBatch(t, store, batchFor("l1", "legacy", ids, transports))
	if err := store.SetReceipt("l1", journal.Receipt{Backend: "fake", ID: "job-l1", Exported: true}); err != nil {
		t.Fatalf("SetReceipt: %v", err)
	}
	if err := store.ConfirmBatch("l1"); err != nil {
		t.Fatalf("ConfirmBatch: %v", err)
	}
	mustState(t, store, ids[0], journal.StatePrepared)
	return ids[0], transports
}

// Giving up a destination that never got a segment, once every other
// destination confirmed it, quarantines that destination and leaves the
// segment confirmed and ready for cleanup, also after a restart.
func TestGiveUpDestinationConfirmsASegmentTheOtherDestinationsHave(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	id, _ := confirmedIn(t, h, store)

	if err := store.GiveUpDestinations(id, []string{"primary"}); err != nil {
		t.Fatalf("GiveUpDestination: %v", err)
	}
	store = h.restart(store)
	seg := mustState(t, store, id, journal.StateConfirmed)
	if got := seg.Destinations["primary"].State; got != journal.StateQuarantined {
		t.Fatalf("given up destination = %s, want quarantined", got)
	}
	if got := seg.Destinations["legacy"].State; got != journal.StateConfirmed {
		t.Fatalf("other destination = %s, want confirmed", got)
	}
	if err := store.BeginCleaning(id); err != nil {
		t.Fatalf("BeginCleaning after giving up: %v", err)
	}
}

func TestGiveUpDestinationRefusesWhatCouldStillBeSentOrLost(t *testing.T) {
	t.Run("another destination has not confirmed", func(t *testing.T) {
		h := newHarness(t)
		store := h.open()
		ids, _ := preparedSegments(t, h, store, 1, "primary", "legacy")
		if err := store.GiveUpDestinations(ids[0], []string{"primary"}); !errors.Is(err, journal.ErrInvalidTransition) {
			t.Fatalf("GiveUpDestination = %v, want ErrInvalidTransition", err)
		}
		seg := mustState(t, store, ids[0], journal.StatePrepared)
		if got := seg.Destinations["primary"].State; got != journal.StatePrepared {
			t.Fatalf("destination = %s, want it left prepared", got)
		}
	})
	t.Run("the destination is in a batch", func(t *testing.T) {
		h := newHarness(t)
		store := h.open()
		id, transports := confirmedIn(t, h, store)
		createBatch(t, store, batchFor("p1", "primary", []string{id}, transports))
		if err := store.GiveUpDestinations(id, []string{"primary"}); !errors.Is(err, journal.ErrInvalidTransition) {
			t.Fatalf("GiveUpDestination = %v, want ErrInvalidTransition", err)
		}
		mustState(t, store, id, journal.StateSubmitting)
	})
	t.Run("the destination is unknown", func(t *testing.T) {
		h := newHarness(t)
		store := h.open()
		id, _ := confirmedIn(t, h, store)
		if err := store.GiveUpDestinations(id, []string{"other"}); !errors.Is(err, journal.ErrInvalidTransition) {
			t.Fatalf("GiveUpDestination = %v, want ErrInvalidTransition", err)
		}
	})
}

// Two held destinations of a segment a third confirmed are given up
// together, and the segment is confirmed.
func TestGiveUpDestinationsGivesUpSeveralHeldDestinationsAtOnce(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 1, "a", "b", "legacy")
	createBatch(t, store, batchFor("l1", "legacy", ids, transports))
	if err := store.SetReceipt("l1", journal.Receipt{Backend: "fake", ID: "job-l1", Exported: true}); err != nil {
		t.Fatalf("SetReceipt: %v", err)
	}
	if err := store.ConfirmBatch("l1"); err != nil {
		t.Fatalf("ConfirmBatch: %v", err)
	}
	if err := store.GiveUpDestinations(ids[0], []string{"a", "b"}); err != nil {
		t.Fatalf("GiveUpDestinations: %v", err)
	}
	seg := mustState(t, h.restart(store), ids[0], journal.StateConfirmed)
	for _, name := range []string{"a", "b"} {
		if got := seg.Destinations[name].State; got != journal.StateQuarantined {
			t.Fatalf("destination %s = %s, want quarantined", name, got)
		}
	}
}

// OldestSubmitted gives the earliest submit time per asked state, from
// batches with a job id only, so a batch still being created or one that
// finished never sets a job age.
func TestOldestSubmittedGivesTheEarliestJobPerState(t *testing.T) {
	h := newHarness(t)
	store := h.open()
	ids, transports := preparedSegments(t, h, store, 5, "primary")
	submit := func(batchID string, i int) time.Time {
		t.Helper()
		createBatch(t, store, batchFor(batchID, "primary", ids[i:i+1], transports[i:i+1]))
		if err := store.SetReceipt(batchID, journal.Receipt{Backend: "fake", ID: "job-" + batchID}); err != nil {
			t.Fatalf("SetReceipt: %v", err)
		}
		at := h.clock.Now()
		h.clock.Advance(time.Minute)
		return at
	}
	confirmedAt := submit("confirmed", 0)
	strandedAt := submit("stranded", 1)
	firstAt := submit("first", 2)
	submit("second", 3)
	createBatch(t, store, batchFor("unsent", "primary", ids[4:5], transports[4:5]))
	if err := store.MarkBatchStranded("stranded"); err != nil {
		t.Fatalf("MarkBatchStranded: %v", err)
	}
	if err := store.ConfirmBatch("confirmed"); err != nil {
		t.Fatalf("ConfirmBatch: %v", err)
	}

	got := store.OldestSubmitted(journal.StateSubmitted, journal.StateStranded, journal.StateAmbiguous)
	want := map[journal.State]time.Time{journal.StateSubmitted: firstAt, journal.StateStranded: strandedAt}
	if len(got) != len(want) {
		t.Fatalf("OldestSubmitted = %v, want %v", got, want)
	}
	for state, at := range want {
		if !got[state].Equal(at) {
			t.Fatalf("oldest %s = %v, want %v (confirmed batch submitted at %v)", state, got[state], at, confirmedAt)
		}
	}
}
