// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package service

import (
	"context"
	"log/slog"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/backend"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/internal/retry"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/journal"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/telemetry"
)

// pollRound reads the status of every job with a saved id.
func (u *Uploader) pollRound(ctx context.Context) error {
	now := u.now()
	u.saveUnsavedReceipts(now)
	u.applyReleaseRequests()
	// The ages come from the journal; they are set before the status calls
	// too, so a round of slow calls never holds them back.
	u.observeJobAges(now)
	// A confirmation whose member records failed is finished here, so its
	// segments reach cleanup without a restart.
	if err := u.store.SettleBatches(); err != nil {
		slog.Warn("finish recorded confirmations", "error", safeError(err))
	}
	polled := map[string]bool{}
	for _, b := range u.store.Batches() {
		if b.Receipt == nil || b.Receipt.Backend != u.name {
			continue
		}
		switch b.State {
		case journal.StateSubmitted, journal.StateAmbiguous:
			polled[b.ID] = true
		case journal.StateStranded:
			polled[b.ID] = true
			if now.Sub(u.polledAt(b.ID)) < strandedPollInterval {
				continue
			}
		default:
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		u.stateMu.Lock()
		u.lastPolled[b.ID] = now
		u.stateMu.Unlock()
		statusCtx, cancel := withTimeout(ctx, u.cfg.RetryPolicy.AttemptTimeout)
		status, err := u.pollJob(statusCtx, b.Receipt.ID)
		cancel()
		if err := u.applyStatus(b, status, err, now); err != nil {
			slog.Error("record job status", "batch", b.ID, "error", safeError(err))
		}
	}
	u.forgetUnpolled(polled)
	u.observeJobAges(u.now())
	return nil
}

// observeJobAges sets oldest_job_age for jobs still waiting for an outcome
// and for jobs kept for an operator, each zero when there is none, so a
// stuck job shows by itself and not only as a rising oldest_pending_age.
func (u *Uploader) observeJobAges(now time.Time) {
	oldest := map[string]time.Duration{"submitted": 0, "stranded": 0}
	for _, b := range u.store.Batches() {
		if b.Receipt == nil || b.SubmittedAt.IsZero() {
			continue
		}
		status := "submitted"
		switch {
		case unresolved(b):
		case b.State == journal.StateStranded:
			status = "stranded"
		default:
			continue
		}
		oldest[status] = max(oldest[status], now.Sub(b.SubmittedAt))
	}
	for status, age := range oldest {
		u.metrics.Set(telemetry.OldestJobAge, age.Seconds(), telemetry.Labels{"status": status})
	}
}

func (u *Uploader) applyStatus(b journal.Batch, status backend.Status, err error, now time.Time) error {
	if status == "" {
		// The read failed, so the job's state is unknown: keep polling,
		// and keep the job for an operator once it is past the max job age.
		fault := backend.Classify(u.client, err)
		u.countAuth(fault)
		u.policy.Failed(now, u.caps, retry.Failure{Key: b.ID, Lane: b.Destination, Stage: retry.StageStatus, Fault: fault, JobID: true, Attempts: b.Attempts + 1})
		slog.Warn("read job status", "batch", b.ID, "fault", faultText(fault))
		if u.pastMaxAge(b, now) {
			return u.strand(b, "job status unreadable past the max job age; it is kept and polled less often")
		}
		return nil
	}
	switch status {
	case backend.StatusSucceeded:
		if err := u.store.ConfirmBatch(b.ID); err != nil {
			if stored, ok := u.store.Batch(b.ID); ok && stored.State == journal.StateConfirmed {
				// The batch is confirmed; only member records failed, and
				// the next round finishes them.
				u.confirmed(b, now)
			}
			return err
		}
		u.point(PointConfirmed)
		u.confirmed(b, now)
	case backend.StatusPending:
		if u.pastPendingLimit(b, now) {
			slog.Warn("job pending past the pending job limit; it may have landed", "batch", b.ID, "pending_seconds", int64(now.Sub(b.SubmittedAt).Seconds()))
			return u.resendOnce(b)
		}
		if u.pastMaxAge(b, now) {
			return u.strand(b, "job unfinished past the max job age; it is kept and polled less often")
		}
	case backend.StatusNotFound:
		if unresolved(b) {
			return u.strand(b, "the backend has no record of the job; it is kept for an operator")
		}
	case backend.StatusFailed:
		if b.State == journal.StateStranded {
			// A stranded job is counted in jobs_stranded. Counting its
			// failed status on every poll would inflate the failure rate.
			return nil
		}
		u.metrics.Add(telemetry.Uploads, 1, telemetry.Labels{"status": "failure"})
		fault := backend.Classify(u.client, err)
		u.countAuth(fault)
		decision, countErr := u.decideFailure(b, retry.Failure{Key: failureKey(b.Members), Lane: b.Destination, Stage: retry.StageJob, Fault: fault, JobID: true}, now)
		if countErr != nil {
			slog.Warn("count a job failure", "batch", b.ID, "error", safeError(countErr))
		}
		slog.Warn("job failed", "batch", b.ID, "destination", b.Destination, "fault", faultText(fault), "action", decision.Action)
		switch decision.Action {
		case retry.ActionQuarantine:
			return u.split(b, errorClass(fault))
		case retry.ActionResendOnce:
			return u.resendOnce(b)
		}
		// The job finished without landing its data, so its members are
		// batched and submitted again.
		return u.store.ReleaseBatch(b.ID)
	default:
		u.metrics.Add(telemetry.JobStatusUnknown, 1, nil)
		if u.pastMaxAge(b, now) {
			return u.strand(b, "job status unknown past the max job age; it is kept and polled less often")
		}
		slog.Warn("unknown job status; the job is polled again", "batch", b.ID)
	}
	return nil
}

// unresolved reports whether a batch is a job with a saved id that has not
// reached an outcome: submitted, or ambiguous from an older release.
func unresolved(b journal.Batch) bool {
	return b.State == journal.StateSubmitted || b.State == journal.StateAmbiguous
}

// pastPendingLimit reports whether a job has stayed pending past the
// pending job limit, such as a job whose upload failed in a way the backend
// never recorded. Its work is then treated as work that may have landed.
func (u *Uploader) pastPendingLimit(b journal.Batch, now time.Time) bool {
	limit := u.cfg.PendingJobLimit
	return limit > 0 && unresolved(b) && !b.SubmittedAt.IsZero() && now.Sub(b.SubmittedAt) > limit
}

func (u *Uploader) pastMaxAge(b journal.Batch, now time.Time) bool {
	return unresolved(b) && !b.SubmittedAt.IsZero() && now.Sub(b.SubmittedAt) > u.cfg.MaxJobAge
}

// strand keeps a job for an operator: it is polled less often and never
// sent again automatically.
func (u *Uploader) strand(b journal.Batch, message string) error {
	u.metrics.Add(telemetry.JobsStranded, 1, nil)
	slog.Warn(message, "batch", b.ID)
	return u.store.MarkBatchStranded(b.ID)
}

// resendOnce sends again, as a new job, the work of a job that failed in a
// way that may still have landed. It does so once per member, counted as a
// possible duplicate; a job whose members were already sent again this way
// is kept for an operator.
func (u *Uploader) resendOnce(b journal.Batch) error {
	for _, m := range b.Members {
		seg, ok := u.store.Segment(m.SegmentID)
		if !ok {
			continue
		}
		if seg.ResendsTo(b.Destination) > 0 {
			return u.strand(b, "job failed again in a way that may have landed; it is kept for an operator")
		}
	}
	err := u.store.ReleaseForResend(b.ID)
	if stored, ok := u.store.Batch(b.ID); ok && stored.State == journal.StateReleased {
		// The release is recorded, so the work is sent again even when a
		// member record failed: the next round settles it.
		u.metrics.Add(telemetry.SubmitsAmbiguous, 1, nil)
		slog.Warn("job failed in a way that may have landed; its work is sent again once as a new job", "batch", b.ID)
	}
	return err
}

func (u *Uploader) confirmed(b journal.Batch, now time.Time) {
	var bytes int64
	u.stateMu.Lock()
	for _, m := range b.Members {
		bytes += m.Bytes
		delete(u.solo, m.SegmentID)
	}
	delete(u.lastPolled, b.ID)
	u.stateMu.Unlock()
	u.policy.Breaker().Succeeded()
	u.policy.Succeeded(now, b.Destination, failureKey(b.Members))
	u.metrics.Add(telemetry.Uploads, 1, telemetry.Labels{"status": "success"})
	u.metrics.Add(telemetry.TransportBytes, float64(bytes), nil)
	u.metrics.Set(telemetry.LastSuccessTimestamp, float64(now.Unix()), nil)
	if !b.SubmittedAt.IsZero() {
		u.metrics.Observe(telemetry.ConfirmLatency, now.Sub(b.SubmittedAt).Seconds(), nil)
	}
	u.observeConfirmedSegments(b)
	args := append([]any{"batch", b.ID}, jobArgs(u.client, jobID(b))...)
	slog.Info("request trace batch confirmed", append(args, "segments", len(b.Members))...)
}

// observeConfirmedSegments counts rows and records export latency once per
// segment, when the last of its destinations confirms. Both latency times
// come from the journal's clock.
func (u *Uploader) observeConfirmedSegments(b journal.Batch) {
	for _, m := range b.Members {
		seg, ok := u.store.Segment(m.SegmentID)
		if !ok || seg.ConfirmedAt.IsZero() || !confirmedEverywhere(seg) {
			continue
		}
		u.metrics.Add(telemetry.RecordsUploaded, float64(m.Rows), nil)
		if seg.DiscoveredAt.IsZero() {
			continue
		}
		if latency := seg.ConfirmedAt.Sub(seg.DiscoveredAt); latency >= 0 {
			u.metrics.Observe(telemetry.ExportLatency, latency.Seconds(), nil)
		}
	}
}

// forgetUnpolled drops the last poll time of every batch a round did not
// find in a polled state, such as one whose job failed, so the map holds
// only batches that are still polled.
func (u *Uploader) forgetUnpolled(polled map[string]bool) {
	u.stateMu.Lock()
	defer u.stateMu.Unlock()
	for id := range u.lastPolled {
		if !polled[id] {
			delete(u.lastPolled, id)
		}
	}
}

func (u *Uploader) polledAt(batchID string) time.Time {
	u.stateMu.Lock()
	defer u.stateMu.Unlock()
	return u.lastPolled[batchID]
}

// saveUnsavedReceipts records job ids the journal could not take when they
// came back. Until then their batches are neither polled nor sent again.
func (u *Uploader) saveUnsavedReceipts(now time.Time) {
	u.stateMu.Lock()
	pending := make(map[string]string, len(u.unsaved))
	for id, receipt := range u.unsaved {
		pending[id] = receipt
	}
	u.stateMu.Unlock()
	for id, receipt := range pending {
		if err := u.store.SetReceipt(id, journal.Receipt{Backend: u.name, ID: receipt, At: now, Exported: u.caps.Exports}); err != nil {
			slog.Warn("save a job id", "batch", id, "error", safeError(err))
			continue
		}
		u.stateMu.Lock()
		delete(u.unsaved, id)
		u.stateMu.Unlock()
	}
}

// jobID is the backend's id for the batch's job, for log lines that let an
// operator follow a batch into the backend. It is empty when no receipt is
// recorded.
func jobID(b journal.Batch) string {
	if b.Receipt == nil {
		return ""
	}
	return b.Receipt.ID
}

// jobArgs is the job attribute of a log line: the batch's job id when the
// backend declares its ids safe to log, and nothing otherwise, so the key is
// absent rather than empty.
func jobArgs(client backend.Client, id string) []any {
	if logged := backend.LoggedReceipt(client, id); logged != "" {
		return []any{"job", logged}
	}
	return nil
}

// confirmedEverywhere reports whether every destination confirmed seg. A
// segment confirmed because a held destination gave it up is not: its
// records never reached that destination.
func confirmedEverywhere(seg journal.Segment) bool {
	for _, dest := range seg.Destinations {
		if dest.State != journal.StateConfirmed {
			return false
		}
	}
	return len(seg.Destinations) > 0
}
