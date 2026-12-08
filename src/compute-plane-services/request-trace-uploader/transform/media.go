// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package transform

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/transform/jsonvalue"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/transform/redact"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/transform/suppress"
)

// ErrHold means a record's media decision is not ready yet. The segment is
// not prepared; preparing it again later may succeed. A HoldError carries
// how long the decision may still take.
var ErrHold = errors.New("media decision not ready")

// HoldError is the ErrHold a Prepare call returns.
type HoldError struct {
	// For is how long the decision may still take.
	For time.Duration
}

func (e *HoldError) Error() string {
	return fmt.Sprintf("%v for up to %v", ErrHold, e.For)
}

// Is makes errors.Is(err, ErrHold) true.
func (e *HoldError) Is(target error) bool { return target == ErrHold }

// MediaConfig keeps media an outside check covers, instead of redacting
// it. Everything but Decider is part of the record policy fingerprint.
type MediaConfig struct {
	// Decider decides each record that suppression leaves whole. It must
	// be set.
	Decider MediaDecider `json:"-"`
	// Policy fingerprints the decider's own settings, so changing them
	// prepares unsent transports again.
	Policy string `json:",omitempty"`
	// Keep turns keeping on. When false, records are still decided and may
	// be labelled, and all media is redacted.
	Keep bool `json:",omitempty"`
	// Modalities that may be kept, such as image. Audio and video never are.
	Modalities []string `json:",omitempty"`
	// RequestOnly decides on the request alone and redacts all media in a
	// response.
	RequestOnly bool `json:",omitempty"`
	// MaxRecordBytes bounds a record with kept media, counted as the record
	// would be written with every non-ASCII character escaped. A longer one
	// is written with all of its media redacted.
	MaxRecordBytes int64 `json:",omitempty"`
}

func (m *MediaConfig) validate(c Config) error {
	switch {
	case m.Decider == nil:
		return errors.New("media keeping needs a decider")
	case !c.Redact:
		return errors.New("media keeping needs redaction on")
	case m.MaxRecordBytes <= 0 || m.MaxRecordBytes > c.RowMax:
		return fmt.Errorf("media record max must be in (0, row max %d], got %d", c.RowMax, m.MaxRecordBytes)
	}
	return nil
}

func (m *MediaConfig) keepOptions() redact.KeepOptions {
	modalities := make(map[string]bool, len(m.Modalities))
	for _, modality := range m.Modalities {
		modalities[modality] = true
	}
	return redact.KeepOptions{Keep: m.Keep, Modalities: modalities, RequestOnly: m.RequestOnly}
}

// MediaDecider decides kept media for one record at a time. Prepare calls
// it from several goroutines at once.
type MediaDecider interface {
	// Decide is called once for every record that suppression leaves
	// whole, on each attempt to prepare its segment. A segment that holds
	// or fails is prepared again later, so the same record can be decided
	// more than once; do once-only work in the decision's Done. draining
	// is true while the uploader is shutting down, when a decision must not
	// hold.
	Decide(record *jsonvalue.Value, draining bool) MediaDecision
}

// MediaDecision is what a MediaDecider wants done with one record. Every
// field may be nil. With keeping off, a decision with neither Verify nor
// Label leaves media to ordinary redaction, as without a media config, and
// its markers carry no reason; only Attach and Done apply.
type MediaDecision struct {
	// Verify answers which media is covered. It is called at most once, and
	// only when the record has media.
	Verify redact.Verifier
	// Label may annotate the record after its media decision and before its
	// size is checked. media reports whether the record had media. It is
	// called for the record and, when they differ, for its fully redacted
	// copy. It returns true when it changed the record.
	Label func(record *jsonvalue.Value, media bool) bool
	// Attach may add to the record that will be written, after the size
	// check. headers are the record's header objects in lookup order, as
	// suppress.ResolveHeader takes them; Attach must not change them. It
	// returns true when it changed the record. When what it adds takes a
	// record with kept media past the row limit, it is called again on the
	// record's fully redacted copy, which is written instead.
	Attach func(record *jsonvalue.Value, headers []*jsonvalue.Value) bool
	// Done is called once the journal records the record's segment as
	// prepared or empty, from one goroutine at a time. It is not called for
	// a segment that holds, fails or is quarantined, so it runs once per
	// preparation the journal records. A segment whose source is still
	// there can be prepared again later, as when the settings or backend
	// it was prepared for change before it was sent, or when its finished
	// journal entry is swept while a backend that does not export keeps the
	// source; Done runs again then. A decider whose effect must happen once
	// keeps its own record, keyed on an id it reads from the record in
	// Decide, such as the request id.
	Done func()
}

type drainingKey struct{}

// WithDraining marks ctx as the uploader's shutdown, when a media decision
// must not hold.
func WithDraining(ctx context.Context) context.Context {
	return context.WithValue(ctx, drainingKey{}, true)
}

func isDraining(ctx context.Context) bool {
	draining, _ := ctx.Value(drainingKey{}).(bool)
	return draining
}

// keepMedia decides one whole record's media. It returns a HoldError when
// the decision is not ready.
func (p *Preparer) keepMedia(value *jsonvalue.Value, out *Record, result *Result, draining bool) *HoldError {
	decision := p.cfg.Media.Decider.Decide(value, draining)
	if !p.cfg.Media.Keep && decision.Verify == nil && decision.Label == nil {
		p.redactPlainly(value, out, decision)
		if decision.Done != nil {
			result.MediaDone = append(result.MediaDone, decision.Done)
		}
		return nil
	}
	kept := redact.Keep(value, decision.Verify, p.keep)
	if kept.Hold {
		return &HoldError{For: kept.HoldFor}
	}
	changed := kept.Redacted > 0 || kept.Kept > 0
	if decision.Label != nil {
		if decision.Label(kept.Record, kept.Media) {
			changed = true
		}
		if kept.Full != kept.Record {
			decision.Label(kept.Full, kept.Media)
		}
	}
	var payload []byte
	if changed {
		payload = jsonvalue.Encode(kept.Record)
	}
	if kept.Kept > 0 && int64(jsonvalue.ASCIILen(payload)) > p.cfg.Media.MaxRecordBytes {
		kept = kept.TooLarge()
		payload = jsonvalue.Encode(kept.Record)
	}
	if decision.Attach != nil && decision.Attach(kept.Record, suppress.HeaderSets(suppress.EventOf(kept.Record))) {
		changed = true
		payload = jsonvalue.Encode(kept.Record)
		// A kept record the attachment takes past the row limit is written
		// with its media redacted, as one over the media limit is.
		if kept.Kept > 0 && int64(len(payload)) > p.cfg.RowMax {
			kept = kept.TooLarge()
			decision.Attach(kept.Record, suppress.HeaderSets(suppress.EventOf(kept.Record)))
			payload = jsonvalue.Encode(kept.Record)
		}
	}
	out.Value = kept.Record
	if changed {
		out.Payload = payload
	}
	out.RedactedParts, out.KeptParts = kept.Redacted, kept.Kept
	if len(kept.Decisions) > 0 && result.MediaDecisions == nil {
		result.MediaDecisions = map[redact.Decision]int{}
	}
	for d, n := range kept.Decisions {
		result.MediaDecisions[d] += n
	}
	if decision.Done != nil {
		result.MediaDone = append(result.MediaDone, decision.Done)
	}
	return nil
}

// redactPlainly redacts as a preparer without a media config does, then
// lets the decision attach. It serves a decider that decides no media while
// keeping is off, so its rows carry ordinary markers.
func (p *Preparer) redactPlainly(value *jsonvalue.Value, out *Record, decision MediaDecision) {
	record, changed := value, false
	if p.cfg.Redact {
		if redacted, parts := redact.Record(value); parts > 0 {
			record, changed = redacted, true
			out.RedactedParts = parts
		}
	}
	if decision.Attach != nil && decision.Attach(record, suppress.HeaderSets(suppress.EventOf(record))) {
		changed = true
	}
	out.Value = record
	if changed {
		out.Payload = jsonvalue.Encode(record)
	}
}
