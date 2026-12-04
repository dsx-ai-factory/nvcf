// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package transform

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/transform/jsonvalue"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/transform/redact"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/transform/suppress"
)

// fakeDecider answers every record with the same coverage and records what
// it was asked.
type fakeDecider struct {
	coverage redact.Coverage
	label    func(record *jsonvalue.Value, media bool) bool
	attach   func(record *jsonvalue.Value, headers []*jsonvalue.Value) bool
	decided  int
	verified int
	draining []bool
}

func (d *fakeDecider) Decide(_ *jsonvalue.Value, draining bool) MediaDecision {
	d.decided++
	d.draining = append(d.draining, draining)
	return MediaDecision{
		Verify: func() redact.Coverage { d.verified++; return d.coverage },
		Label:  d.label,
		Attach: d.attach,
	}
}

func pngDigest(t *testing.T) string {
	t.Helper()
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(pngURL, "data:image/png;base64,"))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func coveredPNG(t *testing.T) redact.Coverage {
	return redact.Coverage{Covered: map[string]string{pngDigest(t): "image"}, KeptReason: "screened"}
}

func withMedia(decider MediaDecider) Config {
	cfg := DefaultConfig()
	cfg.Media = &MediaConfig{
		Decider:        decider,
		Policy:         "test-policy",
		Keep:           true,
		Modalities:     []string{"image"},
		MaxRecordBytes: 16 << 20,
	}
	return cfg
}

// imageLine is a bare request_payload record with one image and some text.
func imageLine(text string) string {
	return `{"event_type":"request_payload","event_time_unix_ms":2,"payload":{"request_id":"m","http_request_headers":{"x-request-id":"r1"},` +
		`"request":{"messages":[{"role":"user","content":[{"type":"text","text":"` + text + `"},` +
		`{"type":"image_url","image_url":{"url":"` + pngURL + `"}}]}]}}}`
}

func prepareWith(t *testing.T, ctx context.Context, cfg Config, path string) (Result, *memoryWriter, error) {
	t.Helper()
	preparer, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	writer := &memoryWriter{}
	result, err := preparer.Prepare(ctx, path, writer, nil)
	return result, writer, err
}

func TestPrepareKeepsCoveredMediaThroughTheDecider(t *testing.T) {
	decider := &fakeDecider{coverage: coveredPNG(t)}
	result, writer, err := prepareWith(t, context.Background(), withMedia(decider), segmentFile(t, imageLine("what is it")))
	if err != nil {
		t.Fatal(err)
	}
	if len(writer.payloads) != 1 || !strings.Contains(writer.payloads[0], pngURL) || !strings.Contains(writer.payloads[0], `"multimodal_kept_parts":1`) {
		t.Fatalf("payloads = %q, want the image kept and counted", writer.payloads)
	}
	if writer.records[0].KeptParts != 1 || writer.records[0].RedactedParts != 0 || result.KeptParts != 1 {
		t.Fatalf("record kept %d redacted %d, result kept %d; want 1 0 1", writer.records[0].KeptParts, writer.records[0].RedactedParts, result.KeptParts)
	}
	if got := result.MediaDecisions[redact.Decision{Outcome: "kept", Modality: "image", Reason: "screened"}]; got != 1 {
		t.Fatalf("decisions = %v, want one kept screened image", result.MediaDecisions)
	}
	if decider.verified != 1 {
		t.Fatalf("verified %d times, want once", decider.verified)
	}
}

func TestPrepareHoldsTheSegmentWhenADecisionIsNotReady(t *testing.T) {
	decider := &fakeDecider{coverage: redact.Coverage{Hold: true, HoldFor: 30 * time.Second}}
	_, writer, err := prepareWith(t, context.Background(), withMedia(decider), segmentFile(t, textLine, imageLine("x"), textLine))
	if !errors.Is(err, ErrHold) {
		t.Fatalf("Prepare() error = %v, want ErrHold", err)
	}
	var hold *HoldError
	if !errors.As(err, &hold) || hold.For != 30*time.Second {
		t.Fatalf("Prepare() error = %#v, want a 30s HoldError", err)
	}
	if !writer.aborted || writer.closed {
		t.Fatalf("aborted %v closed %v, want the transport aborted", writer.aborted, writer.closed)
	}
}

func TestPrepareTellsTheDeciderWhetherItIsDraining(t *testing.T) {
	decider := &fakeDecider{coverage: coveredPNG(t)}
	path := segmentFile(t, imageLine("x"))
	if _, _, err := prepareWith(t, context.Background(), withMedia(decider), path); err != nil {
		t.Fatal(err)
	}
	if _, _, err := prepareWith(t, WithDraining(context.Background()), withMedia(decider), path); err != nil {
		t.Fatal(err)
	}
	if len(decider.draining) != 2 || decider.draining[0] || !decider.draining[1] {
		t.Fatalf("draining seen = %v, want [false true]", decider.draining)
	}
}

// The limit counts the record as the earlier uploader wrote it, with every
// non-ASCII character escaped, so U+00E9 counts six.
func TestPrepareRedactsAKeptRecordLongerThanTheLimitAsPythonCountsIt(t *testing.T) {
	decider := &fakeDecider{coverage: coveredPNG(t)}
	line := imageLine(strings.Repeat("\u00e9", 200))
	value, err := jsonvalue.Decode([]byte(line))
	if err != nil {
		t.Fatal(err)
	}
	// A kept record adds multimodal_kept_parts; the limit sits between its
	// UTF-8 length and its escaped length.
	kept := len(jsonvalue.Encode(value)) + len(`,"multimodal_kept_parts":1`)
	cfg := withMedia(decider)
	cfg.Media.MaxRecordBytes = int64(kept + 500)
	result, writer, err := prepareWith(t, context.Background(), cfg, segmentFile(t, line))
	if err != nil {
		t.Fatal(err)
	}
	payload := writer.payloads[0]
	if strings.Contains(payload, pngURL) || !strings.Contains(payload, `"reason":"record_too_large"`) {
		t.Fatalf("payload = %s, want the image redacted as too large", payload)
	}
	if result.KeptParts != 0 || result.RedactedParts != 1 {
		t.Fatalf("kept %d redacted %d, want 0 1", result.KeptParts, result.RedactedParts)
	}
	if got := result.MediaDecisions[redact.Decision{Outcome: "redacted", Modality: "image", Reason: "record_too_large"}]; got != 1 {
		t.Fatalf("decisions = %v, want one image redacted as too large", result.MediaDecisions)
	}
}

func TestPrepareKeepsATextOnlyRecordByteForByteWithADecider(t *testing.T) {
	decider := &fakeDecider{coverage: coveredPNG(t), label: func(*jsonvalue.Value, bool) bool { return false }}
	_, writer, err := prepareWith(t, context.Background(), withMedia(decider), segmentFile(t, textLine))
	if err != nil {
		t.Fatal(err)
	}
	if len(writer.payloads) != 1 || writer.payloads[0] != textLine {
		t.Fatalf("payloads = %q, want the source line", writer.payloads)
	}
	if decider.decided != 1 || decider.verified != 0 {
		t.Fatalf("decided %d verified %d, want 1 0", decider.decided, decider.verified)
	}
}

// Labels go on both the kept record and the fully redacted copy, before the
// size check, so a record that falls back keeps its labels.
func TestPrepareLabelsBeforeTheSizeCheck(t *testing.T) {
	var media []bool
	decider := &fakeDecider{coverage: coveredPNG(t), label: func(record *jsonvalue.Value, hasMedia bool) bool {
		media = append(media, hasMedia)
		container := record
		if payload := record.Get("payload"); payload != nil {
			container = payload
		}
		container.Set("label", jsonvalue.NewString(strings.Repeat("l", 100)))
		return true
	}}
	cfg := withMedia(decider)
	value, err := jsonvalue.Decode([]byte(imageLine("x")))
	if err != nil {
		t.Fatal(err)
	}
	// Fits without the label, not with it.
	cfg.Media.MaxRecordBytes = int64(len(jsonvalue.Encode(value)) + len(`,"multimodal_kept_parts":1`) + 50)
	_, writer, err := prepareWith(t, context.Background(), cfg, segmentFile(t, imageLine("x"), textLine))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(writer.payloads[0], `"reason":"record_too_large"`) || !strings.Contains(writer.payloads[0], `"label":"lll`) {
		t.Fatalf("payload = %s, want the labelled fully redacted copy", writer.payloads[0])
	}
	if !strings.Contains(writer.payloads[1], `"label":"lll`) {
		t.Fatalf("payload = %s, want the media-free record labelled and written again", writer.payloads[1])
	}
	if len(media) != 3 || !media[0] || !media[1] || media[2] {
		t.Fatalf("label media flags = %v, want [true true false]", media)
	}
}

// Attach runs on the record that is written, after the size check, so
// what it adds never makes kept media fall back.
// Attach runs after the size check, on the record as it will be written,
// and gets the record's header objects to look up its ids.
func TestPrepareAttachesAfterTheSizeCheck(t *testing.T) {
	var requestID string
	decider := &fakeDecider{coverage: coveredPNG(t), attach: func(record *jsonvalue.Value, headers []*jsonvalue.Value) bool {
		requestID = suppress.ResolveHeader(headers, "x-request-id")
		record.Get("payload").Set("attached", jsonvalue.NewString(strings.Repeat("a", 4096)))
		return true
	}}
	cfg := withMedia(decider)
	cfg.Media.MaxRecordBytes = 2048
	_, writer, err := prepareWith(t, context.Background(), cfg, segmentFile(t, imageLine("x")))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(writer.payloads[0], pngURL) || !strings.Contains(writer.payloads[0], `"attached":"aaa`) {
		t.Fatalf("payload = %.300s, want the image kept and the attachment written", writer.payloads[0])
	}
	if requestID != "r1" {
		t.Fatalf("x-request-id from the headers Attach got = %q, want r1", requestID)
	}
}

// A kept record that Attach pushes over the row limit is written with its
// media redacted, as one over the media limit is, when that form fits.
func TestPrepareRedactsKeptMediaWhenAttachPassesTheRowLimit(t *testing.T) {
	attach := func(record *jsonvalue.Value, _ []*jsonvalue.Value) bool {
		record.Get("payload").Set("attached", jsonvalue.NewString(strings.Repeat("a", 4096)))
		return true
	}
	sizeOf := func(coverage redact.Coverage) int {
		_, writer, err := prepareWith(t, context.Background(), withMedia(&fakeDecider{coverage: coverage, attach: attach}), segmentFile(t, imageLine("x")))
		if err != nil {
			t.Fatal(err)
		}
		return len(writer.payloads[0])
	}
	kept, redacted := sizeOf(coveredPNG(t)), sizeOf(redact.Coverage{})
	if redacted >= kept {
		t.Fatalf("redacted row %d bytes, kept %d: the fixture needs media larger than its marker", redacted, kept)
	}
	cfg := withMedia(&fakeDecider{coverage: coveredPNG(t), attach: attach})
	cfg.RowMax = int64(redacted+kept) / 2
	cfg.Media.MaxRecordBytes = cfg.RowMax
	result, writer, err := prepareWith(t, context.Background(), cfg, segmentFile(t, imageLine("x")))
	if err != nil {
		t.Fatal(err)
	}
	if result.RowTooLarge != 0 || len(writer.payloads) != 1 {
		t.Fatalf("row too large %d, written %d; want the record written", result.RowTooLarge, len(writer.payloads))
	}
	payload := writer.payloads[0]
	if strings.Contains(payload, pngURL) || !strings.Contains(payload, redact.ReasonRecordTooLarge) || !strings.Contains(payload, `"attached":"aaa`) {
		t.Fatalf("payload = %.400s, want the image redacted as too large and the attachment written", payload)
	}
}

func TestPrepareDoesNotAskTheDeciderAboutSuppressedRecords(t *testing.T) {
	decider := &fakeDecider{coverage: coveredPNG(t)}
	cfg := withSuppressed("someone")
	cfg.Media = withMedia(decider).Media
	_, writer, err := prepareWith(t, context.Background(), cfg, segmentFile(t, mediaLine("someone")))
	if err != nil {
		t.Fatal(err)
	}
	if decider.decided != 0 || strings.Contains(writer.payloads[0], pngURL) {
		t.Fatalf("decided %d, payload %s; want no decision and no media", decider.decided, writer.payloads[0])
	}
}

// Without media keeping the configuration serializes as it did before the
// field existed, so the record policy fingerprint and every prepared
// transport stay valid across the upgrade.
func TestConfigWithoutMediaSerializesAsBefore(t *testing.T) {
	plain, err := json.Marshal(DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(plain, []byte("Media")) {
		t.Fatalf("config without media = %s, want no Media field", plain)
	}
	withPolicy, err := json.Marshal(withMedia(&fakeDecider{}))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(withPolicy, []byte(`"Policy":"test-policy"`)) || bytes.Contains(withPolicy, []byte("Decider")) {
		t.Fatalf("config with media = %s, want its settings and policy but not the decider", withPolicy)
	}
}

func TestConfigValidateMedia(t *testing.T) {
	cases := map[string]func(*Config){
		"no decider":            func(c *Config) { c.Media.Decider = nil },
		"redaction off":         func(c *Config) { c.Redact = false },
		"no record limit":       func(c *Config) { c.Media.MaxRecordBytes = 0 },
		"record limit over row": func(c *Config) { c.Media.MaxRecordBytes = c.RowMax + 1 },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := withMedia(&fakeDecider{})
			change(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatal("Validate() accepted it")
			}
		})
	}
	if err := withMedia(&fakeDecider{}).Validate(); err != nil {
		t.Fatalf("Validate() = %v for a good media config", err)
	}
}

// attachOnlyDecider decides nothing about media and only attaches.
type attachOnlyDecider struct{ attached int }

func (d *attachOnlyDecider) Decide(*jsonvalue.Value, bool) MediaDecision {
	return MediaDecision{Attach: func(record *jsonvalue.Value, _ []*jsonvalue.Value) bool {
		d.attached++
		record.Get("payload").Set("attached", jsonvalue.NewString("x"))
		return true
	}}
}

// With keeping off, a decision with neither Verify nor Label leaves media to
// ordinary redaction, the same markers as without a media config, and only
// Attach applies.
func TestPrepareWithKeepingOffAndNoVerifierRedactsAsWithoutMedia(t *testing.T) {
	line := imageLine("x")
	_, plain, err := prepareWith(t, context.Background(), DefaultConfig(), segmentFile(t, line))
	if err != nil {
		t.Fatal(err)
	}
	decider := &attachOnlyDecider{}
	cfg := withMedia(decider)
	cfg.Media.Keep = false
	result, writer, err := prepareWith(t, context.Background(), cfg, segmentFile(t, line))
	if err != nil {
		t.Fatal(err)
	}
	want := strings.TrimSuffix(plain.payloads[0], "}}") + `,"attached":"x"}}`
	if decider.attached != 1 || writer.payloads[0] != want {
		t.Fatalf("payload = %s\nwant      %s", writer.payloads[0], want)
	}
	if len(result.MediaDecisions) != 0 || writer.records[0].RedactedParts != 1 {
		t.Fatalf("decisions = %v, redacted parts = %d; want none counted and one redacted", result.MediaDecisions, writer.records[0].RedactedParts)
	}
}
