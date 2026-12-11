// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package redact

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"maps"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/transform/jsonvalue"
)

// media is one test medium: its raw bytes, as raw base64 and as a data URL.
type media struct {
	raw     []byte
	b64     string
	dataURL string
}

func newMedia(mime string, magic string) media {
	return newMediaOfSize(mime, magic, 16)
}

func newMediaOfSize(mime string, magic string, blocks int) media {
	raw := append([]byte(magic), bytes.Repeat([]byte{1, 2, 3, 4, 5, 6, 7, 8}, blocks)...)
	b64 := base64.StdEncoding.EncodeToString(raw)
	return media{raw: raw, b64: b64, dataURL: "data:" + mime + ";base64," + b64}
}

var (
	testPNG  = newMedia("image/png", "\x89PNG\r\n\x1a\n")
	testPNG2 = newMedia("image/png", "\x89PNG\r\n\x1a\x00")
	testWAV  = newMedia("audio/wav", "RIFF\x00\x00\x00\x00WAVEfmt ")
	testWebM = newMedia("image/png", "\x1aE\xdf\xa3")
	// testBigPNG is long enough that the string walk also sees it as media.
	testBigPNG = newMediaOfSize("image/png", "\x89PNG\r\n\x1a\n", 128)
)

func (m media) digest() string {
	sum := sha256.Sum256(m.raw)
	return hex.EncodeToString(sum[:])
}

func textSHA(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}

// markerJSON is the marker the redaction writes for text, with an optional
// reason.
func markerJSON(text, kind, mime, reason string) string {
	mimeJSON := "null"
	if mime != "" {
		mimeJSON = strconv.Quote(mime)
	}
	out := `{"redacted":"multimodal","kind":"` + kind + `","mime":` + mimeJSON +
		`,"bytes":` + strconv.Itoa(jsonvalue.CodePoints(text)) + `,"sha256":"` + textSHA(text) + `"`
	if reason != "" {
		out += `,"reason":"` + reason + `"`
	}
	return out + "}"
}

func decodeJSON(t *testing.T, text string) *jsonvalue.Value {
	t.Helper()
	value, err := jsonvalue.Decode([]byte(text))
	if err != nil {
		t.Fatalf("decode %s: %v", text, err)
	}
	return value
}

func requireJSON(t *testing.T, name string, got *jsonvalue.Value, want string) {
	t.Helper()
	if encoded := string(jsonvalue.Encode(got)); encoded != want {
		t.Errorf("%s =\n%s\nwant\n%s", name, encoded, want)
	}
}

// fill replaces {name} placeholders.
func fill(template string, values map[string]string) string {
	pairs := make([]string, 0, 2*len(values))
	for name, value := range values {
		pairs = append(pairs, "{"+name+"}", value)
	}
	return strings.NewReplacer(pairs...).Replace(template)
}

// verifier returns a Verifier that answers cov and counts its calls.
func verifier(cov Coverage, calls *int) Verifier {
	return func() Coverage {
		*calls++
		return cov
	}
}

func imagesOnly() KeepOptions {
	return KeepOptions{Keep: true, Modalities: map[string]bool{"image": true}}
}

func covered(kept string, items ...media) Coverage {
	out := Coverage{Covered: map[string]string{}, KeptReason: kept}
	for _, m := range items {
		out.Covered[m.digest()] = "image"
	}
	return out
}

func requireDecisions(t *testing.T, got map[Decision]int, want map[Decision]int) {
	t.Helper()
	if !maps.Equal(got, want) {
		t.Errorf("decisions = %v, want %v", got, want)
	}
}

const chatRecord = `{"event_type":"request_payload","payload":{"request":{"messages":[{"role":"user","content":[` +
	`{"type":"text","text":"what is this"},%s]}]}}}`

func chat(parts ...string) string {
	return strings.Replace(chatRecord, "%s", strings.Join(parts, ","), 1)
}

func TestKeepKeepsACoveredImagePartWithOnlyItsTypeHintsAndPath(t *testing.T) {
	calls := 0
	record := decodeJSON(t, chat(`{"type":"image_url","uuid":"p1","image_url":{"url":"`+testPNG.dataURL+`","detail":"high","name":"cat.png"}}`))
	got := Keep(record, verifier(covered("screened", testPNG), &calls), imagesOnly())
	if calls != 1 {
		t.Fatalf("verifier called %d times, want once", calls)
	}
	if got.Kept != 1 || got.Redacted != 0 || got.Hold || !got.Media {
		t.Fatalf("kept %d redacted %d hold %v media %v, want 1 0 false true", got.Kept, got.Redacted, got.Hold, got.Media)
	}
	requireJSON(t, "record", got.Record, withCounts(chat(`{"type":"image_url","image_url":{"detail":"high","url":"`+testPNG.dataURL+`"}}`),
		`"multimodal_kept_parts":1`))
	requireJSON(t, "fully redacted copy", got.Full, withCounts(chat(`{"type":"image_url","image_url":`+
		markerJSON(testPNG.dataURL, "data_url", "image/png", "record_too_large")+`}`), `"multimodal_redacted_parts":1`))
	requireDecisions(t, got.Decisions, map[Decision]int{{"kept", "image", "screened"}: 1})
}

// withCounts closes a chat record whose payload gains count keys.
func withCounts(record string, counts string) string {
	return strings.TrimSuffix(record, "}}") + "," + counts + "}}"
}

func TestKeepRedactsEveryPartWhenOneIsNotCovered(t *testing.T) {
	calls := 0
	record := decodeJSON(t, chat(
		`{"type":"image_url","image_url":{"url":"`+testPNG.dataURL+`"}}`,
		`{"type":"image_url","image_url":{"url":"`+testPNG2.dataURL+`"}}`,
		`{"type":"image_url","image_url":{"url":"https://example.com/cat.png"}}`,
	))
	got := Keep(record, verifier(covered("screened", testPNG), &calls), imagesOnly())
	if got.Kept != 0 || got.Redacted != 3 {
		t.Fatalf("kept %d redacted %d, want 0 3", got.Kept, got.Redacted)
	}
	want := withCounts(chat(
		`{"type":"image_url","image_url":`+markerJSON(testPNG.dataURL, "data_url", "image/png", "record_not_covered")+`}`,
		`{"type":"image_url","image_url":`+markerJSON(testPNG2.dataURL, "data_url", "image/png", "not_in_verdict")+`}`,
		`{"type":"image_url","image_url":`+markerJSON("https://example.com/cat.png", "url", "", "reference")+`}`,
	), `"multimodal_redacted_parts":3`)
	requireJSON(t, "record", got.Record, want)
	requireDecisions(t, got.Decisions, map[Decision]int{
		{"redacted", "image", "record_not_covered"}: 1,
		{"redacted", "image", "not_in_verdict"}:     1,
		{"redacted", "other", "reference"}:          1,
	})
}

func TestKeepStampsTheVerifierReasonWhenNothingIsCovered(t *testing.T) {
	calls := 0
	record := decodeJSON(t, chat(`{"type":"image_url","image_url":{"url":"`+testPNG.dataURL+`"}}`))
	got := Keep(record, verifier(Coverage{Reason: "bad_signature"}, &calls), imagesOnly())
	want := withCounts(chat(`{"type":"image_url","image_url":`+markerJSON(testPNG.dataURL, "data_url", "image/png", "bad_signature")+`}`),
		`"multimodal_redacted_parts":1`)
	requireJSON(t, "record", got.Record, want)
	requireDecisions(t, got.Decisions, map[Decision]int{{"redacted", "image", "bad_signature"}: 1})
}

func TestKeepNeverKeepsAudioEvenWhenCoveredAsAnImage(t *testing.T) {
	calls := 0
	record := decodeJSON(t, chat(`{"type":"input_audio","input_audio":{"data":"`+testWAV.b64+`","format":"wav"}}`))
	got := Keep(record, verifier(covered("screened", testWAV), &calls), imagesOnly())
	want := withCounts(chat(`{"type":"input_audio","input_audio":`+markerJSON(testWAV.b64, "inline", "audio/wav", "modality_not_allowed")+`}`),
		`"multimodal_redacted_parts":1`)
	requireJSON(t, "record", got.Record, want)
	requireDecisions(t, got.Decisions, map[Decision]int{{"redacted", "audio", "modality_not_allowed"}: 1})
}

// Kept media is matched by its text, so text sent as audio anywhere in the
// record is redacted in its image slot too.
func TestKeepRedactsImageBytesThatAlsoComeAsAudio(t *testing.T) {
	calls := 0
	record := decodeJSON(t, chat(
		`{"type":"image_url","image_url":{"url":"`+testPNG.b64+`"}}`,
		`{"type":"input_audio","input_audio":{"data":"`+testPNG.b64+`","format":"wav"}}`,
	))
	got := Keep(record, verifier(covered("screened", testPNG), &calls), imagesOnly())
	want := withCounts(chat(
		`{"type":"image_url","image_url":`+markerJSON(testPNG.b64, "inline", "image/png", "modality_not_allowed")+`}`,
		`{"type":"input_audio","input_audio":`+markerJSON(testPNG.b64, "inline", "audio/wav", "modality_not_allowed")+`}`,
	), `"multimodal_redacted_parts":2`)
	requireJSON(t, "record", got.Record, want)
	requireDecisions(t, got.Decisions, map[Decision]int{{"redacted", "audio", "modality_not_allowed"}: 2})
}

func TestKeepRedactsVideoBytesSentAsAnImage(t *testing.T) {
	calls := 0
	record := decodeJSON(t, chat(`{"type":"image_url","image_url":{"url":"`+testWebM.dataURL+`"}}`))
	got := Keep(record, verifier(covered("screened", testWebM), &calls), imagesOnly())
	if got.Kept != 0 {
		t.Fatalf("kept %d video parts", got.Kept)
	}
	requireDecisions(t, got.Decisions, map[Decision]int{{"redacted", "video", "modality_not_allowed"}: 1})
}

func TestKeepRedactsAModalityThatIsNotEnabled(t *testing.T) {
	calls := 0
	record := decodeJSON(t, chat(`{"type":"image_url","image_url":{"url":"`+testPNG.dataURL+`"}}`))
	got := Keep(record, verifier(covered("screened", testPNG), &calls), KeepOptions{Keep: true})
	if got.Kept != 0 {
		t.Fatalf("kept %d parts with no modality enabled", got.Kept)
	}
	requireDecisions(t, got.Decisions, map[Decision]int{{"redacted", "image", "modality_not_allowed"}: 1})
}

func TestKeepHoldsARecordWhoseCoverageIsNotKnownYet(t *testing.T) {
	calls := 0
	record := decodeJSON(t, chat(`{"type":"image_url","image_url":{"url":"`+testPNG.dataURL+`"}}`))
	got := Keep(record, verifier(Coverage{Hold: true, HoldFor: 30 * time.Second}, &calls), imagesOnly())
	if !got.Hold || got.HoldFor != 30*time.Second || got.Kept != 0 {
		t.Fatalf("hold %v for %v kept %d, want a 30s hold", got.Hold, got.HoldFor, got.Kept)
	}
	requireDecisions(t, got.Decisions, map[Decision]int{})
}

func TestKeepDoesNotCallTheVerifierForATextOnlyRecord(t *testing.T) {
	calls := 0
	text := chat(`{"type":"text","text":"no media here"}`)
	got := Keep(decodeJSON(t, text), verifier(covered("screened"), &calls), imagesOnly())
	if calls != 0 || got.Media || got.Kept != 0 || got.Redacted != 0 {
		t.Fatalf("calls %d media %v kept %d redacted %d, want nothing", calls, got.Media, got.Kept, got.Redacted)
	}
	requireJSON(t, "record", got.Record, text)
}

func TestKeepKeepsCoveredMediaInsideText(t *testing.T) {
	calls := 0
	text := chat(`{"type":"text","text":"look at ` + testPNG.dataURL + ` please"}`)
	got := Keep(decodeJSON(t, text), verifier(covered("unscreened", testPNG), &calls), imagesOnly())
	if got.Kept != 1 || got.Redacted != 0 {
		t.Fatalf("kept %d redacted %d, want 1 0", got.Kept, got.Redacted)
	}
	requireJSON(t, "record", got.Record, withCounts(text, `"multimodal_kept_parts":1`))
	requireDecisions(t, got.Decisions, map[Decision]int{{"kept", "image", "unscreened"}: 1})
}

// A kept raw media string is counted once, though the string walk visits
// the list that holds it again and sees media there too.
func TestKeepCountsAKeptRawMediaValueOnce(t *testing.T) {
	calls := 0
	if len(testBigPNG.b64) < base64StringMinChars {
		t.Fatalf("test image is %d base64 characters, too short for the string walk", len(testBigPNG.b64))
	}
	text := `{"event_type":"request_payload","payload":{"request":{"images":["` + testBigPNG.b64 + `"]}}}`
	got := Keep(decodeJSON(t, text), verifier(covered("screened", testBigPNG), &calls), imagesOnly())
	if got.Kept != 1 || got.Redacted != 0 {
		t.Fatalf("kept %d redacted %d, want 1 0", got.Kept, got.Redacted)
	}
	requireJSON(t, "record", got.Record, withCounts(text, `"multimodal_kept_parts":1`))
}

func TestKeptPartKeepsOnlyShortPlainHints(t *testing.T) {
	calls := 0
	record := decodeJSON(t, chat(`{"type":"image","detail":"a b","format":"`+strings.Repeat("x", 65)+
		`","media_type":"image/png","filename":"secret.png","source":{"type":"base64","media_type":"image/png","data":"`+testPNG.b64+`"}}`))
	got := Keep(record, verifier(covered("screened", testPNG), &calls), imagesOnly())
	if got.Kept != 1 {
		t.Fatalf("kept %d, want 1", got.Kept)
	}
	want := withCounts(chat(`{"type":"image","media_type":"image/png","source":{"media_type":"image/png","data":"`+testPNG.b64+`"}}`),
		`"multimodal_kept_parts":1`)
	requireJSON(t, "record", got.Record, want)
}

func TestKeepDoesNotKeepADataURLThatIsNotBase64(t *testing.T) {
	calls := 0
	record := decodeJSON(t, chat(`{"type":"image_url","image_url":{"url":"data:image/png,%89PNG%0D%0A"}}`))
	got := Keep(record, verifier(covered("screened", testPNG), &calls), imagesOnly())
	requireDecisions(t, got.Decisions, map[Decision]int{{"redacted", "image", "not_in_verdict"}: 1})
}

// With keeping off the verifier still runs (for labels) and every marker
// says why nothing was kept.
func TestKeepOffRedactsWithItsOwnReason(t *testing.T) {
	calls := 0
	record := decodeJSON(t, chat(`{"type":"image_url","image_url":{"url":"`+testPNG.dataURL+`"}}`))
	got := Keep(record, verifier(covered("screened", testPNG), &calls), KeepOptions{})
	if calls != 1 || got.Kept != 0 {
		t.Fatalf("calls %d kept %d, want 1 0", calls, got.Kept)
	}
	want := withCounts(chat(`{"type":"image_url","image_url":`+markerJSON(testPNG.dataURL, "data_url", "image/png", "cleared_media_off")+`}`),
		`"multimodal_redacted_parts":1`)
	requireJSON(t, "record", got.Record, want)
	requireDecisions(t, got.Decisions, map[Decision]int{{"redacted", "image", "cleared_media_off"}: 1})
}

// Request-only keeping decides on the request alone, then redacts the
// response, even where it echoes a kept request image.
func TestKeepRequestOnlyRedactsTheResponse(t *testing.T) {
	calls := 0
	text := `{"event_type":"request_payload","payload":{"request":{"messages":[{"role":"user","content":[` +
		`{"type":"image_url","image_url":{"url":"` + testPNG.dataURL + `"}}]}]},` +
		`"response":{"choices":[{"message":{"content":"` + testPNG.dataURL + `"}}]},"model":"m"}}`
	options := imagesOnly()
	options.RequestOnly = true
	got := Keep(decodeJSON(t, text), verifier(covered("screened", testPNG), &calls), options)
	if got.Kept != 1 || got.Redacted != 1 {
		t.Fatalf("kept %d redacted %d, want 1 1", got.Kept, got.Redacted)
	}
	response := `{"choices":[{"message":{"content":` + markerJSON(testPNG.dataURL, "data_url", "image/png", "response_media") + `}}]}`
	want := `{"event_type":"request_payload","payload":{"request":{"messages":[{"role":"user","content":[` +
		`{"type":"image_url","image_url":{"url":"` + testPNG.dataURL + `"}}]}]},"model":"m",` +
		`"multimodal_kept_parts":1,"response":` + response + `,"multimodal_redacted_parts":1}}`
	requireJSON(t, "record", got.Record, want)
	requireDecisions(t, got.Decisions, map[Decision]int{
		{"kept", "image", "screened"}:           1,
		{"redacted", "image", "response_media"}: 1,
	})
}

func TestTooLargeFallsBackToTheFullyRedactedCopy(t *testing.T) {
	calls := 0
	record := decodeJSON(t, chat(`{"type":"image_url","image_url":{"url":"`+testPNG.dataURL+`"}}`))
	got := Keep(record, verifier(covered("screened", testPNG), &calls), imagesOnly()).TooLarge()
	if got.Kept != 0 || got.Redacted != 1 {
		t.Fatalf("kept %d redacted %d, want 0 1", got.Kept, got.Redacted)
	}
	want := withCounts(chat(`{"type":"image_url","image_url":`+markerJSON(testPNG.dataURL, "data_url", "image/png", "record_too_large")+`}`),
		`"multimodal_redacted_parts":1`)
	requireJSON(t, "record", got.Record, want)
	requireDecisions(t, got.Decisions, map[Decision]int{{"redacted", "image", "record_too_large"}: 1})
}

// headerless is media with no magic bytes, so only its slot or MIME type
// can say what it is.
var headerless = func() media {
	raw := bytes.Repeat([]byte("12345678"), 20)
	b64 := base64.StdEncoding.EncodeToString(raw)
	return media{raw: raw, b64: b64, dataURL: "data:image/png;base64," + b64}
}()

// The marker keeps only a valid MIME type, but the keep decision must see
// the hint as sent: an audio hint the marker drops still marks audio.
func TestKeepNeverKeepsMediaWhoseMIMEHintSaysAudio(t *testing.T) {
	cases := map[string]string{
		"hint the marker drops": `{"type":"image","media_type":"audio/pcm; codecs=\"pcm\"","data":"` + headerless.b64 + `"}`,
		"mixed case major":      `{"type":"image","media_type":"Audio/pcm","data":"` + headerless.b64 + `"}`,
	}
	for name, part := range cases {
		t.Run(name, func(t *testing.T) {
			calls := 0
			got := Keep(decodeJSON(t, chat(part)), verifier(covered("screened", headerless), &calls), imagesOnly())
			if got.Kept != 0 {
				t.Fatalf("kept %d parts with an audio hint", got.Kept)
			}
			requireDecisions(t, got.Decisions, map[Decision]int{{"redacted", "audio", "modality_not_allowed"}: 1})
		})
	}
}

// Raw media under an audio or video key is never kept, whatever the check
// saw. (The earlier uploader ignored the key here; this only redacts more.)
func TestKeepNeverKeepsRawMediaUnderAnAudioOrVideoKey(t *testing.T) {
	cases := map[string]string{
		"multi_modal_data audio": `{"multi_modal_data":{"audio":"` + headerless.b64 + `"}}`,
		"mm_data video list":     `{"mm_data":{"video":["` + headerless.b64 + `"]}}`,
		"inline_data mixed case": `{"inline_data":{"mime_type":"Audio/pcm","data":"` + headerless.b64 + `"}}`,
	}
	for name, request := range cases {
		t.Run(name, func(t *testing.T) {
			calls := 0
			text := `{"event_type":"request_payload","payload":{"request":` + request + `}}`
			got := Keep(decodeJSON(t, text), verifier(covered("screened", headerless), &calls), imagesOnly())
			if got.Kept != 0 || got.Redacted != 1 {
				t.Fatalf("kept %d redacted %d, want 0 1", got.Kept, got.Redacted)
			}
		})
	}
}

// Base64 with extra padding does not decode under Python's strict decoder,
// so it is never matched to covered bytes.
func TestKeepDoesNotKeepBase64WithExtraPadding(t *testing.T) {
	for name, size := range map[string]int{"after a whole quad": 135, "two after three characters": 134} {
		t.Run(name, func(t *testing.T) {
			raw := append([]byte("\x89PNG\r\n\x1a\n"), bytes.Repeat([]byte{7}, size-8)...)
			padded := media{raw: raw, b64: base64.StdEncoding.EncodeToString(raw)}
			// 135 bytes end on a whole quad; 134 end with one "=" already.
			padded.b64 += "="
			calls := 0
			got := Keep(decodeJSON(t, chat(`{"type":"image","data":"`+padded.b64+`"}`)), verifier(covered("screened", padded), &calls), imagesOnly())
			if got.Kept != 0 {
				t.Fatalf("kept %q", padded.b64[len(padded.b64)-4:])
			}
			requireDecisions(t, got.Decisions, map[Decision]int{{"redacted", "image", "not_in_verdict"}: 1})
		})
	}
}

// Keep picks the event as the earlier uploader did: a record's "event"
// object, whatever else the record holds.
func TestKeepUsesTheNestedEventForRequestOnlyAndCounts(t *testing.T) {
	calls := 0
	image := `{"type":"image_url","image_url":{"url":"` + testPNG.dataURL + `"}}`
	text := `{"event_type":"request_payload","event":{"payload":{"request":{"messages":[{"role":"user","content":[` + image +
		`]}]},"response":{"content":"` + testPNG.dataURL + `"}}}}`
	options := imagesOnly()
	options.RequestOnly = true
	got := Keep(decodeJSON(t, text), verifier(covered("screened", testPNG), &calls), options)
	if got.Kept != 1 || got.Redacted != 1 {
		t.Fatalf("kept %d redacted %d, want 1 1", got.Kept, got.Redacted)
	}
	want := `{"event_type":"request_payload","event":{"payload":{"request":{"messages":[{"role":"user","content":[` + image +
		`]}]},"multimodal_kept_parts":1,"response":{"content":` + markerJSON(testPNG.dataURL, "data_url", "image/png", "response_media") +
		`},"multimodal_redacted_parts":1}}}`
	requireJSON(t, "record", got.Record, want)
}

func TestKeptDecisionsAreUnscreenedWhenTheCheckSaysNothing(t *testing.T) {
	calls := 0
	record := decodeJSON(t, chat(`{"type":"image_url","image_url":{"url":"`+testPNG.dataURL+`"}}`))
	got := Keep(record, verifier(covered("", testPNG), &calls), imagesOnly())
	requireDecisions(t, got.Decisions, map[Decision]int{{"kept", "image", "unscreened"}: 1})
}

// Bytes sent as audio are never kept, even when another occurrence spells
// them differently, such as raw base64 in one part and a data URL in another.
func TestKeepRedactsAudioBytesSpelledDifferentlyInAnImageSlot(t *testing.T) {
	calls := 0
	record := decodeJSON(t, chat(
		`{"type":"input_audio","input_audio":{"data":"`+headerless.b64+`","format":"pcm16"}}`,
		`{"type":"image_url","image_url":{"url":"data:image/png;base64,`+headerless.b64+`"}}`,
	))
	got := Keep(record, verifier(covered("screened", headerless), &calls), imagesOnly())
	if got.Kept != 0 {
		t.Fatalf("kept %d parts whose bytes were also sent as audio", got.Kept)
	}
	requireDecisions(t, got.Decisions, map[Decision]int{{"redacted", "audio", "modality_not_allowed"}: 2})
}

// An audio MIME hint next to a data URL marks the media audio, whichever of
// the two names a type.
func TestKeepNeverKeepsADataURLWhoseHintOrOwnTypeSaysAudio(t *testing.T) {
	cases := map[string]string{
		"audio hint, image data URL": `{"type":"image","media_type":"audio/pcm","data":"data:image/png;base64,` + headerless.b64 + `"}`,
		"image hint, audio data URL": `{"type":"image","media_type":"image/png","data":"data:audio/pcm;base64,` + headerless.b64 + `"}`,
	}
	for name, part := range cases {
		t.Run(name, func(t *testing.T) {
			calls := 0
			got := Keep(decodeJSON(t, chat(part)), verifier(covered("screened", headerless), &calls), imagesOnly())
			if got.Kept != 0 {
				t.Fatalf("kept %d parts with an audio type", got.Kept)
			}
			requireDecisions(t, got.Decisions, map[Decision]int{{"redacted", "audio", "modality_not_allowed"}: 1})
		})
	}
}

// A scalar "event" member is not the event, so the response is still split
// off and redacted under RequestOnly.
func TestKeepRequestOnlyRedactsTheResponseBesideAScalarEvent(t *testing.T) {
	calls := 0
	text := `{"event_type":"request_payload","event":"x","payload":{"request":{"messages":[{"role":"user","content":[` +
		`{"type":"image_url","image_url":{"url":"` + testPNG.dataURL + `"}}]}]},` +
		`"response":{"content":"` + testPNG.dataURL + `"}}}`
	options := imagesOnly()
	options.RequestOnly = true
	got := Keep(decodeJSON(t, text), verifier(covered("screened", testPNG), &calls), options)
	if got.Kept != 1 || got.Redacted != 1 {
		t.Fatalf("kept %d redacted %d, want 1 1", got.Kept, got.Redacted)
	}
	requireDecisions(t, got.Decisions, map[Decision]int{
		{"kept", "image", "screened"}:           1,
		{"redacted", "image", "response_media"}: 1,
	})
}

// Hints beside kept media are checked by field: detail and format are plain
// words and MIME fields a type/subtype, so a path-like value is dropped.
func TestKeptPartDropsAHintThatIsNotItsFieldsShape(t *testing.T) {
	calls := 0
	record := decodeJSON(t, chat(`{"type":"image","detail":"//example.com/private","format":"png",`+
		`"media_type":"image/png","mime_type":"//example.com/x","source":{"type":"base64","media_type":"image/png","data":"`+testPNG.b64+`"}}`))
	got := Keep(record, verifier(covered("screened", testPNG), &calls), imagesOnly())
	if got.Kept != 1 {
		t.Fatalf("kept %d, want 1", got.Kept)
	}
	want := withCounts(chat(`{"type":"image","format":"png","media_type":"image/png","source":{"media_type":"image/png","data":"`+testPNG.b64+`"}}`),
		`"multimodal_kept_parts":1`)
	requireJSON(t, "record", got.Record, want)
}

// A MIME hint beside kept media is kept only when it is a media type the
// uploader knows; a type/subtype shaped value such as a host and path, or
// an unknown type, is dropped.
func TestKeptPartKeepsOnlyAKnownMIMEHint(t *testing.T) {
	for _, hint := range []string{"example.com/private", "image/x-private-marker", "text/plain"} {
		t.Run(hint, func(t *testing.T) {
			calls := 0
			record := decodeJSON(t, chat(`{"type":"image","media_type":"image/png","mime_type":"`+hint+`",`+
				`"source":{"type":"base64","media_type":"image/png","data":"`+testPNG.b64+`"}}`))
			got := Keep(record, verifier(covered("screened", testPNG), &calls), imagesOnly())
			if got.Kept != 1 {
				t.Fatalf("kept %d, want 1", got.Kept)
			}
			want := withCounts(chat(`{"type":"image","media_type":"image/png","source":{"media_type":"image/png","data":"`+testPNG.b64+`"}}`),
				`"multimodal_kept_parts":1`)
			requireJSON(t, "record", got.Record, want)
		})
	}
}

// An audio hint on the part is not erased by an image hint closer to the
// media.
func TestKeepKeepsAnOuterAudioHintOverAnInnerImageHint(t *testing.T) {
	calls := 0
	part := `{"type":"file","mime_type":"audio/pcm","file":{"mime_type":"image/png","data":"data:image/png;base64,` + headerless.b64 + `"}}`
	got := Keep(decodeJSON(t, chat(part)), verifier(covered("screened", headerless), &calls), imagesOnly())
	if got.Kept != 0 {
		t.Fatalf("kept %d parts with an audio hint", got.Kept)
	}
	requireDecisions(t, got.Decisions, map[Decision]int{{"redacted", "audio", "modality_not_allowed"}: 1})
}

// A bare record's response is redacted under RequestOnly even when the
// record also has an object "event" member without one.
func TestKeepRequestOnlyRedactsTheResponseBesideAnObjectEvent(t *testing.T) {
	calls := 0
	image := `{"type":"image_url","image_url":{"url":"` + testPNG.dataURL + `"}}`
	text := `{"event_type":"request_payload","event":{},"payload":{"request":{"messages":[{"role":"user","content":[` + image +
		`]}]},"response":{"content":[` + image + `]}}}`
	options := imagesOnly()
	options.RequestOnly = true
	got := Keep(decodeJSON(t, text), verifier(covered("screened", testPNG), &calls), options)
	if got.Kept != 1 || got.Redacted != 1 {
		t.Fatalf("kept %d redacted %d, want 1 1", got.Kept, got.Redacted)
	}
	requireDecisions(t, got.Decisions, map[Decision]int{
		{"kept", "image", "screened"}:           1,
		{"redacted", "image", "response_media"}: 1,
	})
}

// Bytes sent as audio in a response that RequestOnly sets aside still keep
// the same bytes in the request from being kept.
func TestKeepRequestOnlyVetoesRequestBytesTheResponseSentAsAudio(t *testing.T) {
	calls := 0
	text := `{"event_type":"request_payload","payload":{"request":{"messages":[{"role":"user","content":[` +
		`{"type":"image_url","image_url":{"url":"data:image/png;base64,` + headerless.b64 + `"}}]}]},` +
		`"response":{"content":[{"type":"input_audio","input_audio":{"data":"` + headerless.b64 + `","format":"pcm16"}}]}}}`
	options := imagesOnly()
	options.RequestOnly = true
	got := Keep(decodeJSON(t, text), verifier(covered("screened", headerless), &calls), options)
	if got.Kept != 0 {
		t.Fatalf("kept %d request parts whose bytes the response sent as audio", got.Kept)
	}
	requireDecisions(t, got.Decisions, map[Decision]int{
		{"redacted", "audio", "modality_not_allowed"}: 1,
		{"redacted", "audio", "response_media"}:       1,
	})
}

// A response part sent as audio is reported as audio, the modality it is
// vetoed as, even when its data URL says image; an ordinary response image
// is still reported as an image.
func TestKeepRequestOnlyReportsAResponsePartAsTheModalityItIsVetoedAs(t *testing.T) {
	calls := 0
	text := `{"event_type":"request_payload","payload":{"request":{"messages":[{"role":"user","content":[` +
		`{"type":"image_url","image_url":{"url":"data:image/png;base64,` + headerless.b64 + `"}}]}]},` +
		`"response":{"content":[{"type":"input_audio","input_audio":{"data":"data:image/png;base64,` + headerless.b64 + `"}},` +
		`{"type":"image_url","image_url":{"url":"` + testPNG.dataURL + `"}}]}}}`
	options := imagesOnly()
	options.RequestOnly = true
	got := Keep(decodeJSON(t, text), verifier(covered("screened", headerless), &calls), options)
	requireDecisions(t, got.Decisions, map[Decision]int{
		{"redacted", "audio", "modality_not_allowed"}: 1,
		{"redacted", "audio", "response_media"}:       1,
		{"redacted", "image", "response_media"}:       1,
	})
}

// An audio type in any MIME key of a part marks it audio, whichever key is
// read first for the marker.
func TestKeepNeverKeepsAPartWithAnAudioTypeInAnyMIMEKey(t *testing.T) {
	calls := 0
	part := `{"type":"file","media_type":"image/png","mime_type":"audio/pcm","data":"data:image/png;base64,` + headerless.b64 + `"}`
	got := Keep(decodeJSON(t, chat(part)), verifier(covered("screened", headerless), &calls), imagesOnly())
	if got.Kept != 0 {
		t.Fatalf("kept %d parts with an audio type", got.Kept)
	}
	requireDecisions(t, got.Decisions, map[Decision]int{{"redacted", "audio", "modality_not_allowed"}: 1})
}
