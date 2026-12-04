// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package redact

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"io"
	"maps"
	"regexp"
	"strings"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/transform/jsonvalue"
)

// Keep is redaction that may keep media an outside check covers. The check
// covers media by the SHA-256 of its decoded bytes. A record keeps its media
// only when every media occurrence the redaction finds is covered and of a
// modality that may be kept; otherwise all of its media is redacted. Audio
// and video are never kept.
//
// Two walks share the redaction code. A probe walk on a copy finds every
// occurrence and asks the Verifier once, at the first one. If anything may
// be kept, a second walk on the record keeps the covered occurrences, matched
// by their text, and redacts the rest. Every marker gets a "reason"; the
// record gets multimodal_kept_parts beside multimodal_redacted_parts.

// Reasons written into markers and decisions.
const (
	ReasonKeepOff           = "cleared_media_off"
	ReasonReference         = "reference"
	ReasonNotCovered        = "not_in_verdict"
	ReasonRecordNotCovered  = "record_not_covered"
	ReasonModalityNotKept   = "modality_not_allowed"
	ReasonRecordTooLarge    = "record_too_large"
	ReasonResponseMedia     = "response_media"
	OutcomeKept             = "kept"
	OutcomeRedacted         = "redacted"
	defaultCoverageReason   = "not_covered"
	defaultKeptReason       = "unscreened"
	responseKey             = "response"
	keptHintMaxLen          = 64
	modalityAudio           = "audio"
	modalityVideo           = "video"
	modalityImage           = "image"
	modalityOther           = "other"
	modalityFile            = "file"
	multimodalKeptPartsKey  = "multimodal_kept_parts"
	multimodalRedactedParts = "multimodal_redacted_parts"
)

// Coverage is an outside check's answer for one record's media.
type Coverage struct {
	// Hold means the answer may still come; the caller retries the record
	// later. HoldFor is how long it may still take.
	Hold    bool
	HoldFor time.Duration
	// Covered maps the hex SHA-256 of decoded media bytes to the modality
	// the check saw (image, video or audio). Empty means nothing is covered.
	Covered map[string]string
	// Reason is written into every marker when nothing is covered.
	Reason string
	// KeptReason is the decision reason for kept occurrences, such as
	// screened; empty means unscreened.
	KeptReason string
}

// Verifier returns the record's coverage. Keep calls it at most once, and
// only for a record with media.
type Verifier func() Coverage

// KeepOptions shape Keep.
type KeepOptions struct {
	// Keep enables keeping. When false, Keep still asks the Verifier (its
	// caller may label the record) and redacts everything with
	// ReasonKeepOff.
	Keep bool
	// Modalities that may be kept. Audio and video never are.
	Modalities map[string]bool
	// RequestOnly decides on the request alone: a "response" in the payload
	// or event is set aside and all of its media is redacted.
	RequestOnly bool
}

// Decision counts one occurrence's outcome: kept or redacted, its modality
// (image, video, audio or other) and the reason.
type Decision struct {
	Outcome, Modality, Reason string
}

// KeepResult is what Keep did to one record.
type KeepResult struct {
	Record   *jsonvalue.Value
	Redacted int
	Kept     int
	// Full is the record with every occurrence redacted, for a caller that
	// finds the kept record too large; see TooLarge.
	Full         *jsonvalue.Value
	FullRedacted int
	Hold         bool
	HoldFor      time.Duration
	// Media reports that the record (its request, under RequestOnly) has
	// media, so the Verifier was asked.
	Media     bool
	Decisions map[Decision]int
}

// TooLarge returns the fully redacted result, with every kept decision
// counted as redacted for ReasonRecordTooLarge.
func (r KeepResult) TooLarge() KeepResult {
	out := r
	out.Record, out.Redacted, out.Kept = r.Full, r.FullRedacted, 0
	out.Decisions = make(map[Decision]int, len(r.Decisions))
	for decision, count := range r.Decisions {
		if decision.Outcome == OutcomeKept {
			decision = Decision{OutcomeRedacted, decision.Modality, ReasonRecordTooLarge}
		}
		out.Decisions[decision] += count
	}
	return out
}

// Keep redacts record, keeping the media verify covers. Containers in record
// are changed in place unless RequestOnly splits off a response, which works
// on a copy.
func Keep(record *jsonvalue.Value, verify Verifier, opts KeepOptions) KeepResult {
	decisions := map[Decision]int{}
	result := keepRecord(record, verify, opts, decisions, nil)
	result.Decisions = decisions
	return result
}

// keepRecord is Keep on one record. vetoed maps decoded digests that were
// sent as audio or video outside record, such as in a set-aside response,
// to that modality.
func keepRecord(record *jsonvalue.Value, verify Verifier, opts KeepOptions, decisions map[Decision]int, vetoed map[string]string) KeepResult {
	if opts.RequestOnly && record.Kind() == jsonvalue.Object {
		if result, split := keepRequestOnly(record, verify, opts, decisions); split {
			return result
		}
	}
	p := &probe{verify: verify, opts: opts}
	target := record
	if opts.Keep {
		target = record.Clone()
	}
	redactedCopy, redacted := (&walker{policy: p.ask}).redactTree(target)
	if len(p.parts) == 0 {
		return KeepResult{Record: record, Full: record}
	}
	setCounts(redactedCopy, redacted, 0)
	copyResult := KeepResult{Record: redactedCopy, Redacted: redacted, Full: redactedCopy, FullRedacted: redacted, Media: true}
	if p.coverage.Hold {
		copyResult.Hold, copyResult.HoldFor = true, p.coverage.HoldFor
		return copyResult
	}
	covered := p.coverage.Covered
	// Bytes sent as audio or video anywhere in the record are never kept,
	// however another occurrence spells them (raw base64 or a data URL).
	vetoed = maps.Clone(vetoed)
	if vetoed == nil {
		vetoed = map[string]string{}
	}
	for _, part := range p.parts {
		if modality := part.modality(covered); part.hasDigest && isAudioOrVideo(modality) && vetoed[part.digest] == "" {
			vetoed[part.digest] = modality
		}
	}
	// Kept media is matched by its text, so a text is audio or video if any
	// of its occurrences is: the same bytes in an image slot must not keep
	// them.
	modalities := map[string]string{}
	for _, part := range p.parts {
		modality := part.modality(covered)
		if veto := vetoed[part.digest]; part.hasDigest && veto != "" && !isAudioOrVideo(modality) {
			modality = veto
		}
		if current := modalities[part.m.sha256]; !isAudioOrVideo(current) {
			modalities[part.m.sha256] = modality
		}
	}
	keep := map[string]bool{}
	missing := false
	if len(covered) > 0 && opts.Keep {
		for _, part := range p.parts {
			if !part.covered(covered) {
				missing = true
			}
		}
		for _, part := range p.parts {
			modality := modalities[part.m.sha256]
			allowed := opts.mayKeep(modality)
			switch {
			case missing:
				reason := ReasonModalityNotKept
				switch {
				case isReference(part.m):
					reason = ReasonReference
				case !part.covered(covered):
					reason = ReasonNotCovered
				case allowed:
					reason = ReasonRecordNotCovered
				}
				part.m.setReason(reason)
				decisions[Decision{OutcomeRedacted, modality, reason}]++
			case !allowed:
				part.m.setReason(ReasonModalityNotKept)
				decisions[Decision{OutcomeRedacted, modality, ReasonModalityNotKept}]++
			default:
				keep[part.m.sha256] = true
			}
		}
	} else {
		for _, part := range p.parts {
			decisions[Decision{OutcomeRedacted, modalities[part.m.sha256], part.m.reason}]++
		}
	}
	if len(keep) == 0 && !missing {
		return copyResult
	}
	reasons := make(map[string]string, len(p.parts))
	for _, part := range p.parts {
		reasons[part.m.sha256] = part.m.reason
	}
	kept := 0
	keeper := func(o occurrence) bool {
		if keep[o.m.sha256] {
			kept++
			return true
		}
		reason, ok := reasons[o.m.sha256]
		if !ok {
			reason = ReasonRecordNotCovered
		}
		o.m.reason = reason
		return false
	}
	out, redacted := (&walker{policy: keeper}).redactTree(record)
	keptReason := p.coverage.KeptReason
	if keptReason == "" {
		keptReason = defaultKeptReason
	}
	for _, part := range p.parts {
		if keep[part.m.sha256] {
			decisions[Decision{OutcomeKept, modalities[part.m.sha256], keptReason}]++
		}
	}
	setCounts(out, redacted, kept)
	return KeepResult{
		Record: out, Redacted: redacted, Kept: kept,
		Full: copyResult.Full, FullRedacted: copyResult.FullRedacted, Media: true,
	}
}

// keepRequestOnly decides on the request alone, then redacts the response
// on its own, even where its bytes match a kept request image. Every
// response either event rule could mean is set aside: "response" and
// "payload.response" on the record and on an object "event" member. split
// is false when the record has none.
func keepRequestOnly(record *jsonvalue.Value, verify Verifier, opts KeepOptions, decisions map[Decision]int) (KeepResult, bool) {
	working := record.Clone()
	type setAside struct {
		path     []string
		response *jsonvalue.Value
	}
	var responses []setAside
	for _, path := range responsePaths(working) {
		holder := objectAt(working, path)
		responses = append(responses, setAside{path, holder.Get(responseKey)})
		holder.Delete(responseKey)
	}
	if len(responses) == 0 {
		return KeepResult{}, false
	}

	// The response is redacted first, so bytes it sent as audio or video
	// still keep the same bytes in the request from being kept.
	vetoed := map[string]string{}
	responder := func(o occurrence) bool {
		o.m.reason = ReasonResponseMedia
		modality := mediaModality(o.m.rawMIME, o.field+" "+o.hint)
		if modality == modalityFile {
			modality = modalityOther
		}
		var digest string
		var head []byte
		decoded := false
		if o.isString && (o.m.kind == "data_url" || o.m.kind == "inline") {
			digest, head, decoded = decodedDigest(o.text)
		}
		// Audio or video stated or sniffed anywhere about the part is what
		// it is reported and vetoed as.
		if own := ownModality(o.m, head, decoded, o.hint+" "+o.field+" "+o.slot); own != "" {
			modality = own
		}
		decisions[Decision{OutcomeRedacted, modality, ReasonResponseMedia}]++
		if decoded && isAudioOrVideo(modality) && vetoed[digest] == "" {
			vetoed[digest] = modality
		}
		return false
	}
	responseRedacted := 0
	for i, aside := range responses {
		wrapper := jsonvalue.NewObject()
		wrapper.Set(responseKey, aside.response)
		wrapped, redacted := (&walker{policy: responder}).redactTree(wrapper)
		responses[i].response = wrapped.Get(responseKey)
		responseRedacted += redacted
	}
	result := keepRecord(working, verify, opts, decisions, vetoed)

	for _, target := range []struct {
		record         *jsonvalue.Value
		redacted, kept int
	}{
		{result.Record, result.Redacted + responseRedacted, result.Kept},
		{result.Full, result.FullRedacted + responseRedacted, 0},
	} {
		if target.record.Kind() != jsonvalue.Object {
			continue
		}
		for _, aside := range responses {
			if holder := objectAt(target.record, aside.path); holder != nil {
				holder.Set(responseKey, aside.response.Clone())
			}
		}
		setCounts(target.record, target.redacted, target.kept)
	}
	result.Redacted += responseRedacted
	result.FullRedacted += responseRedacted
	return result, true
}

// responsePaths lists the objects in record that hold a response: the
// record, its payload, an object "event" member and that event's payload,
// each when it is an object with a "response" member.
func responsePaths(record *jsonvalue.Value) [][]string {
	var paths [][]string
	bases := [][]string{nil}
	if event := record.Get("event"); event != nil && event.Kind() == jsonvalue.Object {
		bases = append(bases, []string{"event"})
	}
	for _, base := range bases {
		for _, path := range [][]string{base, append(append([]string{}, base...), "payload")} {
			if holder := objectAt(record, path); holder != nil && holder.Has(responseKey) {
				paths = append(paths, path)
			}
		}
	}
	return paths
}

// objectAt follows path through object members and returns the object
// there, or nil.
func objectAt(record *jsonvalue.Value, path []string) *jsonvalue.Value {
	current := record
	for _, key := range path {
		if current == nil || current.Kind() != jsonvalue.Object {
			return nil
		}
		current = current.Get(key)
	}
	if current == nil || current.Kind() != jsonvalue.Object {
		return nil
	}
	return current
}

// keepEvent picks the event: the record's "event" member when it is an
// object, else the record. (The earlier uploader took the member whatever
// its type, so a scalar one skipped the response split.) Record picks
// differently (see recordEvent); records Dynamo writes have no "event"
// member, so the two agree on them.
func keepEvent(record *jsonvalue.Value) *jsonvalue.Value {
	if event := record.Get("event"); event != nil && event.Kind() == jsonvalue.Object {
		return event
	}
	return record
}

// setCounts writes the part counts on an object record, removing a count
// that is zero.
func setCounts(record *jsonvalue.Value, redacted, kept int) {
	if record.Kind() != jsonvalue.Object {
		return
	}
	event := keepEvent(record)
	if event.Kind() != jsonvalue.Object {
		event = record
	}
	container := event
	if payload := event.Get("payload"); payload != nil && payload.Kind() == jsonvalue.Object {
		container = payload
	}
	for _, count := range []struct {
		key   string
		value int
	}{{multimodalRedactedParts, redacted}, {multimodalKeptPartsKey, kept}} {
		if count.value > 0 {
			container.Set(count.key, jsonvalue.NewInt(int64(count.value)))
		} else {
			container.Delete(count.key)
		}
	}
}

func (o KeepOptions) mayKeep(modality string) bool {
	return o.Modalities[modality] && !isAudioOrVideo(modality)
}

func isAudioOrVideo(modality string) bool {
	return modality == modalityAudio || modality == modalityVideo
}

// rawHint is the raw MIME type a keep decision reads when closer is found
// nearer the media than current: closer wins, as in the earlier uploader,
// unless only current names audio or video. Audio or video stated anywhere
// on the way to the media is never erased.
func rawHint(current, closer string) string {
	if namesAudioOrVideo(current) && !namesAudioOrVideo(closer) {
		return current
	}
	return closer
}

// namesAudioOrVideo reports whether a MIME type as sent has an audio or
// video major type, compared in lower case.
func namesAudioOrVideo(mime string) bool {
	major, _, _ := strings.Cut(mime, "/")
	return isAudioOrVideo(pyLower(major))
}

// probe records every occurrence of the first walk and keeps nothing.
type probe struct {
	verify   Verifier
	opts     KeepOptions
	asked    bool
	coverage Coverage
	parts    []probePart
}

type probePart struct {
	m *marker
	// digest is the SHA-256 of the decoded bytes, when they decode.
	digest    string
	hasDigest bool
	// own is audio or video when the slot or the bytes say so.
	own string
}

func (p probePart) covered(covered map[string]string) bool {
	_, ok := covered[p.digest]
	return p.hasDigest && ok
}

// modality is the part's slot or byte modality, else what the check saw,
// else its MIME type's.
func (p probePart) modality(covered map[string]string) string {
	if p.own != "" {
		return p.own
	}
	if seen := covered[p.digest]; p.hasDigest && seen != "" {
		return seen
	}
	return markerModality(p.m)
}

func (p *probe) ask(o occurrence) bool {
	if !p.asked {
		p.asked = true
		if p.verify != nil {
			p.coverage = p.verify()
		}
		if !p.coverage.Hold && len(p.coverage.Covered) == 0 && p.coverage.Reason == "" {
			p.coverage.Reason = defaultCoverageReason
		}
	}
	part := probePart{m: o.m}
	var head []byte
	if o.isString && (o.m.kind == "data_url" || o.m.kind == "inline") {
		part.digest, head, part.hasDigest = decodedDigest(o.text)
	}
	part.own = ownModality(o.m, head, part.hasDigest, o.hint+" "+o.field+" "+o.slot)
	switch {
	case !p.opts.Keep:
		o.m.reason = ReasonKeepOff
	case p.coverage.Hold:
	case len(p.coverage.Covered) == 0:
		o.m.reason = p.coverage.Reason
	default:
		// Final unless another occurrence is not covered, or the same text
		// is audio or video elsewhere in the record.
		o.m.reason = p.reason(part)
	}
	p.parts = append(p.parts, part)
	return false
}

func (p *probe) reason(part probePart) string {
	switch {
	case isReference(part.m):
		return ReasonReference
	case !part.covered(p.coverage.Covered):
		return ReasonNotCovered
	case !p.opts.mayKeep(part.modality(p.coverage.Covered)):
		return ReasonModalityNotKept
	}
	// Covered and allowed: this copy is used only when the kept record is
	// too large.
	return ReasonRecordTooLarge
}

func isReference(m *marker) bool { return m.kind == "url" || m.kind == "file_id" }

// markerModality is image, video or audio from the MIME type as sent, else
// other. The major type is compared in lower case, so Audio/pcm is audio.
func markerModality(m *marker) string {
	major, _, _ := strings.Cut(m.rawMIME, "/")
	switch major = pyLower(major); major {
	case modalityImage, modalityVideo, modalityAudio:
		return major
	}
	return modalityOther
}

// ownModality is audio or video when the media was sent as that (by MIME
// type, content part, field or raw media key) or its bytes are, else empty.
// The field and raw key only redact more than the earlier uploader did.
func ownModality(m *marker, head []byte, decoded bool, hint string) string {
	declared := markerModality(m)
	hint = pyLower(hint)
	found := ""
	if decoded {
		found, _, _ = strings.Cut(sniffBytes(head), "/")
	}
	switch {
	case declared == modalityAudio || found == modalityAudio || strings.Contains(hint, modalityAudio):
		return modalityAudio
	case declared == modalityVideo || found == modalityVideo || strings.Contains(hint, modalityVideo):
		return modalityVideo
	}
	return ""
}

// mediaModality classifies a redacted occurrence from its MIME type, then
// its field and slot.
func mediaModality(mime string, hint string) string {
	major, _, _ := strings.Cut(mime, "/")
	switch major = pyLower(major); major {
	case modalityImage, modalityVideo, modalityAudio:
		return major
	case "application":
		return modalityFile
	}
	hint = pyLower(hint)
	for _, modality := range []string{modalityImage, modalityVideo, modalityAudio} {
		if strings.Contains(hint, modality) {
			return modality
		}
	}
	for _, word := range []string{"file", "pdf", "document"} {
		if strings.Contains(hint, word) {
			return modalityFile
		}
	}
	return modalityOther
}

func sniffBytes(head []byte) string {
	for _, m := range magicMIME {
		if len(head) >= m.offset+len(m.magic) && string(head[m.offset:m.offset+len(m.magic)]) == m.magic {
			return m.mime
		}
	}
	return ""
}

// sniffHeadBytes is enough of the decoded bytes for every magic number.
const sniffHeadBytes = 16

// decodedDigest hashes the bytes a base64 data URL or raw base64 string
// holds, as Python 3.12's base64.b64decode(validate=True) reads them after
// whitespace is removed: base64 characters with exactly the padding their
// length needs. It returns the first bytes for sniffing.
func decodedDigest(text string) (digest string, head []byte, ok bool) {
	text = pyStrip(text)
	if isDataURL(text) {
		header, body, found := strings.Cut(text, ",")
		if !found {
			return "", nil, false
		}
		params := ""
		if _, rest, hasParams := strings.Cut(header, ";"); hasParams {
			params = rest
		}
		if !hasBase64Flag(params) {
			return "", nil, false
		}
		text = body
	}
	if strings.IndexFunc(text, isPySpace) >= 0 {
		text = strings.Map(func(r rune) rune {
			if isPySpace(r) {
				return -1
			}
			return r
		}, text)
	}
	if text == "" || !base64Text.MatchString(text) {
		return "", nil, false
	}
	hash := sha256.New()
	var first headWriter
	if _, err := io.Copy(io.MultiWriter(hash, &first), base64.NewDecoder(base64.StdEncoding, strings.NewReader(text))); err != nil {
		return "", nil, false
	}
	return hex.EncodeToString(hash.Sum(nil)), first.bytes, true
}

var base64Text = regexp.MustCompile(`^[A-Za-z0-9+/]*={0,2}$`)

type headWriter struct{ bytes []byte }

func (w *headWriter) Write(p []byte) (int, error) {
	if room := sniffHeadBytes - len(w.bytes); room > 0 {
		w.bytes = append(w.bytes, p[:min(room, len(p))]...)
	}
	return len(p), nil
}

// keptWordHint is a detail or format value, such as high or png.
var keptWordHint = regexp.MustCompile(`^[A-Za-z0-9._+-]{1,64}$`).MatchString

// keptMIMEHint is a media type the uploader knows from the bytes it sniffs,
// such as image/png. Any other value, even one shaped as type/subtype such
// as a host and path, is not kept.
func keptMIMEHint(text string) bool { return knownMIME[strings.ToLower(text)] }

var knownMIME = func() map[string]bool {
	known := map[string]bool{}
	for _, magic := range magicMIME {
		known[magic.mime] = true
	}
	return known
}()

var keptHintKeys = func() map[string]func(string) bool {
	keys := map[string]func(string) bool{"detail": keptWordHint, "format": keptWordHint}
	for _, key := range mimeHintKeys {
		keys[key] = keptMIMEHint
	}
	return keys
}()

// keptHints are the short hint fields kept beside kept media: detail and
// format holding a plain word, and MIME type keys holding a media type the
// uploader knows, so no URL, path or other value rides along. (The earlier
// uploader took any of A-Za-z0-9.+/_- in every field, so //host/path
// passed.)
func keptHints(container *jsonvalue.Value) []jsonvalue.Member {
	var hints []jsonvalue.Member
	for _, member := range container.Members() {
		shape := keptHintKeys[member.Key]
		if text, ok := member.Value.String(); ok && shape != nil && len(text) <= keptHintMaxLen && shape(text) {
			hints = append(hints, member)
		}
	}
	return hints
}

// keptValue is original with only the path to the kept string and its short
// hints left.
func keptValue(original *jsonvalue.Value, path []string) *jsonvalue.Value {
	if len(path) == 0 || original.Kind() != jsonvalue.Object {
		return original
	}
	rebuilt := jsonvalue.NewObject()
	for _, hint := range keptHints(original) {
		rebuilt.Set(hint.Key, hint.Value)
	}
	rebuilt.Set(path[0], keptValue(original.Get(path[0]), path[1:]))
	return rebuilt
}
