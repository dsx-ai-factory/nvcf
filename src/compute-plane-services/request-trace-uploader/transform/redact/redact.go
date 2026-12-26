// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package redact replaces multimodal media in request trace records with
// markers, so images, audio, video and files never leave the pod.
//
// It is an exact port of the earlier Python uploader's redaction (version 3):
// the same media detection, marker object, inline token, MIME sniffing, and
// part count, so redacted rows keep their shape. Media is found three ways:
//
//  1. Media content parts keep their type and get a marker in place of their
//     media field; every other field of the part is dropped.
//  2. Fields known to hold raw media (images, b64_json, multi_modal_data,
//     inline audio data and similar) are replaced by a marker. In
//     multi_modal_data and mm_data, decoded media, such as audio samples as
//     a list of numbers or an object, is replaced as a whole; a number beside
//     it, such as the sampling rate, stays.
//  3. In any other string, each media data URL and each long base64 run is
//     replaced. A string that is only that media becomes the marker;
//     otherwise only the media text becomes an inline token. Base64 counts
//     as media when its characters look like media or when it decodes to
//     known media magic bytes, which catches quiet uncompressed audio.
//
// Lengths, thresholds and the marker's "bytes" count Unicode code points, as
// Python's len() does, and "sha256" hashes the media text's UTF-8 bytes.
//
// One difference is on purpose. A MIME type next to the media, such as
// media_type, an audio format or a data URL's own type, goes into the marker
// only when it is a media type; the earlier uploader copied any, so a hint
// holding media or other text survived redaction.
package redact

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/transform/jsonvalue"
)

// Version identifies this redaction algorithm. A transport prepared with a
// different version must be rebuilt from its source.
const Version = "v3"

func set(values ...string) map[string]bool {
	out := make(map[string]bool, len(values))
	for _, v := range values {
		out[v] = true
	}
	return out
}

var (
	multimodalPartTypes = set(
		"image_url", "input_audio", "file", "video_url", "audio_url",
		"image_embeds", "audio_embeds", "image_pil",
		"input_image", "input_file", "input_video",
		"image_file",
		"image", "audio", "video", "document", "container_upload",
		"pdf", "input_pdf", "image_base64",
	)
	// textCapablePartTypes may carry text rather than media.
	textCapablePartTypes = set("document")
	// textSourceTypes mark a source that holds text, not media.
	textSourceTypes = set("text", "content")
	// untypedMediaKeys hold media in a list item with no "type".
	untypedMediaKeys = []string{"image_url", "audio_url", "video_url", "input_audio", "image_embeds", "audio_embeds"}
	// mediaFieldOrder is where media lives inside a typed part, after the
	// part's own type.
	mediaFieldOrder = []string{
		"image_url", "video_url", "audio_url", "input_audio", "image", "audio", "video", "file", "pdf",
		"image_base64", "image_file", "file_data", "file_url", "file_id", "source", "data", "url",
		"b64_json", "base64",
	}
	// mediaStringKeys hold the content, or a reference to it, inside a
	// media value.
	mediaStringKeys    = []string{"url", "data", "file_data", "file_url", "file_id", "file_uri", "fileUri", "image_url", "b64_json", "base64"}
	mimeHintKeys       = []string{"media_type", "mime_type", "mimeType", "mime"}
	rawMediaStringKeys = set("b64_json", "partial_image_b64", "image_base64")
	rawMediaListKeys   = set("images")
	rawMediaMapKeys    = set("multi_modal_data", "mm_data")
	rawMediaObjectKeys = set("audio", "inline_data", "inlineData", "file_data", "fileData")

	mediaMIMEMajors            = set("image", "audio", "video", "font", "model")
	textualApplicationSubtypes = set("json", "xml", "javascript", "ecmascript", "x-javascript", "x-www-form-urlencoded", "sql", "yaml", "x-yaml", "toml")
)

const (
	// base64RunMinChars is the shortest base64 run inside other text that
	// counts as media, about 3 KiB decoded.
	base64RunMinChars = 4096
	// base64StringMinChars is the shortest whole string of base64 that
	// counts as media.
	base64StringMinChars = 1024
	// rawMediaMinChars is the shortest base64 treated as media in a field
	// known to hold raw media, as the earlier uploader does. A shorter value
	// decodes to at most 47 bytes and is kept; a data URL or URL in such a
	// field is replaced at any length.
	rawMediaMinChars = 64
)

var magicMIME = []struct {
	offset int
	magic  string
	mime   string
}{
	{0, "\x89PNG", "image/png"},
	{0, "\xff\xd8\xff", "image/jpeg"},
	{0, "GIF8", "image/gif"},
	{0, "%PDF", "application/pdf"},
	{8, "WEBP", "image/webp"},
	{8, "WAVE", "audio/wav"},
	{8, "AIFF", "audio/aiff"},
	{8, "AIFC", "audio/aiff"},
	{8, "AVI ", "video/x-msvideo"},
	{0, "ID3", "audio/mpeg"},
	{0, "\xff\xfb", "audio/mpeg"},
	{0, "\xff\xf3", "audio/mpeg"},
	{0, "\xff\xf2", "audio/mpeg"},
	{0, "\xff\xf1", "audio/aac"},
	{0, "\xff\xf9", "audio/aac"},
	{0, "fLaC", "audio/flac"},
	{0, "OggS", "audio/ogg"},
	{0, "caff", "audio/x-caf"},
	{0, ".snd", "audio/basic"},
	{0, "#!AMR", "audio/amr"},
	{0, "\x1aE\xdf\xa3", "video/webm"},
	{4, "ftypM4A", "audio/mp4"},
	{4, "ftyp", "video/mp4"},
	{0, "PK\x03\x04", "application/zip"},
}

// mimeType is a MIME type that may be absent; absent is written as null.
// raw is the hint as sent, valid or not; only keep decisions read it, so an
// audio hint the marker drops still marks audio.
type mimeType struct {
	value string
	set   bool
	raw   string
}

func someMIME(value string) mimeType { return mimeType{value: value, set: true, raw: value} }

// marker describes one redacted media value. reason, when set, says why a
// keep policy redacted it; obj is the marker object once placed, so a later
// reason change reaches it. rawMIME is the type the earlier uploader would
// have written, which keep decisions classify by, except that an audio or
// video hint is never replaced by a closer hint or data URL of another type
// (see rawHint).
type marker struct {
	kind    string
	mime    mimeType
	rawMIME string
	bytes   int
	sha256  string
	reason  string
	obj     *jsonvalue.Value
}

func (m *marker) value() *jsonvalue.Value {
	out := jsonvalue.NewObject()
	out.Set("redacted", jsonvalue.NewString("multimodal"))
	out.Set("kind", jsonvalue.NewString(m.kind))
	if m.mime.set {
		out.Set("mime", jsonvalue.NewString(m.mime.value))
	} else {
		out.Set("mime", jsonvalue.NewNull())
	}
	out.Set("bytes", jsonvalue.NewInt(int64(m.bytes)))
	out.Set("sha256", jsonvalue.NewString(m.sha256))
	if m.reason != "" {
		out.Set("reason", jsonvalue.NewString(m.reason))
	}
	m.obj = out
	return out
}

func (m *marker) token() string {
	mime := "null"
	if m.mime.set {
		mime = m.mime.value
	}
	reason := ""
	if m.reason != "" {
		reason = " reason=" + m.reason
	}
	return "[redacted:multimodal kind=" + m.kind + " mime=" + mime + " bytes=" + strconv.Itoa(m.bytes) + " sha256=" + m.sha256 + reason + "]"
}

// setReason changes the reason, also on the placed marker object. An inline
// token already written keeps the reason it was written with.
func (m *marker) setReason(reason string) {
	m.reason = reason
	if m.obj != nil {
		m.obj.Set("reason", jsonvalue.NewString(reason))
	}
}

func newMarker(text, kind string, mime mimeType) marker {
	raw := mime.raw
	switch kind {
	case "data_url":
		if own, ok := dataURLMIME(text); ok {
			raw = rawHint(raw, own)
			if isMediaType(own) {
				mime = someMIME(own)
			}
		}
	case "inline":
		if !mime.set || raw == "" {
			if sniffed, ok := sniffMIME(text); ok {
				if !mime.set {
					mime = someMIME(sniffed)
				}
				if raw == "" {
					raw = sniffed
				}
			}
		}
	}
	sum := sha256.Sum256([]byte(text))
	return marker{kind: kind, mime: mime, rawMIME: raw, bytes: jsonvalue.CodePoints(text), sha256: hex.EncodeToString(sum[:])}
}

// occurrence is one media value the walk found, shown to a keep policy
// before it is replaced.
type occurrence struct {
	// text is the media string; isString is false for other values, such
	// as an embedding list, which are never kept.
	text     string
	isString bool
	field    string
	// hint is the enclosing content part's type and keys, when the media is
	// in a content part.
	hint string
	// slot is the raw media key or multi_modal_data modality that holds
	// the media, when it is raw media.
	slot string
	m    *marker
}

// walker is one redaction walk. With a nil policy it redacts all media.
type walker struct {
	// policy returns true to keep the value in place. It may set the
	// marker's reason.
	policy func(occurrence) bool
	hint   string
	slot   string
	// kept holds string nodes the policy kept in place, so the string walk
	// that follows does not ask about them again.
	kept map[*jsonvalue.Value]bool
}

// ask returns the marker for a media value, or nil when the policy keeps it.
func (w *walker) ask(text string, isString bool, field string, m marker) *marker {
	if w.policy != nil && w.policy(occurrence{text: text, isString: isString, field: field, hint: w.hint, slot: w.slot, m: &m}) {
		return nil
	}
	return &m
}

func (w *walker) stringMarker(text, field string, mime mimeType) *marker {
	return w.ask(text, true, field, newMarker(text, mediaKind(text, field), mime))
}

// valueMarker marks any value. A value that is not a string, such as an
// embedding list, is hashed as its canonical JSON.
func (w *walker) valueMarker(v *jsonvalue.Value, field string, mime mimeType) *marker {
	if text, ok := v.String(); ok {
		return w.stringMarker(text, field, mime)
	}
	return w.ask("", false, field, newMarker(string(jsonvalue.CanonicalSorted(v)), "inline", mime))
}

func (w *walker) keep(node *jsonvalue.Value) {
	if w.kept == nil {
		w.kept = map[*jsonvalue.Value]bool{}
	}
	w.kept[node] = true
}

// Record redacts media anywhere in a decoded record and returns the record,
// possibly replaced when it is a bare string, with the number of media parts
// replaced. Containers are changed in place. When anything was replaced and
// the record is an object, the count is stored as multimodal_redacted_parts
// on the payload, or on the event when there is no payload object.
func Record(record *jsonvalue.Value) (*jsonvalue.Value, int) {
	wasObject := record.Kind() == jsonvalue.Object
	root, count := (&walker{}).redactTree(record)
	if count > 0 && wasObject {
		countContainer(root).Set("multimodal_redacted_parts", jsonvalue.NewInt(int64(count)))
	}
	return root, count
}

// recordEvent picks the event as suppression picks it: a record with its
// own event_type is bare, whatever its "event" field holds.
func recordEvent(root *jsonvalue.Value) *jsonvalue.Value {
	if nested := root.Get("event"); nested != nil && nested.Kind() == jsonvalue.Object && !root.Has("event_type") {
		return nested
	}
	return root
}

// countContainer is where a record's part counts go: the event's payload
// object, or the event.
func countContainer(root *jsonvalue.Value) *jsonvalue.Value {
	event := recordEvent(root)
	if payload := event.Get("payload"); payload != nil && payload.Kind() == jsonvalue.Object {
		return payload
	}
	return event
}

func (w *walker) redactTree(root *jsonvalue.Value) (*jsonvalue.Value, int) {
	if text, ok := root.String(); ok {
		if replaced, count := w.redactString(text); count > 0 {
			return replaced, count
		}
		return root, 0
	}
	type item struct {
		node   *jsonvalue.Value
		inList bool
	}
	count := 0
	stack := []item{{node: root}}
	for len(stack) > 0 {
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		node := top.node
		switch node.Kind() {
		case jsonvalue.Object:
			switch w.redactMediaPart(node, top.inList) {
			case partRedacted:
				count++
				continue
			case partKept:
				continue
			}
			members := node.Members()
			for i := range members {
				key, value := members[i].Key, members[i].Value
				switch {
				case rawMediaStringKeys[key] || rawMediaListKeys[key] || rawMediaMapKeys[key] || rawMediaObjectKeys[key]:
					count += w.redactRawMediaField(node, key, value)
					value = node.Get(key)
				case key == "result" && isString(node.Get("type"), "image_generation_call"):
					// The Responses API image_generation_call.result is raw base64.
					if m := w.rawMediaMarker(value, key, mimeType{}); m != nil {
						node.Set(key, m.value())
						count++
						continue
					}
				}
				if text, ok := value.String(); ok && !w.kept[value] {
					if replaced, found := w.redactString(text); found > 0 {
						node.Set(key, replaced)
						count += found
					}
				} else if kind := value.Kind(); kind == jsonvalue.Object || kind == jsonvalue.Array {
					stack = append(stack, item{node: value})
				}
			}
		case jsonvalue.Array:
			for i, value := range node.Items() {
				if text, ok := value.String(); ok && !w.kept[value] {
					if replaced, found := w.redactString(text); found > 0 {
						node.SetItem(i, replaced)
						count += found
					}
				} else if kind := value.Kind(); kind == jsonvalue.Object || kind == jsonvalue.Array {
					// A dict in a list may be a content part.
					stack = append(stack, item{node: value, inList: kind == jsonvalue.Object})
				}
			}
		}
	}
	return root, count
}

func isString(v *jsonvalue.Value, want string) bool {
	text, ok := v.String()
	return ok && text == want
}

// mediaResult is what mediaValueMarker found.
type mediaResult int

const (
	foundMedia mediaResult = iota
	textSource
	noMediaString
)

// partResult is what redactMediaPart did.
type partResult int

const (
	partNotMedia partResult = iota
	partRedacted
	partKept
)

// redactMediaPart redacts one content part in place, or keeps it when the
// policy keeps its media.
func (w *walker) redactMediaPart(part *jsonvalue.Value, inList bool) partResult {
	if w.policy != nil {
		w.hint = partHint(part)
		defer func() { w.hint = "" }()
	}
	partType, typed := part.Get("type").String()
	var candidates []string
	switch {
	case typed:
		if !multimodalPartTypes[partType] {
			return partNotMedia
		}
		candidates = append([]string{partType}, mediaFieldOrder...)
	case !part.Has("type") && inList && hasAny(part, untypedMediaKeys):
		candidates = untypedMediaKeys
	default:
		return partNotMedia
	}
	field := ""
	for _, key := range candidates {
		if v := part.Get(key); v != nil && v.Kind() != jsonvalue.Null {
			field = key
			break
		}
	}
	if field == "" {
		// No media field, for example {"type": "document", "text": "..."}.
		// Its strings still go through the string checks.
		return partNotMedia
	}
	value := part.Get(field)
	if text, ok := value.String(); ok && !typed && !looksLikeMedia(text) {
		// The untyped shorthand counts only when the value looks like media,
		// so {"image_url": "label"} in a schema example is kept.
		return partNotMedia
	}
	textCapable := typed && textCapablePartTypes[partType]
	if text, ok := value.String(); ok && textCapable && !looksLikeMedia(text) {
		return partNotMedia
	}
	partMIME := mimeHint(part, typed && partType == "input_audio")
	m, path, result := w.mediaValueMarker(value, field, partMIME)
	switch result {
	case textSource:
		return partNotMedia
	case noMediaString:
		if textCapable {
			return partNotMedia
		}
		m, path = w.valueMarker(value, field, partMIME), nil
	}
	if m == nil {
		// Kept: the part keeps its type, its short hints and the path to the
		// media; every other field is dropped, as when redacted.
		hints := keptHints(part)
		kept := keptValue(value, path)
		part.Clear()
		if typed {
			part.Set("type", jsonvalue.NewString(partType))
		}
		for _, hint := range hints {
			part.Set(hint.Key, hint.Value)
		}
		part.Set(field, kept)
		return partKept
	}
	part.Clear()
	if typed {
		part.Set("type", jsonvalue.NewString(partType))
	}
	part.Set(field, m.value())
	return partRedacted
}

// partHint is a content part's type and keys, which tell a policy what slot
// the media came in.
func partHint(part *jsonvalue.Value) string {
	words := []string{}
	if partType, ok := part.Get("type").String(); ok {
		words = append(words, partType)
	}
	for _, member := range part.Members() {
		words = append(words, member.Key)
	}
	return strings.Join(words, " ")
}

func hasAny(object *jsonvalue.Value, keys []string) bool {
	for _, key := range keys {
		if object.Has(key) {
			return true
		}
	}
	return false
}

// mediaValueMarker finds the media in one media field, looking inside an
// object value when needed. A MIME type stated closer to the media wins.
//
// When the policy keeps the media the marker is nil and path holds the keys
// from value down to it.
func (w *walker) mediaValueMarker(value *jsonvalue.Value, field string, mime mimeType) (m *marker, path []string, result mediaResult) {
	if value.Kind() != jsonvalue.Object {
		return w.valueMarker(value, field, mime), nil, foundMedia
	}
	if sourceType, ok := value.Get("type").String(); ok && textSourceTypes[sourceType] {
		return nil, nil, textSource
	}
	hint := mimeHint(value, field == "input_audio")
	if hint.set {
		mime.value, mime.set = hint.value, true
	}
	if hint.raw != "" {
		mime.raw = rawHint(mime.raw, hint.raw)
	}
	for _, key := range mediaStringKeys {
		if text, ok := value.Get(key).String(); ok {
			if m := w.stringMarker(text, key, mime); m != nil {
				return m, nil, foundMedia
			}
			return nil, []string{key}, foundMedia
		}
	}
	for _, key := range mediaStringKeys {
		if nested := value.Get(key); nested != nil && nested.Kind() == jsonvalue.Object {
			if m, path, result := w.mediaValueMarker(nested, key, mime); result == foundMedia {
				if m == nil {
					path = append([]string{key}, path...)
				}
				return m, path, foundMedia
			}
		}
	}
	return nil, nil, noMediaString
}

// mimeHint returns a MIME type stated next to the media, such as media_type.
// For audio, a "format" such as "wav" gives audio/wav. A hint that is not a
// media type is treated as absent, so the marker never carries its text.
//
// raw is the first non-empty hint as sent, as the earlier uploader read it,
// unless a later key holds an audio or video type: then that one.
func mimeHint(container *jsonvalue.Value, audio bool) mimeType {
	out := mimeType{}
	for _, key := range mimeHintKeys {
		text, ok := container.Get(key).String()
		if !ok || text == "" {
			continue
		}
		// The first key wins, as in the earlier uploader, but an audio or
		// video type under a later key is not lost.
		if out.raw == "" || (!namesAudioOrVideo(out.raw) && namesAudioOrVideo(text)) {
			out.raw = text
		}
		if !out.set && isMediaType(text) {
			out.value, out.set = text, true
		}
	}
	if audio && (!out.set || out.raw == "") {
		if format, ok := container.Get("format").String(); ok && format != "" {
			hint := "audio/" + pyLower(format)
			if !out.set && isMediaType(hint) {
				out.value, out.set = hint, true
			}
			if out.raw == "" {
				out.raw = hint
			}
		}
	}
	return out
}

// maxMediaTypeBytes bounds a MIME hint copied into a marker: two names of
// at most 127 characters each (RFC 6838) and the slash.
const maxMediaTypeBytes = 255

// isMediaType reports whether text is type/subtype with optional
// ;name=value parameters, all ASCII names (RFC 6838), such as image/png or
// audio/L16;codec=pcm;rate=24000.
func isMediaType(text string) bool {
	if text == "" || len(text) > maxMediaTypeBytes {
		return false
	}
	typ, rest, ok := strings.Cut(text, "/")
	if !ok || !isMediaName(typ) {
		return false
	}
	subtype, params, _ := strings.Cut(rest, ";")
	if !isMediaName(subtype) {
		return false
	}
	if params == "" {
		return !strings.HasSuffix(rest, ";")
	}
	for _, param := range strings.Split(params, ";") {
		name, value, ok := strings.Cut(strings.Trim(param, " \t"), "=")
		if !ok || !isMediaName(name) || !isMediaName(value) {
			return false
		}
	}
	return true
}

func isMediaName(name string) bool {
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case i > 0 && strings.IndexByte("!#$&^_.+-", c) >= 0:
		default:
			return false
		}
	}
	return name != ""
}

// rawMediaMarker marks a string in a field that holds media, when it looks
// like media.
//
// It returns nil for other values and for media the policy keeps; a kept
// string stays in place and the string walk skips it.
func (w *walker) rawMediaMarker(value *jsonvalue.Value, field string, mime mimeType) *marker {
	text, ok := value.String()
	if !ok || !looksLikeMedia(text) {
		return nil
	}
	m := w.stringMarker(text, field, mime)
	if m == nil {
		w.keep(value)
	}
	return m
}

// redactRawMediaField redacts a field known to hold raw media and returns the
// part count.
func (w *walker) redactRawMediaField(node *jsonvalue.Value, key string, value *jsonvalue.Value) int {
	w.slot = key
	defer func() { w.slot = "" }()
	count := 0
	switch {
	case rawMediaStringKeys[key]:
		if m := w.rawMediaMarker(value, key, mimeHint(node, false)); m != nil {
			node.Set(key, m.value())
			count = 1
		}
	case rawMediaListKeys[key]:
		if value.Kind() == jsonvalue.Array {
			for i, item := range value.Items() {
				if m := w.rawMediaMarker(item, key, mimeType{}); m != nil {
					value.SetItem(i, m.value())
					count++
				}
			}
		} else if m := w.rawMediaMarker(value, key, mimeType{}); m != nil {
			node.Set(key, m.value())
			count = 1
		}
	case rawMediaMapKeys[key]:
		if value.Kind() != jsonvalue.Object {
			break
		}
		for _, member := range value.Members() {
			modality, item := member.Key, member.Value
			w.slot = key + " " + modality
			switch {
			case isNumberList(item):
				// One clip as its samples: [0.01, -0.02, ...].
				if m := w.valueMarker(item, modality, mimeType{}); m != nil {
					value.Set(modality, m.value())
					count++
				}
			case item.Kind() == jsonvalue.Array:
				for i, entry := range item.Items() {
					switch entry.Kind() {
					case jsonvalue.Array, jsonvalue.Object:
						// Decoded media, such as audio samples as a list of
						// floats; a scalar beside it (the sample rate) stays.
						if m := w.valueMarker(entry, modality, mimeType{}); m != nil {
							item.SetItem(i, m.value())
							count++
						}
					default:
						if m := w.rawMediaMarker(entry, modality, mimeType{}); m != nil {
							item.SetItem(i, m.value())
							count++
						}
					}
				}
			case item.Kind() == jsonvalue.Object:
				if m := w.valueMarker(item, modality, mimeType{}); m != nil {
					value.Set(modality, m.value())
					count++
				}
			default:
				if m := w.rawMediaMarker(item, modality, mimeType{}); m != nil {
					value.Set(modality, m.value())
					count++
				}
			}
		}
	case rawMediaObjectKeys[key]:
		if value.Kind() == jsonvalue.Object {
			count += w.redactMediaObject(value, key == "audio")
		}
	}
	return count
}

// redactMediaObject replaces the media fields of an object that holds media,
// such as inline_data or an object entry of multi_modal_data, and returns the
// part count.
func (w *walker) redactMediaObject(value *jsonvalue.Value, audio bool) int {
	count := 0
	mime := mimeHint(value, audio)
	for _, field := range []string{"data", "file_uri", "fileUri"} {
		if m := w.rawMediaMarker(value.Get(field), field, mime); m != nil {
			value.Set(field, m.value())
			count++
		}
	}
	return count
}

// redactString returns the replacement for a string and the number of media
// parts in it. A count of zero means the string is kept as is.
// Media the policy keeps stays as text.
func (w *walker) redactString(text string) (*jsonvalue.Value, int) {
	spans := mediaSpans(text)
	if len(spans) == 0 {
		if isBase64String(text) && len(text) >= base64StringMinChars && isBase64Media(text, 0, len(text)) {
			if m := w.stringMarker(pyStrip(text), "", mimeType{}); m != nil {
				return m.value(), 1
			}
		}
		return nil, 0
	}
	if len(spans) == 1 && pyStrip(text[:spans[0].start]) == "" && pyStrip(text[spans[0].end:]) == "" {
		// The whole string is the media.
		s := spans[0]
		if m := w.stringMarker(text[s.start:s.end], "", s.mediaType()); m != nil {
			return m.value(), 1
		}
		return nil, 0
	}
	var b strings.Builder
	position, count := 0, 0
	for _, s := range spans {
		b.WriteString(text[position:s.start])
		if m := w.stringMarker(text[s.start:s.end], "", s.mediaType()); m != nil {
			b.WriteString(m.token())
			count++
		} else {
			b.WriteString(text[s.start:s.end])
		}
		position = s.end
	}
	if count == 0 {
		return nil, 0
	}
	b.WriteString(text[position:])
	return jsonvalue.NewString(b.String()), count
}

// looksLikeMedia reports a data URL, a URL, or base64 long enough to be
// media.
func looksLikeMedia(text string) bool {
	if isDataURL(text) || mediaKind(text, "") == "url" {
		return true
	}
	// A base64 string is ASCII, so its byte length is its length.
	return isBase64String(text) && len(text) >= rawMediaMinChars
}

// mediaKind classifies a media string as data_url, file_id, url or inline.
func mediaKind(text, field string) string {
	if isDataURL(text) {
		return "data_url"
	}
	if field == "file_id" || field == "image_file" {
		return "file_id"
	}
	head := prefixCodePoints(text, 64)
	if scheme, _, found := strings.Cut(head, "://"); found && scheme != "" && isAlnum(strings.NewReplacer("+", "", "-", "", ".", "").Replace(scheme)) {
		return "url"
	}
	return "inline"
}

// sniffMIME matches the start of decoded base64 against known media magic
// bytes.
func sniffMIME(text string) (string, bool) {
	head := prefixCodePoints(pyStrip(prefixCodePoints(text, 4096)), 24)
	head = strings.NewReplacer("-", "+", "_", "/").Replace(head)
	n := jsonvalue.CodePoints(head)
	head = prefixCodePoints(head, n-n%4)
	raw, ok := decodeBase64Strict(head)
	if !ok {
		return "", false
	}
	for _, m := range magicMIME {
		if len(raw) >= m.offset+len(m.magic) && raw[m.offset:m.offset+len(m.magic)] == m.magic {
			return m.mime, true
		}
	}
	return "", false
}

func prefixCodePoints(text string, n int) string {
	i := 0
	for count := 0; count < n && i < len(text); count++ {
		_, size := jsonvalue.DecodeRune(text[i:])
		i += size
	}
	return text[:i]
}

// isNumberList reports a non-empty list of numbers only, such as one audio
// clip as its samples.
func isNumberList(v *jsonvalue.Value) bool {
	if v.Kind() != jsonvalue.Array || len(v.Items()) == 0 {
		return false
	}
	for _, item := range v.Items() {
		if item.Kind() != jsonvalue.Int && item.Kind() != jsonvalue.Float {
			return false
		}
	}
	return true
}
