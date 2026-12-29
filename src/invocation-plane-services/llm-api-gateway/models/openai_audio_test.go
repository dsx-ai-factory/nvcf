package models

import (
	"bytes"
	"io"
	"mime/multipart"
	"sort"
	"strings"
	"testing"
)

type audioTestFileSpec struct {
	field string
	name  string
	data  []byte
}

func audioTestForm(t *testing.T, values map[string][]string, files ...audioTestFileSpec) *multipart.Form {
	t.Helper()

	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)

	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		for _, v := range values[k] {
			if err := w.WriteField(k, v); err != nil {
				t.Fatalf("write field %q: %v", k, err)
			}
		}
	}

	for _, f := range files {
		field := f.field
		if field == "" {
			field = TranscriptionRequestFile
		}
		fw, err := w.CreateFormFile(field, f.name)
		if err != nil {
			t.Fatalf("create form file %q: %v", f.name, err)
		}
		if _, err := fw.Write(f.data); err != nil {
			t.Fatalf("write form file %q: %v", f.name, err)
		}
	}

	if err := w.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}

	form, err := multipart.NewReader(&buf, w.Boundary()).ReadForm(1 << 20)
	if err != nil {
		t.Fatalf("read multipart form: %v", err)
	}
	t.Cleanup(func() { _ = form.RemoveAll() })
	return form
}

func audioTestBaseValues() map[string][]string {
	return map[string][]string{
		TranscriptionRequestModel:    {"whisper-1"},
		TranscriptionRequestAudioURL: {"https://example.com/audio.mp3"},
	}
}

func TestAudioToTextBaseParamsDefaults(t *testing.T) {
	var params AudioToTextBaseParams

	if got := params.GetTemperatureOrDefault(); got != DefaultAudioTemperature {
		t.Fatalf("GetTemperatureOrDefault() = %v, want %v", got, DefaultAudioTemperature)
	}
	if got := params.GetResponseFormatOrDefault(); got != DefaultResponseFormat {
		t.Fatalf("GetResponseFormatOrDefault() = %v, want %v", got, DefaultResponseFormat)
	}
	if params.HasFile() {
		t.Fatal("HasFile() = true, want false")
	}
	if got := params.FileSize(); got != 0 {
		t.Fatalf("FileSize() = %d, want 0", got)
	}
	if _, err := params.FileOpen(); err == nil || !strings.Contains(err.Error(), "file is required") {
		t.Fatalf("FileOpen() error = %v, want file required error", err)
	}

	temperature := float32(0.75)
	responseFormat := TranscriptionResponseFormatText
	params.Temperature = &temperature
	params.ResponseFormat = &responseFormat

	if got := params.GetTemperatureOrDefault(); got != temperature {
		t.Fatalf("GetTemperatureOrDefault() = %v, want %v", got, temperature)
	}
	if got := params.GetResponseFormatOrDefault(); got != responseFormat {
		t.Fatalf("GetResponseFormatOrDefault() = %v, want %v", got, responseFormat)
	}
}

func TestAudioToTextBaseParamsFileHelpers(t *testing.T) {
	data := []byte("0123456789")
	form := audioTestForm(t, map[string][]string{
		TranscriptionRequestModel: {"whisper-1"},
	}, audioTestFileSpec{name: "clip.wav", data: data})

	files := form.File[TranscriptionRequestFile]
	if len(files) != 1 {
		t.Fatalf("multipart file count = %d, want 1", len(files))
	}

	var params AudioToTextBaseParams
	params.SetFile(files[0])

	if !params.HasFile() {
		t.Fatal("HasFile() = false, want true")
	}
	if got := params.FileSize(); got != int64(len(data)) {
		t.Fatalf("FileSize() = %d, want %d", got, len(data))
	}

	rc, err := params.FileOpen()
	if err != nil {
		t.Fatalf("FileOpen() error = %v", err)
	}

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("ReadAll() error = %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("FileOpen() content = %q, want %q", got, data)
	}

	if _, err := rc.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("Seek() error = %v", err)
	}
	first := make([]byte, 1)
	if _, err := io.ReadFull(rc, first); err != nil {
		t.Fatalf("ReadFull() error = %v", err)
	}
	if first[0] != data[0] {
		t.Fatalf("first byte after seek = %q, want %q", first[0], data[0])
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	params.SetFile(nil)
	if params.HasFile() {
		t.Fatal("HasFile() after SetFile(nil) = true, want false")
	}
	if got := params.FileSize(); got != 0 {
		t.Fatalf("FileSize() after SetFile(nil) = %d, want 0", got)
	}
	if _, err := params.FileOpen(); err == nil || !strings.Contains(err.Error(), "file is required") {
		t.Fatalf("FileOpen() after SetFile(nil) error = %v, want file required error", err)
	}
}

func TestNormalizedFileExtension(t *testing.T) {
	cases := []struct {
		name string
		want string
	}{
		{"clip.mp3", "mp3"},
		{"CLIP.MP3", "mp3"},
		{"clip.tar.WaV", "wav"},
		{"noextension", "noextension"},
		{"NOEXTENSION", "noextension"},
		{"", ""},
		{".MP3", "mp3"},
		{"dir/sub/Clip.FLAC", "flac"},
		{"clip.", "clip."},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := normalizedFileExtension(tc.name); got != tc.want {
				t.Fatalf("normalizedFileExtension(%q) = %q, want %q", tc.name, got, tc.want)
			}
		})
	}
}

func TestAudioToTextBaseParamsParseValidURL(t *testing.T) {
	params := &AudioToTextBaseParams{}
	form := audioTestForm(t, map[string][]string{
		TranscriptionRequestModel:          {"Whisper-Large"},
		TranscriptionRequestAudioURL:       {"https://example.com/audio.mp3"},
		TranscriptionRequestPrompt:         {"transcribe this audio"},
		TranscriptionRequestResponseFormat: {string(TranscriptionResponseFormatVerboseJSON)},
		TranscriptionRequestTemperature:    {"0.5"},
		TranscriptionRequestLanguage:       {"en"},
	})

	extras, err := params.Parse(form)
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if len(extras) != 1 || extras[0] != TranscriptionRequestLanguage {
		t.Fatalf("Parse() extras = %v, want [%s]", extras, TranscriptionRequestLanguage)
	}

	if params.Model == nil || *params.Model != "whisper-large" {
		t.Fatalf("Model = %v, want whisper-large", params.Model)
	}
	if params.URL == nil || *params.URL != "https://example.com/audio.mp3" {
		t.Fatalf("URL = %v, want example URL", params.URL)
	}
	if params.Prompt == nil || *params.Prompt != "transcribe this audio" {
		t.Fatalf("Prompt = %v, want transcribe this audio", params.Prompt)
	}
	if params.ResponseFormat == nil || *params.ResponseFormat != TranscriptionResponseFormatVerboseJSON {
		t.Fatalf("ResponseFormat = %v, want verbose_json", params.ResponseFormat)
	}
	if params.Temperature == nil || *params.Temperature != 0.5 {
		t.Fatalf("Temperature = %v, want 0.5", params.Temperature)
	}
	if params.HasFile() {
		t.Fatal("HasFile() = true, want false")
	}
}

func TestAudioToTextBaseParamsParseSupportedFileExtensions(t *testing.T) {
	data := []byte("audio-data")

	for _, format := range SupportedTranscriptionAudioFormats {
		format := format
		t.Run(format, func(t *testing.T) {
			params := &AudioToTextBaseParams{}
			form := audioTestForm(t, map[string][]string{
				TranscriptionRequestModel: {"whisper-1"},
			}, audioTestFileSpec{name: "clip." + format, data: data})

			extras, err := params.Parse(form)
			if err != nil {
				t.Fatalf("Parse() error = %v", err)
			}
			if len(extras) != 0 {
				t.Fatalf("Parse() extras = %v, want none", extras)
			}
			if !params.HasFile() {
				t.Fatal("HasFile() = false, want true")
			}
			if got := params.FileSize(); got != int64(len(data)) {
				t.Fatalf("FileSize() = %d, want %d", got, len(data))
			}
		})
	}

	t.Run("uppercase extension", func(t *testing.T) {
		params := &AudioToTextBaseParams{}
		form := audioTestForm(t, map[string][]string{
			TranscriptionRequestModel: {"whisper-1"},
		}, audioTestFileSpec{name: "CLIP.WAV", data: data})

		if _, err := params.Parse(form); err != nil {
			t.Fatalf("Parse() error = %v", err)
		}
		if !params.HasFile() {
			t.Fatal("HasFile() = false, want true")
		}
	})
}

func TestAudioToTextBaseParamsParseInvalidFileExtensions(t *testing.T) {
	data := []byte("audio-data")
	cases := []struct {
		name string
		file string
	}{
		{"unsupported extension", "clip.txt"},
		{"no extension", "clip"},
		{"trailing dot", "clip."},
		{"double extension", "clip.mp3.txt"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			form := audioTestForm(t, map[string][]string{
				TranscriptionRequestModel: {"whisper-1"},
			}, audioTestFileSpec{name: tc.file, data: data})

			_, err := (&AudioToTextBaseParams{}).Parse(form)
			if err == nil || !strings.Contains(err.Error(), "file must be one of the following types") {
				t.Fatalf("Parse() error = %v, want unsupported file type error", err)
			}
		})
	}
}

func TestAudioToTextBaseParamsParseRequiredFields(t *testing.T) {
	t.Run("missing model", func(t *testing.T) {
		form := audioTestForm(t, map[string][]string{
			TranscriptionRequestAudioURL: {"https://example.com/audio.mp3"},
		})
		_, err := (&AudioToTextBaseParams{}).Parse(form)
		if err == nil || !strings.Contains(err.Error(), "`model` is a required property") {
			t.Fatalf("Parse() error = %v, want missing model error", err)
		}
	})

	t.Run("missing file and url", func(t *testing.T) {
		form := audioTestForm(t, map[string][]string{
			TranscriptionRequestModel: {"whisper-1"},
		})
		_, err := (&AudioToTextBaseParams{}).Parse(form)
		if err == nil || !strings.Contains(err.Error(), "`file` or `url` must be provided") {
			t.Fatalf("Parse() error = %v, want missing file or url error", err)
		}
	})

	t.Run("both file and url", func(t *testing.T) {
		form := audioTestForm(t, map[string][]string{
			TranscriptionRequestModel:    {"whisper-1"},
			TranscriptionRequestAudioURL: {"https://example.com/audio.mp3"},
		}, audioTestFileSpec{name: "clip.mp3", data: []byte("audio-data")})

		_, err := (&AudioToTextBaseParams{}).Parse(form)
		if err == nil || !strings.Contains(err.Error(), "request cannot contain both a `file` and `url`") {
			t.Fatalf("Parse() error = %v, want both file and url error", err)
		}
	})
}

func TestAudioToTextBaseParamsParseDuplicates(t *testing.T) {
	cases := []struct {
		name   string
		key    string
		values []string
	}{
		{"model", TranscriptionRequestModel, []string{"a", "b"}},
		{"prompt", TranscriptionRequestPrompt, []string{"a", "b"}},
		{"response_format", TranscriptionRequestResponseFormat, []string{"json", "text"}},
		{"temperature", TranscriptionRequestTemperature, []string{"0.1", "0.2"}},
		{"url", TranscriptionRequestAudioURL, []string{"https://a.example", "https://b.example"}},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			form := audioTestForm(t, map[string][]string{tc.key: tc.values})
			_, err := (&AudioToTextBaseParams{}).Parse(form)

			want := "only one " + tc.key + " is allowed"
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("Parse() error = %v, want %q", err, want)
			}
		})
	}
}

func TestAudioToTextBaseParamsParsePromptLength(t *testing.T) {
	okPrompt := strings.Repeat("a", 896)
	values := audioTestBaseValues()
	values[TranscriptionRequestPrompt] = []string{okPrompt}

	params := &AudioToTextBaseParams{}
	if _, err := params.Parse(audioTestForm(t, values)); err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if params.Prompt == nil || *params.Prompt != okPrompt {
		t.Fatal("Prompt was not set to the 896-character prompt")
	}

	tooLong := strings.Repeat("b", 897)
	values = audioTestBaseValues()
	values[TranscriptionRequestPrompt] = []string{tooLong}

	_, err := (&AudioToTextBaseParams{}).Parse(audioTestForm(t, values))
	if err == nil || !strings.Contains(err.Error(), "896") {
		t.Fatalf("Parse() error = %v, want prompt length error mentioning 896", err)
	}
}

func TestAudioToTextBaseParamsParseResponseFormat(t *testing.T) {
	valid := []TranscriptionResponseFormat{
		TranscriptionResponseFormatJSON,
		TranscriptionResponseFormatText,
		TranscriptionResponseFormatVerboseJSON,
	}

	for _, format := range valid {
		format := format
		t.Run("valid_"+string(format), func(t *testing.T) {
			params := &AudioToTextBaseParams{}
			values := audioTestBaseValues()
			values[TranscriptionRequestResponseFormat] = []string{string(format)}

			if _, err := params.Parse(audioTestForm(t, values)); err != nil {
				t.Fatalf("Parse() error = %v", err)
			}
			if params.ResponseFormat == nil || *params.ResponseFormat != format {
				t.Fatalf("ResponseFormat = %v, want %v", params.ResponseFormat, format)
			}
		})
	}

	invalid := []string{
		string(TranscriptionResponseFormatSRT),
		string(TranscriptionResponseFormatVTT),
		"yaml",
		"",
	}
	for _, format := range invalid {
		name := format
		if name == "" {
			name = "empty"
		}
		format := format
		t.Run("invalid_"+name, func(t *testing.T) {
			values := audioTestBaseValues()
			values[TranscriptionRequestResponseFormat] = []string{format}

			_, err := (&AudioToTextBaseParams{}).Parse(audioTestForm(t, values))
			if err == nil || !strings.Contains(err.Error(), "response_format") {
				t.Fatalf("Parse() error = %v, want response_format error", err)
			}
		})
	}
}

func TestAudioToTextBaseParamsParseTemperature(t *testing.T) {
	valid := []struct {
		raw  string
		want float32
	}{
		{"0", 0},
		{"1", 1},
		{"0.25", 0.25},
		{"0.999", float32(0.999)},
	}

	for _, tc := range valid {
		tc := tc
		t.Run("valid_"+tc.raw, func(t *testing.T) {
			params := &AudioToTextBaseParams{}
			values := audioTestBaseValues()
			values[TranscriptionRequestTemperature] = []string{tc.raw}

			if _, err := params.Parse(audioTestForm(t, values)); err != nil {
				t.Fatalf("Parse() error = %v", err)
			}
			if params.Temperature == nil || *params.Temperature != tc.want {
				t.Fatalf("Temperature = %v, want %v", params.Temperature, tc.want)
			}
		})
	}

	invalid := []struct {
		raw     string
		wantErr string
	}{
		{"-0.001", "`temperature` < 0"},
		{"1.001", "`temperature` > 1"},
		{"not-a-number", "`temperature` must be a number"},
		{"", "`temperature` must be a number"},
	}

	for _, tc := range invalid {
		name := tc.raw
		if name == "" {
			name = "empty"
		}
		tc := tc
		t.Run("invalid_"+name, func(t *testing.T) {
			values := audioTestBaseValues()
			values[TranscriptionRequestTemperature] = []string{tc.raw}

			_, err := (&AudioToTextBaseParams{}).Parse(audioTestForm(t, values))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Parse() error = %v, want %q", err, tc.wantErr)
			}
		})
	}
}

func TestAudioToTextBaseParamsParseFileErrors(t *testing.T) {
	t.Run("unknown file field", func(t *testing.T) {
		form := audioTestForm(t, audioTestBaseValues(), audioTestFileSpec{
			field: "attachment",
			name:  "clip.mp3",
			data:  []byte("audio-data"),
		})

		_, err := (&AudioToTextBaseParams{}).Parse(form)
		if err == nil || !strings.Contains(err.Error(), "unknown file `attachment`") {
			t.Fatalf("Parse() error = %v, want unknown file error", err)
		}
	})

	t.Run("multiple files", func(t *testing.T) {
		form := audioTestForm(t, audioTestBaseValues(),
			audioTestFileSpec{name: "a.mp3", data: []byte("a")},
			audioTestFileSpec{name: "b.mp3", data: []byte("b")},
		)

		_, err := (&AudioToTextBaseParams{}).Parse(form)
		if err == nil || !strings.Contains(err.Error(), "only one file is allowed") {
			t.Fatalf("Parse() error = %v, want multiple file error", err)
		}
	})

	t.Run("empty file", func(t *testing.T) {
		form := audioTestForm(t, audioTestBaseValues(), audioTestFileSpec{
			name: "empty.mp3",
			data: nil,
		})

		_, err := (&AudioToTextBaseParams{}).Parse(form)
		if err == nil || !strings.Contains(err.Error(), "file is empty") {
			t.Fatalf("Parse() error = %v, want empty file error", err)
		}
	})
}

func TestTranscriptionParamsParseDefaults(t *testing.T) {
	params := &TranscriptionParams{}
	if err := params.Parse(audioTestForm(t, audioTestBaseValues())); err != nil {
		t.Fatalf("Parse() error = %v", err)
	}

	if params.Model == nil || *params.Model != "whisper-1" {
		t.Fatalf("Model = %v, want whisper-1", params.Model)
	}
	if params.URL == nil {
		t.Fatal("URL is nil, want non-nil")
	}
	if params.Language != nil {
		t.Fatalf("Language = %v, want nil", params.Language)
	}
	if params.WordTimestamps || params.SegmentTimestamps || params.Diarize {
		t.Fatalf(
			"timestamps/diarize defaults = (word=%v, segment=%v, diarize=%v), want all false",
			params.WordTimestamps,
			params.SegmentTimestamps,
			params.Diarize,
		)
	}
	if got := params.GetResponseFormatOrDefault(); got != TranscriptionResponseFormatJSON {
		t.Fatalf("GetResponseFormatOrDefault() = %v, want json", got)
	}
	if got := params.GetTemperatureOrDefault(); got != DefaultAudioTemperature {
		t.Fatalf("GetTemperatureOrDefault() = %v, want %v", got, DefaultAudioTemperature)
	}
}

func TestTranscriptionParamsParseVerbosJSONDefaultsToSegment(t *testing.T) {
	values := audioTestBaseValues()
	values[TranscriptionRequestResponseFormat] = []string{string(TranscriptionResponseFormatVerboseJSON)}

	params := &TranscriptionParams{}
	if err := params.Parse(audioTestForm(t, values)); err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if !params.SegmentTimestamps || params.WordTimestamps {
		t.Fatalf(
			"timestamps = (word=%v, segment=%v), want (false, true)",
			params.WordTimestamps,
			params.SegmentTimestamps,
		)
	}
}

func TestTranscriptionParamsParseTimestampGranularities(t *testing.T) {
	cases := []struct {
		name        string
		values      []string
		wantWord    bool
		wantSegment bool
	}{
		{
			name:        "word",
			values:      []string{TranscriptionTimestampGranularitiesWord},
			wantWord:    true,
			wantSegment: false,
		},
		{
			name:        "segment",
			values:      []string{TranscriptionTimestampGranularitiesSegment},
			wantWord:    false,
			wantSegment: true,
		},
		{
			name:        "both",
			values:      []string{TranscriptionTimestampGranularitiesWord, TranscriptionTimestampGranularitiesSegment},
			wantWord:    true,
			wantSegment: true,
		},
		{
			name:        "duplicate word",
			values:      []string{TranscriptionTimestampGranularitiesWord, TranscriptionTimestampGranularitiesWord},
			wantWord:    true,
			wantSegment: false,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			values := audioTestBaseValues()
			values[TranscriptionRequestResponseFormat] = []string{string(TranscriptionResponseFormatVerboseJSON)}
			values[TranscriptionRequestTimestampGranularities] = tc.values

			params := &TranscriptionParams{}
			if err := params.Parse(audioTestForm(t, values)); err != nil {
				t.Fatalf("Parse() error = %v", err)
			}
			if params.WordTimestamps != tc.wantWord || params.SegmentTimestamps != tc.wantSegment {
				t.Fatalf(
					"timestamps = (word=%v, segment=%v), want (%v, %v)",
					params.WordTimestamps,
					params.SegmentTimestamps,
					tc.wantWord,
					tc.wantSegment,
				)
			}
		})
	}
}

func TestTranscriptionParamsParseTimestampGranularitiesRequiresVerbosJSON(t *testing.T) {
	cases := []struct {
		name   string
		format string
	}{
		{"default json", ""},
		{"explicit json", string(TranscriptionResponseFormatJSON)},
		{"text", string(TranscriptionResponseFormatText)},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			values := audioTestBaseValues()
			values[TranscriptionRequestTimestampGranularities] = []string{TranscriptionTimestampGranularitiesWord}
			if tc.format != "" {
				values[TranscriptionRequestResponseFormat] = []string{tc.format}
			}

			err := (&TranscriptionParams{}).Parse(audioTestForm(t, values))
			if err == nil || !strings.Contains(err.Error(), "verbose_json") {
				t.Fatalf("Parse() error = %v, want verbose_json requirement error", err)
			}
		})
	}
}

func TestTranscriptionParamsParseTimestampGranularitiesInvalid(t *testing.T) {
	cases := []struct {
		name   string
		values []string
	}{
		{"single invalid", []string{"sentence"}},
		{"valid then invalid", []string{TranscriptionTimestampGranularitiesWord, "sentence"}},
		{"empty value", []string{""}},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			values := audioTestBaseValues()
			values[TranscriptionRequestResponseFormat] = []string{string(TranscriptionResponseFormatVerboseJSON)}
			values[TranscriptionRequestTimestampGranularities] = tc.values

			err := (&TranscriptionParams{}).Parse(audioTestForm(t, values))
			if err == nil || !strings.Contains(err.Error(), "not a valid value") {
				t.Fatalf("Parse() error = %v, want invalid timestamp granularity error", err)
			}
		})
	}
}

func TestTranscriptionParamsParseLanguage(t *testing.T) {
	for _, lang := range []string{"en", "zh", "yue"} {
		lang := lang
		t.Run("valid_"+lang, func(t *testing.T) {
			values := audioTestBaseValues()
			values[TranscriptionRequestLanguage] = []string{lang}

			params := &TranscriptionParams{}
			if err := params.Parse(audioTestForm(t, values)); err != nil {
				t.Fatalf("Parse() error = %v", err)
			}
			if params.Language == nil || *params.Language != lang {
				t.Fatalf("Language = %v, want %q", params.Language, lang)
			}
		})
	}

	t.Run("unsupported language", func(t *testing.T) {
		values := audioTestBaseValues()
		values[TranscriptionRequestLanguage] = []string{"xx"}

		err := (&TranscriptionParams{}).Parse(audioTestForm(t, values))
		if err == nil || !strings.Contains(err.Error(), "unsupported language: xx") {
			t.Fatalf("Parse() error = %v, want unsupported language error", err)
		}
	})

	t.Run("duplicate language", func(t *testing.T) {
		values := audioTestBaseValues()
		values[TranscriptionRequestLanguage] = []string{"en", "zh"}

		err := (&TranscriptionParams{}).Parse(audioTestForm(t, values))
		if err == nil || !strings.Contains(err.Error(), "only one language is allowed") {
			t.Fatalf("Parse() error = %v, want duplicate language error", err)
		}
	})

	t.Run("empty language", func(t *testing.T) {
		values := audioTestBaseValues()
		values[TranscriptionRequestLanguage] = []string{""}

		err := (&TranscriptionParams{}).Parse(audioTestForm(t, values))
		if err == nil || !strings.Contains(err.Error(), "unsupported language") {
			t.Fatalf("Parse() error = %v, want unsupported language error", err)
		}
	})
}

func TestTranscriptionParamsParseDiarize(t *testing.T) {
	cases := []struct {
		name    string
		initial bool
		value   string
		want    bool
	}{
		{"true", false, "true", true},
		{"false", true, "false", false},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			params := &TranscriptionParams{Diarize: tc.initial}
			values := audioTestBaseValues()
			values[TranscriptionRequestDiarize] = []string{tc.value}

			if err := params.Parse(audioTestForm(t, values)); err != nil {
				t.Fatalf("Parse() error = %v", err)
			}
			if params.Diarize != tc.want {
				t.Fatalf("Diarize = %v, want %v", params.Diarize, tc.want)
			}
		})
	}

	invalid := []string{"TRUE", "1", "yes", ""}
	for _, value := range invalid {
		name := value
		if name == "" {
			name = "empty"
		}
		value := value
		t.Run("invalid_"+name, func(t *testing.T) {
			values := audioTestBaseValues()
			values[TranscriptionRequestDiarize] = []string{value}

			err := (&TranscriptionParams{}).Parse(audioTestForm(t, values))
			if err == nil || !strings.Contains(err.Error(), "`diarize` must be true or false") {
				t.Fatalf("Parse() error = %v, want diarize boolean error", err)
			}
		})
	}

	t.Run("duplicate diarize", func(t *testing.T) {
		values := audioTestBaseValues()
		values[TranscriptionRequestDiarize] = []string{"true", "false"}

		err := (&TranscriptionParams{}).Parse(audioTestForm(t, values))
		if err == nil || !strings.Contains(err.Error(), "only one diarize is allowed") {
			t.Fatalf("Parse() error = %v, want duplicate diarize error", err)
		}
	})
}

func TestTranscriptionParamsParseUnknownParam(t *testing.T) {
	values := audioTestBaseValues()
	values["bogus"] = []string{"value"}

	err := (&TranscriptionParams{}).Parse(audioTestForm(t, values))
	if err == nil || !strings.Contains(err.Error(), "unknown param `bogus`") {
		t.Fatalf("Parse() error = %v, want unknown param error", err)
	}
}

func TestTranscriptionParamsParseBaseError(t *testing.T) {
	values := map[string][]string{
		TranscriptionRequestAudioURL: {"https://example.com/audio.mp3"},
	}

	err := (&TranscriptionParams{}).Parse(audioTestForm(t, values))
	if err == nil || !strings.Contains(err.Error(), "`model` is a required property") {
		t.Fatalf("Parse() error = %v, want missing model error", err)
	}
}

func TestTranscriptionParamsParseWithFileAndExtras(t *testing.T) {
	data := []byte("wave-data")
	values := map[string][]string{
		TranscriptionRequestModel:                  {"Whisper-1"},
		TranscriptionRequestLanguage:               {"en"},
		TranscriptionRequestDiarize:                {"true"},
		TranscriptionRequestResponseFormat:         {string(TranscriptionResponseFormatVerboseJSON)},
		TranscriptionRequestTimestampGranularities: {TranscriptionTimestampGranularitiesWord, TranscriptionTimestampGranularitiesSegment},
	}

	form := audioTestForm(t, values, audioTestFileSpec{name: "meeting.WAV", data: data})
	params := &TranscriptionParams{}
	if err := params.Parse(form); err != nil {
		t.Fatalf("Parse() error = %v", err)
	}

	if params.Model == nil || *params.Model != "whisper-1" {
		t.Fatalf("Model = %v, want whisper-1", params.Model)
	}
	if !params.HasFile() || params.FileSize() != int64(len(data)) {
		t.Fatalf("file = (has=%v, size=%d), want (true, %d)", params.HasFile(), params.FileSize(), len(data))
	}
	if params.Language == nil || *params.Language != "en" {
		t.Fatalf("Language = %v, want en", params.Language)
	}
	if !params.Diarize {
		t.Fatal("Diarize = false, want true")
	}
	if !params.WordTimestamps || !params.SegmentTimestamps {
		t.Fatalf(
			"timestamps = (word=%v, segment=%v), want (true, true)",
			params.WordTimestamps,
			params.SegmentTimestamps,
		)
	}
	if params.ResponseFormat == nil || *params.ResponseFormat != TranscriptionResponseFormatVerboseJSON {
		t.Fatalf("ResponseFormat = %v, want verbose_json", params.ResponseFormat)
	}
}

func TestTranslationParamsParse(t *testing.T) {
	t.Run("language en with url", func(t *testing.T) {
		values := audioTestBaseValues()
		values[TranscriptionRequestLanguage] = []string{"en"}

		params := &TranslationParams{}
		if err := params.Parse(audioTestForm(t, values)); err != nil {
			t.Fatalf("Parse() error = %v", err)
		}
		if params.Language == nil || *params.Language != "en" {
			t.Fatalf("Language = %v, want en", params.Language)
		}
		if params.URL == nil {
			t.Fatal("URL is nil, want non-nil")
		}
		if params.Model == nil || *params.Model != "whisper-1" {
			t.Fatalf("Model = %v, want whisper-1", params.Model)
		}
	})

	t.Run("default language with url", func(t *testing.T) {
		params := &TranslationParams{}
		if err := params.Parse(audioTestForm(t, audioTestBaseValues())); err != nil {
			t.Fatalf("Parse() error = %v", err)
		}
		if params.Language == nil || *params.Language != defaultTranslationLanguage {
			t.Fatalf("Language = %v, want %q", params.Language, defaultTranslationLanguage)
		}
	})

	t.Run("default language with file", func(t *testing.T) {
		data := []byte("audio-data")
		form := audioTestForm(t, map[string][]string{
			TranscriptionRequestModel: {"whisper-1"},
		}, audioTestFileSpec{name: "clip.mp3", data: data})

		params := &TranslationParams{}
		if err := params.Parse(form); err != nil {
			t.Fatalf("Parse() error = %v", err)
		}
		if params.Language == nil || *params.Language != defaultTranslationLanguage {
			t.Fatalf("Language = %v, want %q", params.Language, defaultTranslationLanguage)
		}
		if !params.HasFile() || params.FileSize() != int64(len(data)) {
			t.Fatalf("file = (has=%v, size=%d), want (true, %d)", params.HasFile(), params.FileSize(), len(data))
		}
	})

	t.Run("unsupported language", func(t *testing.T) {
		values := audioTestBaseValues()
		values[TranscriptionRequestLanguage] = []string{"fr"}

		err := (&TranslationParams{}).Parse(audioTestForm(t, values))
		if err == nil ||
			!strings.Contains(err.Error(), "unsupported language: fr") ||
			!strings.Contains(err.Error(), "Language must be en") {
			t.Fatalf("Parse() error = %v, want unsupported translation language error", err)
		}
	})

	t.Run("duplicate language", func(t *testing.T) {
		values := audioTestBaseValues()
		values[TranscriptionRequestLanguage] = []string{"en", "fr"}

		err := (&TranslationParams{}).Parse(audioTestForm(t, values))
		if err == nil || !strings.Contains(err.Error(), "only one language is allowed") {
			t.Fatalf("Parse() error = %v, want duplicate language error", err)
		}
	})

	t.Run("diarize unsupported", func(t *testing.T) {
		values := audioTestBaseValues()
		values[TranscriptionRequestDiarize] = []string{"true"}

		err := (&TranslationParams{}).Parse(audioTestForm(t, values))
		if err == nil || !strings.Contains(err.Error(), "`diarize` parameter is not supported for translations") {
			t.Fatalf("Parse() error = %v, want unsupported diarize error", err)
		}
	})

	t.Run("unknown param", func(t *testing.T) {
		values := audioTestBaseValues()
		values["bogus"] = []string{"value"}

		err := (&TranslationParams{}).Parse(audioTestForm(t, values))
		if err == nil || !strings.Contains(err.Error(), "unknown param `bogus`") {
			t.Fatalf("Parse() error = %v, want unknown param error", err)
		}
	})

	t.Run("base error", func(t *testing.T) {
		values := map[string][]string{
			TranscriptionRequestAudioURL: {"https://example.com/audio.mp3"},
		}

		err := (&TranslationParams{}).Parse(audioTestForm(t, values))
		if err == nil || !strings.Contains(err.Error(), "`model` is a required property") {
			t.Fatalf("Parse() error = %v, want missing model error", err)
		}
	})
}
