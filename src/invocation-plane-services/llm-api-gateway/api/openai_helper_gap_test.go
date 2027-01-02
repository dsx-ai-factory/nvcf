/*
SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package api

import (
	"net/http"
	"reflect"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/models"
)

func nonZeroModelCapabilities(t *testing.T) config.ModelCapabilities {
	t.Helper()

	enabled := true
	return config.ModelCapabilities{Embeddings: &enabled}
}

func TestModelCapabilitiesUsesConfiguredCapabilities(t *testing.T) {
	configured := nonZeroModelCapabilities(t)

	cfg := config.Default()
	cfg.ModelCapabilities = map[string]config.ModelCapabilities{
		"configured-model": configured,
	}
	h := &OpenAIProxyHandlers{handlers: &Handlers{config: cfg}}

	if got := h.modelCapabilities("configured-model"); !reflect.DeepEqual(got, configured) {
		t.Fatalf("modelCapabilities(configured-model) = %#v, want %#v", got, configured)
	}
	if got := h.modelCapabilities("unknown-model"); !reflect.DeepEqual(got, config.ModelCapabilities{}) {
		t.Fatalf("modelCapabilities(unknown-model) = %#v, want zero value", got)
	}

	for _, empty := range []*OpenAIProxyHandlers{nil, &OpenAIProxyHandlers{}} {
		if got := empty.modelCapabilities("unknown-model"); !reflect.DeepEqual(got, config.ModelCapabilities{}) {
			t.Fatalf("modelCapabilities() on empty receiver = %#v, want zero value", got)
		}
	}
}

func TestEffectiveTTSCapabilitiesKnownAndFallback(t *testing.T) {
	known := effectiveTTSCapabilities("playai-tts")
	if len(known.Voices) == 0 {
		t.Fatal("playai-tts voices are empty")
	}
	if known.DefaultTemperature == nil || *known.DefaultTemperature != float32(0.95) {
		t.Fatalf("playai-tts default temperature = %v, want 0.95", known.DefaultTemperature)
	}

	exactOrpheus := effectiveTTSCapabilities("canopylabs/orpheus-v1-english")
	if len(exactOrpheus.Voices) != 6 || exactOrpheus.Voices[0] != "autumn" {
		t.Fatalf("orpheus english voices = %#v, want six voices starting with autumn", exactOrpheus.Voices)
	}
	if exactOrpheus.DefaultSampleRate == nil || *exactOrpheus.DefaultSampleRate != uint32(24000) {
		t.Fatalf("orpheus english default sample rate = %v, want 24000", exactOrpheus.DefaultSampleRate)
	}

	substringOrpheus := effectiveTTSCapabilities("vendor/orpheus-v2")
	if len(substringOrpheus.Voices) != 0 {
		t.Fatalf("orpheus substring fallback voices = %#v, want none", substringOrpheus.Voices)
	}
	if substringOrpheus.DefaultSampleRate == nil || *substringOrpheus.DefaultSampleRate != uint32(24000) {
		t.Fatalf("orpheus substring fallback default sample rate = %v, want 24000", substringOrpheus.DefaultSampleRate)
	}
	if len(substringOrpheus.ResponseFormats) != 1 || substringOrpheus.ResponseFormats[0] != models.AudioFormatWav {
		t.Fatalf("orpheus substring fallback formats = %#v, want [wav]", substringOrpheus.ResponseFormats)
	}

	fallback := effectiveTTSCapabilities("vendor/plain-tts")
	if len(fallback.SampleRates) == 0 || len(fallback.ResponseFormats) == 0 {
		t.Fatalf("generic fallback capabilities = %#v, want sample rates and formats", fallback)
	}
	if fallback.MinSpeed != 0.5 || fallback.MaxSpeed != 5.0 {
		t.Fatalf("generic fallback speed range = [%v,%v], want [0.5,5.0]", fallback.MinSpeed, fallback.MaxSpeed)
	}
	if fallback.DefaultSampleRate != nil || fallback.DefaultTemperature != nil {
		t.Fatalf(
			"generic fallback defaults = sample rate %v, temperature %v; want nil defaults",
			fallback.DefaultSampleRate,
			fallback.DefaultTemperature,
		)
	}
	if fallback.MaxInputLength != ttsMaxInputLength {
		t.Fatalf("generic fallback max input length = %d, want %d", fallback.MaxInputLength, ttsMaxInputLength)
	}
}

func TestCaptureRequestBodyNilRequestOrBody(t *testing.T) {
	if body, err := captureRequestBody(nil); err != nil || body != nil {
		t.Fatalf("captureRequestBody(nil) = (%v, %v), want (nil, nil)", body, err)
	}
	if body, err := captureRequestBody(&http.Request{}); err != nil || body != nil {
		t.Fatalf("captureRequestBody(empty request) = (%v, %v), want (nil, nil)", body, err)
	}
}
