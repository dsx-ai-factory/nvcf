// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package telemetry_test

import (
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/telemetry"
)

const extensionEvents = "test_extension_events"

// A linked module registers its instruments from an init function, before
// any recorder exists.
func init() {
	telemetry.Register(telemetry.Instrument{
		Name: extensionEvents, Kind: telemetry.Counter, Unit: "1",
		Labels: []string{"outcome"}, Values: map[string][]string{"outcome": {"kept", "dropped"}},
	})
}

func TestARegisteredInstrumentIsRecordedAndPresetLikeACoreOne(t *testing.T) {
	if _, ok := telemetry.Lookup(extensionEvents); !ok {
		t.Fatal("registered instrument not in the catalog")
	}
	m, err := telemetry.NewMemory("fake")
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := m.Value(extensionEvents, telemetry.Labels{"outcome": "dropped"}); !ok || got != 0 {
		t.Fatalf("preset = %v, %v; want 0, true", got, ok)
	}
	m.Add(extensionEvents, 2, telemetry.Labels{"outcome": "kept"})
	if got, _ := m.Value(extensionEvents, telemetry.Labels{"outcome": "kept"}); got != 2 {
		t.Fatalf("kept = %v, want 2", got)
	}
	if err := telemetry.Validate(telemetry.Counter, extensionEvents, 1, telemetry.Labels{"outcome": "other"}); err == nil {
		t.Fatal("Validate accepted a value the instrument does not enumerate")
	}
}

// Once the catalog has been read, registering would change it under a
// recorder, so it panics.
func TestRegisterAfterTheCatalogIsReadPanics(t *testing.T) {
	_ = telemetry.Instruments()
	defer func() {
		if recover() == nil {
			t.Fatal("Register after the catalog was read did not panic")
		}
	}()
	telemetry.Register(telemetry.Instrument{Name: "test_late_events", Kind: telemetry.Counter, Unit: "1"})
}
