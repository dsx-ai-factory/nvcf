// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package telemetry

import (
	"fmt"
	"testing"
)

// A registered instrument keeps the catalog's bounds: a unique, well-formed
// name, a known kind and unit, label keys from the bounded set, and every
// label value enumerated.
func TestCheckInstrumentKeepsTheCatalogBounds(t *testing.T) {
	enumerated := map[string][]string{"outcome": {"kept"}}
	cases := []struct {
		name string
		in   Instrument
		ok   bool
	}{
		{"a counter with enumerated labels", Instrument{Name: "x_events", Kind: Counter, Unit: "1", Labels: []string{"outcome"}, Values: enumerated}, true},
		{"a gauge without labels", Instrument{Name: "x_entries", Kind: Gauge, Unit: "1"}, true},
		{"a histogram with buckets", Instrument{Name: "x_lag", Kind: Histogram, Unit: "s", Buckets: []float64{1, 2}}, true},
		{"a core name", Instrument{Name: Uploads, Kind: Counter, Unit: "1"}, false},
		{"a malformed name", Instrument{Name: "X-Events", Kind: Counter, Unit: "1"}, false},
		{"an unknown unit", Instrument{Name: "x_events", Kind: Counter, Unit: "ms"}, false},
		{"an unknown kind", Instrument{Name: "x_events", Kind: Kind(99), Unit: "1"}, false},
		{"a label outside the bounded set", Instrument{Name: "x_events", Kind: Counter, Unit: "1", Labels: []string{"request_id"}, Values: map[string][]string{"request_id": {"a"}}}, false},
		{"a label without enumerated values", Instrument{Name: "x_events", Kind: Counter, Unit: "1", Labels: []string{"outcome"}}, false},
		{"a malformed label value", Instrument{Name: "x_events", Kind: Counter, Unit: "1", Labels: []string{"outcome"}, Values: map[string][]string{"outcome": {"Kept"}}}, false},
		{"the backend label", Instrument{Name: "x_events", Kind: Counter, Unit: "1", Labels: []string{BackendLabel}, Values: map[string][]string{BackendLabel: {"a"}}}, false},
		{"a histogram without buckets", Instrument{Name: "x_lag", Kind: Histogram, Unit: "s"}, false},
		{"buckets out of order", Instrument{Name: "x_lag", Kind: Histogram, Unit: "s", Buckets: []float64{2, 1}}, false},
		{"buckets on a counter", Instrument{Name: "x_events", Kind: Counter, Unit: "1", Buckets: []float64{1}}, false},
		{"label combinations at the series cap", Instrument{Name: "x_events", Kind: Counter, Unit: "1", Labels: []string{"outcome", "reason"}, Values: combos(8, 8)}, true},
		{"label combinations past the series cap", Instrument{Name: "x_events", Kind: Counter, Unit: "1", Labels: []string{"outcome", "reason"}, Values: combos(8, 9)}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := checkInstrument(tc.in); (err == nil) != tc.ok {
				t.Fatalf("checkInstrument() = %v, want ok %v", err, tc.ok)
			}
		})
	}
}

// A goroutine started from one init may read the catalog while another
// init registers. Either Register finishes first or it panics; the reader
// never sees a half-written catalog. Run with -race.
func TestRegisterAndAFirstReaderDoNotRace(t *testing.T) {
	wasRead := catalogRead.Load()
	before, beforeLen := byName, len(catalog)
	byName = make(map[string]Instrument, len(before))
	for name, instrument := range before {
		byName[name] = instrument
	}
	catalogRead.Store(false)
	t.Cleanup(func() {
		byName, catalog = before, catalog[:beforeLen]
		catalogRead.Store(wasRead)
	})

	read := make(chan struct{})
	go func() {
		defer close(read)
		_ = Validate(Counter, Uploads, 1, Labels{"status": "success"})
	}()
	func() {
		defer func() { _ = recover() }()
		Register(Instrument{Name: "x_race_events", Kind: Counter, Unit: "1"})
	}()
	<-read
}

// combos enumerates outcomes and reasons whose product is outcomes*reasons.
func combos(outcomes, reasons int) map[string][]string {
	values := map[string][]string{}
	for i := range outcomes {
		values["outcome"] = append(values["outcome"], fmt.Sprintf("o%d", i))
	}
	for i := range reasons {
		values["reason"] = append(values["reason"], fmt.Sprintf("r%d", i))
	}
	return values
}
