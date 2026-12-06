// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// gathered is every series of the default registry by metric name, each
// as its labels.
func gathered(t *testing.T) map[string][]map[string]string {
	t.Helper()
	mfs, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]map[string]string{}
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			out[mf.GetName()] = append(out[mf.GetName()], labelMap(m))
		}
	}
	return out
}

// labelMap is a series' labels.
func labelMap(m *dto.Metric) map[string]string {
	l := map[string]string{}
	for _, p := range m.GetLabel() {
		l[p.GetName()] = p.GetValue()
	}
	return l
}

// values is the set of values label takes across series.
func values(series []map[string]string, label string) []string {
	var out []string
	for _, s := range series {
		out = append(out, s[label])
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func sorted(v []string) []string {
	v = slices.Clone(v)
	slices.Sort(v)
	return v
}

// The agent exports every value of the harm, not-capturable and hold
// series at zero from its start, before any event: increase() then counts
// the first event, and absent() means the agent does not export them.
func TestRegisterAgentSeedsHealthSeriesAtZero(t *testing.T) {
	RegisterAgent()
	got := gathered(t)
	for name, want := range map[string]struct {
		label  string
		values []string
	}{
		"nvsnap_harm_events_total":    {"kind", HarmKinds},
		"nvsnap_not_capturable_total": {"reason", NotCapturableReasons},
		"nvsnap_capture_hold_seconds": {"outcome", HoldOutcomes},
	} {
		series := got[name]
		if len(series) == 0 {
			t.Errorf("%s: no series after RegisterAgent; want one per %s at zero", name, want.label)
			continue
		}
		if v := values(series, want.label); !slices.Equal(v, sorted(want.values)) {
			t.Errorf("%s: %s values %v, want %v", name, want.label, v, sorted(want.values))
		}
	}
	for _, k := range HarmKinds {
		if v := value(t, HarmEvents, k); v != 0 {
			t.Errorf("harm_events_total{kind=%q} = %v at start, want 0", k, v)
		}
	}
	for _, r := range NotCapturableReasons {
		if v := value(t, NotCapturable, r); v != 0 {
			t.Errorf("not_capturable_total{reason=%q} = %v at start, want 0", r, v)
		}
	}
	for _, o := range HoldOutcomes {
		if n := samples(t, CaptureHoldSeconds, o); n != 0 {
			t.Errorf("capture_hold_seconds{outcome=%q} has %d observations at start, want 0", o, n)
		}
	}
	// The record gauge is exported by the inventory leader once its scan
	// succeeds, not at start: NvsnapRecordsMissing fires on a leader whose
	// scans never do.
	if s := got["nvsnap_group_records"]; len(s) != 0 {
		t.Errorf("nvsnap_group_records has %d series before any scan, want none", len(s))
	}
}

// A seeded counter counts its first event at once: no first-sight hold.
func TestCountHarm(t *testing.T) {
	prev := SetFirstSightHold(time.Hour)
	defer SetFirstSightHold(prev)
	seedHealth()
	before := value(t, HarmEvents, HarmSourceReplaced)
	CountHarm(HarmSourceReplaced)
	if got := value(t, HarmEvents, HarmSourceReplaced); got != before+1 {
		t.Errorf("harm_events_total{kind=source_replaced} = %v, want %v", got, before+1)
	}
}

// A kind outside the enum makes no series: the label stays bounded.
func TestCountHarmUnknownKindIsDropped(t *testing.T) {
	seedHealth()
	CountHarm("shim_off")
	CountHarm("")
	if v := values(seriesLabels(t, HarmEvents), "kind"); !slices.Equal(v, sorted(HarmKinds)) {
		t.Errorf("harm kinds %v, want only %v", v, sorted(HarmKinds))
	}
}

// Refusal texts as the agent writes them map onto the enum; anything else
// is "other", never the text.
func TestNotCapturableReason(t *testing.T) {
	for text, want := range map[string]string{
		"preflight: mini-service-nats-5c4d577bb5-kv6rh: process 3438359 (nats-server) holds MPTCP sockets (fd 4, fd 7)": NotCapturableMPTCP,
		"preflight: w-0: process 12 (python3) holds RDMA devices uverbs0 through libibverbs.so: NCCL's are released":    NotCapturableRDMAOutsideShim,
		"preflight: w-0: process 12 (python3) holds RDMA devices uverbs0: a checkpoint cannot save RDMA state":          NotCapturableRDMAOutsideShim,
		"no nvsnap agent came after 10m0s: node n1":                                                                     NotCapturableOther,
		"a companion of the instance cannot be captured (5 attempts): timeout":                                          NotCapturableOther,
		"":                                     NotCapturableOther,
		"some text naming pod ns/x-7f9 and 42": NotCapturableOther,
	} {
		if got := NotCapturableReason(text); got != want {
			t.Errorf("NotCapturableReason(%q) = %q, want %q", text, got, want)
		}
		if !slices.Contains(NotCapturableReasons, NotCapturableReason(text)) {
			t.Errorf("NotCapturableReason(%q) is outside the enum", text)
		}
	}
}

func TestCountNotCapturableStaysInEnum(t *testing.T) {
	seedHealth()
	before := value(t, NotCapturable, NotCapturableMPTCP)
	CountNotCapturable("preflight: p: process 1 (x) holds MPTCP sockets (fd 3)")
	CountNotCapturable("free text 1234 that must not become a label")
	if got := value(t, NotCapturable, NotCapturableMPTCP); got != before+1 {
		t.Errorf("not_capturable_total{reason=mptcp} = %v, want %v", got, before+1)
	}
	if v := values(seriesLabels(t, NotCapturable), "reason"); !slices.Equal(v, sorted(NotCapturableReasons)) {
		t.Errorf("reasons %v, want only %v", v, sorted(NotCapturableReasons))
	}
}

// The hold histogram reaches past the 66-minute hold limit (3960 s), so
// NvsnapHoldLong's p99 > 3960 can be true: the shared buckets end at 3600.
func TestCaptureHoldBucketsReachPastTheHoldLimit(t *testing.T) {
	for _, b := range []float64{4200, 7200} {
		if !slices.Contains(holdBuckets, b) {
			t.Errorf("capture_hold_seconds buckets %v lack %v", holdBuckets, b)
		}
	}
	if n := len(holdBuckets); n != len(secondsBuckets)+2 {
		t.Errorf("capture_hold_seconds has %d buckets, want %d", n, len(secondsBuckets)+2)
	}
	if !slices.IsSorted(holdBuckets) {
		t.Errorf("capture_hold_seconds buckets not sorted: %v", holdBuckets)
	}
}

func TestObserveCaptureHold(t *testing.T) {
	seedHealth()
	before := samples(t, CaptureHoldSeconds, HoldExpired)
	ObserveCaptureHold(HoldExpired, 66*time.Minute+30*time.Second)
	ObserveCaptureHold("bogus", time.Minute) // dropped: outside the enum
	if got := samples(t, CaptureHoldSeconds, HoldExpired); got != before+1 {
		t.Errorf("capture_hold_seconds{outcome=expired} has %d observations, want %d", got, before+1)
	}
	if v := values(seriesLabels(t, CaptureHoldSeconds), "outcome"); !slices.Equal(v, sorted(HoldOutcomes)) {
		t.Errorf("outcomes %v, want only %v", v, sorted(HoldOutcomes))
	}
}

// RecordState bounds the record state label: an unknown or empty state is
// "unknown".
func TestRecordState(t *testing.T) {
	for _, s := range RecordStates {
		if got := RecordState(s); got != s {
			t.Errorf("RecordState(%q) = %q", s, got)
		}
	}
	for _, s := range []string{"", "Complete", "nvsnap-criu-group-abc", "weird"} {
		if got := RecordState(s); got != RecordStateUnknown {
			t.Errorf("RecordState(%q) = %q, want %q", s, got, RecordStateUnknown)
		}
	}
}

// SetGroupRecords exports every state, at zero where there is none, so a
// state's series does not come and go; ClearGroupRecords drops them all.
func TestSetGroupRecords(t *testing.T) {
	SetGroupRecords(map[string]int{"complete": 3, "weird": 2, "": 1})
	got := map[string]float64{}
	for vals, v := range series(t, GroupRecords) {
		got[(*vals)[0]] = v
	}
	if len(got) != len(RecordStates) {
		t.Errorf("group_records has %d series, want one per state (%d): %v", len(got), len(RecordStates), got)
	}
	if got["complete"] != 3 || got[RecordStateUnknown] != 3 || got["verifying"] != 0 {
		t.Errorf("group_records = %v, want complete 3, unknown 3, verifying 0", got)
	}
	ClearGroupRecords()
	if n := len(series(t, GroupRecords)); n != 0 {
		t.Errorf("group_records has %d series after ClearGroupRecords, want none", n)
	}
}

// seriesLabels is every series of c, as its labels.
func seriesLabels(t *testing.T, c prometheus.Collector) []map[string]string {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(c)
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var out []map[string]string
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			out = append(out, labelMap(m))
		}
	}
	return out
}
