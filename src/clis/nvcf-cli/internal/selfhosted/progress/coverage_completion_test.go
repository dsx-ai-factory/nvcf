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

package progress

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/charmbracelet/bubbles/spinner"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/stretchr/testify/require"
)

func TestRenderersPreserveLogLinesAndPlanOnlyFinal(t *testing.T) {
	var plain, encoded bytes.Buffer
	p := NewPlainRenderer(&plain)
	j := NewJSONLRenderer(&encoded)
	log := LogLine{Source: "helmfile", Stream: "stderr", Line: "fixture output"}
	require.Equal(t, eventKind("log_line"), log.kind())
	require.Equal(t, eventKind("planned"), (Planned{}).kind())
	for _, event := range []Event{log, Final{PlanOnly: true, Success: true, ClusterGroupID: "group-1"}, nil} {
		require.NoError(t, p.Emit(context.Background(), event))
		require.NoError(t, j.Emit(context.Background(), event))
	}
	require.Contains(t, plain.String(), "[helmfile] fixture output")
	require.Contains(t, plain.String(), "plan-only=true success=true")
	dec := json.NewDecoder(&encoded)
	var header, entry, final map[string]any
	require.NoError(t, dec.Decode(&header))
	require.NoError(t, dec.Decode(&entry))
	require.NoError(t, dec.Decode(&final))
	require.Equal(t, "log_line", entry["event"])
	require.Equal(t, "helmfile", entry["source"])
	require.Equal(t, "fixture output", entry["line"])
	require.Equal(t, "group-1", final["clusterGroupId"])
	require.Equal(t, 0, encoded.Len(), "unknown events must not add JSON records")
	require.Equal(t, "2h", humanizeSec(7200))
}

func TestStatusFooterAndNonTerminalSizeFallback(t *testing.T) {
	require.Equal(t, "header\n", stripPressQFooter("header\n  press q to quit\n"))
	require.Equal(t, -1, indexOfMarker("short", ""))
	require.Equal(t, -1, indexOfMarker("short", "longer needle"))
	file, err := os.CreateTemp(t.TempDir(), "not-a-terminal")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, file.Close()) })
	require.False(t, isWriterTTY(file))
	require.Nil(t, detectTerminalSize(file))
	r := NewStatusOneShotRenderer(file, ModelOpts{})
	require.NoError(t, r.Close())
	opts := ttyModelOpts(file, RenderOpts{})
	require.WithinDuration(t, time.Now().UTC(), opts.NowFunc(), time.Second)
	t.Setenv("TERM", "dumb")
	_, kind, err := SelectRenderer(file, RenderOpts{TerminalSize: &Size{Cols: 200, Rows: 60}})
	require.NoError(t, err)
	require.Equal(t, RendererPlain, kind)
}

func TestTTYRendererRepeatedStartAndRunningEmit(t *testing.T) {
	program := tea.NewProgram(NewModel(ModelOpts{Mode: ModeCheck}), tea.WithInput(nil), tea.WithOutput(&bytes.Buffer{}), tea.WithoutSignalHandler())
	r := newTTYRendererFor(program)
	r.Start()
	t.Cleanup(func() { require.NoError(t, r.Close()) })
	r.Start()
	require.NoError(t, r.Emit(context.Background(), LogLine{Line: "fixture"}))
	done := make(chan tea.Msg, 1)
	go func() { done <- tickEvery()() }()
	select {
	case msg := <-done:
		require.IsType(t, tickMsg(time.Time{}), msg)
	case <-time.After(2 * time.Second):
		t.Fatal("clock tick did not arrive")
	}
}

func TestTTYCancelledUnknownAndClockBoundaryEvents(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	m := NewModel(ModelOpts{Cluster: "fixture", AsciiOnly: true, NowFunc: func() time.Time { return now }})
	updated, _ := m.Update(spinner.TickMsg{})
	require.IsType(t, m, updated)
	for _, tc := range []struct {
		name  string
		apply func(Event) (tea.Model, tea.Cmd)
	}{
		{name: "install", apply: m.applyInstallEvent},
		{name: "status", apply: m.applyStatusEvent},
		{name: "check", apply: m.applyCheckEvent},
	} {
		t.Run(tc.name+" ignores unrelated events", func(t *testing.T) {
			got, cmd := tc.apply(LogLine{Line: "ignored"})
			require.IsType(t, m, got)
			require.Equal(t, m.View(), got.View())
			require.Nil(t, cmd)
		})
	}
	updated, _ = m.applyInstallEvent(PhaseCancelled{Num: 1, Reason: "fixture cancellation"})
	m = updated.(Model)
	require.True(t, m.finished)
	require.Equal(t, "fixture cancellation", m.cancelReason)
	_, duration, _ := m.phaseLine(&m.phases[0], now)
	require.Contains(t, duration, "cancelled")
	m.phases[0].state = phaseRunning
	m.phases[0].startedAt = now.Add(time.Hour)
	_, duration, _ = m.phaseLine(&m.phases[0], now)
	require.Contains(t, duration, "0s")
	m.phases[0].lastProg = "fixture"
	m.phases[0].lastProgAt = now.Add(time.Hour)
	require.Contains(t, m.renderCurrentPhase(now), "fixture")
	m.phases[0].state = phaseCompleted
	require.Empty(t, m.renderCurrentPhase(now))
	require.Equal(t, time.Duration(0), m.elapsed(now))
	m.started = now.Add(time.Hour)
	require.Zero(t, m.elapsed(now))
	require.Equal(t, 0.0, percentOf(-1, 10))
	require.Equal(t, "", prettyComponentName(""))
	require.Equal(t, "1h", formatUptime(3600))
	require.Equal(t, "1m", formatUptime(60))
	require.Equal(t, "00s", formatDuration(-time.Second))
	require.Equal(t, "abc", padRight("abc", 2))
	require.Equal(t, "abc    x", twoColLine("abc", "x", 2))
	require.Equal(t, "ready", resourceLabelFor("other"))
	require.Contains(t, statusVerdict("degraded", 2), "components")
}

func TestTTYAdditionalLayoutsPreservePhaseAndRecentDetails(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, mode := range []RenderMode{ModeInstall, ModeDown} {
		m := NewModel(ModelOpts{Cluster: "fixture", Mode: mode, AsciiOnly: true, NowFunc: func() time.Time { return now }})
		next, _ := m.applyEvent(PhaseStarted{Num: 1, Name: "fixture phase", StartedAt: now})
		m = next.(Model)
		next, _ = m.applyEvent(PhaseProgress{Num: 1, Resource: "Pods", Done: 0, Total: 1})
		m = next.(Model)
		next, _ = m.applyEvent(LogLine{Line: "fixture log"})
		m = next.(Model)
		m.width = 5
		require.Contains(t, m.renderRecentPanel(), "fixture log")
		require.Contains(t, m.viewFull(now), "fixture log")
		require.Contains(t, m.viewDown(now), "fixture log")
		require.Contains(t, m.viewDownCompact(now), "fixture phase")
		m.activePhases = 0
		require.NotEmpty(t, m.renderDownChecklist(now))
		require.NotEmpty(t, m.nextDownPendingName())
		m.activePhases = totalPhases + 1
		require.NotEmpty(t, m.renderDownChecklist(now))
		require.NotEmpty(t, m.nextDownPendingName())
		m.activePhases = 0
		require.Equal(t, totalPhases, m.effectivePhaseCount())
		m.finished = true
		m.failed = true
		m.errMessage = "fixture error"
		m.failedPhase = 1
		require.Contains(t, m.viewCompact(now), "fixture error")
		require.Contains(t, m.viewDown(now), "fixture error")
		m.failed = false
		require.Contains(t, m.viewCompact(now), "ready")
		m.planOnly = true
		m.planned = &Planned{}
		require.NotEmpty(t, m.viewFull(now))
		require.NotEmpty(t, m.renderDownPlanOnly())
		for i := range m.phases {
			m.phases[i].state = phaseCompleted
		}
		require.Empty(t, m.nextPendingName())
		require.Empty(t, m.nextDownPendingName())
	}
}
