// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
)

type fakeRestorer struct {
	mu       sync.Mutex
	running  func(*corev1.Pod) bool
	err      error
	restored [][]string
	deleted  []string
}

func (f *fakeRestorer) Running(p *corev1.Pod) bool {
	if f.running == nil {
		return true
	}
	return f.running(p)
}

func (f *fakeRestorer) Restore(_ context.Context, _ Record, ph []*corev1.Pod) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	var names []string
	for _, p := range ph {
		names = append(names, p.Name)
	}
	f.restored = append(f.restored, names)
	return f.err
}

func (f *fakeRestorer) Delete(_ context.Context, p *corev1.Pod) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, p.Name)
	return nil
}

func driverBed(t *testing.T) (*sessionBed, *RestoreDriver, *fakeRestorer, *[]corev1.Pod) {
	b := newSessionBed(t, shapes[0])
	pods := &[]corev1.Pod{}
	eng := &fakeRestorer{}
	d := &RestoreDriver{Sessions: b.s, Engine: eng, Poll: time.Millisecond,
		Pods: func(context.Context, string) ([]corev1.Pod, error) { return *pods, nil }}
	return b, d, eng, pods
}

func admitAll(t *testing.T, b *sessionBed, ns string, pods *[]corev1.Pod) {
	t.Helper()
	for i, p := range shapes[0].pods(ns, "9") {
		sub := submitted(p, ns)
		a, err := b.s.Admit(context.Background(), sub, b.rec, *pods)
		if err != nil || !a.Restore {
			t.Fatalf("admit %d: %+v %v", i, a, err)
		}
		*pods = append(*pods, admitted(sub, b.rec.Key, a.Slot, p.Name))
	}
}

func TestDriveRestoresOnceEverySlotRuns(t *testing.T) {
	b, d, eng, pods := driverBed(t)
	admitAll(t, b, "sr-new", pods)
	out, detail, err := d.Drive(context.Background(), "sr-new", b.rec)
	if err != nil || out != OutcomeRestored {
		t.Fatalf("%s %s %v", out, detail, err)
	}
	if len(eng.restored) != 1 || len(eng.restored[0]) != 3 {
		t.Fatalf("restored %v", eng.restored)
	}
	if s, _ := b.s.Get(context.Background(), "sr-new"); s.State != SessionRestored {
		t.Fatalf("session %s", s.State)
	}
	// A second driver (an agent restart) does not restore again.
	if out, _, _ := d.Drive(context.Background(), "sr-new", b.rec); out != OutcomeElsewhere || len(eng.restored) != 1 {
		t.Fatalf("second drive %s %v", out, eng.restored)
	}
}

func TestDriveWaitIsBounded(t *testing.T) {
	b, d, eng, pods := driverBed(t)
	admitAll(t, b, "sr-new", pods)
	*pods = (*pods)[:2] // one slot's pod never comes (unschedulable)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan string)
	go func() {
		out, _, _ := d.Drive(ctx, "sr-new", b.rec)
		done <- out
	}()
	time.Sleep(20 * time.Millisecond)
	b.advance(b.s.Config.RestoreWait + time.Second)
	select {
	case out := <-done:
		if out != OutcomeCold {
			t.Fatalf("outcome %s", out)
		}
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("the wait never ended")
	}
	cancel()
	if len(eng.restored) != 0 || len(eng.deleted) != 2 {
		t.Fatalf("restored %v deleted %v: the claimed placeholders are deleted, none restored", eng.restored, eng.deleted)
	}
	s, _ := b.s.Get(context.Background(), "sr-new")
	if s.State != SessionCold || !strings.Contains(s.Reason, "within") {
		t.Fatalf("session %+v", s)
	}
	// The decision is stored: a replacement is admitted cold, no loop.
	if a, _ := b.s.Admit(context.Background(), submitted(shapes[0].pods("sr-new", "9")[0], "sr-new"), b.rec, nil); a.Restore {
		t.Fatal("re-admitted as a placeholder after the cold flip")
	}
}

func TestDriveFailedRestoreGoesColdOnce(t *testing.T) {
	b, d, eng, pods := driverBed(t)
	admitAll(t, b, "sr-new", pods)
	eng.err = errors.New("member 2: criu restore failed")
	out, detail, _ := d.Drive(context.Background(), "sr-new", b.rec)
	if out != OutcomeCold || !strings.Contains(detail, "criu restore failed") || len(eng.deleted) != 3 {
		t.Fatalf("%s %s deleted %v", out, detail, eng.deleted)
	}
	if s, _ := b.s.Get(context.Background(), "sr-new"); s.State != SessionCold {
		t.Fatalf("session %s", s.State)
	}
}

func TestDriveDoubledSlotGoesCold(t *testing.T) {
	b, d, eng, pods := driverBed(t)
	admitAll(t, b, "sr-new", pods)
	dup := (*pods)[0].DeepCopy()
	dup.Name = "dup"
	*pods = append(*pods, *dup)
	if out, _, _ := d.Drive(context.Background(), "sr-new", b.rec); out != OutcomeCold || len(eng.restored) != 0 {
		t.Fatalf("%s %v", out, eng.restored)
	}
}
