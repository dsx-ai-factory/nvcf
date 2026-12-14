// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// sweepFault is one fault of the external review's sweep (2026-12-14),
// injected at the first write of the operation under test (or, for a
// read fault, at the first read of the record):
//   - landed503Read401: the write lands, answers 503, the next read 401;
//   - landed409: the write lands, answers 409 (a retried PUT meets its
//     own commit);
//   - read500: the first read of the record answers 500;
//   - landedNotFound: the write lands, answers 503, the next read says
//     the record is not found.
type sweepFault string

const (
	landed503Read401 sweepFault = "a: lands, 503, read 401"
	landed409        sweepFault = "b: lands, 409 on the retry"
	read500          sweepFault = "c: read 500"
	landedNotFound   sweepFault = "d: lands, then NotFound"
)

var sweepFaults = []sweepFault{landed503Read401, landed409, read500, landedNotFound}

// injectSweepFault arms fault on key's record in cs: on the first write
// for which hit is true (read500: on the first read).
func injectSweepFault(t *testing.T, a *Agent, cs *fake.Clientset, key string, fault sweepFault, hit func(*corev1.ConfigMap) bool) *bool {
	t.Helper()
	fired := false
	var reads []error // what the next reads of the record answer
	if fault == read500 {
		reads = []error{apierrors.NewInternalError(errors.New("injected"))}
		fired = true
	}
	cs.PrependReactor("get", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
		if act.(k8stesting.GetAction).GetName() != cachedirRecordName(key) || len(reads) == 0 {
			return false, nil, nil
		}
		err := reads[0]
		reads = reads[1:]
		return true, nil, err
	})
	if fault == read500 {
		return &fired
	}
	cs.PrependReactor("*", "configmaps", recordWrites(key, func(cm *corev1.ConfigMap) (bool, runtime.Object, error) {
		if fired || !hit(cm) {
			return false, nil, nil
		}
		fired = true
		var err error
		if _, gerr := cs.Tracker().Get(configMapsGVR, a.criuFailedNamespace(), cm.Name); gerr == nil {
			err = cs.Tracker().Update(configMapsGVR, cm.DeepCopy(), a.criuFailedNamespace())
		} else {
			err = cs.Tracker().Create(configMapsGVR, cm.DeepCopy(), a.criuFailedNamespace())
		}
		if err != nil {
			t.Fatalf("commit: %v", err)
		}
		gr := configMapsGVR.GroupResource()
		switch fault {
		case landed503Read401:
			reads = []error{apierrors.NewUnauthorized("injected")}
			return true, nil, apierrors.NewServiceUnavailable("injected")
		case landed409:
			return true, nil, apierrors.NewConflict(gr, cm.Name, errors.New("injected"))
		case landedNotFound:
			reads = []error{apierrors.NewNotFound(gr, cm.Name)}
			return true, nil, apierrors.NewServiceUnavailable("injected")
		}
		return false, nil, nil
	}))
	return &fired
}

// The sweep over every API write the PR adds (writeCachedirRecord, the
// one primitive, at each of its callers): under each fault the final
// record is what the caller was told, nothing committed is undone, and
// nothing is reported as landed that did not land.
func TestSweepCachedirRecordWritesUnderFaults(t *testing.T) {
	ctx := context.Background()
	type site struct {
		setup func(t *testing.T, c *criuAutoRestorer) string // the claim token, if any
		hit   func(*corev1.ConfigMap) bool
		run   func(t *testing.T, a *Agent, c *criuAutoRestorer, tok string)
	}
	sites := map[string]site{
		"claimCachedirRank (create)": {
			setup: func(*testing.T, *criuAutoRestorer) string { return "" },
			hit:   func(cm *corev1.ConfigMap) bool { return cm.Data["rank.0"] == cachedirCapturing },
			run: func(t *testing.T, a *Agent, c *criuAutoRestorer, _ string) {
				tok, err := c.claimCachedirRank(ctx, "k", 0, time.Now())
				d := getRecord(t, a, cachedirRecordName("k"))
				if err != nil || tok == "" || d["claim.0"] != tok || d["rank.0"] != cachedirCapturing {
					t.Errorf("claim: %q %v; record %v", tok, err, d)
				}
			},
		},
		"claimCachedirRank (update of a stale claim)": {
			setup: func(t *testing.T, c *criuAutoRestorer) string {
				mustClaimRank(t, c, ctx, "k", 0, time.Now().Add(-2*cachedirCaptureStale))
				return ""
			},
			hit: func(cm *corev1.ConfigMap) bool {
				s, _ := time.Parse(time.RFC3339, cm.Data["startedAt.0"])
				return time.Since(s) < time.Hour
			},
			run: func(t *testing.T, a *Agent, c *criuAutoRestorer, _ string) {
				tok, err := c.claimCachedirRank(ctx, "k", 0, time.Now())
				d := getRecord(t, a, cachedirRecordName("k"))
				if err != nil || tok == "" || d["claim.0"] != tok || d["rank.0"] != cachedirCapturing {
					t.Errorf("claim: %q %v; record %v", tok, err, d)
				}
			},
		},
		"endCachedirRank (complete)": {
			setup: func(t *testing.T, c *criuAutoRestorer) string { return mustClaimRank(t, c, ctx, "k", 0, time.Now()) },
			hit:   func(cm *corev1.ConfigMap) bool { return cm.Data["rank.0"] == cachedirComplete },
			run: func(t *testing.T, a *Agent, c *criuAutoRestorer, tok string) {
				out, err := c.endCachedirRank(ctx, "k", 0, tok, 5, "g1", true)
				d := getRecord(t, a, cachedirRecordName("k"))
				if out != cachedirLanded || d["rank.0"] != cachedirComplete || d["gen.0"] != "g1" || d["claim.0"] != tok {
					t.Errorf("complete: %v %v; record %v", out, err, d)
				}
			},
		},
		"endCachedirRank (release)": {
			setup: func(t *testing.T, c *criuAutoRestorer) string { return mustClaimRank(t, c, ctx, "k", 0, time.Now()) },
			hit:   func(cm *corev1.ConfigMap) bool { return cm.Data["rank.0"] == "" },
			run: func(t *testing.T, a *Agent, c *criuAutoRestorer, tok string) {
				out, err := c.endCachedirRank(ctx, "k", 0, tok, 0, "", false)
				d := getRecord(t, a, cachedirRecordName("k"))
				if out != cachedirLanded || d["rank.0"] != "" || d["claim.0"] != "" {
					t.Errorf("release: %v %v; record %v", out, err, d)
				}
			},
		},
		"releaseCachedirRank (invalidation)": {
			setup: func(t *testing.T, c *criuAutoRestorer) string {
				tok := mustClaimRank(t, c, ctx, "k", 0, time.Now())
				if out, err := c.endCachedirRank(ctx, "k", 0, tok, 5, "g1", true); out != cachedirLanded {
					t.Fatalf("complete: %v %v", out, err)
				}
				return tok
			},
			hit: func(cm *corev1.ConfigMap) bool { return cm.Data["rank.0"] == "" },
			run: func(t *testing.T, a *Agent, _ *criuAutoRestorer, _ string) {
				released, err := a.releaseCachedirRank(ctx, webhook.FallbackCaptureID("k", 0), "g1")
				d := getRecord(t, a, cachedirRecordName("k"))
				if !released || err != nil || d["rank.0"] != "" || d["gen.0"] != "" {
					t.Errorf("release: %v %v; record %v", released, err, d)
				}
			},
		},
	}
	for name, s := range sites {
		for _, fault := range sweepFaults {
			t.Run(name+"/"+string(fault), func(t *testing.T) {
				fastRecordWrites(t)
				a, cs := fallbackAgent(t)
				c := &criuAutoRestorer{a: a}
				tok := s.setup(t, c)
				fired := injectSweepFault(t, a, cs, "k", fault, s.hit)
				s.run(t, a, c, tok)
				if !*fired {
					t.Fatal("the fault never fired")
				}
			})
		}
	}
}

// Loops: a record the API never answers for (every read 500) is asked
// about a bounded number of times per event, and the same number at
// every event: over 50 events of a capture asked again, the count per
// event is flat and nothing is recorded.
func TestSweepCachedirPersistentReadFailureIsBoundedPerEvent(t *testing.T) {
	fastRecordWrites(t)
	defer func(w, s time.Duration) { cachedirWarmup, cachedirSettle = w, s }(cachedirWarmup, cachedirSettle)
	cachedirWarmup, cachedirSettle = 0, 0
	a, cs, c, pod, key, id := captureAt(t)
	reads := 0
	cs.PrependReactor("get", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
		if act.(k8stesting.GetAction).GetName() != cachedirRecordName(key) {
			return false, nil, nil
		}
		reads++
		return true, nil, apierrors.NewInternalError(errors.New("injected"))
	})
	per := -1
	for i := range 50 {
		before := reads
		again, err := c.captureFallbackRank(context.Background(), pod)
		if err == nil && !again {
			t.Fatalf("event %d: a capture settled with the record unreadable", i)
		}
		if n := reads - before; per < 0 {
			per = n
		} else if n != per {
			t.Fatalf("event %d read the record %d times, the first %d: not flat", i, n, per)
		}
		if !again {
			break // not asked again: nothing more to bound
		}
	}
	if markedGen(t, a, id) != "" {
		t.Error("a capture was marked with the record unreadable")
	}
	if _, err := cs.Tracker().Get(configMapsGVR, a.criuFailedNamespace(), cachedirRecordName(key)); !apierrors.IsNotFound(err) {
		t.Errorf("a record was written: %v", err)
	}
}
