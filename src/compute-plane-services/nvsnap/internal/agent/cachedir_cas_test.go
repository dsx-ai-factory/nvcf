// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// slowConfigMaps adds lat to every ConfigMap call of the fake clientset.
// The fake serializes its calls: with casConfigMaps, a pessimistic model
// of tens of ranks writing one record through the API server.
func slowConfigMaps(cs *fake.Clientset, lat time.Duration) {
	cs.PrependReactor("*", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		time.Sleep(lat)
		return false, nil, nil
	})
}

// The review of 23099bf47 (P2-2): a conflict storm on the shared rank
// record. 128 ranks, one agent each, claim at once and record their
// capture complete through a compare-and-swap API. A claim that ran out
// of its conflict budget wrote nothing and is asked again
// (cachedirClaimAgain), as the pod's next event does; a completion not
// settled is asked again, as the capturer does every minute. Every rank
// ends complete with its own generation, and no claim ends unknown for
// good.
func TestCachedirConflictStormEndsWithEveryRankComplete(t *testing.T) {
	fastRecordWrites(t)
	const ranks = 128
	base, cs := fallbackAgent(t)
	// Compare-and-swap on the resource version, as the API server does
	// (the fake tracker alone lets concurrent writes overwrite each
	// other, so no conflict ever happens), then the latency.
	casConfigMaps(cs)
	slowConfigMaps(cs, 200*time.Microsecond)
	agents := make([]*Agent, ranks)
	for i := range agents {
		agents[i], _ = fallbackAgent(t)
		agents[i].kubeClient = cs
		agents[i].config.NodeName = "n" + strconv.Itoa(i)
	}
	var mu sync.Mutex
	outs := map[string]int{}
	count := func(k string) { mu.Lock(); outs[k]++; mu.Unlock() }
	var wg sync.WaitGroup
	now := time.Now()
	for i := range ranks {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c := &criuAutoRestorer{a: agents[i]}
			ok, err := c.claimCachedirRank(context.Background(), "k", i, now)
			for asked := 0; err != nil && cachedirClaimAgain(err) && asked < 20; asked++ {
				count("claim:again")
				ok, err = c.claimCachedirRank(context.Background(), "k", i, now)
			}
			if err != nil {
				count("claim:unknown")
				return
			}
			if !ok {
				count("claim:other")
				return
			}
			end, _ := c.endCachedirRank(context.Background(), "k", i, 1, "g"+strconv.Itoa(i), true)
			for asked := 0; end == cachedirUnknown && asked < 20; asked++ {
				count("end:again")
				end, _ = c.endCachedirRank(context.Background(), "k", i, 1, "g"+strconv.Itoa(i), true)
			}
			count("end:" + end.String())
		}(i)
	}
	wg.Wait()
	d := getRecord(t, base, cachedirRecordName("k"))
	complete := 0
	for i := range ranks {
		n := strconv.Itoa(i)
		if d["rank."+n] == cachedirComplete && d["gen."+n] == "g"+n && d["node."+n] == "n"+n {
			complete++
		}
	}
	t.Logf("%d ranks: %v; %d complete", ranks, outs, complete)
	if complete != ranks || outs["claim:unknown"] > 0 || outs["claim:other"] > 0 {
		t.Errorf("after a conflict storm %d of %d ranks are complete with their own generation: %v", complete, ranks, outs)
	}
}

// A pod whose claim ran out of its conflict budget, every write
// conflicting, is asked again (again=true), and on the next event claims
// and captures. A claim whose write may have landed (an error that is not
// a conflict, then conflicts to the budget) is a real unknown: not asked
// again, the claim going stale if it landed.
func TestCachedirContendedClaimIsAskedAgain(t *testing.T) {
	for _, ambiguous := range []bool{false, true} {
		t.Run(map[bool]string{false: "conflicts only", true: "after a write that may have landed"}[ambiguous], func(t *testing.T) {
			fastRecordWrites(t)
			cw := cachedirConflictWait
			t.Cleanup(func() { cachedirConflictWait = cw })
			cachedirConflictWait = 0
			a, cs, c, pod, key, id := captureAt(t)
			storm, writes := true, 0
			cs.PrependReactor("*", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
				if v := act.GetVerb(); !storm || (v != "create" && v != "update") {
					return false, nil, nil
				}
				o, ok := act.(interface{ GetObject() runtime.Object })
				if !ok {
					return false, nil, nil
				}
				if cm, ok := o.GetObject().(*corev1.ConfigMap); !ok || cm.Name != cachedirRecordName(key) {
					return false, nil, nil
				}
				if writes++; ambiguous && writes == 1 {
					return true, nil, errLost
				}
				return true, nil, apierrors.NewConflict(configMapsGVR.GroupResource(), cachedirRecordName(key), errors.New("another rank wrote"))
			})
			again, err := c.captureFallbackRank(context.Background(), pod)
			if again == ambiguous || err == nil {
				t.Fatalf("claim in a storm: again=%v err=%v, want again=%v and the error", again, err, !ambiguous)
			}
			if ambiguous {
				return
			}
			storm = false
			if again, err := c.captureFallbackRank(context.Background(), pod); again || err != nil {
				t.Fatalf("asked again: again=%v err=%v", again, err)
			}
			rec := getRecord(t, a, cachedirRecordName(key))
			if rec["rank.1"] != cachedirComplete || rec["gen.1"] == "" || markedGen(t, a, id) != rec["gen.1"] {
				t.Errorf("after the pod is asked again the record is %v, marked %.12q", rec, markedGen(t, a, id))
			}
		})
	}
}
