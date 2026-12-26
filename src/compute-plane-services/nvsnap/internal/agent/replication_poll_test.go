/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
)

const testHashA = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
const testHashB = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"

const requestedReplicaFile = "tree/rootfs/weights.bin"

func requestedReplicaAgents(t *testing.T) (first, second *Agent, client *fake.Clientset, bucket *fakeBucket) {
	t.Helper()
	space := diskSpace
	diskSpace = func(string) (uint64, uint64, error) { return 8 << 30, 10 << 30, nil }
	t.Cleanup(func() { diskSpace = space })
	a, b := testAgent(t, t.TempDir()), testAgent(t, t.TempDir())
	originalNS := serviceAccountNS
	serviceAccountNS = filepath.Join(t.TempDir(), "namespace")
	t.Cleanup(func() { serviceAccountNS = originalNS })
	mustWrite(t, serviceAccountNS, "nvsnap-system")
	kc := a.kubeClient.(*fake.Clientset)
	// The fake tracker does not normally enforce update preconditions.
	version := 0
	kc.PrependReactor("update", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		cm := action.(ktesting.UpdateAction).GetObject().(*corev1.ConfigMap)
		obj, err := kc.Tracker().Get(action.GetResource(), cm.Namespace, cm.Name)
		if err != nil {
			return true, nil, err
		}
		current := obj.(*corev1.ConfigMap)
		if cm.UID != current.UID || cm.ResourceVersion != current.ResourceVersion || cm.ResourceVersion == "" {
			return true, nil, apierrors.NewConflict(corev1.Resource("configmaps"), cm.Name, errors.New("lost request"))
		}
		version++
		cm.ResourceVersion = strconv.Itoa(version)
		return true, cm, kc.Tracker().Update(action.GetResource(), cm, cm.Namespace)
	})
	home := newFakeBucket("home")
	seedReplica(t, home, checkpointstore.Manifest{
		Hash: testHashA, CaptureMethod: "rootfs", CapturedAt: time.Now().UTC(),
		CaptureFormatVersion: checkpointstore.CaptureFormatVersion, TotalSizeBytes: 5, FileCount: 1,
		SourcePodMeta: map[string]string{"namespace": "nvcf-backend", "namespace_uid": "remote-uid", "source_function": "fn"},
	}, requestedReplicaFile)
	b.config.NodeName = "another-node"
	for _, agent := range []*Agent{a, b} {
		agent.config.RootfsCapture.CMNamespace = "nvsnap-system"
		agent.config.Replication.PollInterval = 30 * time.Second
		agent.kubeClient, agent.objectStoreHome = kc, home
		backend, err := buildAgentBackend(agent.config.RootfsCapture, kc, agent)
		if err != nil {
			t.Fatal(err)
		}
		agent.captureBackend = backend
	}
	return a, b, kc, home
}

func requestReplica(t *testing.T, kc *fake.Clientset, generation string) {
	t.Helper()
	request := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: checkpointstore.CMNameFor(testHashA), Namespace: "nvsnap-system",
			UID: types.UID("request-" + generation), ResourceVersion: "initial",
			Labels:      map[string]string{"nvsnap.io/kind": "replica-request"},
			Annotations: map[string]string{"nvsnap.io/capture-hash": testHashA},
		},
		Data: map[string]string{"generation": generation, "namespace": "nvcf-backend", "namespaceUID": "local-uid"},
	}
	if _, err := kc.CoreV1().ConfigMaps(request.Namespace).Create(t.Context(), request, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestReplicaRequest_Retirement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b, kc, home := requestedReplicaAgents(t)
		ctx := t.Context()
		if err := a.ReplicateFromObjectStore(ctx, testHashA); err != nil {
			t.Fatal(err)
		}
		if err := a.captureBackend.Delete(ctx, testHashA); err != nil {
			t.Fatal(err)
		}
		var reads atomic.Int32
		home.beforeGet = func(context.Context, string) error { reads.Add(1); return nil }
		for _, agent := range []*Agent{a, a, b} {
			agent.replicationPollTick(ctx)
		}
		if _, err := a.captureBackend.Stat(ctx, testHashA); !errors.Is(err, checkpointstore.ErrNotFound) || reads.Load() != 0 {
			t.Fatalf("republished a retired capture: reads=%d, stat=%v", reads.Load(), err)
		}
		requestReplica(t, kc, "next")
		b.replicationPollTick(ctx)
		if reads.Load() != 1 {
			t.Fatalf("wanted a manifest check only before the requested generation arrived, got %d reads", reads.Load())
		}
		c := seedNextRequestedReplica(t, home)
		b.replicationPollTick(ctx) // observe the failed version
		time.Sleep(30 * time.Second)
		b.replicationPollTick(ctx)
		m, err := a.captureBackend.Stat(ctx, testHashA)
		if err != nil || !m.CapturedAt.Equal(c.Manifest.CapturedAt) {
			t.Fatalf("fresh generation not registered: %v %v", m, err)
		}
		if err := b.captureBackend.Delete(ctx, testHashA); err != nil {
			t.Fatal(err)
		}
		reads.Store(0)
		a.replicationPollTick(ctx)
		if reads.Load() != 0 {
			t.Fatal("deleting the registration left a reusable import request")
		}
	})
}

func seedNextRequestedReplica(t *testing.T, home *fakeBucket) replicaCommit {
	t.Helper()
	c, err := fetchReplica(t.Context(), home, testHashA)
	if err != nil {
		t.Fatal(err)
	}
	c.Generation = "next"
	c.Manifest.CapturedAt = c.Manifest.CapturedAt.Add(time.Hour)
	data, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	home.objs[testHashA+replicaKey] = data
	home.objs[testHashA+"/next/"+requestedReplicaFile] = []byte("hello")
	return c
}

func TestReplicaRequest_RejoiningHolder(t *testing.T) {
	a, _, kc, home := requestedReplicaAgents(t)
	ctx := t.Context()
	if err := a.ReplicateFromObjectStore(ctx, testHashA); err != nil {
		t.Fatal(err)
	}
	m, err := a.captureBackend.Stat(ctx, testHashA)
	if err != nil {
		t.Fatal(err)
	}
	cms := kc.CoreV1().ConfigMaps("nvsnap-system")
	ticket := checkpointstore.DeferredRetirement("nvsnap-system", a.config.NodeName, testHashA, m.CapturedAt)
	ticket.UID, ticket.ResourceVersion = "ticket", "old"
	if _, err = cms.Create(ctx, ticket, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err = cms.Delete(ctx, checkpointstore.CMNameFor(testHashA), metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	next := seedNextRequestedReplica(t, home)
	requestReplica(t, kc, "next")
	a.reapDeferredRetirements(ctx)
	if _, err = cms.Get(ctx, ticket.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("valid request blocked deferred cleanup: %v", err)
	}
	a.replicationPollTick(ctx)
	m, err = a.captureBackend.Stat(ctx, testHashA)
	if err != nil || !m.CapturedAt.Equal(next.Manifest.CapturedAt) {
		t.Fatalf("failed to import replacement after rejoining: %v %v", m, err)
	}
}

func TestReplicaRequest_DiskReserve(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b, kc, home := requestedReplicaAgents(t)
		requestReplica(t, kc, "first")
		old := diskSpace
		t.Cleanup(func() { diskSpace = old })
		diskSpace = func(string) (uint64, uint64, error) { return 5, 100, nil }
		var files atomic.Int32
		home.beforeGet = func(_ context.Context, key string) error {
			if key != testHashA+replicaKey {
				files.Add(1)
			}
			return nil
		}
		for _, agent := range []*Agent{a, a, b} {
			agent.replicationPollTick(t.Context())
		}
		if files.Load() != 0 {
			t.Fatalf("fetched %d data files despite exhausted disk reserve", files.Load())
		}
		time.Sleep(30 * time.Second)
		b.replicationPollTick(t.Context()) // still in the node-local delay
		a.replicationPollTick(t.Context())
		b.replicationPollTick(t.Context())
		diskSpace = old
		time.Sleep(time.Minute)
		b.replicationPollTick(t.Context())
		b.replicationPollTick(t.Context())
		b.replicationPollTick(t.Context())
		if files.Load() != 1 {
			t.Fatalf("expected one download after disk space recovered, got %d", files.Load())
		}
		if body, err := os.ReadFile(filepath.Join(b.localCaptures.Root(), testHashA, requestedReplicaFile)); err != nil || string(body) != "hello" {
			t.Fatalf("retry payload %q: %v", body, err)
		}
	})
}

func TestReplicaRequest_Renewal(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run("fail="+strconv.FormatBool(fail), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a, b, kc, home := requestedReplicaAgents(t)
				requestReplica(t, kc, "first")
				var reads atomic.Int32
				started, release := make(chan struct{}), make(chan struct{})
				if fail {
					kc.PrependReactor("update", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) {
						if reads.Load() > 0 {
							return true, nil, apierrors.NewServiceUnavailable("lease renewal failed")
						}
						return false, nil, nil
					})
				}
				home.beforeGet = func(ctx context.Context, key string) error {
					if key == testHashA+replicaKey || reads.Add(1) != 1 {
						return nil
					}
					close(started)
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				done := make(chan struct{})
				go func() { defer close(done); a.replicationPollTick(t.Context()) }()
				select {
				case <-started:
				case <-done:
					t.Fatal("requested download did not start")
				}
				for range 4 {
					time.Sleep(26 * time.Second)
					b.replicationPollTick(t.Context())
				}
				if fail {
					select {
					case <-done:
					default:
						t.Error("failed renewal did not stop the old download")
					}
				}
				close(release)
				<-done
				if reads.Load() != 1 {
					t.Errorf("overlapping transfers: %d", reads.Load())
				}
				_, err := a.captureBackend.Stat(t.Context(), testHashA)
				if fail && !errors.Is(err, checkpointstore.ErrNotFound) || !fail && err != nil {
					t.Errorf("wrong publication after renewal failure=%v: %v", fail, err)
				}
			})
		})
	}
}

func TestReplicaRequest_StalledTransfer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b, kc, home := requestedReplicaAgents(t)
		requestReplica(t, kc, "first")
		var stalled atomic.Bool
		home.beforeGet = func(ctx context.Context, key string) error {
			if key == testHashA+replicaKey || stalled.Swap(true) {
				return nil
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(2*time.Hour + time.Minute):
				return errors.New("unbounded transfer")
			}
		}
		start := time.Now()
		a.replicationPollTick(t.Context())
		if !stalled.Load() || time.Since(start) != 2*time.Hour {
			t.Errorf("stalled download ran for %v despite healthy renewals", time.Since(start))
		}
		entries, err := os.ReadDir(filepath.Join(a.localCaptures.Root(), ".pull", "automatic"))
		if err != nil || len(entries) != 0 {
			t.Fatalf("stalled transfer held disk space: %v %v", entries, err)
		}
		b.replicationPollTick(t.Context())
		time.Sleep(30 * time.Second)
		b.replicationPollTick(t.Context())
		if _, err := b.captureBackend.Stat(t.Context(), testHashA); err != nil {
			t.Fatalf("healthy agent could not retry: %v", err)
		}
	})
}

func TestReplicaRequest_GatesBeforeTransfer(t *testing.T) {
	for _, mode := range []string{"overflow", "file as parent", "tenant", "recreated namespace", "untrusted registry", "queue full", "L2", "existing local tree", "immutable"} {
		t.Run(mode, func(t *testing.T) {
			a, _, kc, home := requestedReplicaAgents(t)
			ctx := t.Context()
			requestReplica(t, kc, "first")
			cms := kc.CoreV1().ConfigMaps("nvsnap-system")
			switch mode {
			case "overflow", "file as parent", "tenant":
				c, err := fetchReplica(ctx, home, testHashA)
				if err != nil {
					t.Fatal(err)
				}
				switch mode {
				case "overflow":
					c.Files[0].Size, c.Manifest.TotalSizeBytes = math.MaxInt64, math.MaxInt64
				case "file as parent":
					child := c.Files[0]
					child.Path += "/child"
					child.Size = 0
					c.Files = append(c.Files, child)
					c.Manifest.FileCount++
				default:
					c.Manifest.SourcePodMeta["source_function"] = "someone-else"
				}
				home.objs[testHashA+replicaKey], err = json.Marshal(c)
				if err != nil {
					t.Fatal(err)
				}
			case "recreated namespace":
				ns := kc.CoreV1().Namespaces()
				target, err := ns.Get(ctx, "nvcf-backend", metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				target.UID = "replacement"
				if _, err := ns.Update(ctx, target, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			case "untrusted registry":
				mustWrite(t, serviceAccountNS, "somewhere-else")
			case "queue full":
				for i := range 8 {
					if _, err := cms.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "extra-" + strconv.Itoa(i), Labels: map[string]string{"nvsnap.io/kind": "replica-request"}}}, metav1.CreateOptions{}); err != nil {
						t.Fatal(err)
					}
				}
			case "L2":
				a.config.L2.StorageClass = "configured"
				var log strings.Builder
				logger := logrus.New()
				logger.SetOutput(&log)
				a.log = logger
				a.startReplicationPoller(ctx)
				if !strings.Contains(log.String(), "L2 replication requires manual pulls") {
					t.Errorf("missing manual pull guidance: %q", log.String())
				}
			case "existing local tree":
				mustWrite(t, filepath.Join(a.localCaptures.Root(), testHashA, "private"), "existing")
			case "immutable":
				cm, err := cms.Get(ctx, checkpointstore.CMNameFor(testHashA), metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				immutable := true
				cm.Immutable = &immutable
				if _, err = cms.Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			home.beforeGet = func(_ context.Context, key string) error {
				if key != testHashA+replicaKey {
					t.Error("read data despite failed eligibility check")
				}
				return nil
			}
			a.replicationPollTick(ctx)
			if _, err := a.captureBackend.Stat(ctx, testHashA); !errors.Is(err, checkpointstore.ErrNotFound) {
				t.Fatalf("published an ineligible capture: %v", err)
			}
			if mode == "overflow" || mode == "file as parent" {
				cm, err := cms.Get(ctx, checkpointstore.CMNameFor(testHashA), metav1.GetOptions{})
				if err != nil || cm.Annotations[checkpointstore.CMReplicaAttempts] != "1" {
					t.Fatalf("invalid inventory refunded a transfer attempt: %v, %v", cm, err)
				}
			}
		})
	}
}

func TestReplicaRequest_CompetingWriter(t *testing.T) {
	for _, mode := range []string{"manual", "same node manual", "cancelled", "new owner", "lost reply", "interrupted"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			a, b, kc, home := requestedReplicaAgents(t)
			requestReplica(t, kc, "first")
			cms := kc.CoreV1().ConfigMaps("nvsnap-system")
			name := checkpointstore.CMNameFor(testHashA)
			var once atomic.Bool
			if mode == "lost reply" || mode == "interrupted" {
				kc.PrependReactor("update", "configmaps", func(act ktesting.Action) (bool, runtime.Object, error) {
					cm := act.(ktesting.UpdateAction).GetObject().(*corev1.ConfigMap)
					if cm.Data[checkpointstore.CMDataKey] == "" || once.Swap(true) {
						return false, nil, nil
					}
					if mode == "lost reply" {
						cm.ResourceVersion = "committed"
						if err := kc.Tracker().Update(act.GetResource(), cm, cm.Namespace); err != nil {
							return true, nil, err
						}
					}
					return true, nil, errors.New("lost publication response")
				})
				kc.PrependReactor("get", "configmaps", func(act ktesting.Action) (bool, runtime.Object, error) {
					if mode == "interrupted" && once.Load() && act.(ktesting.GetAction).GetName() == name {
						return true, nil, errors.New("cannot settle ambiguous update")
					}
					return false, nil, nil
				})
			} else {
				home.beforeGet = func(ctx context.Context, key string) error {
					if key == testHashA+replicaKey || once.Swap(true) {
						return nil
					}
					switch mode {
					case "manual":
						return b.ReplicateFromObjectStore(ctx, testHashA)
					case "same node manual":
						return a.ReplicateFromObjectStore(ctx, testHashA)
					case "cancelled":
						return cms.Delete(ctx, name, metav1.DeleteOptions{})
					default:
						cm, err := cms.Get(ctx, name, metav1.GetOptions{})
						if err != nil {
							return err
						}
						cm.Annotations["nvsnap.io/replica-owner"] = "next"
						_, err = cms.Update(ctx, cm, metav1.UpdateOptions{})
						return err
					}
				}
			}
			a.replicationPollTick(ctx)
			if !once.Load() {
				t.Fatal("did not inject race")
			}
			if mode == "interrupted" {
				if err := cms.Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
				once.Store(false)
				a.replicationPollTick(ctx)
			}
			m, err := a.captureBackend.Stat(ctx, testHashA)
			if mode == "manual" || mode == "same node manual" || mode == "lost reply" {
				want := a
				if mode == "manual" {
					want = b
				}
				if err != nil || len(m.CapturedOnNodes) != 1 || m.CapturedOnNodes[0] != want.config.NodeName {
					t.Fatalf("wrong holder after %s: %v %v", mode, m, err)
				}
				if _, statErr := os.Stat(filepath.Join(want.localCaptures.Root(), testHashA, checkpointstore.PendingPublicationFile)); !os.IsNotExist(statErr) {
					t.Error("left a completed transfer pinned")
				}
			} else if !errors.Is(err, checkpointstore.ErrNotFound) {
				t.Errorf("stale worker published: %v", err)
			}
			if mode == "new owner" {
				cm, getErr := cms.Get(ctx, name, metav1.GetOptions{})
				if getErr != nil || cm.Annotations["nvsnap.io/replica-owner"] != "next" {
					t.Fatalf("worker clobbered the new owner: %v, %v", cm, getErr)
				}
			}
			if _, statErr := os.Stat(filepath.Join(a.localCaptures.Root(), ".pull", "automatic", "pending")); !os.IsNotExist(statErr) {
				t.Error("left a settled recovery record on disk")
			}
			if mode != "lost reply" && mode != "same node manual" {
				if _, err := os.Stat(filepath.Join(a.localCaptures.Root(), testHashA)); !os.IsNotExist(err) {
					t.Fatal("left an unpublished tree on disk")
				}
			}
		})
	}
}

func TestReplicaRequest_RejectsUnrelatedPublication(t *testing.T) {
	for _, mode := range []string{"manual", "preexisting request", "generic"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			a, _, kc, home := requestedReplicaAgents(t)
			var publishErr error
			switch mode {
			case "preexisting request":
				requestReplica(t, kc, "next")
				home.beforeGet = func(_ context.Context, key string) error {
					if key != testHashA+replicaKey {
						t.Error("downloaded a generation that could not satisfy the request")
					}
					return nil
				}
				publishErr = a.ReplicateFromObjectStore(ctx, testHashA)
			case "manual":
				// A manual import of g1 is already reading files when
				// the operator requests g2 at this same hash.
				home.beforeGet = func(_ context.Context, key string) error {
					if key != testHashA+replicaKey {
						requestReplica(t, kc, "next")
					}
					return nil
				}
				publishErr = a.ReplicateFromObjectStore(ctx, testHashA)
			case "generic":
				commit, err := fetchReplica(ctx, home, testHashA)
				if err != nil {
					t.Fatal(err)
				}
				dest, err := a.replicaDestination(ctx, commit.Manifest, "nvcf-backend")
				if err != nil {
					t.Fatal(err)
				}
				requestReplica(t, kc, "first")
				// Matching manifest metadata alone is no generation proof.
				m := a.importManifest(commit.Manifest, dest)
				publishErr = a.captureBackend.(checkpointstore.ManifestRecorder).RecordManifest(ctx, testHashA, m)
			}
			if publishErr == nil {
				t.Error("an unrelated writer consumed the request")
			}
			cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, checkpointstore.CMNameFor(testHashA), metav1.GetOptions{})
			if err != nil || !checkpointstore.IsReplicaRequest(cm) {
				t.Fatalf("lost pinned request %v: %v", cm, err)
			}
			if _, err := os.Lstat(filepath.Join(a.localCaptures.Root(), testHashA)); !os.IsNotExist(err) {
				t.Fatal("rejected manual publication left a stale copy")
			}
		})
	}
}

func TestReplicaRequest_LateManualConflict(t *testing.T) {
	for _, failure := range []error{context.DeadlineExceeded, apierrors.NewConflict(corev1.Resource("configmaps"), "claim", errors.New("lease renewal won"))} {
		t.Run(failure.Error(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				a, _, kc, home := requestedReplicaAgents(t)
				requestReplica(t, kc, "first")
				var raced atomic.Bool
				var claims atomic.Int32
				kc.PrependReactor("update", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
					cm := action.(ktesting.UpdateAction).GetObject().(*corev1.ConfigMap)
					if cm.Annotations[checkpointstore.CMReplicaOwner] != "" {
						claims.Add(1)
					}
					if cm.Data[checkpointstore.CMDataKey] == "" || raced.Swap(true) {
						return false, nil, nil
					}
					return true, nil, failure
				})
				if err := a.ReplicateFromObjectStore(ctx, testHashA); !errors.Is(err, failure) {
					t.Fatalf("manual import did not surface conflict: %v", err)
				}
				// The manifest always takes longer than one renewal. A
				// cleanup using the original claim cannot make progress.
				home.beforeGet = func(_ context.Context, key string) error {
					if key == testHashA+replicaKey {
						time.Sleep(21 * time.Second)
					}
					return nil
				}
				a.replicationPollTick(ctx) // fence and remove a possible delayed manual update
				if claims.Load() < 2 {
					t.Fatal("test missed the renewal before recovery")
				}
				cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, checkpointstore.CMNameFor(testHashA), metav1.GetOptions{})
				if err != nil || cm.Annotations[checkpointstore.CMReplicaAttempts] != "" || cm.Annotations[checkpointstore.CMReplicaOwner] != "" {
					t.Fatalf("recovering a pending manual copy spent an automatic attempt: %v, %v", cm, err)
				}
				a.replicationPollTick(ctx)
				time.Sleep(30 * time.Second)
				a.replicationPollTick(ctx)
				if _, err := a.captureBackend.Stat(ctx, testHashA); err != nil {
					t.Fatalf("lost manual update stranded the automatic request: %v", err)
				}
			})
		})
	}
}

func TestReplicaRequest_TakeoverAfterRefund(t *testing.T) {
	a, _, kc, _ := requestedReplicaAgents(t)
	ctx := t.Context()
	requestReplica(t, kc, "first")
	kc.PrependReactor("update", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		cm := action.(ktesting.UpdateAction).GetObject().(*corev1.ConfigMap)
		if cm.Data[checkpointstore.CMDataKey] != "" {
			return true, nil, context.DeadlineExceeded
		}
		if cm.Annotations[checkpointstore.CMReplicaFailure] == "recovery" {
			// A peer takes the refunded attempt after the cleanup read,
			// before its conditional write. Let the tracker enforce the RV.
			obj, err := kc.Tracker().Get(action.GetResource(), cm.Namespace, cm.Name)
			if err != nil {
				t.Fatal(err)
			}
			peer := obj.(*corev1.ConfigMap)
			if peer.Annotations[checkpointstore.CMReplicaFailure] != "placement" || peer.Annotations[checkpointstore.CMReplicaAttempts] != "" {
				t.Fatal("cleanup ran before the refund")
			}
			peer.ResourceVersion = "taken"
			peer.Annotations[checkpointstore.CMReplicaOwner] = "peer"
			peer.Annotations[checkpointstore.CMReplicaAttempts] = "1"
			delete(peer.Annotations, checkpointstore.CMReplicaFailure)
			if err = kc.Tracker().Update(action.GetResource(), peer, cm.Namespace); err != nil {
				t.Fatal(err)
			}
		}
		return false, nil, nil
	})
	if err := a.ReplicateFromObjectStore(ctx, testHashA); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wanted an uncertain manual publication, got %v", err)
	}
	a.replicationPollTick(ctx)
	cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, checkpointstore.CMNameFor(testHashA), metav1.GetOptions{})
	if err != nil || cm.ResourceVersion != "taken" || cm.Annotations[checkpointstore.CMReplicaOwner] != "peer" || cm.Annotations[checkpointstore.CMReplicaAttempts] != "1" {
		t.Fatalf("peer's claim lost: %v, %v", cm, err)
	}
	if _, err = os.Stat(filepath.Join(a.localCaptures.Root(), testHashA, checkpointstore.PendingPublicationFile)); err != nil {
		t.Fatalf("removed a pending copy despite a failed fence: %v", err)
	}
}

func TestReplicaRequest_PendingPeer(t *testing.T) {
	for _, registered := range []bool{false, true} {
		t.Run("registered="+strconv.FormatBool(registered), func(t *testing.T) {
			ctx := t.Context()
			a, b, kc, _ := requestedReplicaAgents(t)
			requestReplica(t, kc, "first")
			if _, err := kc.CoreV1().Nodes().Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: a.config.NodeName}}, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
				t.Fatal(err)
			}
			// A manual import won on B. Lose the response on A and
			// block its read-back until the next tick.
			var lost, available atomic.Bool
			kc.PrependReactor("update", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
				cm := action.(ktesting.UpdateAction).GetObject().(*corev1.ConfigMap)
				if cm.Data[checkpointstore.CMDataKey] == "" || lost.Swap(true) {
					return false, nil, nil
				}
				var m checkpointstore.Manifest
				if err := json.Unmarshal([]byte(cm.Data[checkpointstore.CMDataKey]), &m); err != nil {
					return true, nil, err
				}
				m.CapturedOnNodes = []string{b.config.NodeName}
				raw, err := json.Marshal(m)
				if err != nil {
					return true, nil, err
				}
				cm.ResourceVersion, cm.Data[checkpointstore.CMDataKey] = "winner", string(raw)
				if registered {
					cm.Annotations[checkpointstore.CMPeerNodes] = a.config.NodeName
				}
				if updateErr := kc.Tracker().Update(action.GetResource(), cm, cm.Namespace); updateErr != nil {
					return true, nil, updateErr
				}
				return true, nil, errors.New("lost reply")
			})
			kc.PrependReactor("get", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) {
				if lost.Load() && !available.Load() {
					return true, nil, errors.New("API unavailable")
				}
				return false, nil, nil
			})
			a.replicationPollTick(ctx)
			available.Store(true)
			if !lost.Load() {
				t.Fatal("did not intercept update")
			}
			if err := a.EnsureCaptureLocal(ctx, testHashA); err == nil {
				t.Error("unresolved tree authorized a local hit")
			}
			for _, hash := range []string{testHashA, ".pull"} {
				path := requestedReplicaFile
				if hash == ".pull" {
					path = "automatic/pending"
				}
				vars := map[string]string{"hash": hash}
				if code, _ := peerAt(a.captureManifestHandler, vars, ""); code != http.StatusNotFound {
					t.Errorf("manifest %s: %d", hash, code)
				}
				if code, _ := peerAt(a.captureFileHandler, vars, path); code != http.StatusNotFound {
					t.Errorf("file %s: %d", hash, code)
				}
			}
			root := a.localCaptures.Root()
			if _, err := resolveCaptureTree(root, filepath.Join(root, testHashA, "tree"), testHashA); err == nil {
				t.Error("overlay bound an unresolved tree")
			}
			// An installation using the same host cache in a different
			// registry must not treat its own 404 as a failed publication.
			original := a.captureBackend
			a.config.RootfsCapture.CMNamespace = "other-install"
			mustWrite(t, serviceAccountNS, "other-install")
			a.captureBackend = checkpointstore.NewConfigMapBackend(a.localCaptures, kc, "other-install", a.log)
			a.config.Replication.PollInterval = 0
			a.startReplicationPoller(ctx)
			if _, err := os.Lstat(filepath.Join(root, testHashA, checkpointstore.PendingPublicationFile)); err != nil {
				t.Fatal("disabled startup discarded a different installation's copy")
			}
			a.replicationPollTick(ctx)
			if _, err := os.Lstat(filepath.Join(root, testHashA, checkpointstore.PendingPublicationFile)); err != nil {
				t.Fatal("poll discarded a different installation's copy")
			}
			a.config.RootfsCapture.CMNamespace = "nvsnap-system"
			mustWrite(t, serviceAccountNS, "nvsnap-system")
			a.captureBackend = original
			a.replicationPollTick(ctx)
			_, statErr := os.Lstat(filepath.Join(root, testHashA))
			if registered && statErr != nil || !registered && !os.IsNotExist(statErr) {
				t.Errorf("incorrect settlement for peer=%v: %v", registered, statErr)
			}
		})
	}
}

func TestReplicaRequest_ReclaimsOrphanStage(t *testing.T) {
	a, _, _, _ := requestedReplicaAgents(t)
	parent := filepath.Join(a.localCaptures.Root(), ".pull")
	stale := filepath.Join(parent, "automatic", "download", "partial")
	active := filepath.Join(parent, "manual-42", "partial")
	mustWrite(t, stale, "abandoned")
	mustWrite(t, active, "manual")
	a.replicationPollTick(t.Context())
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Error("orphan reservation survived restart")
	}
	if b, err := os.ReadFile(active); err != nil || string(b) != "manual" {
		t.Error("removed a manual transfer")
	}
}

// A crash before rename or after marker removal can leave a receipt
// without a corresponding pending tree. A change of registry must not
// strand this abandoned staging directory or remove an unrelated tree.
func TestReplicaRequest_OrphanReceipt(t *testing.T) {
	a, _, _, _ := requestedReplicaAgents(t)
	root := a.localCaptures.Root()
	receipt := filepath.Join(root, ".pull", "automatic", "pending")
	mustWrite(t, receipt, `{"Hash":"`+testHashA+`","UID":"old","Version":"1","Registry":"previous"}`)
	marker := filepath.Join(root, testHashA, checkpointstore.PendingPublicationFile)
	mustWrite(t, marker, "different")
	a.replicationPollTick(t.Context())
	if _, err := os.Lstat(receipt); !os.IsNotExist(err) {
		t.Error("orphan receipt blocked recovery")
	}
	if data, err := os.ReadFile(marker); err != nil || string(data) != "different" {
		t.Fatal("unrelated marker removed")
	}
}

func TestReplicaRequest_RefusesStagingAliases(t *testing.T) {
	for _, alias := range []string{".pull", ".pull/automatic", ".pull/automatic/pending"} {
		t.Run(alias, func(t *testing.T) {
			a, _, kc, home := requestedReplicaAgents(t)
			requestReplica(t, kc, "first")
			link := filepath.Join(a.localCaptures.Root(), alias)
			if err := os.MkdirAll(filepath.Dir(link), 0o700); err != nil {
				t.Fatal(err)
			}
			target := t.TempDir()
			data := filepath.Join(target, "automatic", "private")
			mustWrite(t, data, "keep")
			if err := os.Symlink(target, link); err != nil {
				t.Fatal(err)
			}
			home.beforeGet = func(context.Context, string) error { t.Error("followed staging alias"); return nil }
			a.replicationPollTick(t.Context())
			if b, err := os.ReadFile(data); err != nil || string(b) != "keep" {
				t.Fatalf("removed another directory through %s: %v", alias, err)
			}
		})
	}
}

func TestReplicaRequest_ExpiredOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, _, kc, home := requestedReplicaAgents(t)
		requestReplica(t, kc, "first")
		cms := kc.CoreV1().ConfigMaps("nvsnap-system")
		ctx := t.Context()
		name := checkpointstore.CMNameFor(testHashA)
		cm, err := cms.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		cm.Annotations["nvsnap.io/replica-owner"] = a.config.NodeName
		if _, err = cms.Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		var reads atomic.Int32
		home.beforeGet = func(ctx context.Context, key string) error {
			current, getErr := cms.Get(ctx, name, metav1.GetOptions{})
			if getErr != nil {
				return getErr
			}
			if owner := current.Annotations["nvsnap.io/replica-owner"]; owner == "" || owner == a.config.NodeName {
				t.Error("reused the previous claim on the same node")
			}
			reads.Add(1)
			return nil
		}
		a.replicationPollTick(ctx)
		time.Sleep(59 * time.Second)
		a.replicationPollTick(ctx)
		if reads.Load() != 0 {
			t.Fatal("took a lease without observing it for a full minute")
		}
		time.Sleep(2 * time.Second)
		a.replicationPollTick(ctx)
		if reads.Load() != 2 {
			t.Fatalf("expected one complete import after takeover, got %d reads", reads.Load())
		}
	})
}

func TestReplicaRequest_CancelledCachedObject(t *testing.T) {
	_, _, _, home := requestedReplicaAgents(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	commit, err := fetchReplica(ctx, home, testHashA)
	if err != nil {
		t.Fatal(err)
	}
	home.beforeGet = func(context.Context, string) error { cancel(); return nil }
	dir := t.TempDir()
	mustWrite(t, filepath.Join(dir, requestedReplicaFile), "empty")
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	err = writeReplicaObject(ctx, home, testHashA+"/first/"+requestedReplicaFile, root, commit.Files[0], true)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled buffered response: %v", err)
	}
	if b, readErr := os.ReadFile(filepath.Join(dir, requestedReplicaFile)); readErr != nil || string(b) != "empty" {
		t.Errorf("a cancelled response wrote bytes: %q, %v", b, readErr)
	}
}

// agentWithLocalGPU builds an agent whose local node advertises the given
// driver major + compute capability via node labels (the same source the
// real localGPUComputeCapability reads). driverMajor 0 / cc "" leave the
// respective local value unknown.
func agentWithLocalGPU(driverMajor int, cc string) *Agent {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{}},
	}
	if cc != "" {
		// "9.0" → major "9", minor "0".
		parts := strings.SplitN(cc, ".", 2)
		node.Labels["nvidia.com/gpu.compute.major"] = parts[0]
		if len(parts) > 1 {
			node.Labels["nvidia.com/gpu.compute.minor"] = parts[1]
		}
	}
	a := &Agent{log: logrus.New(), kubeClient: fake.NewSimpleClientset(node)}
	a.config.NodeName = "node-a"
	a.config.RootfsCapture.CUDADriverMajor = driverMajor
	return a
}

func TestCaptureIsCompatible(t *testing.T) {
	log := logrus.New().WithField("test", "compat")
	cases := []struct {
		name        string
		localDriver int
		localCC     string
		meta        map[string]string
		want        bool
	}{
		{
			name:        "matching driver and gpu → compatible",
			localDriver: 580, localCC: "9.0",
			meta: map[string]string{"driver_major": "580", "gpu_compute_capability": "9.0"},
			want: true,
		},
		{
			name:        "mismatched driver_major → skip",
			localDriver: 580, localCC: "9.0",
			meta: map[string]string{"driver_major": "570", "gpu_compute_capability": "9.0"},
			want: false,
		},
		{
			name:        "mismatched gpu cc → skip",
			localDriver: 580, localCC: "9.0",
			meta: map[string]string{"driver_major": "580", "gpu_compute_capability": "8.0"},
			want: false,
		},
		{
			name:        "local driver unknown → fail open on driver",
			localDriver: 0, localCC: "9.0",
			meta: map[string]string{"driver_major": "570", "gpu_compute_capability": "9.0"},
			want: true,
		},
		{
			name:        "local cc unknown → fail open on gpu",
			localDriver: 580, localCC: "",
			meta: map[string]string{"driver_major": "580", "gpu_compute_capability": "8.0"},
			want: true,
		},
		{
			name:        "source values empty → fail open both",
			localDriver: 580, localCC: "9.0",
			meta: map[string]string{},
			want: true,
		},
		{
			name:        "malformed source driver_major → fail open on driver",
			localDriver: 580, localCC: "9.0",
			meta: map[string]string{"driver_major": "five-eighty", "gpu_compute_capability": "9.0"},
			want: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := agentWithLocalGPU(tc.localDriver, tc.localCC)
			if got := a.captureIsCompatible(t.Context(), tc.meta, log); got != tc.want {
				t.Errorf("captureIsCompatible(%v) = %v, want %v", tc.meta, got, tc.want)
			}
		})
	}
}

// TestLocalGPUComputeCapability_FailOpenWhenUnreadable: no kubeClient or
// no NodeName → "" (so the compat gate fails open on the GPU dimension).
func TestLocalGPUComputeCapability_FailOpenWhenUnreadable(t *testing.T) {
	a := &Agent{log: logrus.New()}
	if got := a.localGPUComputeCapability(t.Context()); got != "" {
		t.Errorf("no kubeClient: localGPUComputeCapability = %q, want empty", got)
	}
	a.kubeClient = fake.NewSimpleClientset()
	a.config.NodeName = "" // unknown node name
	if got := a.localGPUComputeCapability(t.Context()); got != "" {
		t.Errorf("empty NodeName: localGPUComputeCapability = %q, want empty", got)
	}
}

// TestStartReplicationPoller_DisabledNoop: the poller is a silent no-op (no panic,
// no goroutine work) when replication is off or the interval is 0.
func TestStartReplicationPoller_DisabledNoop(t *testing.T) {
	t.Run("replication disabled", func(t *testing.T) {
		a := &Agent{log: logrus.New()}
		a.config.Replication.PollInterval = 60 // > 0 but no objectStoreHome
		a.startReplicationPoller(t.Context())
	})
	t.Run("interval zero", func(t *testing.T) {
		a := &Agent{log: logrus.New(), objectStoreHome: newFakeBucket("home")}
		a.config.Replication.PollInterval = 0
		a.startReplicationPoller(t.Context())
	})
}

// Both agents observe the same generation and a correctly sized object
// with a bad digest. Restarts must not reset the shared attempt limit.
func TestReplicaRequest_RetryBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b, kc, home := requestedReplicaAgents(t)
		ctx := t.Context()
		requestReplica(t, kc, "first")
		key := testHashA + "/first/" + requestedReplicaFile
		home.objs[key] = []byte("wrong")
		var reads atomic.Int32
		home.beforeGet = func(_ context.Context, k string) error {
			if k == key {
				reads.Add(1)
			}
			return nil
		}
		for range 5 {
			a.replicationPollTick(ctx)
			b.replicationPollTick(ctx)
		}
		if reads.Load() != 1 {
			t.Fatalf("ten ticks caused %d full downloads, want one", reads.Load())
		}
		for i, wait := range []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute} {
			// The claim count lives on the request, independent of the observing agent.
			a.replicaPoll = replicaPollState{}
			a.replicationPollTick(ctx)
			b.replicationPollTick(ctx)
			time.Sleep(wait - time.Millisecond)
			a.replicationPollTick(ctx)
			b.replicationPollTick(ctx)
			if int(reads.Load()) != i+1 {
				t.Fatalf("retried before delay %v: %d downloads", wait, reads.Load())
			}
			time.Sleep(time.Millisecond)
			b.replicationPollTick(ctx)
			if int(reads.Load()) != i+2 {
				t.Fatalf("expected retry after %v: %d downloads", wait, reads.Load())
			}
		}
		cms := kc.CoreV1().ConfigMaps("nvsnap-system")
		name := checkpointstore.CMNameFor(testHashA)
		cm, err := cms.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if cm.Labels["nvsnap.io/replica-exhausted"] != "true" || cm.Annotations["nvsnap.io/replica-attempts"] != "5" || cm.Annotations["nvsnap.io/replica-failure"] == "" || cm.Annotations[checkpointstore.CMReplicaOwner] != "" {
			t.Fatalf("missing terminal failure: %v", cm.Annotations)
		}
		for range 3 {
			time.Sleep(24 * time.Hour)
			a.replicationPollTick(ctx)
			b.replicationPollTick(ctx)
		}
		if reads.Load() != 5 {
			t.Fatalf("retried exhausted request: %d", reads.Load())
		}
		if _, err = a.captureBackend.Stat(ctx, testHashA); !errors.Is(err, checkpointstore.ErrNotFound) {
			t.Fatalf("published bad copy: %v", err)
		}
		if err = cms.Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		home.objs[key] = []byte("hello")
		requestReplica(t, kc, "first")
		a.replicationPollTick(ctx)
		cm, err = cms.Get(ctx, name, metav1.GetOptions{})
		if err != nil || reads.Load() != 6 || cm.Annotations["nvsnap.io/replica-attempts"] != "" || cm.Annotations["nvsnap.io/replica-failure"] != "" || cm.Labels[checkpointstore.CMLabelKind] != checkpointstore.CMLabelKindCapture {
			t.Fatalf("replacement request did not publish cleanly: %v, %v", cm, err)
		}
	})
}

func TestReplicaRequest_RecoverWithPollingOff(t *testing.T) {
	for _, mode := range []string{"off", "no bucket", "L2", "held"} {
		t.Run(mode, func(t *testing.T) {
			a, _, kc, home := requestedReplicaAgents(t)
			requestReplica(t, kc, "first")
			home.beforeGet = func(context.Context, string) error { t.Error("disabled poller accessed bucket"); return nil }
			parent := filepath.Join(a.localCaptures.Root(), ".pull")
			stage := filepath.Join(parent, "automatic", "download", "preallocated")
			manual := filepath.Join(parent, "manual", "in-progress")
			mustWrite(t, stage, "reserved")
			mustWrite(t, manual, "keep")
			switch mode {
			case "off":
				a.config.Replication.PollInterval = 0
			case "no bucket":
				a.objectStoreHome = nil
			case "L2":
				a.config.L2.StorageClass = "L2"
			case "held":
				a.config.Replication.PollInterval = 0
				lock, err := os.Open(parent)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = lock.Close() }()
				if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
					t.Fatal(err)
				}
			}
			a.startReplicationPoller(t.Context())
			if _, err := os.Stat(stage); (mode == "held" && err != nil) || (mode != "held" && !os.IsNotExist(err)) {
				t.Fatalf("staging cleanup %s: %v", mode, err)
			}
			if _, err := os.Stat(manual); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A missing reply to the final claim leaves the new version in the API.
// Another agent can retire that lease, but cannot spend its budget again.
func TestReplicaRequest_FinalClaimLost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b, kc, home := requestedReplicaAgents(t)
		requestReplica(t, kc, "first")
		ctx := t.Context()
		cms := kc.CoreV1().ConfigMaps("nvsnap-system")
		name := checkpointstore.CMNameFor(testHashA)
		cm, err := cms.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		cm.Annotations[checkpointstore.CMReplicaAttempts] = "4"
		if _, err = cms.Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		var lost atomic.Bool
		kc.PrependReactor("update", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
			req := action.(ktesting.UpdateAction).GetObject().(*corev1.ConfigMap)
			if lost.Swap(true) {
				return false, nil, nil
			}
			if req.Annotations[checkpointstore.CMReplicaAttempts] != "5" || req.Annotations[checkpointstore.CMReplicaOwner] == "" {
				t.Fatal("claim did not debit the last attempt atomically")
			}
			req.ResourceVersion = "lost"
			if updateErr := kc.Tracker().Update(action.GetResource(), req, req.Namespace); updateErr != nil {
				t.Fatal(updateErr)
			}
			return true, nil, context.DeadlineExceeded
		})
		home.beforeGet = func(context.Context, string) error { t.Error("download without a confirmed claim"); return nil }
		a.replicationPollTick(ctx)
		time.Sleep(4 * time.Minute)
		a.replicationPollTick(ctx)
		b.replicationPollTick(ctx)
		time.Sleep(time.Minute - time.Millisecond)
		b.replicationPollTick(ctx)
		cm, err = cms.Get(ctx, name, metav1.GetOptions{})
		if err != nil || cm.ResourceVersion != "lost" {
			t.Fatalf("lease not respected: %v, %v", cm, err)
		}
		time.Sleep(time.Millisecond)
		b.replicationPollTick(ctx)
		time.Sleep(24 * time.Hour)
		a.replicationPollTick(ctx)
		cm, err = cms.Get(ctx, name, metav1.GetOptions{})
		if err != nil || cm.Labels["nvsnap.io/replica-exhausted"] != "true" || cm.Annotations[checkpointstore.CMReplicaAttempts] != "5" || cm.Annotations[checkpointstore.CMReplicaOwner] != "" || cm.Annotations[checkpointstore.CMReplicaFailure] != "expired" {
			t.Fatalf("abandoned final claim not marked exhausted: %v, %v", cm, err)
		}
	})
}

func TestReplicaRequest_ExhaustedQueue(t *testing.T) {
	for _, mode := range []string{"exhausted", "legacy", "leased"} {
		t.Run(mode, func(t *testing.T) {
			a, _, kc, _ := requestedReplicaAgents(t)
			ctx := t.Context()
			requestReplica(t, kc, "first")
			cms := kc.CoreV1().ConfigMaps("nvsnap-system")
			req, err := cms.Get(ctx, checkpointstore.CMNameFor(testHashA), metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			for i := range maxReplicaRequests {
				cm := req.DeepCopy()
				hash := strings.Repeat(strconv.Itoa(i), 64)
				cm.Name, cm.UID = checkpointstore.CMNameFor(hash), types.UID(hash)
				cm.Annotations[checkpointstore.CMAnnotationHash] = hash
				cm.Annotations[checkpointstore.CMReplicaAttempts] = "5"
				switch mode {
				case "exhausted":
					cm.Labels["nvsnap.io/replica-exhausted"] = "true"
				case "leased":
					cm.Annotations[checkpointstore.CMReplicaOwner] = "worker"
				}
				if _, err = cms.Create(ctx, cm, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			a.replicationPollTick(ctx)
			if mode == "legacy" {
				a.replicationPollTick(ctx)
			}
			got, err := cms.Get(ctx, req.Name, metav1.GetOptions{})
			if err != nil || (got.Labels[checkpointstore.CMLabelKind] == checkpointstore.CMLabelKindCapture) != (mode != "leased") {
				t.Fatalf("queue accounting for final attempts: %v, %v", got, err)
			}
		})
	}
}

func TestReplicaRequest_InvalidBudget(t *testing.T) {
	for _, raw := range []string{"", "-1", "0", "01", "6", "999999999999999999999999", "NaN"} {
		t.Run(raw, func(t *testing.T) {
			a, _, kc, home := requestedReplicaAgents(t)
			requestReplica(t, kc, "first")
			cms := kc.CoreV1().ConfigMaps("nvsnap-system")
			cm, err := cms.Get(t.Context(), checkpointstore.CMNameFor(testHashA), metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			cm.Annotations[checkpointstore.CMReplicaAttempts] = raw
			if _, err = cms.Update(t.Context(), cm, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			home.beforeGet = func(context.Context, string) error { t.Error("invalid attempt count allowed download"); return nil }
			var log strings.Builder
			logger := logrus.New()
			logger.SetOutput(&log)
			a.log = logger
			a.replicationPollTick(t.Context())
			if !strings.Contains(log.String(), "invalid replica attempt count") || !strings.Contains(log.String(), cm.Name) {
				t.Errorf("missing diagnostic for invalid attempt count: %q", log.String())
			}
		})
	}
}

// A is always first to observe the post-failure version. Repeating that
// order must not let this node starve a healthy peer for the entire budget.
func TestReplicaRequest_YieldsOnLocalFailure(t *testing.T) {
	for _, mode := range []string{"driver", "disk"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a, b, kc, home := requestedReplicaAgents(t)
				ctx := t.Context()
				requestReplica(t, kc, "first")
				if mode == "driver" {
					c, err := fetchReplica(ctx, home, testHashA)
					if err != nil {
						t.Fatal(err)
					}
					c.Manifest.SourcePodMeta["driver_major"] = "610"
					data, marshalErr := json.Marshal(c)
					if marshalErr != nil {
						t.Fatal(marshalErr)
					}
					home.objs[testHashA+replicaKey] = data
					a.config.RootfsCapture.CUDADriverMajor = 590
					b.config.RootfsCapture.CUDADriverMajor = 610
				} else {
					space := diskSpace
					diskSpace = func(path string) (uint64, uint64, error) {
						if strings.HasPrefix(path, a.localCaptures.Root()+"/") {
							return 1, 100, nil
						}
						return space(path)
					}
				}
				a.replicationPollTick(ctx)
				for range 2 {
					time.Sleep(30 * time.Second)
					a.replicationPollTick(ctx)
					b.replicationPollTick(ctx)
				}
				m, err := b.captureBackend.Stat(ctx, testHashA)
				if err != nil || len(m.CapturedOnNodes) != 1 || m.CapturedOnNodes[0] != b.config.NodeName {
					t.Fatalf("ineligible node preempted the healthy peer: %v, %v", m, err)
				}
			})
		})
	}
}

func TestReplicaRequest_ManualStaleTree(t *testing.T) {
	a, _, kc, home := requestedReplicaAgents(t)
	ctx := t.Context()
	if err := a.ReplicateFromObjectStore(ctx, testHashA); err != nil {
		t.Fatal(err)
	}
	cms := kc.CoreV1().ConfigMaps("nvsnap-system")
	key := checkpointstore.CMNameFor(testHashA)
	if err := cms.Delete(ctx, key, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	seedNextRequestedReplica(t, home)
	requestReplica(t, kc, "next")
	err := a.ReplicateFromObjectStore(ctx, testHashA)
	cm, getErr := cms.Get(ctx, key, metav1.GetOptions{})
	if getErr != nil {
		t.Fatal(getErr)
	}
	if err == nil || !checkpointstore.IsReplicaRequest(cm) || cm.Data["generation"] != "next" {
		t.Fatalf("stale local tree satisfied a new request: %v, %v", cm, err)
	}
}

// Each manifest read spans both other nodes' ticks. The first two
// agents have incompatible drivers. Even when they see the latest
// version first, they must leave a turn for the third agent.
func TestReplicaRequest_StaggeredAgents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b, kc, home := requestedReplicaAgents(t)
		ctx := t.Context()
		requestReplica(t, kc, "first")
		c := testAgent(t, t.TempDir())
		c.config.RootfsCapture.CMNamespace = "nvsnap-system"
		c.config.Replication.PollInterval = time.Second
		c.kubeClient, c.objectStoreHome = kc, home
		c.config.NodeName = "third-node"
		backend, err := buildAgentBackend(c.config.RootfsCapture, kc, c)
		if err != nil {
			t.Fatal(err)
		}
		c.captureBackend = backend
		commit, err := fetchReplica(ctx, home, testHashA)
		if err != nil {
			t.Fatal(err)
		}
		commit.Manifest.SourcePodMeta["driver_major"] = "610"
		data, err := json.Marshal(commit)
		if err != nil {
			t.Fatal(err)
		}
		home.objs[testHashA+replicaKey] = data
		a.config.RootfsCapture.CUDADriverMajor = 590
		b.config.RootfsCapture.CUDADriverMajor = 590
		c.config.RootfsCapture.CUDADriverMajor = 610
		home.beforeGet = func(_ context.Context, k string) error {
			if k == testHashA+replicaKey {
				time.Sleep(150 * time.Millisecond)
			}
			return nil
		}
		for i, worker := range []*Agent{a, b, c} {
			go func() {
				time.Sleep(time.Duration(i) * 50 * time.Millisecond)
				tick := time.NewTicker(time.Second)
				defer tick.Stop()
				for range 100 {
					worker.replicationPollTick(ctx)
					<-tick.C
				}
			}()
		}
		time.Sleep(105 * time.Second)
		cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, checkpointstore.CMNameFor(testHashA), metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if cm.Labels[checkpointstore.CMLabelKind] != checkpointstore.CMLabelKindCapture {
			t.Fatalf("third agent starved: attempts=%s status=%s", cm.Annotations[checkpointstore.CMReplicaAttempts], cm.Annotations[checkpointstore.CMReplicaFailure])
		}
		m, err := c.captureBackend.Stat(ctx, testHashA)
		if err != nil || len(m.CapturedOnNodes) != 1 || m.CapturedOnNodes[0] != c.config.NodeName {
			t.Fatalf("wrong holder after placement failures: %v, %v", m, err)
		}
	})
}

// Repeated ambiguous replies can leave a local pending tree while the
// pinned request is still unclaimed. A manual retry must fence each prior
// version before replacing its bytes, even with the poller disabled.
func TestReplicaRequest_ManualRetryAfterLostResponses(t *testing.T) {
	a, _, kc, _ := requestedReplicaAgents(t)
	a.config.Replication.PollInterval = 0
	ctx := t.Context()
	requestReplica(t, kc, "first")
	var stale []*corev1.ConfigMap
	kc.PrependReactor("update", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		cm := action.(ktesting.UpdateAction).GetObject().(*corev1.ConfigMap)
		if len(stale) == 2 || cm.Data[checkpointstore.CMDataKey] == "" {
			return false, nil, nil
		}
		stale = append(stale, cm.DeepCopy())
		return true, nil, context.DeadlineExceeded
	})
	for i := range 2 {
		if err := a.ReplicateFromObjectStore(ctx, testHashA); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("attempt %d did not reach publication: %v", i+1, err)
		}
	}
	if err := a.ReplicateFromObjectStore(ctx, testHashA); err != nil {
		t.Fatal(err)
	}
	if len(stale) != 2 || stale[0].ResourceVersion == stale[1].ResourceVersion {
		t.Fatal("retried against an unfenced request")
	}
	cms := kc.CoreV1().ConfigMaps("nvsnap-system")
	for _, cm := range stale {
		if _, err := cms.Update(ctx, cm, metav1.UpdateOptions{}); !apierrors.IsConflict(err) {
			t.Fatalf("delayed publication not fenced: %v", err)
		}
	}
	if _, err := a.captureBackend.Stat(ctx, testHashA); err != nil {
		t.Fatal(err)
	}
}

// Six different unsuitable nodes can beat the eligible node to a request.
// A local placement refusal must leave the shared transfer budget intact.
func TestReplicaRequest_PlacementPreservesBudget(t *testing.T) {
	for _, mode := range []string{"driver", "disk"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				first, eligible, kc, home := requestedReplicaAgents(t)
				ctx := t.Context()
				requestReplica(t, kc, "first")
				workers := []*Agent{first}
				for i := 1; i < 6; i++ {
					a := testAgent(t, t.TempDir())
					a.config.NodeName = "unsuitable-" + strconv.Itoa(i)
					a.config.RootfsCapture.CMNamespace = "nvsnap-system"
					a.config.Replication.PollInterval = 30 * time.Second
					a.kubeClient, a.objectStoreHome = kc, home
					backend, err := buildAgentBackend(a.config.RootfsCapture, kc, a)
					if err != nil {
						t.Fatal(err)
					}
					a.captureBackend = backend
					workers = append(workers, a)
				}
				if mode == "driver" {
					commit, err := fetchReplica(ctx, home, testHashA)
					if err != nil {
						t.Fatal(err)
					}
					commit.Manifest.SourcePodMeta["driver_major"] = "610"
					data, err := json.Marshal(commit)
					if err != nil {
						t.Fatal(err)
					}
					home.objs[testHashA+replicaKey] = data
					for _, a := range workers {
						a.config.RootfsCapture.CUDADriverMajor = 590
					}
					eligible.config.RootfsCapture.CUDADriverMajor = 610
				} else {
					space := diskSpace
					diskSpace = func(path string) (uint64, uint64, error) {
						if strings.HasPrefix(path, eligible.localCaptures.Root()+"/") {
							return space(path)
						}
						return 1, 100, nil
					}
				}
				var downloads atomic.Int32
				home.beforeGet = func(_ context.Context, key string) error {
					if key == testHashA+"/first/"+requestedReplicaFile {
						downloads.Add(1)
					}
					return nil
				}
				// Observe the current version and then allow even the longest
				// backoff to elapse before giving the next node a turn.
				for _, a := range workers {
					a.replicationPollTick(ctx)
					time.Sleep(5 * time.Minute)
					a.replicationPollTick(ctx)
				}
				cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, checkpointstore.CMNameFor(testHashA), metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if !checkpointstore.IsReplicaRequest(cm) || cm.Annotations[checkpointstore.CMReplicaAttempts] != "" || downloads.Load() != 0 {
					t.Errorf("unsuitable nodes spent the transfer budget: attempts=%q failure=%q downloads=%d",
						cm.Annotations[checkpointstore.CMReplicaAttempts], cm.Annotations[checkpointstore.CMReplicaFailure], downloads.Load())
				}
				eligible.replicationPollTick(ctx)
				time.Sleep(5 * time.Minute)
				eligible.replicationPollTick(ctx)
				m, err := eligible.captureBackend.Stat(ctx, testHashA)
				if err != nil || len(m.CapturedOnNodes) != 1 || m.CapturedOnNodes[0] != eligible.config.NodeName || downloads.Load() != 1 {
					t.Fatalf("eligible node did not import exactly once: holders=%v downloads=%d err=%v", m.CapturedOnNodes, downloads.Load(), err)
				}
			})
		})
	}
}

// A node rejecting placement after a backoff must not reset the budget
// or make the next eligible node wait out that same backoff again.
func TestReplicaRequest_PlacementBetweenTransfers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b, kc, home := requestedReplicaAgents(t)
		ctx := t.Context()
		requestReplica(t, kc, "first")
		key := testHashA + "/first/" + requestedReplicaFile
		home.objs[key] = []byte("wrong") // expected size, bad digest
		var downloads atomic.Int32
		home.beforeGet = func(_ context.Context, k string) error {
			if k == key {
				downloads.Add(1)
			}
			return nil
		}
		space := diskSpace
		diskSpace = func(path string) (uint64, uint64, error) {
			if strings.HasPrefix(path, b.localCaptures.Root()+"/") {
				return 1, 100, nil
			}
			return space(path)
		}
		check := func(want int, phase string) {
			t.Helper()
			cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, checkpointstore.CMNameFor(testHashA), metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if int(downloads.Load()) != want || cm.Annotations[checkpointstore.CMReplicaAttempts] != strconv.Itoa(want) ||
				cm.Annotations[checkpointstore.CMReplicaFailure] != phase || cm.Annotations[checkpointstore.CMReplicaOwner] != "" {
				t.Fatalf("want %d charged transfers and phase %s, got %d downloads and %v", want, phase, downloads.Load(), cm.Annotations)
			}
		}
		a.replicationPollTick(ctx)
		check(1, "stage")
		for i, wait := range []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute} {
			// A restarted node can win the next claim, including the last one.
			b.replicaPoll = replicaPollState{}
			b.replicationPollTick(ctx)
			check(i+1, "stage")
			time.Sleep(wait)
			b.replicationPollTick(ctx)
			check(i+1, "placement")
			a.replicationPollTick(ctx)
			check(i+2, "stage")
		}
	})
}
