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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/objectstore"
)

// fakeBucket is an in-memory objectstore.Bucket for tests.
type fakeBucket struct {
	name      string
	mu        sync.Mutex
	objs      map[string][]byte
	beforeGet func(context.Context, string) error
}

func newFakeBucket(name string) *fakeBucket {
	return &fakeBucket{name: name, objs: map[string][]byte{}}
}

func (b *fakeBucket) Name() string { return b.name }

func (b *fakeBucket) Head(_ context.Context, key string) (objectstore.ObjectInfo, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.objs[key]
	if !ok {
		return objectstore.ObjectInfo{}, objectstore.ErrNotFound
	}
	return objectstore.ObjectInfo{Key: key, Size: int64(len(v))}, nil
}

func (b *fakeBucket) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if b.beforeGet != nil {
		if err := b.beforeGet(ctx, key); err != nil {
			return nil, err
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.objs[key]
	if !ok {
		return nil, objectstore.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(v)), nil
}

func (b *fakeBucket) Put(_ context.Context, key string, r io.Reader, _ int64) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.objs[key] = data
	return nil
}

func (b *fakeBucket) List(_ context.Context, prefix string) ([]objectstore.ObjectInfo, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []objectstore.ObjectInfo
	for k, v := range b.objs {
		if len(k) >= len(prefix) && k[:len(prefix)] == prefix {
			out = append(out, objectstore.ObjectInfo{Key: k, Size: int64(len(v))})
		}
	}
	return out, nil
}

func testAgent(t *testing.T, cacheDir string) *Agent {
	t.Helper()
	a := &Agent{log: logrus.New()}
	a.config.RootfsCapture.CacheDir = cacheDir
	a.config.NodeName = "local-node"
	a.kubeClient = fake.NewSimpleClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "nvcf-backend", UID: "local-uid", Labels: map[string]string{"function-version-id": "fn"}}})
	return a
}

func TestProbeBucketsForHash(t *testing.T) {
	hash := "abc123"
	home := newFakeBucket("home")
	peer := newFakeBucket("peer")
	a := testAgent(t, t.TempDir())
	a.objectStoreHome = home
	a.objectStorePeers = []objectstore.Bucket{peer}

	// Miss everywhere.
	if _, err := a.probeBucketsForHash(context.Background(), hash); !errors.Is(err, checkpointstore.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	// Hit on peer only → peer wins.
	_ = peer.Put(context.Background(), hash+replicaKey, bytes.NewReader([]byte("{}")), 2)
	got, err := a.probeBucketsForHash(context.Background(), hash)
	if err != nil {
		t.Fatalf("probe: %v", err)
	}
	if got.Name() != "peer" {
		t.Fatalf("want peer, got %s", got.Name())
	}

	// Hit on home too → home wins (probed first).
	_ = home.Put(context.Background(), hash+replicaKey, bytes.NewReader([]byte("{}")), 2)
	got, _ = a.probeBucketsForHash(context.Background(), hash)
	if got.Name() != "home" {
		t.Fatalf("want home, got %s", got.Name())
	}
}

func TestUploadCaptureToObjectStore_KeysAndIdempotency(t *testing.T) {
	cacheDir := t.TempDir()
	hash := "deadbeef"
	// Local capture layout: <cache>/<hash>/{manifest.json,tree/rootfs/f}
	capDir := filepath.Join(cacheDir, hash)
	mustWrite(t, filepath.Join(capDir, "manifest.json"), `{"hash":"deadbeef","file_count":1,"total_size_bytes":5}`)
	mustWrite(t, filepath.Join(capDir, "tree", "rootfs", "f"), "hello")

	home := newFakeBucket("home")
	a := testAgent(t, cacheDir)
	a.objectStoreHome = home

	if err := a.UploadCaptureToObjectStore(context.Background(), hash); err != nil {
		t.Fatalf("upload: %v", err)
	}
	c, err := fetchReplica(t.Context(), home, hash)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(home.objs[hash+"/"+c.Generation+"/tree/rootfs/f"]); got != "hello" {
		t.Errorf("tree file content = %q, want hello", got)
	}
	// Replacing same-length bytes must never change an outstanding read.
	mustWrite(t, filepath.Join(capDir, "tree", "rootfs", "f"), "other")
	if uploadErr := a.UploadCaptureToObjectStore(t.Context(), hash); uploadErr != nil {
		t.Fatal(uploadErr)
	}
	next, err := fetchReplica(t.Context(), home, hash)
	if err != nil {
		t.Fatal(err)
	}
	if string(home.objs[hash+"/"+c.Generation+"/tree/rootfs/f"]) != "hello" || string(home.objs[hash+"/"+next.Generation+"/tree/rootfs/f"]) != "other" {
		t.Fatal("generation was overwritten or same-sized data skipped")
	}
}

func seedReplica(t *testing.T, home *fakeBucket, m checkpointstore.Manifest, path string) {
	t.Helper()
	c := replicaCommit{Generation: "first", Manifest: m, Files: []replicaFile{{Path: path, Size: 5, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("hello")))}}}
	data, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	home.objs[m.Hash+replicaKey] = data
	home.objs[m.Hash+"/first/"+path] = []byte("hello")
}

func TestUploadCaptureToObjectStore_DisabledNoop(t *testing.T) {
	a := testAgent(t, t.TempDir())
	a.objectStoreHome = nil // replication disabled
	if err := a.UploadCaptureToObjectStore(context.Background(), "x"); err != nil {
		t.Fatalf("disabled replication should no-op, got %v", err)
	}
}

// TestReplicateFromObjectStore_RoundTrip pushes a capture into a fake home bucket,
// then replicates it through a real Local backend and asserts the committed
// tree + manifest land on disk — the cross-cluster pull→replay path.
func TestReplicateFromObjectStore_RoundTrip(t *testing.T) {
	cacheDir := t.TempDir()
	hash := "f00dcafe"

	// Seed a home bucket with manifest.json + a tree file, keyed <hash>/...
	home := newFakeBucket("home")
	m := checkpointstore.Manifest{
		Hash:                 hash,
		CaptureMethod:        "rootfs",
		CaptureFormatVersion: checkpointstore.CaptureFormatVersion,
		CapturedOnNodes:      []string{"source-cluster-node"},
		SourcePodMeta:        map[string]string{"namespace": "nvcf-backend", "namespace_uid": "remote-uid", "source_function": "fn"},
		TotalSizeBytes:       5,
		FileCount:            1,
	}
	seedReplica(t, home, m, "tree/rootfs/weights.bin")

	// Real Local backend rooted at the cache dir (matches production).
	local, err := checkpointstore.NewLocal(cacheDir)
	if err != nil {
		t.Fatalf("new local: %v", err)
	}
	a := testAgent(t, cacheDir)
	a.objectStoreHome = home
	a.captureBackend = local

	if repErr := a.ReplicateFromObjectStore(context.Background(), hash); repErr != nil {
		t.Fatalf("replicate: %v", repErr)
	}

	// The Local backend should now Stat the hash and the tree file exists.
	if committed, statErr := local.Stat(context.Background(), hash); statErr != nil {
		t.Fatalf("expected committed capture, Stat: %v", statErr)
	} else if len(committed.CapturedOnNodes) != 1 || committed.CapturedOnNodes[0] != a.config.NodeName {
		t.Fatalf("local copy not registered for retirement: %v", committed.CapturedOnNodes)
	}
	got, err := os.ReadFile(filepath.Join(cacheDir, hash, "tree", "rootfs", "weights.bin"))
	if err != nil {
		t.Fatalf("read committed file: %v", err)
	}
	if string(got) != "hello" {
		t.Errorf("committed content = %q, want hello", got)
	}
	// Staging must be cleaned up.
	if _, err := os.Stat(filepath.Join(cacheDir, ".pull", hash)); !os.IsNotExist(err) {
		t.Errorf("staging dir not cleaned up")
	}

	// Idempotent: second replicate hits the fast path (already committed).
	if err := a.ReplicateFromObjectStore(context.Background(), hash); err != nil {
		t.Fatalf("second replicate should no-op, got %v", err)
	}
}

// Exercise the registry recovery used by manual retries of an interrupted
// import. One-shot automatic requests have their own publication path.
func TestReplicationRegistrationRecovery(t *testing.T) {
	hash := strings.Repeat("a", 64)
	const file = "tree/rootfs/weights.bin"
	setup := func(t *testing.T, native bool) (*Agent, func(int)) {
		t.Helper()
		ctx := t.Context()
		a := testAgent(t, t.TempDir())
		a.config.RootfsCapture.CMNamespace = "nvsnap-system"
		var warnings bytes.Buffer
		a.log.SetLevel(logrus.WarnLevel)
		a.log.SetOutput(&warnings)
		client := a.kubeClient.(*fake.Clientset)
		// Supply the server-assigned fields readPeerCapture requires.
		client.PrependReactor("create", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
			cm := action.(ktesting.CreateAction).GetObject().(*corev1.ConfigMap)
			cm.UID, cm.ResourceVersion = "capture-uid", "1"
			return false, nil, nil
		})
		backend, err := buildAgentBackend(a.config.RootfsCapture, client, a)
		if err != nil {
			t.Fatal(err)
		}
		home := newFakeBucket("home")
		a.captureBackend, a.objectStoreHome = backend, home
		m := checkpointstore.Manifest{
			Hash: hash, CaptureMethod: "rootfs", CapturedAt: time.Now().UTC(),
			CaptureFormatVersion: checkpointstore.CaptureFormatVersion,
			TotalSizeBytes:       5, FileCount: 1, CapturedOnNodes: []string{"remote-node"},
			SourcePodMeta: map[string]string{"namespace": "nvcf-backend", "namespace_uid": "remote-uid", "source_function": "fn"},
		}
		if native {
			m.SourcePodMeta["namespace_uid"] = "local-uid"
			m.CapturedOnNodes = []string{a.config.NodeName}
			src := t.TempDir()
			mustWrite(t, filepath.Join(src, "weights.bin"), "hello")
			sources := []checkpointstore.CaptureSource{{Kind: checkpointstore.SourceKindRootfs, SrcPath: src, DstSubpath: "rootfs"}}
			if _, err := backend.Put(ctx, hash, sources, m); err != nil {
				t.Fatal(err)
			}
			if err := a.UploadCaptureToObjectStore(ctx, hash); err != nil {
				t.Fatal(err)
			}
		} else {
			seedReplica(t, home, m, file)
		}
		poll := func(wantFiles int) {
			t.Helper()
			files, commits := 0, 0
			home.beforeGet = func(_ context.Context, key string) error {
				if key == hash+replicaKey {
					commits++
				} else {
					files++
				}
				return nil
			}
			if err := a.ReplicateFromObjectStore(ctx, hash); err != nil {
				t.Fatalf("recover publication: %v", err)
			}
			if warnings.Len() != 0 {
				t.Fatalf("poll failed: %s", &warnings)
			}
			if files != wantFiles || commits != 1 {
				t.Errorf("tick GETs (files, commits) = (%d, %d), want (%d, 1)", files, commits, wantFiles)
			}
			if got, err := os.ReadFile(filepath.Join(a.localCaptures.Root(), hash, file)); err != nil || string(got) != "hello" {
				t.Errorf("local tree: %q, %v", got, err)
			}
		}
		if !native {
			poll(1)
		}
		return a, poll
	}

	t.Run("imported", func(t *testing.T) {
		a, poll := setup(t, false)
		a.kubeClient.(*fake.Clientset).PrependReactor("get", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) {
			if !a.captureFetchMu.TryLock() {
				t.Error("registry lookup blocks retirement")
			} else {
				a.captureFetchMu.Unlock()
			}
			return false, nil, nil
		})
		poll(0)
	})
	t.Run("native", func(t *testing.T) {
		_, poll := setup(t, true)
		poll(0)
		poll(0)
	})
	for _, state := range []string{"different poller", "missing L2", "pending import", "retired during transfer", "retired during update", "symlink"} {
		t.Run(state, func(t *testing.T) {
			ctx := t.Context()
			a, poll := setup(t, true)
			// The publisher and poller share a registry and bucket, but each
			// node has its own hostPath and local backend.
			publisher := a.config.NodeName
			published := filepath.Join(a.localCaptures.Root(), hash)
			a.config.NodeName = "poller"
			a.config.RootfsCapture.CacheDir = t.TempDir()
			if state == "missing L2" {
				l2, err := checkpointstore.NewLocal(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				a.l2Backend = &stubL2{Backend: l2}
			}
			backend, setupErr := buildAgentBackend(a.config.RootfsCapture, a.kubeClient, a)
			if setupErr != nil {
				t.Fatal(setupErr)
			}
			a.captureBackend = backend
			marker := filepath.Join(a.localCaptures.Root(), hash, checkpointstore.PendingPublicationFile)
			switch state {
			case "symlink":
				if err := os.Symlink(published, filepath.Dir(marker)); err != nil {
					t.Fatal(err)
				}
				if err := a.ReplicateFromObjectStore(ctx, hash); err == nil {
					t.Error("registered a symlink instead of a local tree")
				}
				return
			case "retired during update":
				client := a.kubeClient.(*fake.Clientset)
				client.PrependReactor("update", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
					deleteErr := client.Tracker().Delete(action.GetResource(), action.GetNamespace(), checkpointstore.CMNameFor(hash))
					return deleteErr != nil, nil, deleteErr
				})
				if err := a.ReplicateFromObjectStore(ctx, hash); err == nil {
					t.Fatal("expected update failure")
				}
				if _, err := os.Lstat(filepath.Dir(marker)); !os.IsNotExist(err) {
					t.Fatalf("unregistered pending copy survived retirement: %v", err)
				}
				return
			case "pending import":
				// The previous poller stamped the same native capture as a
				// foreign import. Its failed registry merge left a pinned tree.
				source, err := backend.Stat(ctx, hash)
				if err != nil {
					t.Fatal(err)
				}
				dest, err := a.filesystemScope(ctx, "nvcf-backend")
				if err != nil {
					t.Fatal(err)
				}
				sources := []checkpointstore.CaptureSource{{Kind: checkpointstore.SourceKindRootfs, SrcPath: filepath.Join(published, "tree")}}
				if _, err := backend.Put(ctx, hash, sources, a.importManifest(source, dest)); err == nil {
					t.Fatal("expected conflicting import stamp")
				}
				if _, err := os.Stat(marker); err != nil {
					t.Fatal(err)
				}
			case "retired during transfer":
				cms := a.kubeClient.CoreV1().ConfigMaps(a.config.RootfsCapture.CMNamespace)
				a.objectStoreHome.(*fakeBucket).beforeGet = func(ctx context.Context, key string) error {
					if strings.HasSuffix(key, file) {
						return cms.Delete(ctx, checkpointstore.CMNameFor(hash), metav1.DeleteOptions{})
					}
					return nil
				}
				if err := a.ReplicateFromObjectStore(ctx, hash); err == nil {
					t.Error("accepted a retired capture")
				}
				if _, err := backend.Stat(ctx, hash); !errors.Is(err, checkpointstore.ErrNotFound) {
					t.Fatalf("retired registration recreated: %v", err)
				}
				return
			}
			poll(1)
			if l2, ok := a.l2Backend.(*stubL2); ok {
				if _, err := l2.Stat(ctx, hash); err != nil {
					t.Fatal(err)
				}
				l2.present = true
			}
			poll(0)
			active, err := backend.Stat(ctx, hash)
			if err != nil {
				t.Fatal(err)
			}
			local, err := a.localCaptures.Stat(ctx, hash)
			if err != nil || !checkpointstore.SameFilesystemCapture(local, active) ||
				!slices.Equal(active.CapturedOnNodes, []string{publisher, a.config.NodeName}) {
				t.Fatalf("copy disagrees with registry, nodes %v, err %v", active.CapturedOnNodes, err)
			}
			if _, err := os.Lstat(marker); !os.IsNotExist(err) {
				t.Fatalf("publication still pending: %v", err)
			}
		})
	}
	t.Run("evicted", func(t *testing.T) {
		a, poll := setup(t, false)
		if err := a.localCaptures.Delete(t.Context(), hash); err != nil {
			t.Fatal(err)
		}
		if _, err := a.captureBackend.Stat(t.Context(), hash); err != nil {
			t.Fatalf("expected registry entry after eviction: %v", err)
		}
		poll(1)
		poll(0)
	})
	for _, state := range []string{"same", "native", "different", "deferred"} {
		t.Run("missing registration "+state, func(t *testing.T) {
			ctx := t.Context()
			a, poll := setup(t, state == "native")
			g, err := a.readPeerCapture(ctx, hash)
			if err != nil {
				t.Fatal(err)
			}
			cms := a.kubeClient.CoreV1().ConfigMaps(a.config.RootfsCapture.CMNamespace)
			if deleteErr := cms.Delete(ctx, g.cm.Name, metav1.DeleteOptions{}); deleteErr != nil {
				t.Fatal(deleteErr)
			}
			l2, err := checkpointstore.NewLocal(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			a.l2Backend = &stubL2{Backend: l2}
			a.captureBackend, err = buildAgentBackend(a.config.RootfsCapture, a.kubeClient, a)
			if err != nil {
				t.Fatal(err)
			}
			switch state {
			case "different":
				home := a.objectStoreHome.(*fakeBucket)
				c, err := fetchReplica(ctx, home, hash)
				if err != nil {
					t.Fatal(err)
				}
				c.Manifest.CapturedAt = c.Manifest.CapturedAt.Add(time.Second)
				seedReplica(t, home, c.Manifest, file)
			case "deferred":
				record := checkpointstore.DeferredRetirement(g.cm.Namespace, a.config.NodeName, hash, g.manifest.CapturedAt)
				if _, err := cms.Create(ctx, record, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			default:
				poll(1)
				for _, backend := range []checkpointstore.Backend{a.captureBackend, l2} {
					repaired, err := backend.Stat(ctx, hash)
					if err != nil || !checkpointstore.SameFilesystemCapture(repaired, g.manifest) {
						t.Fatalf("missing registered L2 generation: %v, %v", repaired, err)
					}
				}
				return
			}
			if err := a.ReplicateFromObjectStore(ctx, hash); err == nil {
				t.Fatal("reported success with a conflicting or deferred copy")
			}
			if _, err := l2.Stat(ctx, hash); !errors.Is(err, checkpointstore.ErrNotFound) {
				t.Fatalf("unexpected L2 copy: %v", err)
			}
			if _, err := cms.Get(ctx, g.cm.Name, metav1.GetOptions{}); err == nil {
				t.Error("revived conflicting or retired registration")
			}
		})
	}
	t.Run("pending", func(t *testing.T) {
		a, poll := setup(t, false)
		marker := filepath.Join(a.localCaptures.Root(), hash, checkpointstore.PendingPublicationFile)
		mustWrite(t, marker, "")
		poll(1)
		if _, err := os.Lstat(marker); !os.IsNotExist(err) {
			t.Errorf("publication still pending: %v", err)
		}
	})
	t.Run("manual publication completed during lookup", func(t *testing.T) {
		a, _ := setup(t, false)
		marker := filepath.Join(a.localCaptures.Root(), hash, checkpointstore.PendingPublicationFile)
		mustWrite(t, marker, "")
		completed := false
		a.kubeClient.(*fake.Clientset).PrependReactor("get", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
			if !completed && action.(ktesting.GetAction).GetName() == checkpointstore.CMNameFor(hash) {
				if err := os.Remove(marker); err != nil {
					t.Fatal(err)
				}
				completed = true
			}
			return false, nil, nil
		})
		if err := a.ReplicateFromObjectStore(t.Context(), hash); err != nil || !completed {
			t.Fatalf("concurrent publication failed, completed=%t: %v", completed, err)
		}
	})
	t.Run("missing L2", func(t *testing.T) {
		a, poll := setup(t, false)
		l2, err := checkpointstore.NewLocal(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		a.l2Backend = &stubL2{Backend: l2}
		a.captureBackend, err = buildAgentBackend(a.config.RootfsCapture, a.kubeClient, a)
		if err != nil {
			t.Fatal(err)
		}
		poll(1)
		if _, err := l2.Stat(t.Context(), hash); err != nil {
			t.Fatalf("L2 promotion was not retried: %v", err)
		}
	})
	t.Run("registration lost while acquiring L2 lease", func(t *testing.T) {
		ctx := t.Context()
		a, _ := setup(t, false)
		kc := a.kubeClient.(*fake.Clientset)
		a.l2Backend = &checkpointstore.PerCapturePVCBackend{KubeClient: kc, Namespace: "nvsnap-system", StorageClass: "test"}
		backend, err := buildAgentBackend(a.config.RootfsCapture, kc, a)
		if err != nil {
			t.Fatal(err)
		}
		a.captureBackend = backend
		lease := false
		lost := errors.New("registration unavailable")
		kc.PrependReactor("create", "leases", func(ktesting.Action) (bool, runtime.Object, error) {
			lease = true
			return false, nil, nil
		})
		kc.PrependReactor("get", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
			if lease && action.(ktesting.GetAction).GetName() == checkpointstore.CMNameFor(hash) {
				return true, nil, lost
			}
			return false, nil, nil
		})
		kc.PrependReactor("get", "persistentvolumeclaims", func(ktesting.Action) (bool, runtime.Object, error) {
			if lease {
				return true, nil, errors.New("accessed storage after losing registration")
			}
			return false, nil, nil
		})
		if pullErr := a.ReplicateFromObjectStore(ctx, hash); !errors.Is(pullErr, lost) {
			t.Fatalf("missing registration check under promotion lease: %v", pullErr)
		}
	})
	for _, state := range []string{"retirement first", "promotion first"} {
		t.Run("retirement and L2 "+state, func(t *testing.T) {
			ctx := t.Context()
			a, _ := setup(t, false)
			l2 := newFakeBackend()
			a.l2Backend = &stubL2{Backend: l2}
			backend, err := buildAgentBackend(a.config.RootfsCapture, a.kubeClient, a)
			if err != nil {
				t.Fatal(err)
			}
			a.captureBackend = backend
			if state == "retirement first" {
				kc := a.kubeClient.(*fake.Clientset)
				kc.PrependReactor("update", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
					cm := action.(ktesting.UpdateAction).GetObject().(*corev1.ConfigMap).DeepCopy()
					cm.Annotations[checkpointstore.CMRetiring] = "true"
					return true, cm, kc.Tracker().Update(action.GetResource(), cm, cm.Namespace)
				})
				if pullErr := a.ReplicateFromObjectStore(ctx, hash); pullErr == nil || l2.called.Load() != 0 {
					t.Fatalf("promotion crossed retirement: pullErr %v, calls %d", pullErr, l2.called.Load())
				}
				return
			}
			probe := &retirementProbe{Backend: l2, a: a}
			a.l2Backend = &stubL2{Backend: probe}
			a.captureBackend, err = buildAgentBackend(a.config.RootfsCapture, a.kubeClient, a)
			if err != nil {
				t.Fatal(err)
			}
			if err := a.ReplicateFromObjectStore(ctx, hash); err != nil || !errors.Is(probe.during, errCaptureBusy) {
				t.Fatalf("pull: %v, retirement during promotion: %v", err, probe.during)
			}
			if err := probe.retire(ctx, hash); err != nil {
				t.Fatalf("still busy after promotion: %v", err)
			}
		})
	}
	for _, timing := range []string{"before poll", "during download"} {
		t.Run("L2 failure preserves registration "+timing, func(t *testing.T) {
			ctx := t.Context()
			a, _ := setup(t, false)
			if timing == "during download" {
				active, err := a.readPeerCapture(ctx, hash)
				if err != nil {
					t.Fatal(err)
				}
				cms := a.kubeClient.CoreV1().ConfigMaps(a.config.RootfsCapture.CMNamespace)
				if err := cms.Delete(ctx, active.cm.Name, metav1.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
				a.objectStoreHome.(*fakeBucket).beforeGet = func(ctx context.Context, key string) error {
					if strings.HasSuffix(key, file) {
						_, err := cms.Create(ctx, active.cm, metav1.CreateOptions{})
						return err
					}
					return nil
				}
			}
			publisher := a.config.NodeName
			a.config.NodeName = "poller"
			a.config.RootfsCapture.CacheDir = t.TempDir()
			l2 := newFakeBackend()
			l2.returnErr = errors.New("L2 unavailable")
			a.l2Backend = &stubL2{Backend: l2}
			backend, err := buildAgentBackend(a.config.RootfsCapture, a.kubeClient, a)
			if err != nil {
				t.Fatal(err)
			}
			a.captureBackend = backend
			if pullErr := a.ReplicateFromObjectStore(ctx, hash); !errors.Is(pullErr, l2.returnErr) {
				t.Fatalf("expected L2 error, got %v", pullErr)
			}
			active, err := a.readPeerCapture(ctx, hash)
			if err != nil || !slices.Contains(active.manifest.CapturedOnNodes, publisher) {
				t.Fatalf("failed L2 promotion lost the publisher: %v, %v", active.manifest.CapturedOnNodes, err)
			}
		})
	}
	t.Run("stale pending", func(t *testing.T) {
		a, _ := setup(t, false)
		mustWrite(t, filepath.Join(a.localCaptures.Root(), hash, checkpointstore.PendingPublicationFile), "")
		cms := a.kubeClient.CoreV1().ConfigMaps(a.config.RootfsCapture.CMNamespace)
		if err := cms.Delete(t.Context(), checkpointstore.CMNameFor(hash), metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		home := a.objectStoreHome.(*fakeBucket)
		c, err := fetchReplica(t.Context(), home, hash)
		if err != nil {
			t.Fatal(err)
		}
		for _, stamp := range []time.Time{c.Manifest.CapturedAt.Add(-time.Second), {}} {
			c.Manifest.CapturedAt = stamp
			seedReplica(t, home, c.Manifest, file)
			if err := a.ReplicateFromObjectStore(t.Context(), hash); err == nil {
				t.Fatalf("published an old pending capture for replica with timestamp %v", stamp)
			}
			if _, err := a.captureBackend.Stat(t.Context(), hash); !errors.Is(err, checkpointstore.ErrNotFound) {
				t.Fatalf("expected no registration, got %v", err)
			}
		}
	})
	t.Run("publication during deferred cleanup", func(t *testing.T) {
		ctx := t.Context()
		a, _ := setup(t, false)
		g, err := a.readPeerCapture(ctx, hash)
		if err != nil {
			t.Fatal(err)
		}
		cms := a.kubeClient.CoreV1().ConfigMaps(g.cm.Namespace)
		ticket := checkpointstore.DeferredRetirement(g.cm.Namespace, a.config.NodeName, hash, g.manifest.CapturedAt)
		if _, err = cms.Create(ctx, ticket, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		other := g.manifest
		other.CapturedOnNodes = []string{"other"}
		data, err := json.Marshal(other)
		if err != nil {
			t.Fatal(err)
		}
		cm := g.cm.DeepCopy()
		cm.Data[checkpointstore.CMDataKey] = string(data)
		if _, err = cms.Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		// Another reaper clears the ticket, then a publisher registers
		// our node while this reaper is still checking for consumers.
		kc := a.kubeClient.(*fake.Clientset)
		published := false
		kc.PrependReactor("list", "pods", func(ktesting.Action) (bool, runtime.Object, error) {
			resource := corev1.SchemeGroupVersion.WithResource("configmaps")
			if delErr := kc.Tracker().Delete(resource, ticket.Namespace, ticket.Name); delErr != nil {
				t.Fatal(delErr)
			}
			if updateErr := kc.Tracker().Update(resource, g.cm, g.cm.Namespace); updateErr != nil {
				t.Fatal(updateErr)
			}
			published = true
			return false, nil, nil
		})
		a.reapDeferredRetirements(ctx)
		if !published {
			t.Fatal("cleanup did not reach the publication race")
		}
		if err = g.checkTree(filepath.Join(a.localCaptures.Root(), hash)); err != nil {
			t.Fatalf("retired a newly registered copy: %v", err)
		}
	})
	t.Run("abandoned reservation", func(t *testing.T) {
		ctx := t.Context()
		a, poll := setup(t, false)
		g, err := a.readPeerCapture(ctx, hash)
		if err != nil {
			t.Fatal(err)
		}
		mustWrite(t, filepath.Join(a.localCaptures.Root(), hash, checkpointstore.PendingPublicationFile), "")
		cms := a.kubeClient.CoreV1().ConfigMaps(g.cm.Namespace)
		if err = cms.Delete(ctx, g.cm.Name, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		next := g.manifest
		next.CapturedAt = next.CapturedAt.Add(time.Second)
		if err = a.retirePendingReplica(ctx, a.captureBackend.(*checkpointstore.ConfigMapBackend), next, peerCaptureGeneration{}); err != nil {
			t.Fatal(err)
		}
		home := a.objectStoreHome.(*fakeBucket)
		files := 0
		home.beforeGet = func(_ context.Context, key string) error {
			if key != hash+replicaKey {
				files++
			}
			return nil
		}
		if pullErr := a.ReplicateFromObjectStore(ctx, hash); pullErr == nil || files != 0 {
			t.Errorf("downloaded %d files against a conflicting reservation: %v", files, pullErr)
		}
		// A later authorized import can replace an abandoned reservation
		// even if the destination namespace was recreated.
		cm, err := cms.Get(ctx, g.cm.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		cm.CreationTimestamp = metav1.NewTime(time.Now().Add(-3 * time.Hour))
		if _, err = cms.Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		ns := a.kubeClient.CoreV1().Namespaces()
		dest, err := ns.Get(ctx, "nvcf-backend", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		dest.UID = "new-owner"
		if _, err = ns.Update(ctx, dest, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		poll(1)
		poll(0)
	})
	for _, state := range []string{"first import", "registered", "busy", "interrupted retirement", "interrupted reservation", "deferred retirement", "manual", "manual L2", "manual conflict"} {
		t.Run("newer than pending "+state, func(t *testing.T) {
			ctx := t.Context()
			a, poll := setup(t, false)
			marker := filepath.Join(a.localCaptures.Root(), hash, checkpointstore.PendingPublicationFile)
			mustWrite(t, marker, "")
			g, err := a.readPeerCapture(ctx, hash)
			if err != nil {
				t.Fatal(err)
			}
			home := a.objectStoreHome.(*fakeBucket)
			c, err := fetchReplica(ctx, home, hash)
			if err != nil {
				t.Fatal(err)
			}
			c.Manifest.CapturedAt = c.Manifest.CapturedAt.Add(time.Second)
			seedReplica(t, home, c.Manifest, file)
			cms := a.kubeClient.CoreV1().ConfigMaps(a.config.RootfsCapture.CMNamespace)
			if state == "manual conflict" {
				if pullErr := a.ReplicateFromObjectStore(ctx, hash); pullErr == nil {
					t.Fatal("manual pull replaced a live registration")
				}
				if _, statErr := os.Lstat(marker); statErr != nil {
					t.Fatalf("discarded conflicting pending copy: %v", statErr)
				}
				return
			}
			if state == "registered" {
				next := g.manifest
				next.CapturedAt = c.Manifest.CapturedAt
				next.CapturedOnNodes = []string{"another-node"}
				data, encodeErr := json.Marshal(next)
				if encodeErr != nil {
					t.Fatal(encodeErr)
				}
				g.cm.Data[checkpointstore.CMDataKey] = string(data)
				if _, updateErr := cms.Update(ctx, g.cm, metav1.UpdateOptions{}); updateErr != nil {
					t.Fatal(updateErr)
				}
			} else if deleteErr := cms.Delete(ctx, g.cm.Name, metav1.DeleteOptions{}); deleteErr != nil {
				t.Fatal(deleteErr)
			}
			if state == "interrupted retirement" {
				if removeErr := os.RemoveAll(filepath.Join(filepath.Dir(marker), "tree")); removeErr != nil {
					t.Fatal(removeErr)
				}
			}
			if state == "interrupted reservation" || state == "deferred retirement" {
				old := g.manifest.CapturedAt
				if state == "deferred retirement" {
					ticket := checkpointstore.DeferredRetirement(g.cm.Namespace, a.config.NodeName, hash, old)
					if _, createErr := cms.Create(ctx, ticket, metav1.CreateOptions{}); createErr != nil {
						t.Fatal(createErr)
					}
				}
				next := g.manifest
				next.CapturedAt = c.Manifest.CapturedAt
				err = a.retirePendingReplica(ctx, a.captureBackend.(*checkpointstore.ConfigMapBackend), next, peerCaptureGeneration{})
				if (err != nil) != (state == "deferred retirement") {
					t.Fatalf("unexpected retirement result: %v", err)
				}
				if _, readErr := a.readPeerCapture(ctx, hash); readErr == nil {
					t.Fatal("reservation is visible to peers")
				}
				if state == "deferred retirement" {
					a.reapDeferredRetirements(ctx)
					if _, statErr := os.Lstat(marker); !os.IsNotExist(statErr) {
						t.Fatalf("reservation blocked deferred retirement: %v", statErr)
					}
				}
			}
			if state == "busy" {
				pods := a.kubeClient.CoreV1().Pods("nvcf-backend")
				p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "consumer", Annotations: map[string]string{"capture": hash}},
					Spec: corev1.PodSpec{NodeName: a.config.NodeName}}
				if _, createErr := pods.Create(ctx, p, metav1.CreateOptions{}); createErr != nil {
					t.Fatal(createErr)
				}
				if pullErr := a.ReplicateFromObjectStore(ctx, hash); !errors.Is(pullErr, errCaptureBusy) {
					t.Fatalf("expected busy capture, got %v", pullErr)
				}
				if old, readErr := a.localCaptures.Stat(ctx, hash); readErr != nil || !old.CapturedAt.Equal(g.manifest.CapturedAt) {
					t.Fatalf("in-use copy changed: %v, %v", old.CapturedAt, readErr)
				}
				if deleteErr := pods.Delete(ctx, p.Name, metav1.DeleteOptions{}); deleteErr != nil {
					t.Fatal(deleteErr)
				}
			}
			if state == "manual L2" {
				l2, setupErr := checkpointstore.NewLocal(t.TempDir())
				if setupErr != nil {
					t.Fatal(setupErr)
				}
				a.l2Backend = &stubL2{Backend: l2}
				a.captureBackend, setupErr = buildAgentBackend(a.config.RootfsCapture, a.kubeClient, a)
				if setupErr != nil {
					t.Fatal(setupErr)
				}
			}
			if state == "manual" || state == "manual L2" {
				if pullErr := a.ReplicateFromObjectStore(ctx, hash); pullErr != nil {
					t.Fatal(pullErr)
				}
				if l2, ok := a.l2Backend.(*stubL2); ok {
					if stored, readErr := l2.Stat(ctx, hash); readErr != nil || !stored.CapturedAt.Equal(c.Manifest.CapturedAt) {
						t.Fatalf("missing manual L2 generation: %v, %v", stored.CapturedAt, readErr)
					}
					l2.present = true
				}
			} else {
				poll(1)
			}
			poll(0)
			active, err := a.readPeerCapture(ctx, hash)
			if err != nil || !active.manifest.CapturedAt.Equal(c.Manifest.CapturedAt) ||
				!slices.Contains(active.manifest.CapturedOnNodes, a.config.NodeName) {
				t.Fatalf("missing newer replica: %v, %v", active.manifest, err)
			}
			if _, err := os.Lstat(marker); !os.IsNotExist(err) {
				t.Fatalf("publication still pending: %v", err)
			}
		})
	}
	t.Run("recaptured", func(t *testing.T) {
		a, _ := setup(t, false)
		home := a.objectStoreHome.(*fakeBucket)
		c, err := fetchReplica(t.Context(), home, hash)
		if err != nil {
			t.Fatal(err)
		}
		c.Manifest.CapturedAt = c.Manifest.CapturedAt.Add(time.Second)
		seedReplica(t, home, c.Manifest, file)
		// A recapture cannot replace a still-registered generation.
		gets := 0
		home.beforeGet = func(_ context.Context, key string) error {
			if key != hash+replicaKey {
				gets++
			}
			return nil
		}
		if err := a.ReplicateFromObjectStore(t.Context(), hash); err == nil || gets != 0 {
			t.Fatalf("manual pull got %d files, err %v", gets, err)
		}
	})
	for _, state := range []string{"evicted", "missing L2"} {
		t.Run("conflicting registration "+state, func(t *testing.T) {
			ctx := t.Context()
			a, poll := setup(t, false)
			if err := a.localCaptures.Delete(ctx, hash); err != nil {
				t.Fatal(err)
			}
			if state == "missing L2" {
				l2, err := checkpointstore.NewLocal(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				a.l2Backend = &stubL2{Backend: l2}
				a.captureBackend, err = buildAgentBackend(a.config.RootfsCapture, a.kubeClient, a)
				if err != nil {
					t.Fatal(err)
				}
			}
			home := a.objectStoreHome.(*fakeBucket)
			c, err := fetchReplica(ctx, home, hash)
			if err != nil {
				t.Fatal(err)
			}
			gets := 0
			home.beforeGet = func(_ context.Context, key string) error {
				if key != hash+replicaKey {
					gets++
				}
				return nil
			}
			for _, delta := range []time.Duration{-time.Second, 2 * time.Second} {
				c.Manifest.CapturedAt = c.Manifest.CapturedAt.Add(delta)
				seedReplica(t, home, c.Manifest, file)
				if pullErr := a.ReplicateFromObjectStore(ctx, hash); pullErr == nil {
					t.Fatal("conflicting registration accepted")
				}
				if gets != 0 {
					t.Fatalf("downloaded %d files despite conflicting registration", gets)
				}
			}
			cms := a.kubeClient.CoreV1().ConfigMaps(a.config.RootfsCapture.CMNamespace)
			if deleteErr := cms.Delete(ctx, checkpointstore.CMNameFor(hash), metav1.DeleteOptions{}); deleteErr != nil {
				t.Fatal(deleteErr)
			}
			poll(1)
			active, err := a.captureBackend.Stat(ctx, hash)
			if err != nil || !active.CapturedAt.Equal(c.Manifest.CapturedAt) {
				t.Fatalf("pull after retirement registered %v, err %v", active.CapturedAt, err)
			}
		})
	}
	t.Run("recreated namespace", func(t *testing.T) {
		a, _ := setup(t, false)
		namespaces := a.kubeClient.CoreV1().Namespaces()
		ns, err := namespaces.Get(t.Context(), "nvcf-backend", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		ns.UID = "another-uid"
		if _, err := namespaces.Update(t.Context(), ns, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := a.ReplicateFromObjectStore(t.Context(), hash); err == nil {
			t.Fatal("conflicting namespace UID accepted")
		}
	})
	for _, state := range []string{"peer", "unregistered", "retiring", "replaced"} {
		t.Run(state, func(t *testing.T) {
			a, poll := setup(t, false)
			ctx := t.Context()
			cms := a.kubeClient.CoreV1().ConfigMaps(a.config.RootfsCapture.CMNamespace)
			g, err := a.readPeerCapture(ctx, hash)
			if err != nil {
				t.Fatal(err)
			}
			wantFiles := 1
			switch state {
			case "peer":
				g.cm.Annotations[checkpointstore.CMPeerNodes] = a.config.NodeName
				wantFiles = 0
				fallthrough
			case "unregistered":
				g.manifest.CapturedOnNodes = []string{"another-node"}
			case "retiring":
				g.cm.Annotations[checkpointstore.CMRetiring] = "true"
			case "replaced":
				g.manifest.CapturedAt = g.manifest.CapturedAt.Add(time.Second)
				wantFiles = 0
			}
			data, err := json.Marshal(g.manifest)
			if err != nil {
				t.Fatal(err)
			}
			g.cm.Data[checkpointstore.CMDataKey] = string(data)
			if _, err := cms.Update(ctx, g.cm, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			if state == "retiring" || state == "replaced" {
				if err := a.ReplicateFromObjectStore(ctx, hash); err == nil {
					t.Fatal("retiring or replaced capture treated as active")
				}
				return
			}
			poll(wantFiles)
			if state == "unregistered" {
				poll(0)
			}
		})
	}
}

// stubL2 implements the StatInNamespace interface the replicate path
// type-asserts a.l2Backend to. roxNS records the namespace it was
// queried with; present controls whether the rox PVC "exists".
type stubL2 struct {
	checkpointstore.Backend
	present  bool
	gotNS    string
	statErr  error
	statHash string
}

type retirementProbe struct {
	checkpointstore.Backend
	a      *Agent
	during error
}

func (p *retirementProbe) retire(ctx context.Context, hash string) error {
	if !p.a.captureFetchMu.TryLock() {
		return errors.New("promotion blocked retirement of all hashes")
	}
	defer p.a.captureFetchMu.Unlock()
	return p.a.withUnusedCapture(ctx, hash, func() error { return nil })
}

func (p *retirementProbe) Put(ctx context.Context, hash string, sources []checkpointstore.CaptureSource, m checkpointstore.Manifest) (checkpointstore.Manifest, error) {
	p.during = p.retire(ctx, hash)
	return p.Backend.Put(ctx, hash, sources, m)
}

func (s *stubL2) StatInNamespace(_ context.Context, hash, ns string) (checkpointstore.Manifest, error) {
	s.gotNS = ns
	s.statHash = hash
	if s.statErr != nil {
		return checkpointstore.Manifest{}, s.statErr
	}
	if s.present {
		return checkpointstore.Manifest{Hash: hash}, nil
	}
	return checkpointstore.Manifest{}, checkpointstore.ErrNotFound
}

// Bug 3: idempotency must gate on the L2 rox PVC (what cross-cluster
// restore mounts), scoped to the source pod's namespace — NOT the
// chain Stat (which succeeds when only L1 has the hash). When the L2
// rox is present the replicate short-circuits without re-promoting;
// when it is missing the replicate proceeds (self-heals a prior L2
// failure that left only L1 committed).
func TestReplicateFromObjectStore_L2IdempotencyCheck(t *testing.T) {
	seed := func(t *testing.T) (*Agent, *fakeBucket, string, *checkpointstore.Local) { //nolint:unparam // fakeBucket returned for test symmetry across seed variants
		t.Helper()
		cacheDir := t.TempDir()
		hash := "abcdef0123456789"
		home := newFakeBucket("home")
		m := checkpointstore.Manifest{
			Hash:                 hash,
			CaptureMethod:        "rootfs",
			CaptureFormatVersion: checkpointstore.CaptureFormatVersion,
			TotalSizeBytes:       5,
			FileCount:            1,
			SourcePodMeta:        map[string]string{"namespace": "nvcf-backend", "namespace_uid": "remote-uid", "source_function": "fn"},
		}
		seedReplica(t, home, m, "tree/rootfs/w.bin")
		local, err := checkpointstore.NewLocal(cacheDir)
		if err != nil {
			t.Fatalf("new local: %v", err)
		}
		a := testAgent(t, cacheDir)
		a.objectStoreHome = home
		a.captureBackend = local
		return a, home, hash, local
	}

	t.Run("rox present → skip, no L1 commit", func(t *testing.T) {
		a, _, hash, local := seed(t)
		l2 := &stubL2{present: true}
		a.l2Backend = l2
		if err := a.ReplicateFromObjectStore(context.Background(), hash); err != nil {
			t.Fatalf("replicate: %v", err)
		}
		if l2.gotNS != "nvcf-backend" {
			t.Errorf("StatInNamespace queried ns %q, want nvcf-backend (source pod ns from manifest)", l2.gotNS)
		}
		// Skipped before download/Put — nothing committed to L1.
		if _, err := local.Stat(context.Background(), hash); err == nil {
			t.Error("expected no L1 commit when L2 rox already present")
		}
	})

	t.Run("rox missing → proceeds and commits", func(t *testing.T) {
		a, _, hash, local := seed(t)
		l2 := &stubL2{present: false}
		a.l2Backend = l2
		if err := a.ReplicateFromObjectStore(context.Background(), hash); err != nil {
			t.Fatalf("replicate: %v", err)
		}
		if l2.gotNS != "nvcf-backend" {
			t.Errorf("StatInNamespace queried ns %q, want nvcf-backend", l2.gotNS)
		}
		// Proceeded to commit (self-heal of a prior L2-only failure).
		if _, err := local.Stat(context.Background(), hash); err != nil {
			t.Errorf("expected L1 commit when L2 rox missing, Stat: %v", err)
		}
	})
}

// A bucket key that climbs out of its capture is refused before anything
// is written, and nothing lands outside the cache.
func TestReplicateFromObjectStore_RejectsKeyEscapingCapture(t *testing.T) {
	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		t.Fatal(err)
	}
	hash := "f00dcafe"
	home := newFakeBucket("home")
	m := checkpointstore.Manifest{Hash: hash, FileCount: 1, TotalSizeBytes: 5, CaptureMethod: "rootfs", CaptureFormatVersion: checkpointstore.CaptureFormatVersion}
	seedReplica(t, home, m, "tree/../../../escaped")

	local, err := checkpointstore.NewLocal(cacheDir)
	if err != nil {
		t.Fatal(err)
	}
	a := testAgent(t, cacheDir)
	a.objectStoreHome = home
	a.captureBackend = local
	if err := a.ReplicateFromObjectStore(context.Background(), hash); err == nil {
		t.Fatal("replicate must fail on a key that escapes the capture")
	}
	found := ""
	_ = filepath.Walk(base, func(p string, info os.FileInfo, err error) error {
		if err == nil && info.Name() == "escaped" {
			found = p
		}
		return nil
	})
	if found != "" {
		t.Fatalf("escaping key was written at %s", found)
	}
	if _, err := local.Stat(context.Background(), hash); err == nil {
		t.Fatal("a refused pull must not commit the capture")
	}
}

func TestReplicateFromObjectStore_NotFound(t *testing.T) {
	cacheDir := t.TempDir()
	local, _ := checkpointstore.NewLocal(cacheDir)
	a := testAgent(t, cacheDir)
	a.objectStoreHome = newFakeBucket("home") // empty
	a.captureBackend = local
	if err := a.ReplicateFromObjectStore(context.Background(), "missing"); !errors.Is(err, checkpointstore.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestReplicateFromObjectStore_DisabledErrors(t *testing.T) {
	a := testAgent(t, t.TempDir())
	a.objectStoreHome = nil
	if err := a.ReplicateFromObjectStore(context.Background(), "x"); err == nil {
		t.Fatal("expected error when replication disabled")
	}
}

func mustWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// A symlink already in the staging tree, even one whose target does not
// exist yet, is not followed when an object lands at its name.
func TestDownloadOneObject_DoesNotFollowStagingSymlinks(t *testing.T) {
	staging, outside := t.TempDir(), t.TempDir()
	if err := os.MkdirAll(filepath.Join(staging, "tree"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "new"), filepath.Join(staging, "tree", "x")); err != nil {
		t.Fatal(err)
	}
	home := newFakeBucket("home")
	_ = home.Put(context.Background(), "h/tree/x", bytes.NewReader([]byte("payload")), 7)
	root, err := os.OpenRoot(staging)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()

	if err := downloadOneObject(t.Context(), home, "h/tree/x", root, replicaFile{Path: "tree/x", Size: 7, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("payload")))}); err == nil {
		t.Fatal("download must not write through a symlink in staging")
	}
	if _, err := os.Lstat(filepath.Join(outside, "new")); err == nil {
		t.Fatal("the object was written outside staging")
	}
}

type blockedUpload struct {
	*fakeBucket
	started chan struct{}
	release chan struct{}
}

func (b *blockedUpload) Put(ctx context.Context, k string, r io.Reader, n int64) error {
	if strings.HasSuffix(k, "/tree/second") {
		close(b.started)
		select {
		case <-b.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return b.fakeBucket.Put(ctx, k, r, n)
}

func TestReplicationCommitAfterAllShards(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	peer := &blockedUpload{newFakeBucket("peer"), make(chan struct{}), make(chan struct{})}
	a := testAgent(t, t.TempDir())
	a.objectStoreHome = peer
	hash := "abcdef"
	dir := filepath.Join(a.config.RootfsCapture.CacheDir, hash)
	mustWrite(t, filepath.Join(dir, "manifest.json"), `{"hash":"abcdef","file_count":2,"total_size_bytes":6,"capture_method":"cachedir","source_pod_meta":{"namespace":"nvcf-backend","namespace_uid":"remote-uid","source_function":"fn"}}`)
	for _, name := range []string{"first", "second"} {
		mustWrite(t, filepath.Join(dir, "tree", name), "abc")
	}
	done := make(chan error, 1)
	go func() { done <- a.UploadCaptureToObjectStore(ctx, hash) }()
	select {
	case <-peer.started:
	case err := <-done:
		t.Fatalf("upload finished too soon: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	waitUntil(t, "first shard", func() bool {
		objects, _ := peer.List(ctx, hash+"/")
		for _, o := range objects {
			if strings.HasSuffix(o.Key, "/tree/first") {
				return true
			}
		}
		return false
	})
	b := testAgent(t, t.TempDir())
	home := newFakeBucket("home")
	b.objectStoreHome = home
	b.objectStorePeers = []objectstore.Bucket{peer}
	local, err := checkpointstore.NewLocal(b.config.RootfsCapture.CacheDir)
	if err != nil {
		t.Fatal(err)
	}
	b.captureBackend = local
	assertRefused := func() {
		t.Helper()
		if err := b.ReplicateFromObjectStore(ctx, hash); err == nil {
			t.Fatal("incomplete replica accepted")
		}
		if _, err := local.Stat(ctx, hash); err == nil || len(home.objs) != 0 {
			t.Fatal("incomplete replica installed or re-uploaded")
		}
	}
	assertRefused()
	close(peer.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	commit, fetchErr := fetchReplica(ctx, peer, hash)
	if fetchErr != nil {
		t.Fatal(fetchErr)
	}
	k := hash + "/" + commit.Generation + "/tree/second"
	v := peer.objs[k]
	delete(peer.objs, k)
	assertRefused()
	peer.objs[k] = []byte("bad")
	assertRefused()
	peer.objs[k] = v
	if err := b.ReplicateFromObjectStore(ctx, hash); err != nil {
		t.Fatal(err)
	}
	if len(home.objs) == 0 {
		t.Fatal("missing pull-through")
	}
	for _, name := range []string{"first", "second"} {
		data, err := os.ReadFile(filepath.Join(b.config.RootfsCapture.CacheDir, hash, "tree", name))
		if err != nil || string(data) != "abc" {
			t.Fatalf("shard %s: %q, %v", name, data, err)
		}
	}
}

func TestReplicaImportScope(t *testing.T) {
	const nsName = "nvcf-backend"
	const tenant = "tenant:org=alpha"
	hash := strings.Repeat("a", 64)
	short := checkpointstore.ShortHash(hash)
	for _, tc := range []struct {
		name, tenant, function, localTenant, localFunction string
		ok                                                 bool
	}{
		{"tenant", tenant, "src", "alpha", "dest", true},
		{"function", "", "fn", "", "fn", true},
		{"new deployment", "", "fn", "", "fn", true},
		{"new tenant deployment", tenant, "fn", "alpha", "fn", true},
		{"ambiguous deployment", "", "fn", "", "fn", false},
		{"new deployment wrong tenant", tenant, "fn", "beta", "fn", false},
		{"name only", "", "", "", "", false},
		{"other tenant", tenant, "fn", "beta", "fn", false},
		{"missing tenant", tenant, "fn", "", "fn", false},
		{"unexpected tenant", "", "fn", "alpha", "fn", false},
		{"other function", "", "fn", "", "different", false},
		{"missing UID", tenant, "fn", "alpha", "fn", false},
		{"recreated during download", tenant, "fn", "alpha", "fn", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName, UID: "local-uid", Labels: map[string]string{"org": tc.localTenant, "function-version-id": tc.localFunction}}}
			localScope := checkpointstore.NewFilesystemScope(ns, "org")
			agent := testAgent(t, t.TempDir())
			agent.config.TenantLabel = "org"
			home, peer := newFakeBucket("home"), newFakeBucket("peer")
			agent.objectStoreHome = home
			agent.objectStorePeers = []objectstore.Bucket{peer}
			src := checkpointstore.FilesystemScope{Namespace: nsName, UID: "remote-uid", Tenant: tc.tenant, Function: tc.function}
			if strings.HasPrefix(tc.name, "new ") || tc.name == "ambiguous deployment" {
				src.Namespace = "sr-old"
			}
			m := checkpointstore.Manifest{Hash: hash, CaptureMethod: "cachedir", SourcePodMeta: map[string]string{}, TotalSizeBytes: 5, FileCount: 1}
			if tc.name == "missing UID" {
				src.UID = ""
			}
			src.Stamp(m.SourcePodMeta)
			seedReplica(t, peer, m, "tree/file")
			local, err := checkpointstore.NewLocal(agent.config.RootfsCapture.CacheDir)
			if err != nil {
				t.Fatal(err)
			}
			agent.kubeClient = fake.NewSimpleClientset(ns)
			if tc.name == "ambiguous deployment" {
				other := ns.DeepCopy()
				other.Name = "sr-other"
				other.UID = "other"
				if _, err = agent.kubeClient.CoreV1().Namespaces().Create(ctx, other, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			if tc.name == "recreated during download" {
				peer.beforeGet = func(ctx context.Context, key string) error {
					if strings.HasSuffix(key, "/tree/file") {
						replacement := ns.DeepCopy()
						replacement.UID = "new-uid"
						_, e := agent.kubeClient.CoreV1().Namespaces().Update(ctx, replacement, metav1.UpdateOptions{})
						return e
					}
					return nil
				}
			}
			agent.captureBackend = local
			if tc.ok {
				// Exercise the production L2 ownership recheck on a retry where
				// the local catalog must be repaired from the remote copy.
				sc, group := "hyperdisk-ml", "snapshot.storage.k8s.io"
				reader := &corev1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{Namespace: nsName, Name: "rox-" + short,
						Labels:      map[string]string{"nvsnap.io/per-capture": "true", "nvsnap.io/hash-short": short, "app.kubernetes.io/managed-by": "nvsnap", "nvsnap.io/role": "reader"},
						Annotations: map[string]string{"nvsnap.io/capture-hash": hash}},
					Spec: corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany}, StorageClassName: &sc, DataSource: &corev1.TypedLocalObjectReference{APIGroup: &group, Kind: "VolumeSnapshot", Name: "snap-" + short}},
				}
				owner := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "system", Name: "nvsnap-owner-" + short}, Data: map[string]string{"hash": hash}}
				localScope.Stamp(owner.Data)
				agent.kubeClient = fake.NewSimpleClientset(ns, reader, owner)
				l2 := &checkpointstore.PerCapturePVCBackend{KubeClient: agent.kubeClient, Namespace: "system", TenantLabel: "org", StorageClass: sc, HolderID: "local"}
				agent.captureBackend = &checkpointstore.Chain{Members: []checkpointstore.Backend{local, l2}}
			}
			err = agent.ReplicateFromObjectStore(ctx, hash)
			if !tc.ok {
				if tc.name == "recreated during download" && (err == nil || !strings.Contains(err.Error(), "destination changed")) {
					t.Fatalf("namespace replacement not detected: %v", err)
				}
				if err == nil || len(home.objs) > 0 {
					t.Fatal("unauthorized replica imported")
				}
				if _, statErr := local.Stat(ctx, hash); statErr == nil {
					t.Fatal("unauthorized replica installed")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			committed, err := local.Stat(ctx, hash)
			if err != nil || !localScope.Allows(committed.SourcePodMeta) || committed.SourcePodMeta["replica_origin_namespace_uid"] != src.UID {
				t.Fatalf("destination identity or provenance missing: %v %v", committed.SourcePodMeta, err)
			}
			if len(committed.CapturedOnNodes) != 1 || committed.CapturedOnNodes[0] != agent.config.NodeName {
				t.Fatalf("local copy not registered for retirement: %v", committed.CapturedOnNodes)
			}
			cached, err := fetchReplica(ctx, home, hash)
			if err != nil || !src.Allows(cached.Manifest.SourcePodMeta) {
				t.Fatalf("home copy lost the original identity: %v", err)
			}
			// A local re-upload must not present this cluster as the source.
			agent.objectStoreHome = newFakeBucket("reexport")
			if err = agent.UploadCaptureToObjectStore(ctx, hash); err != nil {
				t.Fatal(err)
			}
			uploaded, err := fetchReplica(ctx, agent.objectStoreHome, hash)
			if err != nil || !src.Allows(uploaded.Manifest.SourcePodMeta) {
				t.Fatalf("re-export lost the original identity: %v", err)
			}
		})
	}
}

func TestReplicaDestinationSelection(t *testing.T) {
	a := testAgent(t, t.TempDir())
	a.config.TenantLabel = "org"
	ns := func(name, tenant string) *corev1.Namespace {
		return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, UID: "uid", Labels: map[string]string{"org": tenant, "FUNCTION_VERSION_ID": "f"}}}
	}
	a.kubeClient = fake.NewSimpleClientset(ns("one", "a"), ns("two", "a"), ns("wrong", "b"))
	m := checkpointstore.Manifest{CaptureMethod: "cachedir", SourcePodMeta: map[string]string{}}
	src := checkpointstore.FilesystemScope{Namespace: "old", UID: "remote", Tenant: "tenant:org=a", Function: "f"}
	src.Stamp(m.SourcePodMeta)
	check := func(requested, want string) {
		t.Helper()
		got, err := a.replicaDestination(t.Context(), m, requested)
		if (err != nil) != (want == "") || got.Namespace != want {
			t.Fatalf("for %q got %q, %v, want %q", requested, got.Namespace, err, want)
		}
	}
	check("", "")
	check("two", "two")
	check("wrong", "")
	check("missing", "")
	if err := a.kubeClient.CoreV1().Namespaces().Delete(t.Context(), "two", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	check("", "one")
	src.Function = ""
	src.Stamp(m.SourcePodMeta)
	check("", "one")
}
