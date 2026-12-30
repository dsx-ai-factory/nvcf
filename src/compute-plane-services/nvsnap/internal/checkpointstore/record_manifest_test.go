// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package checkpointstore

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// A record without data is readable by hash, and a later record for the
// same hash from another node adds that node.
func TestRecordManifest_ReadableByHash(t *testing.T) {
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cm := NewConfigMapBackend(local, fake.NewSimpleClientset(), "nvsnap-system", logrus.New())
	chain := &Chain{Members: []Backend{cm}}
	ctx := context.Background()
	hash := "d9a846172fb1663b4e26ea05c4425ab454386b7dd45d5c01bafbd42445439f93"
	m := Manifest{Hash: hash, CaptureMethod: "criu", CapturedOnNodes: []string{"n1"},
		SourcePodMeta: map[string]string{"engine": "criu", "checkpoint_id": "d9a8__20261008-160856"}}
	if err := chain.RecordManifest(ctx, hash, m); err != nil {
		t.Fatal(err)
	}
	m.CapturedOnNodes = []string{"n2"}
	if err := chain.RecordManifest(ctx, hash, m); err != nil {
		t.Fatal(err)
	}
	got, err := chain.Stat(ctx, hash)
	if err != nil {
		t.Fatal(err)
	}
	if got.CaptureMethod != "criu" || got.SourcePodMeta["checkpoint_id"] != "d9a8__20261008-160856" || len(got.CapturedOnNodes) != 2 {
		t.Errorf("record = %+v", got)
	}
	if err := (&Chain{Members: []Backend{local}}).RecordManifest(ctx, hash, m); !errors.Is(err, ErrUnsupported) {
		t.Errorf("a chain without a record store must say so, got %v", err)
	}
}

func TestFilesystemScopeUsesTheOriginalNamespaceIdentity(t *testing.T) {
	original := FilesystemScope{Namespace: "source", UID: "old", Tenant: "tenant:org=A", Function: "v"}
	meta := map[string]string{}
	original.Stamp(meta)
	for _, tc := range []struct {
		scope FilesystemScope
		want  bool
	}{
		{original, true},
		{FilesystemScope{"source", "new", original.Tenant, "v"}, false},
		{FilesystemScope{"source", "old", "tenant:org=B", "v"}, false},
		{FilesystemScope{"source", "old", original.Tenant, "new"}, false},
		{FilesystemScope{"sibling", "other", original.Tenant, ""}, true},
		{FilesystemScope{"sibling", "other", "tenant:org=B", "v"}, false},
		{FilesystemScope{"sibling", "other", "", "v"}, false},
		{FilesystemScope{"sibling", "", original.Tenant, ""}, false},
	} {
		if got := tc.scope.Allows(meta); got != tc.want {
			t.Errorf("%+v allowed = %v, want %v", tc.scope, got, tc.want)
		}
	}
	delete(meta, SourceNamespaceUIDMetaKey)
	if original.Allows(meta) {
		t.Fatal("accepted a name-only capture")
	}
	original.Tenant = ""
	original.Stamp(meta)
	if !(FilesystemScope{Namespace: "other", UID: "new", Function: "v"}).Allows(meta) {
		t.Fatal("cannot share a captured function version")
	}
}

func TestFilesystemScopeActiveNamespace(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns", UID: "uid", Labels: map[string]string{"org": "test", "FUNCTION_VERSION_ID": "fallback", "function-version-id": "current"}}}
	want := FilesystemScope{Namespace: "ns", UID: "uid", Tenant: "tenant:org=test", Function: "current"}
	if got := NewFilesystemScope(ns, "org"); got != want {
		t.Fatalf("scope %+v, want %+v", got, want)
	}
	delete(ns.Labels, "function-version-id")
	want.Tenant, want.Function = "", "fallback"
	if got := NewFilesystemScope(ns, ""); got != want {
		t.Fatalf("scope %+v, want %+v", got, want)
	}
	now := metav1.Now()
	ns.DeletionTimestamp = &now
	for _, invalid := range []*corev1.Namespace{nil, ns, {ObjectMeta: metav1.ObjectMeta{Name: "ns"}}} {
		if got := NewFilesystemScope(invalid, "org"); got != (FilesystemScope{}) {
			t.Errorf("invalid namespace produced %+v", got)
		}
	}
}

func TestFilesystemOwnerAllowsOnlyExactHashAndScope(t *testing.T) {
	ctx := t.Context()
	src := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "source", UID: "old"}}
	hash := "d9a846172fb1663b4e26ea05c4425ab454386b7dd45d5c01bafbd42445439f93"
	owner := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: ownerRecordName(hash), Namespace: "system"}, Data: map[string]string{"hash": hash}}
	NewFilesystemScope(src, "").Stamp(owner.Data)
	kc := fake.NewSimpleClientset(src, owner)
	check := func(h string, want bool) {
		t.Helper()
		if ok, err := FilesystemOwnerAllows(ctx, kc, "system", h, "source", ""); err != nil || ok != want {
			t.Fatalf("owner check for %s: %v err=%v, want %v", h, ok, err, want)
		}
	}
	check(hash, true)
	check(hash[:63]+"4", false)
	delete(owner.Data, SourceNamespaceUIDMetaKey)
	if _, err := kc.CoreV1().ConfigMaps("system").Update(ctx, owner, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	check(hash, false)
}

// An evicted capture may still have a cached copy. Reading the cache
// cannot publish a deleted manifest to the next admission.
func TestStatNeverReRegistersEvictedCapture(t *testing.T) {
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	k := fake.NewSimpleClientset()
	cm := NewConfigMapBackend(local, k, "system", logrus.New())
	const hash = "1111111111111111111111111111111111111111111111111111111111111111"
	if _, err = cm.Put(t.Context(), hash, nil, Manifest{}); err != nil {
		t.Fatal(err)
	}
	if err = k.CoreV1().ConfigMaps("system").Delete(t.Context(), CMNameFor(hash), metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err = cm.Stat(t.Context(), hash); !errors.Is(err, ErrNotFound) {
		t.Fatal("orphan became eligible for restore")
	}
}

func replicaClaimFixture(t *testing.T) (*ConfigMapBackend, *Local, *fake.Clientset, *corev1.ConfigMap, Manifest) {
	t.Helper()
	const hash = "1111111111111111111111111111111111111111111111111111111111111111"
	req := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: CMNameFor(hash), Namespace: "system", UID: "request", ResourceVersion: "1",
			Labels: map[string]string{CMLabelKind: CMLabelKindReplicaRequest},
			Annotations: map[string]string{CMAnnotationHash: hash, CMReplicaOwner: "poller",
				CMReplicaAttempts: "3", CMReplicaFailure: "disk"},
		},
		Data: map[string]string{"namespace": "work", "namespaceUID": "old", "generation": "g1"},
	}
	k := fake.NewSimpleClientset(req)
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m := Manifest{Hash: hash, CaptureMethod: "rootfs", CapturedAt: time.Now().UTC(), CapturedOnNodes: []string{"native"},
		SourcePodMeta: map[string]string{SourceNamespaceMetaKey: "work", SourceNamespaceUIDMetaKey: "new"}}
	return NewConfigMapBackend(local, k, req.Namespace, nil), local, k, req, m
}

func TestNativeCaptureSupersedesReplicaRequest(t *testing.T) {
	for _, mode := range []string{"unclaimed", "claimed", "renewal", "criu", "retry", "exhausted"} {
		t.Run(mode, func(t *testing.T) {
			b, local, kc, req, m := replicaClaimFixture(t)
			ctx := t.Context()
			cms := kc.CoreV1().ConfigMaps(req.Namespace)
			if mode == "exhausted" {
				req.Labels[CMLabelReplicaExhausted] = "true"
				req.Annotations[CMReplicaAttempts] = "5"
			}
			if mode == "unclaimed" || mode == "exhausted" {
				delete(req.Annotations, CMReplicaOwner)
				if _, err := cms.Update(ctx, req, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			updates := 0
			kc.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
				got := action.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap)
				if got.UID != req.UID || got.ResourceVersion != req.ResourceVersion {
					t.Fatal("updated without the observed request identity")
				}
				updates++
				if updates == 1 && mode == "renewal" {
					req.ResourceVersion = "2"
					if err := kc.Tracker().Update(action.GetResource(), req, req.Namespace); err != nil {
						t.Fatal(err)
					}
					return true, nil, apierrors.NewConflict(corev1.Resource("configmaps"), req.Name, errors.New("lease renewed"))
				}
				if updates == 1 && mode == "retry" {
					return true, nil, context.DeadlineExceeded
				}
				return false, nil, nil
			})
			chain := &Chain{Members: []Backend{b}}
			if mode == "criu" {
				m.CaptureMethod = "criu"
				m.SourcePodMeta["checkpoint_id"] = "local"
				if err := chain.RecordManifest(ctx, m.Hash, m); err != nil {
					t.Fatal(err)
				}
			} else {
				src := t.TempDir()
				mustWrite(t, filepath.Join(src, "data"), "native")
				sources := []CaptureSource{{SrcPath: src}}
				if mode == "retry" {
					if _, err := b.Put(ctx, m.Hash, sources, m); err == nil {
						t.Fatal("missed unconfirmed request update")
					}
					mustWrite(t, filepath.Join(src, "data"), "changed")
				}
				if _, err := chain.Put(ctx, m.Hash, sources, m); err != nil {
					t.Fatal(err)
				}
				dir := filepath.Join(local.Root(), m.Hash)
				if got := mustRead(t, filepath.Join(dir, "tree", "data")); got != "native" {
					t.Fatalf("published %q instead of original tree", got)
				}
				if _, err := os.Stat(filepath.Join(dir, PendingPublicationFile)); !os.IsNotExist(err) {
					t.Fatalf("pending marker after publication: %v", err)
				}
			}
			got, err := cms.Get(ctx, req.Name, metav1.GetOptions{})
			if err != nil || updates == 0 || got.UID != req.UID || got.Labels[CMLabelKind] != CMLabelKindCapture || got.Labels[CMLabelReplicaExhausted] != "" ||
				len(got.Data) != 1 || got.Annotations[CMReplicaOwner] != "" || got.Annotations[CMReplicaAttempts] != "" || got.Annotations[CMReplicaFailure] != "" {
				t.Fatalf("request not replaced in place: %+v %v", got, err)
			}
			if active, err := b.Stat(ctx, m.Hash); err != nil || active.CaptureMethod != m.CaptureMethod || !maps.Equal(active.SourcePodMeta, m.SourcePodMeta) {
				t.Fatalf("wrong capture after publication: %+v %v", active, err)
			}
		})
	}
}

// A worker that started before a native capture or an authorized manual
// import cannot publish afterwards, even on a different node.
func TestReplicaRequestSingleWinner(t *testing.T) {
	for _, winner := range []string{"native", "manual", "automatic"} {
		t.Run(winner, func(t *testing.T) {
			b, _, kc, req, m := replicaClaimFixture(t)
			ctx := t.Context()
			local, err := NewLocal(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			worker := NewConfigMapBackend(local, kc, req.Namespace, nil)
			imported := m
			imported.SourcePodMeta = map[string]string{SourceNamespaceMetaKey: "work", SourceNamespaceUIDMetaKey: "old", "replica_origin_namespace_uid": "home"}
			imported.CapturedOnNodes = []string{"poller"}
			stage := filepath.Join(local.Root(), ".pull", "automatic", m.Hash+"-worker")
			mustMkdir(t, filepath.Join(stage, "tree"))
			// The simple client does not advance resourceVersion after Update.
			updates := 0
			kc.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
				obj := action.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap)
				if obj.UID != req.UID || obj.ResourceVersion != req.ResourceVersion {
					t.Fatal("missing exact request identity")
				}
				updates++
				if updates > 1 {
					return true, nil, apierrors.NewConflict(corev1.Resource("configmaps"), req.Name, errors.New("already consumed"))
				}
				obj.ResourceVersion = "2"
				if updateErr := kc.Tracker().Update(action.GetResource(), obj, req.Namespace); updateErr != nil {
					t.Fatal(updateErr)
				}
				return true, obj, nil
			})
			win := m
			switch winner {
			case "native":
				_, err = b.Put(ctx, m.Hash, nil, m)
			case "manual":
				win = imported
				win.CapturedOnNodes = []string{"manual"}
				_, err = b.PutHomeReplica(ctx, "g1", nil, win)
			case "automatic":
				win = imported
				err = worker.InstallRequestedReplica(ctx, req, stage, win)
			}
			if err != nil {
				t.Fatal(err)
			}
			if winner == "automatic" {
				if _, err = b.Put(ctx, m.Hash, nil, m); err == nil {
					t.Fatal("native capture replaced an active registration")
				}
			} else {
				if err = worker.InstallRequestedReplica(ctx, req, stage, imported); !apierrors.IsConflict(err) {
					t.Fatalf("stale publication: %v", err)
				}
				if _, err = os.Stat(filepath.Join(local.Root(), m.Hash)); !os.IsNotExist(err) {
					t.Fatal("stale worker left a serving tree")
				}
			}
			cm, err := kc.CoreV1().ConfigMaps(req.Namespace).Get(ctx, req.Name, metav1.GetOptions{})
			if err != nil || cm.Annotations[CMReplicaOwner] != "" || cm.Annotations[CMReplicaAttempts] != "" || cm.Annotations[CMReplicaFailure] != "" {
				t.Fatalf("request state survived publication: %+v %v", cm, err)
			}
			active, err := b.Stat(ctx, m.Hash)
			if err != nil || len(active.CapturedOnNodes) != 1 || active.CapturedOnNodes[0] != win.CapturedOnNodes[0] || !maps.Equal(active.SourcePodMeta, win.SourcePodMeta) {
				t.Fatalf("lost the winning registration: %+v %v", active, err)
			}
		})
	}
}

func TestNativeCaptureDoesNotRetryAReplacedRequest(t *testing.T) {
	for _, mode := range []string{"recreated", "retargeted", "retiring"} {
		t.Run(mode, func(t *testing.T) {
			b, _, kc, req, m := replicaClaimFixture(t)
			updates := 0
			kc.PrependReactor("update", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
				updates++
				switch mode {
				case "recreated":
					req.UID = "replacement"
				case "retargeted":
					req.Data["generation"] = "g2"
				case "retiring":
					req.Annotations[CMRetiring] = "true"
				}
				req.ResourceVersion = "2"
				if err := kc.Tracker().Update(a.GetResource(), req, req.Namespace); err != nil {
					t.Fatal(err)
				}
				return true, nil, apierrors.NewConflict(corev1.Resource("configmaps"), req.Name, errors.New("replaced"))
			})
			m.CaptureMethod = "criu"
			if err := b.RecordManifest(t.Context(), m.Hash, m); !apierrors.IsConflict(err) || updates != 1 {
				t.Fatalf("expected one failed versioned update, got %d: %v", updates, err)
			}
		})
	}
}

func TestReplicaRequestNeedsGenerationProof(t *testing.T) {
	b, local, kc, req, m := replicaClaimFixture(t)
	ctx := t.Context()
	m.SourcePodMeta[SourceNamespaceUIDMetaKey] = req.Data["namespaceUID"]
	imported := m
	imported.SourcePodMeta = maps.Clone(m.SourcePodMeta)
	imported.SourcePodMeta["replica_origin_"+SourceNamespaceUIDMetaKey] = "home"
	if err := b.RecordManifest(ctx, m.Hash, imported); !errors.Is(err, errReplicaRequestConflict) {
		t.Fatalf("generic replica record consumed the request: %v", err)
	}
	if _, err := b.PutHomeReplica(ctx, "", nil, m); !errors.Is(err, errReplicaRequestConflict) {
		t.Fatalf("manual import without a generation consumed the request: %v", err)
	}
	if _, err := b.PutHomeReplica(ctx, "g2", nil, imported); !errors.Is(err, errReplicaRequestConflict) {
		t.Fatalf("another generation consumed the request: %v", err)
	}
	// An earlier manual upload lost its reply. Its on-disk origin matters
	// even when the next Put supplies a native manifest in the same scope.
	if _, err := local.putLocked(ctx, m.Hash, nil, imported, true); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Put(ctx, m.Hash, nil, m); !errors.Is(err, errReplicaRequestConflict) {
		t.Fatalf("pending import retried as a native capture: %v", err)
	}
	cm, err := kc.CoreV1().ConfigMaps(req.Namespace).Get(ctx, req.Name, metav1.GetOptions{})
	if err != nil || !IsReplicaRequest(cm) || !maps.Equal(cm.Data, req.Data) || !maps.Equal(cm.Annotations, req.Annotations) {
		t.Fatalf("lost request identity: %+v %v", cm, err)
	}
	if _, err = os.Stat(filepath.Join(local.Root(), m.Hash, PendingPublicationFile)); err != nil {
		t.Fatal("lost unconfirmed replica")
	}
}

func TestReplicaRequestRecoveryPreservesAttempts(t *testing.T) {
	b, local, kc, req, m := replicaClaimFixture(t)
	ctx := t.Context()
	m.SourcePodMeta[SourceNamespaceUIDMetaKey] = req.Data["namespaceUID"]
	stage := filepath.Join(local.Root(), ".pull", "automatic", m.Hash+"-worker")
	mustMkdir(t, filepath.Join(stage, "tree"))
	kc.PrependReactor("update", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		cm := a.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap)
		if cm.Data[CMDataKey] != "" {
			return true, nil, context.DeadlineExceeded
		}
		return false, nil, nil
	})
	if err := b.InstallRequestedReplica(ctx, req, stage, m); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("lost reply: %v", err)
	}
	cm, err := kc.CoreV1().ConfigMaps(req.Namespace).Get(ctx, req.Name, metav1.GetOptions{})
	if err != nil || !IsReplicaRequest(cm) || cm.Annotations[CMReplicaOwner] != "" ||
		cm.Annotations[CMReplicaAttempts] != req.Annotations[CMReplicaAttempts] || cm.Annotations[CMReplicaFailure] != "recovery" {
		t.Fatalf("incorrect request after fencing the delayed update: %+v %v", cm, err)
	}
}

func TestRecoverLegacyReplicaReceipt(t *testing.T) {
	for _, mode := range []string{"claimed", "published", "missing", "replaced", "different-hash", "foreign", "outage"} {
		t.Run(mode, func(t *testing.T) {
			b, local, kc, req, m := replicaClaimFixture(t)
			ctx := t.Context()
			m.SourcePodMeta[SourceNamespaceUIDMetaKey] = req.Data["namespaceUID"]
			dir := filepath.Join(local.Root(), m.Hash)
			mustMkdir(t, filepath.Join(dir, "tree"))
			if err := writeManifest(filepath.Join(dir, "manifest.json"), m); err != nil {
				t.Fatal(err)
			}
			// Older writers omitted Registry entirely.
			record := map[string]string{"Hash": m.Hash, "Version": req.ResourceVersion, "UID": string(req.UID)}
			cms := kc.CoreV1().ConfigMaps(req.Namespace)
			switch mode {
			case "published":
				if err := b.RecordManifest(ctx, m.Hash, m); err != nil {
					t.Fatal(err)
				}
			case "missing":
				if err := cms.Delete(ctx, req.Name, metav1.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
			case "replaced":
				record["UID"] = "private-canary"
			case "different-hash":
				req.Annotations[CMAnnotationHash] = m.Hash[:63] + "2"
				if _, err := cms.Update(ctx, req, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			case "foreign":
				record["Registry"] = "private-canary"
			case "outage":
				kc.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("private-canary")
				})
			}
			data, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			marker := filepath.Join(dir, PendingPublicationFile)
			receipt := filepath.Join(local.Root(), ".pull", "automatic", "pending")
			mustWrite(t, marker, string(data))
			mustMkdir(t, filepath.Dir(receipt))
			if err = os.Link(marker, receipt); err != nil {
				t.Fatal(err)
			}
			kc.ClearActions()
			err = b.RecoverRequestedReplica(ctx)
			if mode != "claimed" && mode != "published" {
				if err == nil || !strings.Contains(err.Error(), m.Hash) || strings.Contains(err.Error(), "private-canary") {
					t.Fatalf("expected safe recovery diagnostic for this hash, got %v", err)
				}
				for _, action := range kc.Actions() {
					if mode == "foreign" || action.GetVerb() != "get" {
						t.Fatalf("unexpected registry action %s", action.GetVerb())
					}
				}
				a, errA := os.Lstat(marker)
				linked, errB := os.Lstat(receipt)
				if errA != nil || errB != nil || !os.SameFile(a, linked) || mustRead(t, marker) != string(data) {
					t.Fatal("unverified receipt or pending tree lost")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, path := range []string{marker, receipt} {
				if _, err = os.Lstat(path); !os.IsNotExist(err) {
					t.Fatalf("expected %s removed, got %v", path, err)
				}
			}
			if mode == "published" {
				if stored, statErr := local.Stat(ctx, m.Hash); statErr != nil || !SameFilesystemCapture(stored, m) {
					t.Fatalf("lost published capture: %v", statErr)
				}
				return
			}
			cm, err := cms.Get(ctx, req.Name, metav1.GetOptions{})
			if err != nil || !IsReplicaRequest(cm) || cm.Annotations[CMReplicaOwner] != "" || cm.Annotations[CMReplicaFailure] != "recovery" {
				t.Fatalf("claim was not fenced: %+v %v", cm, err)
			}
			if _, err := os.Stat(dir); !os.IsNotExist(err) {
				t.Fatal("fenced request retained a serving tree")
			}
		})
	}
}

func TestPublishLocalManifestLostReply(t *testing.T) {
	ctx := t.Context()
	const hash = "1111111111111111111111111111111111111111111111111111111111111111"
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	client := fake.NewSimpleClientset()
	client.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		obj := action.(k8stesting.CreateAction).GetObject()
		if createErr := client.Tracker().Create(action.GetResource(), obj, action.GetNamespace()); createErr != nil {
			t.Fatal(createErr)
		}
		return true, nil, errors.New("lost create reply")
	})
	b := NewConfigMapBackend(local, client, "system", nil)
	m := Manifest{CaptureMethod: "cachedir", CapturedOnNodes: []string{"A"}}
	if _, err = b.Put(ctx, hash, nil, m); err != nil {
		t.Fatalf("lost committed capture: %v", err)
	}
	if _, err = local.Stat(ctx, hash); err != nil {
		t.Fatal(err)
	}
	if _, err = b.Stat(ctx, hash); err != nil {
		t.Fatal(err)
	}
}

func TestPublishLocalManifestFailureAllowsRetry(t *testing.T) {
	ctx := t.Context()
	const hash = "1111111111111111111111111111111111111111111111111111111111111111"
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	client := fake.NewSimpleClientset()
	first := true
	client.PrependReactor("create", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		if first {
			first = false
			return true, nil, errors.New("temporarily unavailable")
		}
		return false, nil, nil
	})
	b := NewConfigMapBackend(local, client, "system", nil)
	m := Manifest{CaptureMethod: "cachedir", CapturedOnNodes: []string{"A"}}
	if _, err = b.Put(ctx, hash, nil, m); err == nil {
		t.Fatal("missed publish failure")
	}
	if _, err = b.Put(ctx, hash, nil, m); err != nil {
		t.Fatalf("retry blocked by orphan: %v", err)
	}
	if _, err = b.Stat(ctx, hash); err != nil {
		t.Fatal(err)
	}
}

func TestPublishLocalManifestGenerationCollision(t *testing.T) {
	ctx := t.Context()
	const hash = "1111111111111111111111111111111111111111111111111111111111111111"
	client := fake.NewSimpleClientset()
	makeStore := func() *ConfigMapBackend {
		l, err := NewLocal(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		return NewConfigMapBackend(l, client, "system", nil)
	}
	a, b := makeStore(), makeStore()
	m := Manifest{CaptureMethod: "rootfs", CapturedAt: time.Now().UTC(), CapturedOnNodes: []string{"A"}}
	if _, err := a.Put(ctx, hash, nil, m); err != nil {
		t.Fatal(err)
	}
	other := m
	other.CapturedAt = m.CapturedAt.Add(time.Hour)
	other.CapturedOnNodes = []string{"B"}
	if _, err := b.Put(ctx, hash, nil, other); err == nil {
		t.Fatal("different generations merged")
	}
	got, err := a.Stat(ctx, hash)
	if err != nil || !got.CapturedAt.Equal(m.CapturedAt) || len(got.CapturedOnNodes) != 1 || got.CapturedOnNodes[0] != "A" {
		t.Fatalf("original registration changed: %+v %v", got, err)
	}
	// The second importer already has a pending local tree when the
	// first importer wins registration. Retry must add the second node.
	fail := true
	client.PrependReactor("create", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		if fail {
			return true, nil, errors.New("offline")
		}
		return false, nil, nil
	})
	client.PrependReactor("get", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if fail && action.(k8stesting.GetAction).GetName() == CMNameFor(hash) {
			return true, nil, errors.New("offline")
		}
		return false, nil, nil
	})
	other.CapturedAt = m.CapturedAt
	if _, err = b.Put(ctx, hash, nil, other); err == nil {
		t.Fatal("expected interrupted publication")
	}
	fail = false
	if _, err = b.Put(ctx, hash, nil, other); err != nil {
		t.Fatal(err)
	}
	if got, err = a.Stat(ctx, hash); err != nil || len(got.CapturedOnNodes) != 2 {
		t.Fatalf("same-generation retry failed: %+v %v", got, err)
	}
}

func TestManifestRetryAfterRegistryOutage(t *testing.T) {
	ctx := t.Context()
	const hash = "1111111111111111111111111111111111111111111111111111111111111111"
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	k := fake.NewSimpleClientset()
	down := true
	k.PrependReactor("*", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		if down {
			return true, nil, errors.New("API outage")
		}
		return false, nil, nil
	})
	b := NewConfigMapBackend(local, k, "system", nil)
	m := Manifest{CaptureMethod: "rootfs", CapturedOnNodes: []string{"A"}, SourcePodMeta: map[string]string{SourceNamespaceUIDMetaKey: "uid"}}
	if _, err = b.Put(ctx, hash, nil, m); err == nil {
		t.Fatal("outage missed")
	}
	original, err := local.Stat(ctx, hash)
	if err != nil {
		t.Fatal("cannot remove bytes on ambiguous create")
	}
	down = false
	b = NewConfigMapBackend(local, k, "system", nil)
	if _, err = b.Stat(ctx, hash); !errors.Is(err, ErrNotFound) {
		t.Fatal("cache read published the capture")
	}
	wrong := m
	wrong.SourcePodMeta = map[string]string{SourceNamespaceUIDMetaKey: "replacement"}
	if _, err = b.Put(ctx, hash, nil, wrong); err == nil || errors.Is(err, ErrExists) {
		t.Fatal("stale namespace adopted unpublished bytes")
	}
	got, err := b.Put(ctx, hash, nil, m)
	if err != nil || !got.CapturedAt.Equal(original.CapturedAt) {
		t.Fatalf("failed to resume publication: %v", err)
	}
}

func TestManifestLostReplyDuringRetirement(t *testing.T) {
	ctx := t.Context()
	const hash = "1111111111111111111111111111111111111111111111111111111111111111"
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	k := fake.NewSimpleClientset()
	lost := true
	k.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if !lost {
			return false, nil, nil
		}
		obj := action.(k8stesting.CreateAction).GetObject().(*corev1.ConfigMap)
		obj.Annotations[CMRetiring] = "true"
		if createErr := k.Tracker().Create(action.GetResource(), obj, action.GetNamespace()); createErr != nil {
			t.Fatal(createErr)
		}
		return true, nil, errors.New("lost reply")
	})
	b := NewConfigMapBackend(local, k, "system", nil)
	if _, err = b.Put(ctx, hash, nil, Manifest{CaptureMethod: "rootfs", CapturedOnNodes: []string{"A"}}); err == nil {
		t.Fatal("retiring generation became usable")
	}
	if _, err = local.Stat(ctx, hash); err != nil {
		t.Fatal("deleted an admitted capture without checking consumers")
	}
	// The node is offline when the controller finishes retiring this
	// generation. A pending publication on disk must not revive it.
	lost = false
	stored, err := local.Stat(ctx, hash)
	if err != nil {
		t.Fatal(err)
	}
	cms := k.CoreV1().ConfigMaps("system")
	cleanup := DeferredRetirement("system", "A", hash, stored.CapturedAt)
	if _, err = cms.Create(ctx, cleanup, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err = cms.Delete(ctx, CMNameFor(hash), metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	stored.CapturedAt = time.Time{} // ordinary retry uses the timestamp from disk
	if _, err = b.Put(ctx, hash, nil, stored); !errors.Is(err, errRetiring) {
		t.Fatalf("resumed retired publication: %v", err)
	}
	if _, err = b.Stat(ctx, hash); !errors.Is(err, ErrNotFound) {
		t.Fatalf("retired generation is visible: %v", err)
	}

}

func TestRegistryReplayPromotesTheOriginalTree(t *testing.T) {
	ctx := t.Context()
	const hash = "1111111111111111111111111111111111111111111111111111111111111111"
	first, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	client := fake.NewSimpleClientset()
	down := true
	client.PrependReactor("*", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		if down {
			return true, nil, errors.New("no registry")
		}
		return false, nil, nil
	})
	chain := Chain{Members: []Backend{NewConfigMapBackend(first, client, "system", nil), second}}
	dir := t.TempDir()
	sources := []CaptureSource{{SrcPath: dir, Kind: SourceKindRootfs}}
	m := Manifest{CaptureMethod: "rootfs", CapturedOnNodes: []string{"A"}}
	for _, body := range []string{"original", "new"} {
		if err = os.WriteFile(filepath.Join(dir, "file"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err = chain.Put(ctx, hash, sources, m); (err != nil) != down {
			t.Fatalf("publication while down=%t: %v", down, err)
		}
		down = false
	}
	body, err := os.ReadFile(filepath.Join(second.Root(), hash, "tree", "file"))
	if err != nil || string(body) != "original" {
		t.Fatalf("promoted different bytes: %q %v", body, err)
	}
}

// Retention may have removed the manifest and the volume while the
// original owner is still reserved in the system namespace.
func TestChainPutAfterNamespaceRecreation(t *testing.T) {
	const hash = "1111111111111111111111111111111111111111111111111111111111111111"
	unavailable := errors.New("read temporarily unavailable")
	for _, tc := range []struct {
		name string
		want error
	}{
		{"old UID", ErrScopeConflict},
		{"owner read failed", unavailable},
		{"namespace read failed", unavailable},
		{"namespace changed", nil},
		{"incomplete owner", nil},
		{"short hash collision", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "source", UID: "new"}}
			pvc := newTestBackend(t)
			owner := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: ownerRecordName(hash), Namespace: pvc.Namespace},
				Data:       map[string]string{"hash": hash},
			}
			FilesystemScope{Namespace: ns.Name, UID: "old"}.Stamp(owner.Data)
			switch tc.name {
			case "incomplete owner":
				delete(owner.Data, SourceNamespaceUIDMetaKey)
			case "short hash collision":
				owner.Data["hash"] = hash[:63] + "2"
			}
			kc := fake.NewSimpleClientset(ns, owner)
			ownerRead := false
			kc.PrependReactor("get", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.(k8stesting.GetAction).GetName() == owner.Name && !ownerRead {
					ownerRead = true
					if tc.name == "owner read failed" {
						return true, nil, unavailable
					}
				}
				return false, nil, nil
			})
			kc.PrependReactor("get", "namespaces", func(k8stesting.Action) (bool, runtime.Object, error) {
				if ownerRead {
					switch tc.name {
					case "namespace read failed":
						return true, nil, unavailable
					case "namespace changed":
						replacement := ns.DeepCopy()
						replacement.UID = "replacement"
						return true, replacement, nil
					}
				}
				return false, nil, nil
			})
			pvc.KubeClient = kc
			local, err := NewLocal(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			chain := Chain{Members: []Backend{NewConfigMapBackend(local, kc, pvc.Namespace, nil), pvc}}
			m := Manifest{CaptureMethod: "cachedir", SourcePodMeta: map[string]string{}, CapturedOnNodes: []string{"A"}}
			NewFilesystemScope(ns, "").Stamp(m.SourcePodMeta)
			_, err = chain.Put(ctx, hash, nil, m)
			if !ownerRead || err == nil {
				t.Fatalf("expected an owner rejection, read=%t err=%v", ownerRead, err)
			}
			if errors.Is(err, ErrScopeConflict) != errors.Is(tc.want, ErrScopeConflict) || (tc.want != nil && !errors.Is(err, tc.want)) {
				t.Errorf("chain.Put returned %v, want rejection with cause %v", err, tc.want)
			}
			got, err := kc.CoreV1().ConfigMaps(pvc.Namespace).Get(ctx, owner.Name, metav1.GetOptions{})
			if err != nil || !maps.Equal(got.Data, owner.Data) {
				t.Errorf("owner was removed or changed: %v %v", got, err)
			}
			if _, err := chain.Stat(ctx, hash); !errors.Is(err, ErrNotFound) {
				t.Errorf("manifest remained after rejection: %v", err)
			}
			if _, err := local.Stat(ctx, hash); !errors.Is(err, ErrNotFound) {
				t.Errorf("local capture remained after rejection: %v", err)
			}
		})
	}
}

func pendingReplica(t *testing.T) (b *ConfigMapBackend, local *Local, k *fake.Clientset, old, next Manifest) {
	t.Helper()
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	k = fake.NewSimpleClientset()
	k.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		cm := action.(k8stesting.CreateAction).GetObject().(*corev1.ConfigMap)
		cm.UID, cm.ResourceVersion = "reg", "1"
		return false, nil, nil
	})
	b = NewConfigMapBackend(local, k, "system", nil)
	meta := map[string]string{"replica_origin_" + SourceNamespaceUIDMetaKey: "remote"}
	FilesystemScope{Namespace: "dest", UID: "uid", Tenant: "org", Function: "fn"}.Stamp(meta)
	const hash = "1111111111111111111111111111111111111111111111111111111111111111"
	src := t.TempDir()
	mustWrite(t, filepath.Join(src, "data"), "old")
	old, err = local.putLocked(t.Context(), hash, []CaptureSource{{SrcPath: src}},
		Manifest{CaptureMethod: "rootfs", CapturedOnNodes: []string{"n1"}, SourcePodMeta: meta}, true)
	if err != nil {
		t.Fatal(err)
	}
	next = old
	next.SourcePodMeta = maps.Clone(meta)
	next.CapturedAt = old.CapturedAt.Add(time.Second)
	return b, local, k, old, next
}

func TestRetirementChecksUnderPublicationLock(t *testing.T) {
	_, local, _, old, _ := pendingReplica(t)
	busy := errors.New("registered again")
	mu := local.publicationLock(old.Hash)
	err := local.RetireGenerationIf(t.Context(), old.Hash, old.CapturedAt, func() error {
		if mu.TryLock() {
			mu.Unlock()
			t.Error("publication can race the final registration check")
		}
		return busy
	})
	if !errors.Is(err, busy) {
		t.Fatalf("retirement ignored registration check: %v", err)
	}
	if data := mustRead(t, filepath.Join(local.Root(), old.Hash, "tree", "data")); data != "old" {
		t.Fatalf("registered tree changed: %q", data)
	}
	if !mu.TryLock() {
		t.Fatal("failed retirement leaked publication lock")
	}
	mu.Unlock()
}

func TestNewReplicaAfterInterruptedPublication(t *testing.T) {
	for _, mode := range []string{"first import", "registered", "interrupted retirement", "removed volume"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			b, local, k, old, next := pendingReplica(t)
			src := t.TempDir()
			mustWrite(t, filepath.Join(src, "data"), "new")
			sources := []CaptureSource{{SrcPath: src}}
			var registration *corev1.ConfigMap
			if mode == "registered" {
				active := next
				active.CapturedOnNodes = []string{"n2"}
				if err := b.RecordManifest(ctx, next.Hash, active); err != nil {
					t.Fatal(err)
				}
				var err error
				registration, err = k.CoreV1().ConfigMaps("system").Get(ctx, CMNameFor(next.Hash), metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
			}
			dir := filepath.Join(local.Root(), next.Hash)
			if mode == "removed volume" {
				// RemoveAll deleted the rootfs volume before the agent
				// stopped. Other files and the directory are still there.
				old.Volumes = []VolumeMeta{{Type: "rootfs", Name: "rootfs"}}
				if err := writeManifest(filepath.Join(dir, "manifest.json"), old); err != nil {
					t.Fatal(err)
				}
				if _, _, err := readReplicaCopy(dir); err == nil {
					t.Fatal("published a partial tree")
				}
			}
			if mode == "interrupted retirement" {
				if err := os.RemoveAll(filepath.Join(dir, "tree")); err != nil {
					t.Fatal(err)
				}
				if _, _, err := readReplicaCopy(dir); err == nil {
					t.Fatal("an incomplete tree was accepted for publication")
				}
			}
			if err := b.RetireStalePendingReplica(ctx, next, registration); err != nil {
				t.Fatal(err)
			}
			if registration != nil {
				if err := b.PutRegisteredReplica(ctx, registration, sources, next, next); err != nil {
					t.Fatal(err)
				}
			} else if _, err := b.Put(ctx, next.Hash, sources, next); err != nil {
				t.Fatal(err)
			}
			if data, err := os.ReadFile(filepath.Join(dir, "tree", "data")); err != nil || string(data) != "new" {
				t.Fatalf("local bytes = %q, %v", data, err)
			}
			if _, err := os.Lstat(filepath.Join(dir, PendingPublicationFile)); !os.IsNotExist(err) {
				t.Fatalf("pending marker remains: %v", err)
			}
			if active, err := b.Stat(ctx, next.Hash); err != nil || !SameFilesystemCapture(active, next) || !allNodesPresent(active, next) {
				t.Fatalf("missing new registration: %+v, %v", active, err)
			}
		})
	}
}

// An update-only poll may not reserve a missing registration or use
// another registration of the same generation to justify deletion.
func TestPendingReplicaRegistrationChanged(t *testing.T) {
	for _, mode := range []string{"deleted", "recreated", "updated"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			b, local, k, _, next := pendingReplica(t)
			delete(next.SourcePodMeta, "replica_origin_"+SourceNamespaceUIDMetaKey)
			if err := b.RecordManifest(ctx, next.Hash, next); err != nil {
				t.Fatal(err)
			}
			cms := k.CoreV1().ConfigMaps("system")
			seen, err := cms.Get(ctx, CMNameFor(next.Hash), metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "deleted":
				if err := cms.Delete(ctx, seen.Name, metav1.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
			case "recreated":
				seen.UID = "previous"
			case "updated":
				seen.ResourceVersion = "previous"
			}
			if err := b.RetireStalePendingReplica(ctx, next, seen); err == nil {
				t.Error("stale registration used to retire a local copy")
			}
			if mode == "deleted" {
				if _, err := cms.Get(ctx, seen.Name, metav1.GetOptions{}); err == nil {
					t.Error("update-only poll recreated the registration")
				}
			}
			if got := mustRead(t, filepath.Join(local.Root(), next.Hash, "tree", "data")); got != "old" {
				t.Fatalf("old tree changed: %q", got)
			}
		})
	}
}

// A slow Create for the pending tree can still arrive after a missing
// registry read. Its name must be fenced even if the poller then crashes.
func TestPendingReplicaReservation(t *testing.T) {
	for _, mode := range []string{"retry", "lost reply", "newer commit"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			b, local, k, old, next := pendingReplica(t)
			hash := old.Hash
			name := CMNameFor(hash)
			cms := k.CoreV1().ConfigMaps("system")
			if mode == "lost reply" {
				lost := true
				k.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
					if !lost {
						return false, nil, nil
					}
					lost = false
					cm := action.(k8stesting.CreateAction).GetObject().(*corev1.ConfigMap)
					cm.UID, cm.ResourceVersion = "reg", "1"
					if err := k.Tracker().Create(action.GetResource(), cm, cm.Namespace); err != nil {
						t.Fatal(err)
					}
					return true, nil, errors.New("lost reply")
				})
				if err := b.RetireStalePendingReplica(ctx, next, nil); err == nil {
					t.Fatal("unknown reservation outcome accepted")
				}
				if got := mustRead(t, filepath.Join(local.Root(), hash, "tree", "data")); got != "old" {
					t.Fatalf("discarded uncertain copy: %q", got)
				}
			}
			if err := b.RetireStalePendingReplica(ctx, next, nil); err != nil {
				t.Fatal(err)
			}
			cm, err := cms.Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("missing reservation: %v", err)
			}
			if !IsReplicaReservation(cm, hash) || len(cm.Data) != 0 || len(cm.Labels) != 0 || cm.Annotations[CMPeerNodes] != "" {
				t.Fatal("reservation exposed a capture")
			}
			if _, err := b.Stat(ctx, hash); !errors.Is(err, ErrNotFound) {
				t.Fatalf("reservation must be invisible: %v", err)
			}
			for _, key := range []string{"old", "equal timestamp", "different identity"} {
				rejected := next
				rejected.SourcePodMeta = maps.Clone(next.SourcePodMeta)
				switch key {
				case "old":
					rejected = old
				case "equal timestamp":
					rejected.SourcePodMeta["image"] = "different"
				case "different identity":
					rejected.CapturedAt = next.CapturedAt.Add(time.Hour)
					rejected.SourcePodMeta[SourceNamespaceUIDMetaKey] = "recreated"
				}
				if err := b.RecordManifest(ctx, hash, rejected); err == nil {
					t.Errorf("%s writer took over reservation", key)
				}
			}
			if mode == "newer commit" {
				next.CapturedAt = next.CapturedAt.Add(time.Hour)
			}
			adopted := false
			k.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
				update := action.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap)
				adopted = true
				if update.UID != cm.UID || update.ResourceVersion != cm.ResourceVersion || update.Annotations[cmReplicaReservation] != "" {
					t.Error("adoption lost the reservation precondition")
				}
				return false, nil, nil
			})
			src := t.TempDir()
			mustWrite(t, filepath.Join(src, "data"), "new")
			if _, err := b.Put(ctx, hash, []CaptureSource{{SrcPath: src}}, next); err != nil {
				t.Fatal(err)
			}
			if active, err := b.Stat(ctx, hash); err != nil || !adopted || !SameFilesystemCapture(active, next) {
				t.Fatalf("reservation blocked retry: %+v, %v", active, err)
			}
		})
	}
}

// A second interrupted import has its own pending bytes. The first
// reservation cannot protect them against a late update for that import.
func TestAdvanceReplicaReservationBeforeRetirement(t *testing.T) {
	ctx := t.Context()
	b, local, k, _, next := pendingReplica(t)
	if err := b.RetireStalePendingReplica(ctx, next, nil); err != nil {
		t.Fatal(err)
	}
	src := t.TempDir()
	mustWrite(t, filepath.Join(src, "data"), "new")
	if _, err := local.putLocked(ctx, next.Hash, []CaptureSource{{SrcPath: src}}, next, true); err != nil {
		t.Fatal(err)
	}
	later := next
	later.CapturedAt = next.CapturedAt.Add(time.Second)
	busy := errors.New("registry changed")
	reject := true
	k.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		cm := action.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap)
		if cm.UID != "reg" || cm.ResourceVersion != "1" {
			t.Fatal("reservation advanced without preconditions")
		}
		if reject {
			return true, nil, busy
		}
		return false, nil, nil
	})
	if err := b.RetireStalePendingReplica(ctx, later, nil); !errors.Is(err, busy) {
		t.Fatalf("expected update failure, got %v", err)
	}
	if got := mustRead(t, filepath.Join(local.Root(), next.Hash, "tree", "data")); got != "new" {
		t.Fatalf("data changed after failed update: %q", got)
	}
	reject = false
	if err := b.RetireStalePendingReplica(ctx, later, nil); err != nil {
		t.Fatal(err)
	}
	if err := b.RecordManifest(ctx, next.Hash, next); err == nil {
		t.Fatal("previous reservation allowed a deleted generation to publish")
	}
}

func TestRetireStalePendingReplicaGuards(t *testing.T) {
	for _, mode := range []string{"active", "retiring", "malformed registration", "registry unavailable",
		"deferred old", "deferred new", "unmarked", "invalid marker", "trailing JSON", "manifest symlink", "tree symlink", "busy",
		"older", "no timestamp", "different method", "another node",
		SourceNamespaceMetaKey, SourceNamespaceUIDMetaKey, SourceFunctionMetaKey, SourceTenantMetaKey} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			b, local, k, old, next := pendingReplica(t)
			dir := filepath.Join(local.Root(), old.Hash)
			marker := filepath.Join(dir, PendingPublicationFile)
			cms := k.CoreV1().ConfigMaps("system")
			switch mode {
			case "active", "retiring", "malformed registration":
				m := next
				if mode == "active" {
					m = old
				}
				if err := b.RecordManifest(ctx, old.Hash, m); err != nil {
					t.Fatal(err)
				}
				cm, err := cms.Get(ctx, CMNameFor(old.Hash), metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				cm.UID, cm.ResourceVersion = "reg", "1"
				switch mode {
				case "retiring":
					cm.Annotations[CMRetiring] = "true"
				case "malformed registration":
					delete(cm.Data, CMDataKey)
				}
				if _, err := cms.Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			case "registry unavailable":
				k.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("offline")
				})
			case "deferred old", "deferred new":
				stamp := old.CapturedAt
				if mode == "deferred new" {
					stamp = next.CapturedAt
				}
				if _, err := cms.Create(ctx, DeferredRetirement("system", "n1", old.Hash, stamp), metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			case "busy":
				mu := local.publicationLock(old.Hash)
				mu.Lock()
				defer mu.Unlock()
			case "unmarked":
				if err := os.Remove(marker); err != nil {
					t.Fatal(err)
				}
			case "invalid marker":
				mustWrite(t, marker, "unknown")
			case "trailing JSON":
				path := filepath.Join(dir, "manifest.json")
				mustWrite(t, path, mustRead(t, path)+"{}")
			case "manifest symlink", "tree symlink":
				path := filepath.Join(dir, "manifest.json")
				if mode == "tree symlink" {
					path = filepath.Join(dir, "tree")
				}
				target := filepath.Join(t.TempDir(), "target")
				if err := os.Rename(path, target); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, path); err != nil {
					t.Fatal(err)
				}
			case "older":
				next.CapturedAt = old.CapturedAt.Add(-time.Second)
			case "no timestamp":
				next.CapturedAt = time.Time{}
			case "different method":
				next.CaptureMethod = "cachedir"
			case "another node":
				next.CapturedOnNodes = []string{"n2"}
			default:
				next.SourcePodMeta[mode] = "changed"
			}
			if err := b.RetireStalePendingReplica(ctx, next, nil); err == nil {
				t.Fatal("expected a refusal")
			}
			if data, err := os.ReadFile(filepath.Join(dir, "tree", "data")); err != nil || string(data) != "old" {
				t.Fatalf("changed pending data: %q, %v", data, err)
			}
		})
	}
}

func TestImportWaitsForDeferredRetirement(t *testing.T) {
	ctx := t.Context()
	hash := "1111111111111111111111111111111111111111111111111111111111111111"
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m := Manifest{Hash: hash, CaptureMethod: "rootfs", CapturedOnNodes: []string{"dest"}, CapturedAt: time.Now().UTC().Add(-time.Hour)}
	ticket := DeferredRetirement("system", "dest", hash, m.CapturedAt)
	k := fake.NewSimpleClientset(ticket)
	b := NewConfigMapBackend(local, k, "system", nil)
	if _, err = b.Put(ctx, hash, nil, m); !errors.Is(err, errRetiring) {
		t.Fatalf("replica occupied a generation awaiting local cleanup: %v", err)
	}
	if _, err = local.Stat(ctx, hash); !errors.Is(err, ErrNotFound) {
		t.Fatalf("pending import left bytes: %v", err)
	}
	if err = k.CoreV1().ConfigMaps("system").Delete(ctx, ticket.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err = b.Put(ctx, hash, nil, m); err != nil {
		t.Fatalf("reimport after cleanup: %v", err)
	}
}

func TestPendingRetirementStopsCaptureChain(t *testing.T) {
	ctx := t.Context()
	hash := "1111111111111111111111111111111111111111111111111111111111111111"
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	other, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	old, err := local.Put(ctx, hash, nil, Manifest{CaptureMethod: "rootfs", CapturedOnNodes: []string{"source"}})
	if err != nil {
		t.Fatal(err)
	}
	k := fake.NewSimpleClientset(DeferredRetirement("system", "peer", hash, old.CapturedAt))
	chain := Chain{Members: []Backend{NewConfigMapBackend(local, k, "system", nil), other}}
	if _, err = chain.Put(ctx, hash, nil, Manifest{CaptureMethod: "rootfs", CapturedOnNodes: []string{"peer"}}); !errors.Is(err, errRetiring) {
		t.Fatalf("stale peer accepted as complete: %v", err)
	}
	if _, err = other.Stat(ctx, hash); !errors.Is(err, ErrNotFound) {
		t.Fatalf("wrote secondary before registry: %v", err)
	}
}
