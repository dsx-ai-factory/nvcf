// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// nvsnap#59: HTTP handler tests for POST /api/v1/checkpoints/lookup.

package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/db"
)

func seedLookupRow(t *testing.T, s *Server, id string, c db.Checkpoint) {
	t.Helper()
	c.ID = id
	c.CheckpointID = id
	if c.Status == "" {
		c.Status = "Completed"
	}
	if c.Namespace == "" {
		c.Namespace = "ns1"
	}
	if c.PodName == "" {
		c.PodName = "p1"
	}
	if c.NodeName == "" {
		c.NodeName = "node-1"
	}
	if c.CreatedAt.IsZero() {
		c.CreatedAt = time.Now().UTC()
	}
	if err := s.catalog.UpsertCheckpoint(&c); err != nil {
		t.Fatalf("seed %s: %v", id, err)
	}
}

func postLookup(t *testing.T, s *Server, body any) *httptest.ResponseRecorder {
	t.Helper()
	b, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/checkpoints/lookup", bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	s.router.ServeHTTP(rr, req)
	return rr
}

func TestLookupCheckpoint_HappyPath(t *testing.T) {
	s := newTestServerWithCatalog(t)
	seedLookupRow(t, s, "ck-match", db.Checkpoint{
		Hash:          "85ec4d75",
		ImageRef:      "nvcr.io/foo:1.2",
		ImageDigest:   "sha256:abc",
		ModelID:       "meta/llama",
		EngineFlags:   []string{"--port", "8000"},
		DriverVersion: "550.90.07",
		GPUType:       "NVIDIA-H100-80GB-HBM3",
	})

	rr := postLookup(t, s, lookupCheckpointRequest{Namespace: "ns1",
		ImageRef:    "nvcr.io/foo:1.2",
		ModelID:     "meta/llama",
		EngineFlags: []string{"--port", "8000"},
		DriverMajor: 550,
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rr.Code, rr.Body.String())
	}
	var resp lookupCheckpointResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(resp.Matches) != 1 {
		t.Fatalf("matches=%d, want 1; body=%s", len(resp.Matches), rr.Body.String())
	}
	m := resp.Matches[0]
	if m.Hash != "85ec4d75" || m.CheckpointID != "ck-match" {
		t.Errorf("hash/id wrong: %+v", m)
	}
	if m.GPUType != "NVIDIA-H100-80GB-HBM3" || m.DriverVersion != "550.90.07" {
		t.Errorf("display fields missing: %+v", m)
	}
}

func TestLookupCheckpoint_NoMatchReturnsEmptyList(t *testing.T) {
	s := newTestServerWithCatalog(t)
	rr := postLookup(t, s, lookupCheckpointRequest{Namespace: "ns1", ImageRef: "nvcr.io/nothing:1.0"})
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (empty matches != 404)", rr.Code)
	}
	var resp lookupCheckpointResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	// must be empty array, not null, so JSON clients can iterate without nil check
	if resp.Matches == nil {
		t.Error("matches should be empty array []; got nil/null")
	}
	if len(resp.Matches) != 0 {
		t.Errorf("matches=%d, want 0", len(resp.Matches))
	}
}

func TestLookupCheckpoint_MissingImageRefIs400(t *testing.T) {
	s := newTestServerWithCatalog(t)
	rr := postLookup(t, s, lookupCheckpointRequest{Namespace: "ns1", ModelID: "meta/llama"})
	if rr.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", rr.Code)
	}
}

func TestLookupCheckpoint_InvalidJSON(t *testing.T) {
	s := newTestServerWithCatalog(t)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/checkpoints/lookup",
		bytes.NewReader([]byte("not json")))
	rr := httptest.NewRecorder()
	s.router.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400 on invalid JSON", rr.Code)
	}
}

func TestLookupCheckpoint_FreshestFirst(t *testing.T) {
	s := newTestServerWithCatalog(t)

	older := time.Now().UTC().Add(-2 * time.Hour)
	newer := time.Now().UTC().Add(-30 * time.Minute)

	seedLookupRow(t, s, "ck-old", db.Checkpoint{
		Hash: "hash-old", ImageRef: "nvcr.io/foo:1.2", CreatedAt: older,
	})
	seedLookupRow(t, s, "ck-new", db.Checkpoint{
		Hash: "hash-new", ImageRef: "nvcr.io/foo:1.2", CreatedAt: newer,
	})

	rr := postLookup(t, s, lookupCheckpointRequest{Namespace: "ns1", ImageRef: "nvcr.io/foo:1.2"})
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d", rr.Code)
	}
	var resp lookupCheckpointResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	if len(resp.Matches) != 2 || resp.Matches[0].CheckpointID != "ck-new" {
		t.Errorf("expected ck-new first; got %+v", resp.Matches)
	}
}

// nvca#14 + nvsnap#59: rows with empty hash must not be returned (NVCA
// can't restore from "no-hash" — Hook A would stamp an empty
// nvsnap.io/restore-from annotation).
func TestLookupCheckpoint_RowsWithoutHashExcluded(t *testing.T) {
	s := newTestServerWithCatalog(t)

	seedLookupRow(t, s, "ck-good", db.Checkpoint{
		Hash: "hash-real", ImageRef: "nvcr.io/foo:1.2",
	})
	seedLookupRow(t, s, "ck-no-hash", db.Checkpoint{
		// empty Hash on purpose — pre-nvsnap#56 capture
		ImageRef: "nvcr.io/foo:1.2",
	})

	rr := postLookup(t, s, lookupCheckpointRequest{Namespace: "ns1", ImageRef: "nvcr.io/foo:1.2"})
	var resp lookupCheckpointResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	if len(resp.Matches) != 1 || resp.Matches[0].CheckpointID != "ck-good" {
		t.Errorf("got %+v, want only ck-good", resp.Matches)
	}
}

// Round-trip: register a row with full CatalogInfo through the HTTP
// /register endpoint, then look it up via /lookup. Catches schema-vs-
// handler mismatches that pure DB tests would miss.
func TestRegister_Then_Lookup_RoundTrip(t *testing.T) {
	s := newTestServerWithCatalog(t)

	regBody, _ := json.Marshal(registerCheckpointRequest{
		CheckpointID:      "ck-rt",
		Namespace:         "nvcf-backend",
		PodName:           "0-sr-pod",
		NodeName:          "node-1",
		Status:            "Completed",
		Hash:              "85ec4d75ee57c1be444dd19733f63cfd",
		ImageRef:          "nvcr.io/.../foo:1.2",
		ImageDigest:       "sha256:deadbeef",
		ModelID:           "meta/llama-3.1-8b",
		EngineFlags:       []string{"--port", "8000"},
		DriverVersion:     "550.90.07",
		CUDAVersion:       "12.4",
		CPUArchitecture:   "amd64",
		FunctionName:      "hhuxtest",
		FunctionVersionID: "fv-cd111",
	})
	regReq := httptest.NewRequest(http.MethodPost, "/api/v1/checkpoints/register",
		bytes.NewReader(regBody))
	regReq.Header.Set("Content-Type", "application/json")
	regRR := httptest.NewRecorder()
	s.router.ServeHTTP(regRR, regReq)
	if regRR.Code != http.StatusNoContent {
		t.Fatalf("register: %d %s", regRR.Code, regRR.Body.String())
	}

	rr := postLookup(t, s, lookupCheckpointRequest{Namespace: "nvcf-backend",
		ImageRef:    "nvcr.io/.../foo:1.2",
		ModelID:     "meta/llama-3.1-8b",
		EngineFlags: []string{"--port", "8000"},
		DriverMajor: 550,
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("lookup: %d %s", rr.Code, rr.Body.String())
	}
	var resp lookupCheckpointResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	if len(resp.Matches) != 1 {
		t.Fatalf("matches=%d, want 1", len(resp.Matches))
	}
	m := resp.Matches[0]
	if m.Hash != "85ec4d75ee57c1be444dd19733f63cfd" {
		t.Errorf("Hash = %q", m.Hash)
	}
	if m.ImageDigest != "sha256:deadbeef" {
		t.Errorf("ImageDigest = %q", m.ImageDigest)
	}
}

func registerForTest(t *testing.T, s *Server, req registerCheckpointRequest) *httptest.ResponseRecorder {
	t.Helper()
	body, _ := json.Marshal(req)
	r := httptest.NewRequest(http.MethodPost, "/api/v1/checkpoints/register", bytes.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	s.router.ServeHTTP(rr, r)
	if rr.Code != http.StatusNoContent {
		t.Fatalf("register: %d %s", rr.Code, rr.Body.String())
	}
	return rr
}

// One rank of an instance capture restores only with its instance: a
// lookup never returns it.
func TestLookup_SkipsInstanceCaptureRanks(t *testing.T) {
	s := newTestServerWithCatalog(t)
	base := registerCheckpointRequest{Namespace: "fn", PodName: "kimi-0", NodeName: "n1", ImageRef: "nvcr.io/foo:1.2"}
	rank := base
	rank.CheckpointID, rank.Hash, rank.WorkloadType = "ck-rank0", "aaaa", checkpointstore.InstanceCaptureWorkloadType
	registerForTest(t, s, rank)
	plain := base
	plain.CheckpointID, plain.Hash = "ck-plain", "bbbb"
	registerForTest(t, s, plain)

	rr := postLookup(t, s, lookupCheckpointRequest{Namespace: "fn", ImageRef: "nvcr.io/foo:1.2"})
	var resp lookupCheckpointResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	if len(resp.Matches) != 1 || resp.Matches[0].CheckpointID != "ck-plain" {
		t.Errorf("matches = %+v, want only ck-plain", resp.Matches)
	}
}

// Register names the id the catalog holds the content under, so the
// agent advertises a copy only under that id.
func TestRegister_ReturnsCanonicalID(t *testing.T) {
	s := newTestServerWithCatalog(t)
	req := registerCheckpointRequest{CheckpointID: "ck-first", Namespace: "fn", PodName: "p", NodeName: "n1", ImageRef: "nvcr.io/foo:1.2", Hash: "cccc"}
	if got := registerForTest(t, s, req).Header().Get(checkpointstore.CatalogCheckpointIDHeader); got != "ck-first" {
		t.Errorf("first register: id %q, want ck-first", got)
	}
	req.CheckpointID = "ck-again"
	if got := registerForTest(t, s, req).Header().Get(checkpointstore.CatalogCheckpointIDHeader); got != "ck-first" {
		t.Errorf("re-capture of the same content: id %q, want the existing ck-first", got)
	}
}

func TestLookupFiltersBeforeLimit(t *testing.T) {
	s := newTestServerWithCatalog(t)
	now := time.Now()
	for i, ns := range []string{"here", "elsewhere"} {
		seedLookupRow(t, s, ns, db.Checkpoint{Namespace: ns, Hash: ns, ImageRef: "model", CreatedAt: now.Add(time.Duration(i) * time.Hour)})
	}
	rr := postLookup(t, s, map[string]any{"namespace": "here", "imageRef": "model", "limit": 1})
	var result lookupCheckpointResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &result); err != nil || len(result.Matches) != 1 || result.Matches[0].Hash != "here" {
		t.Fatalf("bad match: %s", rr.Body)
	}
	rr = postLookup(t, s, map[string]any{"imageRef": "model"})
	if rr.Code != http.StatusBadRequest {
		t.Fatal("unscoped lookup accepted")
	}
}

func TestLookupSkipsPriorNamespaceLifetime(t *testing.T) {
	s := newTestServerWithCatalog(t)
	now := time.Now()
	if _, err := s.kubeClient.CoreV1().Namespaces().Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "here", UID: "live"}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for i, uid := range []string{"live", "prior"} {
		h := strings.Repeat(string(rune('a'+i)), 64)
		seedLookupRow(t, s, uid, db.Checkpoint{Namespace: "here", Hash: h, ImageRef: "model", CreatedAt: now.Add(time.Duration(i) * time.Hour)})
		cm := newCaptureCM(h)
		cm.Name = checkpointstore.CMNameFor(h)
		m := checkpointstore.Manifest{Hash: h, SourcePodMeta: map[string]string{"namespace": "here", "namespace_uid": uid}}
		data, _ := json.Marshal(m)
		cm.Data[checkpointstore.CMDataKey] = string(data)
		if _, err := s.kubeClient.CoreV1().ConfigMaps(cm.Namespace).Create(t.Context(), cm, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	rr := postLookup(t, s, lookupCheckpointRequest{Namespace: "here", ImageRef: "model", Limit: 1})
	var result lookupCheckpointResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &result); err != nil || len(result.Matches) != 1 || result.Matches[0].CheckpointID != "live" {
		t.Fatalf("bad match: %s", rr.Body)
	}
}

func TestWarmHashRequiresCurrentNamespace(t *testing.T) {
	s := newTestServerWithCatalog(t)
	hash := strings.Repeat("d", 64)
	ctx := t.Context()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "fn", UID: "original"}}
	if _, err := s.kubeClient.CoreV1().Namespaces().Create(ctx, ns, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	seedLookupRow(t, s, hash, db.Checkpoint{Namespace: "fn", Hash: hash, ImageRef: "model", Message: "rootfs-only capture (1 files)"})
	cm := newCaptureCM(hash)
	cm.Name = checkpointstore.CMNameFor(hash)
	m := checkpointstore.Manifest{Hash: hash, CaptureMethod: "cachedir", SourcePodMeta: map[string]string{}}
	checkpointstore.NewFilesystemScope(ns, "").Stamp(m.SourcePodMeta)
	data, _ := json.Marshal(m)
	cm.Data[checkpointstore.CMDataKey] = string(data)
	if _, err := s.kubeClient.CoreV1().ConfigMaps(cm.Namespace).Create(ctx, cm, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	check := func(ns string, want int) {
		t.Helper()
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/checkpoints/"+hash+"?namespace="+ns+"&forRestore=true", http.NoBody)
		rr := httptest.NewRecorder()
		s.router.ServeHTTP(rr, req)
		var got struct {
			Namespace, Hash string
			RestoreEligible bool
		}
		if rr.Code != want || (want == http.StatusOK && (json.Unmarshal(rr.Body.Bytes(), &got) != nil || got.Hash != hash || got.Namespace != ns || !got.RestoreEligible)) {
			t.Errorf("namespace %q: status %d, want %d, body=%s", ns, rr.Code, want, rr.Body)
		}
	}
	check("fn", http.StatusOK)
	check("other", http.StatusNotFound)
	check("", http.StatusBadRequest)
	ns.UID = "changed"
	if _, err := s.kubeClient.CoreV1().Namespaces().Update(ctx, ns, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	check("fn", http.StatusNotFound)
	m.CaptureMethod = "criu"
	m.SourcePodMeta = map[string]string{checkpointstore.SourceNamespaceMetaKey: ns.Name, checkpointstore.CRIUScopeMetaKey: "namespace/fn/original"}
	update := func() {
		payload, _ := json.Marshal(m)
		cm.Data[checkpointstore.CMDataKey] = string(payload)
		if _, err := s.kubeClient.CoreV1().ConfigMaps(cm.Namespace).Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	update()
	check("fn", http.StatusNotFound)
	m.SourcePodMeta[checkpointstore.CRIUScopeMetaKey] = "namespace/fn/changed"
	update()
	check("fn", http.StatusOK)
	s.kubeClient = nil
	check("fn", http.StatusServiceUnavailable)
}
