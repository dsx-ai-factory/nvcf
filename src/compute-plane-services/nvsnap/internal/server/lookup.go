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
// nvsnap#59: content-addressed checkpoint lookup endpoint.

package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/db"
)

// lookupCheckpointRequest is the JSON body for POST /lookup. Callers
// describe the workload they're about to run (image + model + flags +
// driver) and ask if any catalog row matches. Used by NVCA's Hook A
// to dedup checkpoints across function-version-IDs.
//
// namespace and imageRef are both required. An unscoped query could
// scan the entire catalog. Other fields narrow the match; an empty
// modelID or driverMajor means "match anything for that field". An
// empty engineFlags slice means "only match rows that also have no
// flags" (because we don't want to accidentally restore from a flag
// superset that the requesting workload isn't compatible with).
type lookupCheckpointRequest struct {
	Namespace   string   `json:"namespace"`
	ImageRef    string   `json:"imageRef"`
	ModelID     string   `json:"modelId,omitempty"`
	EngineFlags []string `json:"engineFlags,omitempty"`
	DriverMajor int      `json:"driverMajor,omitempty"`
	Limit       int      `json:"limit,omitempty"` // 0 = default 10, max 100
}

// lookupCheckpointMatch is one row of the lookup response. Just the
// fields NVCA actually needs to decide "restore from this" — the rest
// of CatalogInfo is accessible via GET /api/v1/checkpoints/{id}.
type lookupCheckpointMatch struct {
	Namespace      string    `json:"namespace"`
	Hash           string    `json:"hash"`
	CheckpointID   string    `json:"checkpointId"`
	CapturedAt     time.Time `json:"capturedAt"`
	CapturedOnNode string    `json:"capturedOnNode"`
	ImageRef       string    `json:"imageRef"`
	ImageDigest    string    `json:"imageDigest,omitempty"`
	ModelID        string    `json:"modelId,omitempty"`
	GPUType        string    `json:"gpuType,omitempty"`
	DriverVersion  string    `json:"driverVersion,omitempty"`
}

type lookupCheckpointResponse struct {
	Matches []lookupCheckpointMatch `json:"matches"`
}

// lookupCheckpoint serves POST /api/v1/checkpoints/lookup. Returns
// matching catalog rows sorted by capturedAt descending (freshest
// first). Empty response is 200 with matches=[] — a 404 would be
// wrong (the query succeeded, there just isn't a hit).
func (s *Server) lookupCheckpoint(w http.ResponseWriter, r *http.Request) {
	var req lookupCheckpointRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	if req.ImageRef == "" {
		s.writeError(w, http.StatusBadRequest, "imageRef is required")
		return
	}

	if req.Namespace == "" {
		s.writeError(w, http.StatusBadRequest, "namespace is required")
		return
	}
	limit := req.Limit
	if limit <= 0 {
		limit = 10
	}
	// Filter namespace and promotion state before LIMIT. Allow extra
	// candidates when a filesystem manifest belongs to an older lifetime.
	rows, err := s.catalog.LookupCheckpoints(db.LookupCriteria{
		Namespace:   req.Namespace,
		ImageRef:    req.ImageRef,
		ModelID:     req.ModelID,
		EngineFlags: req.EngineFlags,
		DriverMajor: req.DriverMajor,
		Limit:       100,
	})
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "lookup failed: "+err.Error())
		return
	}

	resp := lookupCheckpointResponse{
		Matches: make([]lookupCheckpointMatch, 0, len(rows)),
	}
	for i := range rows {
		if len(resp.Matches) >= limit {
			break
		}
		row := &rows[i]
		if ok, scopeErr := s.lookupScopeMatches(r.Context(), row); scopeErr != nil || !ok {
			continue
		}
		// CapturedAt is the time the checkpoint completed — use
		// CompletedAt when present, fall back to CreatedAt.
		capturedAt := row.CreatedAt
		if row.CompletedAt != nil {
			capturedAt = *row.CompletedAt
		}
		resp.Matches = append(resp.Matches, lookupCheckpointMatch{
			Namespace:      row.Namespace,
			Hash:           row.Hash,
			CheckpointID:   row.ID,
			CapturedAt:     capturedAt,
			CapturedOnNode: row.NodeName,
			ImageRef:       row.ImageRef,
			ImageDigest:    row.ImageDigest,
			ModelID:        row.ModelID,
			GPUType:        row.GPUType,
			DriverVersion:  row.DriverVersion,
		})
	}
	s.writeJSON(w, http.StatusOK, resp)
}

// checkWarmHash authorizes the exact hash NVCA saved for a function.
// Do not fall back to the detail endpoint's agent or CRD views. Existence
// alone does not establish that a restore would be admitted.
func (s *Server) checkWarmHash(w http.ResponseWriter, r *http.Request, hash string) {
	ns := r.URL.Query().Get("namespace")
	if ns == "" || hash == "" {
		s.writeError(w, http.StatusBadRequest, "namespace and hash are required")
		return
	}
	if s.catalog == nil {
		s.writeError(w, http.StatusServiceUnavailable, "checkpoint lookup unavailable")
		return
	}
	rows, err := s.catalog.ListByHash(hash)
	if err != nil {
		s.writeError(w, http.StatusServiceUnavailable, "checkpoint lookup unavailable")
		return
	}
	for i := range rows {
		row := &rows[i]
		if row.Namespace != ns || row.Status != "Completed" || row.WorkloadType == checkpointstore.InstanceCaptureWorkloadType ||
			(row.PVCPromoteState != "" && row.PVCPromoteState != db.PVCPromoteStateReady) {
			continue
		}
		ok, scopeErr := s.lookupScopeMatches(r.Context(), row)
		if scopeErr != nil {
			s.writeError(w, http.StatusServiceUnavailable, "checkpoint scope unavailable")
			return
		}
		if ok {
			s.writeJSON(w, http.StatusOK, map[string]any{"hash": hash, "namespace": ns, "restoreEligible": true})
			return
		}
	}
	s.writeError(w, http.StatusNotFound, "no eligible checkpoint")
}

// A filesystem catalog row can outlive the namespace that created it.
// Check the manifest against the same live identity used at admission.
// An unavailable reader must not trigger a durable reset of Warm state.
func (s *Server) lookupScopeMatches(ctx context.Context, row *db.Checkpoint) (bool, error) {
	if s.kubeClient == nil {
		return false, errors.New("no namespace reader")
	}
	ns := s.config.ManifestNamespace
	if ns == "" {
		ns = captureManifestNamespace
	}
	cm, err := s.kubeClient.CoreV1().ConfigMaps(ns).Get(ctx, checkpointstore.CMNameFor(row.Hash), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		// CRIU registrations do not require a filesystem manifest.
		return !strings.HasPrefix(row.Message, "rootfs-only capture") && !strings.HasPrefix(row.Message, "Rootfs capture committed"), nil
	}
	if err != nil {
		return false, err
	}
	if cm.DeletionTimestamp != nil || cm.Annotations[checkpointstore.CMRetiring] != "" || cm.Annotations[checkpointstore.CMAnnotationHash] != row.Hash {
		return false, nil
	}
	var m checkpointstore.Manifest
	if json.Unmarshal([]byte(cm.Data[checkpointstore.CMDataKey]), &m) != nil || m.Hash != row.Hash {
		return false, nil
	}
	current, err := s.kubeClient.CoreV1().Namespaces().Get(ctx, row.Namespace, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	scope := checkpointstore.NewFilesystemScope(current, s.config.TenantLabel)
	if scope.Namespace != row.Namespace || scope.UID == "" {
		return false, nil
	}
	if recorded := m.SourcePodMeta[checkpointstore.CRIUScopeMetaKey]; recorded != "" {
		// Keep the function-version and namespace UID forms used by the
		// agent's criuGroupScopeFresh in sync.
		want := "namespace/" + scope.Namespace + "/" + scope.UID
		if scope.Function != "" {
			want = "function-version/" + scope.Function
		}
		return m.SourcePodMeta[checkpointstore.SourceNamespaceMetaKey] == row.Namespace && recorded == want, nil
	}
	return scope.Allows(m.SourcePodMeta), nil
}
