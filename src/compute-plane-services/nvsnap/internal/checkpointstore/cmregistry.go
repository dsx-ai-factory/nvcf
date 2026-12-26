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

package checkpointstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// ConfigMapBackend wraps an inner Backend (typically Local) with K8s
// ConfigMap-backed manifest storage. The data tree (cache contents)
// stays where the inner Backend writes it (per-node hostPath for
// Local, per-capture PVC for GPDRox); the manifest goes into a
// ConfigMap so any pod with K8s API access can resolve a hash to
// metadata regardless of which node holds the data.
//
// This is the architectural fix for the cross-node visibility problem:
// the agent on node A captures + writes the manifest CM. Any agent
// (acting as the admission webhook) on any node reads the CM at
// admission time. The Mutator uses Manifest.CapturedOnNodes to inject
// nodeAffinity so the FRESH pod lands on a node whose local cache
// actually has the data.
//
// Naming: a capture under hash h is stored as a ConfigMap named
// "nvsnap-capture-<short-hash>" in Namespace, with the full JSON-encoded
// Manifest in data["manifest.json"]. ConfigMaps are cluster-readable
// by anyone with RBAC for the namespace; for production, restrict
// the read role to nvsnap's ServiceAccount.
type ConfigMapBackend struct {
	inner     Backend
	client    kubernetes.Interface
	namespace string
	log       logrus.FieldLogger
}

const (
	// CMLabelKind marks ConfigMaps managed by nvsnap so list/cleanup
	// queries can filter them.
	CMLabelKind = "nvsnap.io/kind"

	// CMLabelKindCapture is the value for capture manifest ConfigMaps.
	CMLabelKindCapture = "rootfs-capture-manifest"

	// CMLabelKindReplicaRequest marks a one-shot request at the final registration's name.
	// Claim, renewal and publication all update this exact object.
	CMLabelKindReplicaRequest = "replica-request"
	// CMLabelReplicaExhausted excludes spent requests from the bounded poll queue.
	CMLabelReplicaExhausted = "nvsnap.io/replica-exhausted"
	// CMReplicaOwner identifies the current request lease.
	CMReplicaOwner = "nvsnap.io/replica-owner"
	// CMReplicaAttempts counts claims against this request's transfer budget.
	CMReplicaAttempts = "nvsnap.io/replica-attempts"
	// CMReplicaFailure records the last failed attempt's reason.
	CMReplicaFailure = "nvsnap.io/replica-failure"

	// CMLabelShortHash is the 32-char short hash (128 bits), suitable
	// for label selectors. K8s label values are ≤ 63 chars; full sha256
	// is 64 — too long. The 32-char prefix gives crypto-strength
	// uniqueness while staying inside the limit.
	CMLabelShortHash = "nvsnap.io/short-hash"

	// CMAnnotationHash is the full sha256 hex; annotations have a
	// per-object 256KiB total cap so 64 chars is fine.
	CMAnnotationHash = "nvsnap.io/capture-hash"

	// CMDataKey is the data field that holds the JSON manifest.
	CMDataKey = "manifest.json"

	// LabelSourceNamespace identifies the originating pod's namespace.
	// Lets `kubectl get pvc -l nvsnap.io/source-namespace=nvsnap-system`
	// find every capture from one namespace.
	LabelSourceNamespace = "nvsnap.io/source-namespace"

	// LabelSourceEngine is the engine type ("vllm", "sglang", "trtllm",
	// "nim"). Pulled from Manifest.SourcePodMeta["engine"]; empty if
	// the orchestrator didn't classify it.
	LabelSourceEngine = "nvsnap.io/source-engine"

	// LabelSourceImageBase is the base image name (no registry, no tag,
	// DNS-label-sanitized). e.g. "vllm/vllm-openai:v0.11.2" → "vllm-openai".
	// Lets `kubectl get pvc -l nvsnap.io/source-image-base=vllm-openai`
	// find every capture of that image family.
	LabelSourceImageBase = "nvsnap.io/source-image-base"
)

// SourceIdentityLabels derives the human-friendly identity labels from
// a Manifest's SourcePodMeta. Returns an empty map if no usable fields
// are present. Values are sanitized to DNS-1123 label rules and capped
// at 63 chars. Safe to merge into an existing label map.
func SourceIdentityLabels(m Manifest) map[string]string {
	out := map[string]string{}
	if m.SourcePodMeta == nil {
		return out
	}
	if ns := sanitizeLabelValue(m.SourcePodMeta["namespace"]); ns != "" {
		out[LabelSourceNamespace] = ns
	}
	if engine := sanitizeLabelValue(m.SourcePodMeta["engine"]); engine != "" {
		out[LabelSourceEngine] = engine
	}
	if base := sanitizeLabelValue(imageBase(m.SourcePodMeta["image"])); base != "" {
		out[LabelSourceImageBase] = base
	}
	return out
}

// imageBase returns the image's repo basename (no registry, no tag, no digest).
//
//	"vllm/vllm-openai:v0.11.2"        → "vllm-openai"
//	"stg.nvcr.io/zq9/nvsnap-agent:v1"   → "nvsnap-agent"
//	"nvcr.io/nim/llama3-8b-instruct"  → "llama3-8b-instruct"
func imageBase(image string) string {
	if image == "" {
		return ""
	}
	// Strip digest (@sha256:...)
	if i := strings.Index(image, "@"); i >= 0 {
		image = image[:i]
	}
	// Strip tag (last ':')
	if i := strings.LastIndex(image, ":"); i >= 0 {
		image = image[:i]
	}
	// Take the basename after last '/'.
	if i := strings.LastIndex(image, "/"); i >= 0 {
		image = image[i+1:]
	}
	return image
}

// sanitizeLabelValue conforms a string to DNS-1123 label rules (lowercase
// alphanumeric, '-', start/end alphanumeric, ≤63 chars). Empty input or
// fully-stripped input returns "".
func sanitizeLabelValue(s string) string {
	if s == "" {
		return ""
	}
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
			out = append(out, c)
		case c >= 'A' && c <= 'Z':
			out = append(out, c+'a'-'A')
		default:
			out = append(out, '-')
		}
	}
	for len(out) > 0 && out[0] == '-' {
		out = out[1:]
	}
	for len(out) > 0 && out[len(out)-1] == '-' {
		out = out[:len(out)-1]
	}
	if len(out) > 63 {
		out = out[:63]
		for len(out) > 0 && out[len(out)-1] == '-' {
			out = out[:len(out)-1]
		}
	}
	return string(out)
}

// NewConfigMapBackend wraps inner with ConfigMap-backed manifests in
// namespace. The inner Backend keeps responsibility for data + Mount;
// only Put + Stat (the manifest-bearing operations) go through the CM.
func NewConfigMapBackend(inner Backend, client kubernetes.Interface, namespace string, log logrus.FieldLogger) *ConfigMapBackend {
	if log == nil {
		log = logrus.NewEntry(logrus.New()).WithField("subsys", "checkpointstore.cmregistry")
	}
	return &ConfigMapBackend{
		inner:     inner,
		client:    client,
		namespace: namespace,
		log:       log,
	}
}

// Compile-time assertion that *ConfigMapBackend satisfies Backend.
var _ Backend = (*ConfigMapBackend)(nil)

// CMNameFor returns the canonical ConfigMap name for a capture hash.
func CMNameFor(hash string) string {
	return "nvsnap-capture-" + ShortHash(hash)
}

// IsReplicaRequest excludes real manifests, recovery reservations and
// retiring or incompletely identified records from automatic imports.
func IsReplicaRequest(cm *corev1.ConfigMap) bool {
	hash := cm.Annotations[CMAnnotationHash]
	return IsHash(hash) && cm.Name == CMNameFor(hash) && cm.UID != "" && cm.ResourceVersion != "" &&
		(cm.Immutable == nil || !*cm.Immutable) &&
		cm.Labels[CMLabelKind] == CMLabelKindReplicaRequest && cm.DeletionTimestamp == nil &&
		cm.Annotations[CMRetiring] == "" && cm.Annotations[cmReplicaReservation] == "" &&
		len(cm.BinaryData) == 0 && len(cm.Data) == 3 && cm.Data["generation"] != "" &&
		cm.Data["namespace"] != "" && cm.Data["namespaceUID"] != ""
}

// InstallRequestedReplica consumes a verified staging tree on the same
// filesystem. Never create a missing registration or retry a conflict
// with a newer version: that version may belong to another worker.
func (c *ConfigMapBackend) InstallRequestedReplica(ctx context.Context, request *corev1.ConfigMap, stage string, m Manifest) error {
	local, ok := c.inner.(*Local)
	if !ok || !IsReplicaRequest(request) || request.Namespace != c.namespace || request.Annotations[CMReplicaOwner] == "" ||
		request.Annotations[CMAnnotationHash] != m.Hash || m.CapturedAt.IsZero() || len(m.CapturedOnNodes) != 1 ||
		filepath.Dir(stage) != filepath.Join(local.root, ".pull", "automatic") || !strings.HasPrefix(filepath.Base(stage), m.Hash+"-") {
		return errors.New("invalid replica request or staging directory")
	}
	mu := local.publicationLock(m.Hash)
	if !mu.TryLock() {
		return errors.New("capture in progress")
	}
	defer mu.Unlock()
	if err := c.checkDeferredRetirement(ctx, m.Hash, m); err != nil {
		return err
	}
	if err := verifyTreeMatchesManifest(filepath.Join(stage, "tree"), m); err != nil {
		return err
	}
	dir := filepath.Join(local.root, m.Hash)
	if _, err := os.Lstat(dir); !os.IsNotExist(err) {
		return ErrExists
	}
	if err := writeManifest(filepath.Join(stage, "manifest.json"), m); err != nil {
		return err
	}
	// Link the publication marker into the private staging directory
	// before the rename. Only that exact inode authorizes recovery.
	marker := filepath.Join(stage, PendingPublicationFile)
	receipt := filepath.Join(filepath.Dir(stage), "pending")
	record := pendingImport{Registry: c.namespace, Hash: m.Hash, Version: request.ResourceVersion, UID: string(request.UID)}
	data, marshalErr := json.Marshal(record)
	if marshalErr != nil {
		return marshalErr
	}
	if err := os.WriteFile(marker, data, 0o600); err != nil {
		return err
	}
	if err := os.Link(marker, receipt); err != nil {
		return err
	}
	keepReceipt := false
	defer func() {
		if !keepReceipt {
			_ = os.Remove(receipt)
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Rename(stage, dir); err != nil {
		return err
	}
	if err := c.mergeManifestCM(ctx, request.DeepCopy(), m.Hash, m, publication{generation: request.Data["generation"]}); err != nil {
		// The server may have applied the update despite a lost reply.
		committed, settleErr := c.resolvePendingImport(context.WithoutCancel(ctx), local, receipt, record)
		keepReceipt = settleErr != nil
		if committed {
			return settleErr
		}
		return errors.Join(err, settleErr)
	}
	err := os.Remove(filepath.Join(dir, PendingPublicationFile))
	keepReceipt = err != nil
	return err
}

type pendingImport struct {
	Registry, Hash, Version, UID string
}

// RecoverRequestedReplica runs under the node's exclusive .pull lock
// before accepting more work, even if no requests remain. A crash can
// leave either a partial reservation or a renamed tree whose final
// registration was in flight. Never sweep ordinary manual staging.
func (c *ConfigMapBackend) RecoverRequestedReplica(ctx context.Context) error {
	local, ok := c.inner.(*Local)
	if !ok {
		return errors.New("missing local replica backend")
	}
	parent := filepath.Join(local.root, ".pull", "automatic")
	info, err := os.Lstat(parent)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil || !info.IsDir() {
		return errors.New("invalid automatic staging directory")
	}
	receipt := filepath.Join(parent, "pending")
	info, err = os.Lstat(receipt)
	if err == nil {
		if !info.Mode().IsRegular() || info.Size() > 8192 {
			return errors.New("invalid replica recovery file")
		}
		data, readErr := os.ReadFile(receipt)
		if readErr != nil {
			return readErr
		}
		var r pendingImport
		if json.Unmarshal(data, &r) != nil || !IsHash(r.Hash) || r.Version == "" || r.UID == "" {
			return errors.New("invalid replica recovery record")
		}
		mu := local.publicationLock(r.Hash)
		if !mu.TryLock() {
			return errors.New("capture in progress")
		}
		defer mu.Unlock()
		if _, settleErr := c.resolvePendingImport(ctx, local, receipt, r); settleErr != nil {
			return settleErr
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	return os.RemoveAll(parent)
}

// Under the per-hash publication lock, confirm a completed import or
// fence its delayed update before reclaiming its tree. A registry outage
// leaves one pinned copy and stops new transfers until the next check.
func (c *ConfigMapBackend) resolvePendingImport(ctx context.Context, local *Local, receipt string, r pendingImport) (bool, error) {
	dir := filepath.Join(local.root, r.Hash)
	marker := filepath.Join(dir, PendingPublicationFile)
	owned, err := os.Lstat(receipt)
	if err != nil {
		return false, err
	}
	live, err := os.Lstat(marker)
	if os.IsNotExist(err) || (err == nil && !os.SameFile(owned, live)) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	// A 404 from a different installation cannot tell us whether
	// our original publication committed before the crash.
	if r.Registry != "" && r.Registry != c.namespace {
		return false, fmt.Errorf("pending replica %s belongs to a different registry namespace, resume recovery in the original namespace", r.Hash)
	}
	check, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cms := c.client.CoreV1().ConfigMaps(c.namespace)
	cm, err := cms.Get(check, CMNameFor(r.Hash), metav1.GetOptions{})
	// Legacy receipts omitted the namespace. Publication updates the
	// request in place, so only its original UID proves registry identity.
	if r.Registry == "" && (err != nil || cm == nil || string(cm.UID) != r.UID || cm.Annotations[CMAnnotationHash] != r.Hash) {
		return false, fmt.Errorf("cannot verify pending replica %s, check the request UID and hash in the original registry namespace", r.Hash)
	}
	if err == nil && cm.ResourceVersion == r.Version && string(cm.UID) == r.UID && IsReplicaRequest(cm) {
		delete(cm.Annotations, CMReplicaOwner)
		cm.Annotations[CMReplicaFailure] = "recovery"
		cm, err = cms.Update(check, cm, metav1.UpdateOptions{})
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return false, err
	}
	if err == nil {
		var active Manifest
		if json.Unmarshal([]byte(cm.Data[CMDataKey]), &active) == nil {
			stored, readErr := local.Stat(check, r.Hash)
			if readErr != nil {
				return false, readErr
			}
			active.CapturedOnNodes = CaptureHolders(cm, active)
			if SameFilesystemCapture(active, stored) && allNodesPresent(active, stored) {
				return true, os.Remove(marker)
			}
		}
	}
	// The object disappeared or changed without registering this copy.
	// Detach the whole tree before removing it so a crash is retryable.
	retired := filepath.Join(filepath.Dir(receipt), "retired")
	if renameErr := os.Rename(dir, retired); renameErr != nil {
		return false, renameErr
	}
	return false, os.RemoveAll(retired)
}

// A native capture can replace a pending request. An import must prove
// its home generation. The zero value grants neither permission.
type publication struct {
	native     bool
	generation string
}

// Generic Put and RecordManifest can also carry a replica. importManifest
// stamps the original namespace before changing the destination scope.
func capturePublication(m Manifest) publication {
	_, imported := m.SourcePodMeta["replica_origin_"+SourceNamespaceUIDMetaKey]
	return publication{native: !imported}
}

// Put delegates to the inner Backend, then publishes the manifest to a ConfigMap.
func (c *ConfigMapBackend) Put(ctx context.Context, hash string, sources []CaptureSource, m Manifest) (Manifest, error) {
	stored, _, err := c.put(ctx, hash, sources, m, capturePublication(m))
	return stored, err
}

// PutHomeReplica can satisfy an outstanding L1 request only from the
// exact generation just fetched and verified in the home bucket.
func (c *ConfigMapBackend) PutHomeReplica(ctx context.Context, generation string, sources []CaptureSource, m Manifest) (Manifest, error) {
	stored, _, err := c.put(ctx, m.Hash, sources, m, publication{generation: generation})
	return stored, err
}

// RegisterExistingReplica repairs a lost registration after the poller
// downloaded the same generation. A cache hit alone is not authority to
// republish. The caller supplies the destination-authorized manifest.
func (c *ConfigMapBackend) RegisterExistingReplica(ctx context.Context, m Manifest) error {
	local, ok := c.inner.(*Local)
	if !ok || !IsHash(m.Hash) || m.CapturedAt.IsZero() || len(m.CapturedOnNodes) != 1 || m.CapturedOnNodes[0] == "" {
		return errors.New("missing local replica identity")
	}
	mu := local.publicationLock(m.Hash)
	if !mu.TryLock() {
		return errors.New("capture in progress")
	}
	defer mu.Unlock()
	stored, pending, err := readReplicaCopy(filepath.Join(local.root, m.Hash))
	if err != nil {
		return err
	}
	if pending || !SameFilesystemCapture(stored, m) {
		return errors.New("existing local replica differs from downloaded generation")
	}
	checkCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return c.resumePublication(checkCtx, m.Hash, m, publication{})
}

// RetireStalePendingReplica clears a failed local publication before a
// newer replica is installed. The caller excludes consumers and peer
// transfers. A pending marker alone does not prove publication failed:
// the registration may have succeeded despite a lost reply. A poll with
// a registration (seen) may only update that version, never reserve it.
func (c *ConfigMapBackend) RetireStalePendingReplica(ctx context.Context, incoming Manifest, seen *corev1.ConfigMap) error {
	local, ok := c.inner.(*Local)
	hash := incoming.Hash
	if !ok || !IsHash(hash) || incoming.CapturedAt.IsZero() || len(incoming.CapturedOnNodes) != 1 || incoming.CapturedOnNodes[0] == "" {
		return errors.New("missing local replica identity")
	}
	mu := local.publicationLock(hash)
	if !mu.TryLock() {
		return errors.New("capture in progress")
	}
	defer mu.Unlock()
	dir := filepath.Join(local.root, hash)
	if _, err := os.Lstat(dir); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	old, pending, err := inspectReplicaCopy(dir, true)
	if err != nil {
		return err
	}
	if !pending || !slices.Equal(old.CapturedOnNodes, incoming.CapturedOnNodes) {
		return errors.New("not a pending replica on this node")
	}
	if old.CapturedAt.Equal(incoming.CapturedAt) && (seen == nil || !IsReplicaRequest(seen)) {
		return nil // The publication path checks this exact retry.
	}
	// Reading a sibling namespace's capture does not authorize deleting it.
	if old.SourcePodMeta[SourceNamespaceMetaKey] != incoming.SourcePodMeta[SourceNamespaceMetaKey] ||
		(!CanRefreshFilesystemCapture(old, incoming) && !SameFilesystemCapture(old, incoming)) {
		return errors.New("cannot replace pending capture of another scope or generation")
	}
	if err := c.fencePendingReplica(ctx, incoming, seen); err != nil {
		return err
	}
	// A removed registration can leave a retirement for the old tree.
	// Never bypass that cleanup or discard the tree for a retiring import.
	if err := c.checkDeferredRetirement(ctx, hash, old); err != nil {
		return err
	}
	if err := c.checkDeferredRetirement(ctx, hash, incoming); err != nil {
		return err
	}
	return local.retireLocked(ctx, hash, old.CapturedAt)
}

// Reserves a capture name during recovery of an interrupted replica import.
// A timed-out Create can still commit after a missing read. Reserve the
// name before removing the bytes it would advertise. The reservation
// carries no manifest, scheduling labels or holders.
const cmReplicaReservation = "nvsnap.io/replica-reservation"

type replicaReservation struct {
	CapturedAt time.Time `json:"captured_at"`
	Scope      string    `json:"scope"`
	Generation string    `json:"generation"`
}

func reservationFor(m Manifest) (replicaReservation, error) {
	meta := m.SourcePodMeta
	scope, _ := json.Marshal([]string{m.Hash, m.CaptureMethod, meta[SourceNamespaceMetaKey],
		meta[SourceNamespaceUIDMetaKey], meta[SourceTenantMetaKey], meta[SourceFunctionMetaKey]})
	m.CapturedOnNodes = nil // Any holder of the exact generation can finish.
	data, err := json.Marshal(m)
	if err != nil {
		return replicaReservation{}, err
	}
	return replicaReservation{m.CapturedAt, fmt.Sprintf("%x", sha256.Sum256(scope)), fmt.Sprintf("%x", sha256.Sum256(data))}, nil
}

func (r replicaReservation) allows(cm *corev1.ConfigMap, next replicaReservation) bool {
	// Bound an abandoned import's priority beyond the 100-minute
	// promotion lease. The name stays occupied against delayed Creates.
	// A fresh authorized publication still has to win the versioned
	// update. Expiry never authorizes replacing a local tree.
	if !cm.CreationTimestamp.IsZero() && time.Since(cm.CreationTimestamp.Time) >= 2*time.Hour {
		return true
	}
	return r.Scope == next.Scope && (next.CapturedAt.After(r.CapturedAt) ||
		(next.CapturedAt.Equal(r.CapturedAt) && next.Generation == r.Generation))
}

func readReservation(cm *corev1.ConfigMap, hash string) (replicaReservation, bool) {
	var r replicaReservation
	if cm == nil || !IsHash(hash) || cm.Name != CMNameFor(hash) || cm.UID == "" || cm.ResourceVersion == "" ||
		cm.DeletionTimestamp != nil || cm.Annotations[CMAnnotationHash] != hash || cm.Annotations[CMRetiring] != "" ||
		cm.Annotations[CMPeerNodes] != "" || cm.Labels[CMLabelKind] != "" || len(cm.Data) != 0 || len(cm.BinaryData) != 0 ||
		json.Unmarshal([]byte(cm.Annotations[cmReplicaReservation]), &r) != nil {
		return r, false
	}
	return r, !r.CapturedAt.IsZero() && IsHash(r.Scope) && IsHash(r.Generation)
}

// IsReplicaReservation reports whether the poller can resume an
// interrupted replica import instead of treating it as a registration.
func IsReplicaReservation(cm *corev1.ConfigMap, hash string) bool {
	_, ok := readReservation(cm, hash)
	return ok
}

// ReplicaReservationAllows avoids downloading a generation that cannot
// acquire the reservation. Publication repeats this check on the live CM.
func ReplicaReservationAllows(cm *corev1.ConfigMap, m Manifest) bool {
	r, ok := readReservation(cm, m.Hash)
	next, err := reservationFor(m)
	return ok && err == nil && !m.CapturedAt.IsZero() && r.allows(cm, next)
}

func (c *ConfigMapBackend) fencePendingReplica(ctx context.Context, incoming Manifest, seen *corev1.ConfigMap) error {
	hash := incoming.Hash
	cms := c.client.CoreV1().ConfigMaps(c.namespace)
	cm, err := cms.Get(ctx, CMNameFor(hash), metav1.GetOptions{})
	create := apierrors.IsNotFound(err)
	if err != nil && !create {
		return err
	}
	if seen != nil && (create || cm.UID != seen.UID || cm.ResourceVersion != seen.ResourceVersion || cm.Annotations[cmReplicaReservation] != "") {
		return errors.New("replica registration changed before local retirement")
	}
	if seen != nil && IsReplicaRequest(cm) {
		// Even with the poller off a prior manual update can still arrive.
		// Change the phase on consecutive recoveries so this cannot be a
		// no-op write. Require an actual new version before removing bytes.
		delete(cm.Annotations, CMReplicaOwner)
		phase := "recovery"
		if cm.Annotations[CMReplicaFailure] == phase {
			phase = "retry"
		}
		cm.Annotations[CMReplicaFailure] = phase
		updated, updateErr := cms.Update(ctx, cm, metav1.UpdateOptions{})
		if updateErr != nil {
			return updateErr
		}
		if !IsReplicaRequest(updated) || updated.UID != seen.UID || updated.ResourceVersion == seen.ResourceVersion {
			return errors.New("replica request did not advance before local retirement")
		}
		return nil
	}
	if !create && cm.Annotations[cmReplicaReservation] == "" {
		active, readErr := decodeManifestCM(cm, hash)
		if readErr != nil {
			return readErr
		}
		if cm.UID == "" || cm.ResourceVersion == "" || !SameFilesystemCapture(active, incoming) {
			return errors.New("capture registration differs from incoming replica")
		}
		return nil
	}
	next, err := reservationFor(incoming)
	if err != nil {
		return err
	}
	data, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if create {
		cm = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: CMNameFor(hash), Namespace: c.namespace,
			Annotations: map[string]string{CMAnnotationHash: hash, cmReplicaReservation: string(data)}}}
		cm, err = cms.Create(ctx, cm, metav1.CreateOptions{})
	} else {
		// A second interrupted import may itself have become stale.
		// Advance its fence before removing the tree, on the version read.
		prev, ok := readReservation(cm, hash)
		if !ok || !prev.allows(cm, next) {
			return errors.New("conflicting replica reservation")
		}
		if prev.Generation == next.Generation {
			return nil
		}
		cm.Annotations[cmReplicaReservation] = string(data)
		cm, err = cms.Update(ctx, cm, metav1.UpdateOptions{})
	}
	if err != nil {
		return err
	}
	if !IsReplicaReservation(cm, hash) || cm.Annotations[cmReplicaReservation] != string(data) {
		return errors.New("cannot confirm replica reservation")
	}
	return nil
}

// PutRegisteredReplica adds a local holder to the exact registration seen
// by the poller. Unlike a new import this is an update only. The registry
// resourceVersion fences retirement and replacement during the local copy.
func (c *ConfigMapBackend) PutRegisteredReplica(ctx context.Context, cm *corev1.ConfigMap, sources []CaptureSource, m, imported Manifest) error {
	local, ok := c.inner.(*Local)
	if !ok || !IsHash(m.Hash) || m.CapturedAt.IsZero() || cm == nil || cm.UID == "" || cm.ResourceVersion == "" ||
		cm.Name != CMNameFor(m.Hash) || cm.Namespace != c.namespace || len(m.CapturedOnNodes) != 1 {
		return errors.New("missing local replica identity")
	}
	mu := local.publicationLock(m.Hash)
	mu.Lock()
	defer mu.Unlock()
	checkCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	err := c.checkDeferredRetirement(checkCtx, m.Hash, m)
	cancel()
	if err != nil {
		return err
	}

	dir := filepath.Join(local.root, m.Hash)
	stored, err := local.putLocked(ctx, m.Hash, sources, m, true)
	fresh := err == nil
	switch {
	case errors.Is(err, ErrExists):
		if checkErr := checkReplicaCopy(dir, m, imported); checkErr != nil {
			return checkErr
		}
	case err != nil:
		return err
	case !SameFilesystemCapture(stored, m):
		return errors.New("copied replica differs from its registration")
	}

	updateCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := c.mergeManifestCM(updateCtx, cm, m.Hash, m, publication{}); err != nil {
		// A deleted registration cannot have accepted our update. Keep
		// pre-existing copies and ambiguous writes pinned for a retry.
		if fresh && apierrors.IsNotFound(err) {
			return errors.Join(err, local.retireLocked(context.WithoutCancel(ctx), m.Hash, m.CapturedAt))
		}
		return err
	}
	if err := os.Remove(filepath.Join(dir, PendingPublicationFile)); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// readReplicaCopy verifies the local layout and reports whether the
// publication marker installed by putLocked is still present.
func readReplicaCopy(dir string) (Manifest, bool, error) {
	return inspectReplicaCopy(dir, false)
}

func inspectReplicaCopy(dir string, retiring bool) (Manifest, bool, error) {
	if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
		return Manifest{}, false, errors.New("missing local replica directory")
	}
	path := filepath.Join(dir, "manifest.json")
	if info, err := os.Lstat(path); err != nil || !info.Mode().IsRegular() {
		return Manifest{}, false, errors.New("invalid local replica manifest")
	}
	marker, err := os.Lstat(filepath.Join(dir, PendingPublicationFile))
	if !os.IsNotExist(err) && (err != nil || !marker.Mode().IsRegular() || marker.Size() != 0) {
		return Manifest{}, false, errors.New("invalid local replica publication marker")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return Manifest{}, false, err
	}
	var stored Manifest
	if decodeErr := json.Unmarshal(data, &stored); decodeErr != nil {
		return Manifest{}, false, decodeErr
	}
	tree := filepath.Join(dir, "tree")
	info, err := os.Lstat(tree)
	// retireLocked removes the tree before the manifest. Only a retry
	// of cleanup can accept this state, never a publication.
	if retiring && (os.IsNotExist(err) || (err == nil && info.IsDir())) {
		// A partial removal may also have left the directory in place
		// after deleting some of the declared volumes.
		return stored, marker != nil, nil
	}
	if err != nil || !info.IsDir() {
		return Manifest{}, false, errors.New("missing local replica tree")
	}
	return stored, marker != nil, verifyTreeMatchesManifest(tree, stored)
}

// checkReplicaCopy runs under the hash publication lock. Earlier pollers
// added an import stamp even to native copies. Only a pending copy with
// the exact expected import stamp can be repaired in place.
func checkReplicaCopy(dir string, m, imported Manifest) error {
	stored, pending, err := readReplicaCopy(dir)
	if err != nil {
		return err
	}
	if SameFilesystemCapture(stored, m) {
		return nil
	}
	if !pending || !slices.Equal(stored.CapturedOnNodes, m.CapturedOnNodes) || !SameFilesystemCapture(stored, imported) {
		return errors.New("local replica belongs to a different generation")
	}
	tmp, err := os.MkdirTemp(filepath.Dir(dir), m.Hash+".tmp.*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmp) }()
	next := filepath.Join(tmp, "manifest.json")
	if err := writeManifest(next, m); err != nil {
		return err
	}
	return os.Rename(next, filepath.Join(dir, "manifest.json"))
}

// put also tells a fan-out chain where to find the exact bytes of a
// resumed publication. The workload's sources can have changed on retry.
func (c *ConfigMapBackend) put(ctx context.Context, hash string, sources []CaptureSource, m Manifest, pub publication) (Manifest, string, error) {
	local, ok := c.inner.(*Local)
	if !ok {
		stored, err := c.inner.Put(ctx, hash, sources, m)
		if err != nil {
			return Manifest{}, "", err
		}
		return stored, "", c.writeManifestCM(ctx, hash, stored, publication{native: pub.native && capturePublication(stored).native})
	}
	mu := local.publicationLock(hash)
	mu.Lock()
	defer mu.Unlock()
	dir := filepath.Join(local.root, hash)
	marker := filepath.Join(dir, PendingPublicationFile)
	var replay string
	// Replica imports preserve the source timestamp. Re-importing the
	// same bytes must wait until their earlier retirement is complete.
	if !m.CapturedAt.IsZero() {
		if err := c.checkDeferredRetirement(ctx, hash, m); err != nil {
			return Manifest{}, "", err
		}
	}
	stored, err := local.putLocked(ctx, hash, sources, m, true)
	if errors.Is(err, ErrExists) {
		if info, statErr := os.Lstat(marker); os.IsNotExist(statErr) {
			// ErrExists lets the chain publish its next tier. A returning
			// peer may still have an unregistered copy of the old tree.
			previous, readErr := local.Stat(ctx, hash)
			if readErr != nil {
				return Manifest{}, "", readErr
			}
			previous.CapturedOnNodes = m.CapturedOnNodes
			if checkErr := c.checkDeferredRetirement(ctx, hash, previous); checkErr != nil {
				return Manifest{}, "", checkErr
			}
			return Manifest{}, "", ErrExists
		} else if statErr != nil {
			return Manifest{}, "", statErr
		} else if info.Size() != 0 || !info.Mode().IsRegular() {
			return Manifest{}, "", errors.New("pending automatic replica must settle first")
		}
		stored, err = local.Stat(ctx, hash)
		if err == nil {
			if stored.Hash != hash || stored.CaptureMethod != m.CaptureMethod || !slices.Equal(stored.CapturedOnNodes, m.CapturedOnNodes) {
				return Manifest{}, "", errors.New("pending capture identity differs")
			}
			// A new replica commit must never publish an older pending
			// tree after its registration disappeared.
			if m.SourcePodMeta["replica_origin_"+SourceNamespaceUIDMetaKey] != "" &&
				!SameFilesystemCapture(stored, m) {
				return Manifest{}, "", errors.New("pending replica generation differs")
			}
			for _, key := range []string{SourceNamespaceMetaKey, SourceNamespaceUIDMetaKey, SourceTenantMetaKey, SourceFunctionMetaKey} {
				if stored.SourcePodMeta[key] != m.SourcePodMeta[key] {
					return Manifest{}, "", errors.New("pending capture belongs to another scope")
				}
			}
			replay = filepath.Join(dir, "tree")
			err = verifyTreeMatchesManifest(replay, stored)
		}
	}
	if err != nil {
		return Manifest{}, "", err
	}
	if replay != "" {
		// A retry publishes the original bytes. A generation proved by
		// the new caller does not authorize an older pending import.
		retry := publication{native: pub.native && capturePublication(stored).native}
		err = c.resumePublication(ctx, hash, stored, retry)
	} else {
		err = c.writeManifestCM(ctx, hash, stored, pub)
		if errors.Is(err, errReplicaRequestConflict) && IsHash(hash) {
			// This fresh copy lost Create to an existing request.
			// The request rejected it or its conditional update lost.
			return Manifest{}, "", errors.Join(err, local.retireLocked(context.WithoutCancel(ctx), hash, stored.CapturedAt))
		}
	}
	if err != nil {
		// An ambiguous Create can still commit after a missing read.
		// Preserve the pinned tree for a fresh Put in the same scope.
		// A retiring manifest must go through the agent's consumer checks.
		checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		active, checkErr := c.readManifestCM(checkCtx, hash)
		if checkErr != nil {
			return Manifest{}, "", fmt.Errorf("cannot confirm publication (%w): %w", checkErr, err)
		}
		if !SameFilesystemCapture(active, stored) || !allNodesPresent(active, stored) {
			// Another generation already occupies this name. A competing
			// Create cannot replace it, and our unregistered copy can go.
			if !active.CapturedAt.Equal(stored.CapturedAt) && IsHash(hash) {
				err = errors.Join(err, local.retireLocked(checkCtx, hash, stored.CapturedAt))
			}
			return Manifest{}, "", fmt.Errorf("write manifest configmap: %w", err)
		}
	}
	if removeErr := os.Remove(marker); removeErr != nil {
		c.log.WithError(removeErr).Warn("cannot clear capture publication marker")
	}
	return stored, replay, nil
}

// A lost Create reply leaves a pending marker even for a published
// capture. If its registration still exists, confirm that write without
// another Create. If it is gone, check for a retirement recorded before
// the manifest was removed. The publication lock excludes local cleanup.
func (c *ConfigMapBackend) resumePublication(ctx context.Context, hash string, stored Manifest, pub publication) error {
	existing, err := c.client.CoreV1().ConfigMaps(c.namespace).Get(ctx, CMNameFor(hash), metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if checkErr := c.checkDeferredRetirement(ctx, hash, stored); checkErr != nil {
		return checkErr
	}
	if err == nil {
		return c.mergeManifestCM(ctx, existing, hash, stored, pub)
	}
	return c.writeManifestCM(ctx, hash, stored, pub)
}

func (c *ConfigMapBackend) checkDeferredRetirement(ctx context.Context, hash string, stored Manifest) error {
	for _, node := range stored.CapturedOnNodes {
		record := DeferredRetirement(c.namespace, node, hash, stored.CapturedAt)
		_, err := c.client.CoreV1().ConfigMaps(c.namespace).Get(ctx, record.Name, metav1.GetOptions{})
		if err == nil {
			return errRetiring
		}
		if !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

var errRetiring = errors.New("capture is retiring")

// SameFilesystemCapture compares the registered generation and provenance.
// The registry has one provenance and one retirement timestamp for all
// holders. Only the list of nodes can differ between copies of a tree.
func SameFilesystemCapture(a, b Manifest) bool {
	a.CapturedOnNodes, b.CapturedOnNodes = nil, nil
	x, err := json.Marshal(a)
	if err != nil {
		return false
	}
	y, err := json.Marshal(b)
	return err == nil && bytes.Equal(x, y)
}

func allNodesPresent(active, stored Manifest) bool {
	for _, node := range stored.CapturedOnNodes {
		if !slices.Contains(active.CapturedOnNodes, node) {
			return false
		}
	}
	return true
}

// Get delegates to the inner Backend.
func (c *ConfigMapBackend) Get(ctx context.Context, hash, dstDir string) (Manifest, error) {
	return c.inner.Get(ctx, hash, dstDir)
}

// CMRetiring marks a capture whose copies are being removed. A failed
// retirement stays fenced for retry.
const CMRetiring = "nvsnap.io/retiring"

// Deferred retirements live outside the capture registry. A returning
// node can drain its old copies even if the hash has since been reused.
// Node names can be longer than the 63 bytes allowed in a label value.
const retirementNodeLabel = "nvsnap.io/retirement-node"

func retirementNodeID(node string) string {
	return fmt.Sprintf("%.16x", sha256.Sum256([]byte(node)))
}

// DeferredRetirementSelector selects only this agent's cleanup records.
func DeferredRetirementSelector(node string) string {
	return retirementNodeLabel + "=" + retirementNodeID(node)
}

// DeferredRetirement identifies one local tree, never a whole hash.
func DeferredRetirement(namespace, node, hash string, capturedAt time.Time) *corev1.ConfigMap {
	stamp := capturedAt.UTC().Format(time.RFC3339Nano)
	key := sha256.Sum256([]byte(node + "/" + hash + "/" + stamp))
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("nvsnap-retire-%.24x", key), Namespace: namespace,
			Labels: map[string]string{retirementNodeLabel: retirementNodeID(node)},
		},
		Data: map[string]string{"node": node, "hash": hash, "capturedAt": stamp},
	}
}

// ParseDeferredRetirement verifies the complete identity before cleanup.
func ParseDeferredRetirement(cm *corev1.ConfigMap, node string) (string, time.Time, bool) {
	hash := cm.Data["hash"]
	stamp, err := time.Parse(time.RFC3339Nano, cm.Data["capturedAt"])
	if err != nil || stamp.IsZero() || !IsHash(hash) || node == "" || cm.Data["node"] != node ||
		cm.DeletionTimestamp != nil || cm.Labels[retirementNodeLabel] != retirementNodeID(node) ||
		cm.Name != DeferredRetirement(cm.Namespace, node, hash, stamp).Name {
		return "", time.Time{}, false
	}
	return hash, stamp, true
}

// CMPeerNodes lists copies fetched by other agents. Their local trees
// must also be retired, but they do not become scheduling candidates.
const CMPeerNodes = "nvsnap.io/peer-nodes"

// CaptureHolders returns all holders that must acknowledge retirement.
func CaptureHolders(cm *corev1.ConfigMap, m Manifest) []string {
	return mergeNodeLists(m.CapturedOnNodes, strings.Split(cm.Annotations[CMPeerNodes], ","))
}

// Stat reads the authoritative registry. A peer can retain bytes after
// deletion, so a cache read cannot register them as a fresh capture.
func (c *ConfigMapBackend) Stat(ctx context.Context, hash string) (Manifest, error) {
	return c.readManifestCM(ctx, hash)
}

// Delete removes the manifest ConfigMap and then the inner data. A failed
// ConfigMap delete is returned, not only logged: a manifest left behind
// tells the webhook the hash was captured, and the hash never gets another
// election.
func (c *ConfigMapBackend) Delete(ctx context.Context, hash string) error {
	cmErr := c.deleteManifestCM(ctx, hash)
	if errors.Is(cmErr, ErrNotFound) {
		cmErr = nil
	}
	innerErr := c.inner.Delete(ctx, hash)
	if cmErr == nil {
		return innerErr
	}
	cmErr = fmt.Errorf("delete manifest ConfigMap: %w", cmErr)
	// Missing inner data must not turn a failed manifest delete into
	// ErrNotFound: callers stop retrying on ErrNotFound, and the stale
	// manifest would stay behind.
	if errors.Is(innerErr, ErrNotFound) {
		return cmErr
	}
	return errors.Join(cmErr, innerErr)
}

// Mount delegates to the inner Backend.
func (c *ConfigMapBackend) Mount(ctx context.Context, hash string, vol VolumeMeta) (PodMount, error) {
	return c.inner.Mount(ctx, hash, vol)
}

// RecordManifest stores a capture record without data: the capture's bytes
// live elsewhere (a CRIU checkpoint dir), and only the record has to be
// readable cluster-wide, so a restore can find it by hash.
func (c *ConfigMapBackend) RecordManifest(ctx context.Context, hash string, m Manifest) error {
	return c.writeManifestCM(ctx, hash, m, capturePublication(m))
}

// ManifestRecorder stores a capture record without data.
type ManifestRecorder interface {
	RecordManifest(ctx context.Context, hash string, m Manifest) error
}

func (c *ConfigMapBackend) writeManifestCM(ctx context.Context, hash string, m Manifest, pub publication) error {
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	labels := map[string]string{
		CMLabelKind:      CMLabelKindCapture,
		CMLabelShortHash: ShortHash(hash),
	}
	for k, v := range SourceIdentityLabels(m) {
		labels[k] = v
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      CMNameFor(hash),
			Namespace: c.namespace,
			Labels:    labels,
			Annotations: map[string]string{
				CMAnnotationHash: hash,
			},
		},
		Data: map[string]string{CMDataKey: string(data)},
	}
	_, err = c.client.CoreV1().ConfigMaps(c.namespace).Create(ctx, cm, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		// Update in place — captures are content-addressed, so an
		// existing CM with the same hash should hold equivalent data.
		// Update covers the case where CapturedOnNodes grows (a second
		// node also cached the same hash).
		existing, getErr := c.client.CoreV1().ConfigMaps(c.namespace).Get(ctx, CMNameFor(hash), metav1.GetOptions{})
		if getErr != nil {
			return fmt.Errorf("get existing cm: %w", getErr)
		}
		requested := IsReplicaRequest(existing)
		mergeErr := c.mergeManifestCM(ctx, existing, hash, m, pub)
		if requested && !pub.native && (apierrors.IsConflict(mergeErr) || apierrors.IsNotFound(mergeErr)) {
			return errors.Join(errReplicaRequestConflict, mergeErr)
		}
		return mergeErr
	}
	return err
}

var errReplicaRequestConflict = errors.New("capture conflicts with a pinned replica request")

// A claim renewal can race a native capture. Retry only that request,
// never a replacement, a completed registration or an importer's write.
func (c *ConfigMapBackend) mergeManifestCM(ctx context.Context, existing *corev1.ConfigMap, hash string, m Manifest, pub publication) error {
	if pub.native && IsReplicaRequest(existing) {
		for range 2 {
			err := c.updateManifestCM(ctx, existing.DeepCopy(), hash, m, pub)
			if !apierrors.IsConflict(err) {
				return err
			}
			next, readErr := c.client.CoreV1().ConfigMaps(c.namespace).Get(ctx, existing.Name, metav1.GetOptions{})
			if readErr != nil || !IsReplicaRequest(next) || next.UID != existing.UID || !maps.Equal(next.Data, existing.Data) {
				return errors.Join(err, readErr)
			}
			existing = next
		}
	}
	return c.updateManifestCM(ctx, existing, hash, m, pub)
}

// Merge the holders on the exact resourceVersion we read.
func (c *ConfigMapBackend) updateManifestCM(ctx context.Context, existing *corev1.ConfigMap, hash string, m Manifest, pub publication) error {
	if existing.Annotations[CMAnnotationHash] != hash || existing.Annotations[CMRetiring] != "" || existing.DeletionTimestamp != nil {
		return errors.New("capture is retiring or belongs to another hash")
	}
	var old Manifest
	switch {
	case IsReplicaRequest(existing):
		// A request is not a registration. A local capture has its own
		// provenance, independent of a possibly stale import destination.
		if m.Hash != hash || (!pub.native && (pub.generation != existing.Data["generation"] ||
			m.SourcePodMeta[SourceNamespaceMetaKey] != existing.Data["namespace"] ||
			m.SourcePodMeta[SourceNamespaceUIDMetaKey] != existing.Data["namespaceUID"])) {
			return errReplicaRequestConflict
		}
		delete(existing.Labels, CMLabelReplicaExhausted)
		delete(existing.Annotations, CMReplicaOwner)
		delete(existing.Annotations, CMReplicaAttempts)
		delete(existing.Annotations, CMReplicaFailure)
		delete(existing.Annotations, CMPeerNodes)
		old = m
	case existing.Annotations[cmReplicaReservation] != "":
		if m.Hash != hash || !ReplicaReservationAllows(existing, m) {
			return errors.New("conflicting replica reservation")
		}
		delete(existing.Annotations, cmReplicaReservation)
		old = m
	case json.Unmarshal([]byte(existing.Data[CMDataKey]), &old) != nil || old.Hash != hash:
		return errors.New("invalid existing capture manifest")
	}
	// CRIU records track successive checkpoint directories. A filesystem
	// registration instead describes the exact generation to retire.
	if (old.CaptureMethod != "criu" || m.CaptureMethod != "criu") && !SameFilesystemCapture(old, m) {
		return errors.New("conflicting filesystem capture generation")
	}
	m.CapturedOnNodes = mergeNodeLists(old.CapturedOnNodes, m.CapturedOnNodes)
	newData, _ := json.Marshal(m)
	existing.Data = map[string]string{CMDataKey: string(newData)}
	if existing.Labels == nil {
		existing.Labels = map[string]string{}
	}
	existing.Labels[CMLabelKind] = CMLabelKindCapture
	existing.Labels[CMLabelShortHash] = ShortHash(hash)
	for k, v := range SourceIdentityLabels(m) {
		existing.Labels[k] = v
	}
	if existing.Annotations == nil {
		existing.Annotations = map[string]string{}
	}
	existing.Annotations[CMAnnotationHash] = hash
	_, err := c.client.CoreV1().ConfigMaps(c.namespace).Update(ctx, existing, metav1.UpdateOptions{})
	return err
}

func (c *ConfigMapBackend) readManifestCM(ctx context.Context, hash string) (Manifest, error) {
	cm, err := c.client.CoreV1().ConfigMaps(c.namespace).Get(ctx, CMNameFor(hash), metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return Manifest{}, ErrNotFound
		}
		return Manifest{}, err
	}
	return decodeManifestCM(cm, hash)
}

func decodeManifestCM(cm *corev1.ConfigMap, hash string) (Manifest, error) {
	if cm.Annotations[CMRetiring] != "" || cm.DeletionTimestamp != nil {
		return Manifest{}, errRetiring
	}
	raw, ok := cm.Data[CMDataKey]
	if !ok || raw == "" {
		return Manifest{}, ErrNotFound
	}
	var m Manifest
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		return Manifest{}, fmt.Errorf("decode manifest from CM: %w", err)
	}
	if m.Hash != hash || cm.Annotations[CMAnnotationHash] != hash {
		return Manifest{}, errors.New("manifest hash mismatch")
	}
	return m, nil
}

func (c *ConfigMapBackend) deleteManifestCM(ctx context.Context, hash string) error {
	err := c.client.CoreV1().ConfigMaps(c.namespace).Delete(ctx, CMNameFor(hash), metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return ErrNotFound
	}
	return err
}

// mergeNodeLists returns the union of a and b in order: a's entries
// first, then b's entries that aren't already present. Stable across
// callers so manifest diffs are minimal.
func mergeNodeLists(a, b []string) []string {
	seen := make(map[string]struct{}, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for _, n := range a {
		if _, ok := seen[n]; ok || n == "" {
			continue
		}
		seen[n] = struct{}{}
		out = append(out, n)
	}
	for _, n := range b {
		if _, ok := seen[n]; ok || n == "" {
			continue
		}
		seen[n] = struct{}{}
		out = append(out, n)
	}
	return out
}
