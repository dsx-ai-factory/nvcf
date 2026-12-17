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
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/tracing"
)

type peerCaptureGeneration struct {
	cm       *corev1.ConfigMap
	manifest checkpointstore.Manifest
}

func (a *Agent) readPeerCapture(ctx context.Context, hash string) (peerCaptureGeneration, error) {
	var g peerCaptureGeneration
	ns := a.config.RootfsCapture.CMNamespace
	cm, err := a.kubeClient.CoreV1().ConfigMaps(ns).Get(ctx, checkpointstore.CMNameFor(hash), metav1.GetOptions{})
	if err != nil {
		return g, fmt.Errorf("read capture registration: %w", err)
	}
	if cm.UID == "" || cm.ResourceVersion == "" || cm.DeletionTimestamp != nil || cm.Annotations[checkpointstore.CMRetiring] != "" ||
		cm.Annotations[checkpointstore.CMAnnotationHash] != hash || json.Unmarshal([]byte(cm.Data[checkpointstore.CMDataKey]), &g.manifest) != nil ||
		g.manifest.Hash != hash || g.manifest.CapturedAt.IsZero() || (g.manifest.CaptureMethod != "rootfs" && g.manifest.CaptureMethod != "cachedir") {
		return g, errors.New("missing or retiring filesystem capture generation")
	}
	g.cm = cm
	return g, nil
}

// A workload hash can be captured again. An earlier peer copy with the
// same directory name must never satisfy a request for the new capture.
func (g peerCaptureGeneration) checkTree(dir string) error {
	if fi, err := os.Lstat(dir); err != nil || !fi.IsDir() {
		return errors.New("missing capture directory")
	}
	if fi, err := os.Lstat(filepath.Join(dir, "tree")); err != nil || !fi.IsDir() {
		return errors.New("missing capture tree")
	}
	data, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return err
	}
	var m checkpointstore.Manifest
	if json.Unmarshal(data, &m) != nil || !checkpointstore.SameFilesystemCapture(g.manifest, m) {
		return errors.New("local capture generation mismatch")
	}
	return nil
}

// Register before the rename while captureFetchMu excludes retirement on
// this node. An update racing the retirement fence must retry against the
// current ConfigMap. Peer holders do not change pod scheduling affinity.
func (a *Agent) registerPeerCopy(ctx context.Context, g peerCaptureGeneration) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current, err := a.readPeerCapture(ctx, g.manifest.Hash)
		if err != nil {
			return err
		}
		if current.cm.UID != g.cm.UID || !checkpointstore.SameFilesystemCapture(g.manifest, current.manifest) {
			return errors.New("capture generation changed during download")
		}
		node := a.config.NodeName
		if slices.Contains(checkpointstore.CaptureHolders(current.cm, current.manifest), node) {
			return nil
		}
		n, err := a.kubeClient.CoreV1().Nodes().Get(ctx, node, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("verify local capture holder: %w", err)
		}
		if n.Name != node || n.DeletionTimestamp != nil || strings.Contains(node, ",") {
			return errors.New("invalid local capture holder")
		}
		cm := current.cm
		if others := cm.Annotations[checkpointstore.CMPeerNodes]; others != "" {
			node = others + "," + node
		}
		cm.Annotations[checkpointstore.CMPeerNodes] = node
		_, err = a.kubeClient.CoreV1().ConfigMaps(cm.Namespace).Update(ctx, cm, metav1.UpdateOptions{})
		return err
	})
}

// EnsureCaptureLocal returns a registered local copy of the live filesystem
// capture, fetching it from a verified peer when necessary.
func (a *Agent) EnsureCaptureLocal(ctx context.Context, hash string) error {
	ctx, span := tracing.Tracer().Start(ctx, "capture.ensure_local")
	defer span.End()
	span.SetAttributes(attribute.String("nvsnap.hash", hash))
	if !checkpointstore.IsHash(hash) {
		return errors.New("EnsureCaptureLocal: hash required")
	}
	cacheRoot := a.config.RootfsCapture.CacheDir
	if cacheRoot == "" {
		return errors.New("EnsureCaptureLocal: --rootfs-capture not enabled (CacheDir empty)")
	}
	if a.kubeClient == nil || a.config.RootfsCapture.CMNamespace == "" || a.config.NodeName == "" {
		return errors.New("EnsureCaptureLocal: missing Kubernetes client or agent identity")
	}

	a.captureFetchMu.RLock()
	defer a.captureFetchMu.RUnlock()
	localDir := filepath.Join(cacheRoot, hash)

	g, err := a.readPeerCapture(ctx, hash)
	if err != nil {
		return err
	}
	if _, statErr := os.Lstat(localDir); statErr == nil {
		if checkErr := g.checkTree(localDir); checkErr != nil {
			return checkErr
		}
		if slices.Contains(checkpointstore.CaptureHolders(g.cm, g.manifest), a.config.NodeName) {
			return nil
		}
		return a.registerPeerCopy(ctx, g)
	} else if !os.IsNotExist(statErr) {
		return statErr
	}
	peers := checkpointstore.CaptureHolders(g.cm, g.manifest)
	log := a.log.WithFields(map[string]interface{}{
		"hash":     checkpointstore.ShortHash(hash),
		"peers":    peers,
		"self":     a.config.NodeName,
		"localDir": localDir,
	})
	log.Info("EnsureCaptureLocal: cascade starting")

	// Tier 2: try each peer node in order. Skip ourselves — we already
	// checked Tier 1 above. Resolve node IP via the K8s API.
	for _, peerNode := range peers {
		if peerNode == a.config.NodeName {
			continue
		}
		peerURL, lookupErr := a.peerAgentURL(ctx, peerNode)
		if lookupErr != nil {
			log.WithError(lookupErr).WithField("peer", peerNode).
				Warn("EnsureCaptureLocal: peer URL lookup failed; trying next")
			continue
		}
		peerLog := log.WithFields(map[string]interface{}{
			"peer_node": peerNode,
			"peer_url":  peerURL,
		})
		peerLog.Info("EnsureCaptureLocal: trying peer")
		start := time.Now()
		if fetchErr := a.fetchCaptureFromPeer(ctx, peerURL, g, localDir); fetchErr != nil {
			peerLog.WithError(fetchErr).Warn("EnsureCaptureLocal: peer fetch failed; trying next")
			continue
		}
		peerLog.WithField("elapsed", time.Since(start).String()).
			Info("EnsureCaptureLocal: peer fetch complete")
		return nil
	}

	return fmt.Errorf("all %d peers failed for capture %s",
		len(peers), checkpointstore.ShortHash(hash))
}

// fetchCaptureFromPeer pulls every file under <cacheRoot>/<hash>/ on
// one peer agent. Two-step: GET /manifest, then parallel
// /file?path=<rel> for each entry. Mirrors fetchFromPeer (CRIU) but
// scoped to the rootfs cache URL space.
func (a *Agent) fetchCaptureFromPeer(ctx context.Context, peerURL string, g peerCaptureGeneration, destDir string) error {
	hash := g.manifest.Hash
	manifestURL := fmt.Sprintf("%s/v1/captures/%s/manifest", peerURL, url.PathEscape(hash))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, manifestURL, http.NoBody)
	if err != nil {
		return err
	}
	resp, err := peerHTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("manifest GET: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("manifest GET %d: %s", resp.StatusCode, body)
	}
	var m peerManifest
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		return fmt.Errorf("decode manifest: %w", err)
	}

	// Never share a stage or delete the destination on failure. Concurrent
	// requests (including in the same agent) can publish while we download.
	if len(m.Files) == 0 {
		return errors.New("empty peer capture")
	}
	if mkErr := os.MkdirAll(filepath.Dir(destDir), 0o755); mkErr != nil {
		return mkErr
	}
	tmpDir, err := os.MkdirTemp(filepath.Dir(destDir), filepath.Base(destDir)+".tmp.*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	type fetchTask struct {
		path string
		size int64
	}
	tasks := make(chan fetchTask, len(m.Files))
	for _, f := range m.Files {
		if !fs.ValidPath(f.Path) || (f.Path != "manifest.json" && !strings.HasPrefix(f.Path, "tree/")) || f.Size < 0 {
			return fmt.Errorf("invalid peer capture entry %q", f.Path)
		}
		tasks <- fetchTask{path: f.Path, size: f.Size}
	}
	close(tasks)

	errCh := make(chan error, peerFetchConcurrency)
	var wg sync.WaitGroup
	for i := 0; i < peerFetchConcurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range tasks {
				if err := a.fetchOneCaptureFile(ctx, peerURL, hash, t.path, t.size, tmpDir); err != nil {
					errCh <- fmt.Errorf("file %q: %w", t.path, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		return e // first error wins
	}

	// Atomic promote: rename tmp dir into the final hash dir.
	if err := os.Chmod(tmpDir, 0o755); err != nil {
		return err
	}
	if err := g.checkTree(tmpDir); err != nil {
		return err
	}
	if err := a.registerPeerCopy(ctx, g); err != nil {
		return err
	}
	if err := os.Rename(tmpDir, destDir); err != nil {
		if st, statErr := os.Lstat(destDir); statErr == nil && st.IsDir() {
			return g.checkTree(destDir)
		}
		return fmt.Errorf("promote %s -> %s: %w", tmpDir, destDir, err)
	}
	return nil
}

// fetchOneCaptureFile downloads a single file from
// <peerURL>/v1/captures/<hash>/file?path=<rel> into destDir/<rel>.
// Per-file timeout matches fetchOneFile (CRIU) so a slow file failover
// finishes within a single peer round.
func (a *Agent) fetchOneCaptureFile(ctx context.Context, peerURL, hash, relPath string, expectedSize int64, destDir string) error {
	fileURL := fmt.Sprintf("%s/v1/captures/%s/file?path=%s",
		peerURL, url.PathEscape(hash), url.QueryEscape(relPath))
	fileCtx, cancel := context.WithTimeout(ctx, peerFetchTimeout(expectedSize))
	defer cancel()
	req, err := http.NewRequestWithContext(fileCtx, http.MethodGet, fileURL, http.NoBody)
	if err != nil {
		return err
	}
	resp, err := peerHTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("GET: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return fmt.Errorf("status %d: %s", resp.StatusCode, body)
	}

	dst := filepath.Join(destDir, filepath.FromSlash(relPath))
	if mkErr := os.MkdirAll(filepath.Dir(dst), 0o755); mkErr != nil {
		return mkErr
	}
	// The stage is private. A ".part" suffix could collide with a second
	// legitimate path in the same manifest.
	f, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	n, err := io.Copy(f, io.LimitReader(resp.Body, expectedSize+1))
	if err != nil {
		return fmt.Errorf("io.Copy: %w", err)
	}
	if n != expectedSize {
		return fmt.Errorf("size mismatch: got %d, expected %d", n, expectedSize)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("fsync: %w", err)
	}
	if err := f.Close(); err != nil {
		return err
	}
	return nil
}

// peerAgentURL resolves the ready agent on the selected node.
func (a *Agent) peerAgentURL(ctx context.Context, nodeName string) (string, error) {
	return a.peerResolver().BaseURL(ctx, nodeName)
}
