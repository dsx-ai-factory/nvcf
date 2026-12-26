// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package service

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/internal/atomicfile"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/journal"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/telemetry"
)

// releaseRequestDir holds release requests under the state directory. The
// journal never reads it.
const releaseRequestDir = "release-requests"

// releaseBatchID is the journal's batch id form.
var releaseBatchID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// releaseRequest is one operator request, written by RequestRelease and
// applied by the running uploader.
type releaseRequest struct {
	V       int      `json:"v"`
	All     bool     `json:"all,omitempty"`
	Batches []string `json:"batches,omitempty"`
}

// RequestRelease asks the uploader that owns stateDir to release stranded
// batches for one more send each: the batches named by their whole ids, or
// every stranded batch when all is set. It writes a request file and
// returns its name; the running uploader applies it at its next poll and
// removes it. It takes no lock, so it runs beside the uploader, for example
// through kubectl exec. Each release may land the batch's records twice and
// is counted in submits_ambiguous.
func RequestRelease(stateDir string, all bool, batchIDs []string) (string, error) {
	if all == (len(batchIDs) > 0) {
		return "", errors.New("name stranded batches by their whole ids, or ask for all of them, not both")
	}
	for _, id := range batchIDs {
		if !releaseBatchID.MatchString(id) {
			return "", fmt.Errorf("%q is not a batch id", id)
		}
	}
	dir := filepath.Join(stateDir, releaseRequestDir)
	if err := atomicfile.MkdirDurable(dir, atomicfile.SyncDir); err != nil {
		return "", fmt.Errorf("create the release request directory: %w", err)
	}
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return "", fmt.Errorf("name the release request: %w", err)
	}
	// The time orders requests; the random suffix keeps two requests in
	// the same second apart.
	name := fmt.Sprintf("release-%s-%s.json", time.Now().UTC().Format("20060102T150405Z"), hex.EncodeToString(suffix[:]))
	if err := writeReleaseRequest(filepath.Join(dir, name), releaseRequest{V: 1, All: all, Batches: batchIDs}); err != nil {
		return "", err
	}
	return name, nil
}

// writeReleaseRequest publishes req at path in one atomic rename, so a
// reader never sees part of a request.
func writeReleaseRequest(path string, req releaseRequest) error {
	data, err := json.Marshal(req)
	if err != nil {
		return err
	}
	file, err := atomicfile.Create(filepath.Dir(path), "release-*.tmp")
	if err != nil {
		return fmt.Errorf("write the release request: %w", err)
	}
	if _, err := file.Write(data); err != nil {
		return errors.Join(fmt.Errorf("write the release request: %w", err), file.Discard())
	}
	if err := file.Publish(path); err != nil {
		return fmt.Errorf("publish the release request: %w", err)
	}
	return nil
}

// applyReleaseRequests applies every release request in the state
// directory, oldest first. A request is removed once applied, or when its
// contents are invalid. One that cannot be read, or whose release the
// journal could not record, is kept and applied again at the next poll,
// which is safe because a batch that is no longer stranded is left as it
// is.
func (u *Uploader) applyReleaseRequests() {
	dir := filepath.Join(u.cfg.StateDir, releaseRequestDir)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			slog.Warn("read release requests", "error", atomicfile.Pathless(err))
		}
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".json") {
			continue
		}
		path := filepath.Join(dir, name)
		if !u.applyReleaseRequest(name, path) {
			continue
		}
		u.point(PointStrandedReleased)
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			slog.Warn("remove an applied release request", "request", name, "error", atomicfile.Pathless(err))
		}
	}
}

// applyReleaseRequest applies one request and reports whether it is done.
func (u *Uploader) applyReleaseRequest(name, path string) bool {
	var req releaseRequest
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return true
	}
	if err != nil {
		// A read can fail for a while, such as on an I/O error, so the
		// request is kept and read again at the next poll.
		slog.Warn("read a release request; it is read again at the next poll", "request", name, "error", atomicfile.Pathless(err))
		return false
	}
	err = json.Unmarshal(data, &req)
	// A request the uploader fixed to no batches has neither all nor ids;
	// RequestRelease never writes one.
	if err == nil && (req.V != 1 || (req.All && len(req.Batches) > 0)) {
		err = errors.New("unsupported request")
	}
	if err != nil {
		slog.Warn("release request unreadable; it is removed", "request", name, "error", atomicfile.Pathless(err))
		return true
	}
	ids := req.Batches
	if req.All {
		ids = nil
		for _, b := range u.store.Batches() {
			if b.State == journal.StateStranded && b.Backend == u.name {
				ids = append(ids, b.ID)
			}
		}
		// The request is fixed to these batches, possibly none, before any
		// is released, so applying it again, after a crash or a failed
		// release or removal, never reaches a batch stranded later, such
		// as the replacement of one released here.
		if err := writeReleaseRequest(path, releaseRequest{V: 1, Batches: ids}); err != nil {
			if _, statErr := os.Stat(path); statErr != nil {
				// A sync failed after the rename, and the publish removed
				// the request. Nothing was released.
				slog.Warn("release request lost while fixing it to the stranded batches; nothing was released; run the command again", "request", name, "error", atomicfile.Pathless(err))
				return false
			}
			slog.Warn("fix a release request to the stranded batches; it is applied again at the next poll", "request", name, "error", atomicfile.Pathless(err))
			return false
		}
		u.point(PointReleaseResolved)
	}
	done := true
	released := 0
	for _, id := range slices.Compact(slices.Sorted(slices.Values(ids))) {
		before, _ := u.store.Batch(id)
		err := u.store.ReleaseStranded(id)
		if after, ok := u.store.Batch(id); err != nil && ok && before.State == journal.StateStranded && after.State == journal.StateReleased {
			// The release is recorded and only a member record failed;
			// the next round settles it, as for an automatic resend.
			slog.Warn("settle the members of a released batch", "batch", id, "error", safeError(err))
			err = nil
		}
		switch {
		case err == nil:
			released++
			u.metrics.Add(telemetry.SubmitsAmbiguous, 1, nil)
			b, _ := u.store.Batch(id)
			slog.Warn("stranded batch released by an operator; its work is sent again once, alone per segment, and may land twice", "batch", id, "segments", len(b.Members))
		case errors.Is(err, journal.ErrNotFound), errors.Is(err, journal.ErrInvalidTransition):
			slog.Warn("release request names a batch that is not stranded; it is left as it is", "batch", id)
		default:
			// The release may be partly recorded; the request is kept and
			// applied again at the next poll.
			done = false
			slog.Warn("release a stranded batch", "batch", id, "error", safeError(err))
		}
	}
	slog.Info("release request applied", "request", name, "released", released, "complete", done)
	return done
}
