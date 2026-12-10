// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Retiring group records. The checkpoint reaper (checkpoint_reaper.go)
// removes a checkpoint, its L2 copy and its catalog row once no usable
// record names it, but nothing removed a record: a complete capture of a
// configuration nobody runs any more held its checkpoints (a TB and more
// per node for a large model) for good, and a failed or abandoned record
// that had used its capture attempts kept its configuration cold for
// good. Two rules now retire records; the reaper then reclaims what they
// named, on every node.
//
//   - Idle: a record in a final state (complete, failed, restore or
//     gpushare failed, or a verification abandoned with its namespace)
//     with no capture, verification or restore for idleRecordAge is
//     deleted. A configuration that comes back starts cold once and is
//     captured again, with its attempts counted afresh.
//   - Disk: when a capture's preflight finds this node's checkpoint
//     filesystem too small for it, the node notes the free space the
//     capture needs (noteCaptureShortfall: the kept-free reserve plus the
//     capture's whole estimate). Each sweep wants that much free, less
//     what is free now and what the reaper is about to remove (so records
//     the idle pass or an earlier sweep retired count), and retires the
//     complete records with checkpoints on this node least recently used
//     first until their checkpoints here cover the rest. A record used
//     within pressureRecordMinIdle, or one a pod on this node restores
//     from, is kept. The capture the preflight refused is not
//     tried again (its instance serves cold); the next one has the room.
//     A low filesystem alone retires nothing: what fills it may not be
//     checkpoints (images, say), and retiring captures for it would free
//     nothing a capture needs while no capture of the node restored.
//
// A configuration's identity pool is one unit (recordUnits): idle only
// when every slot is, retired whole.
//
// A delete names the record's resourceVersion, so a record a restore or a
// capture updated since it was read is kept. A restore already admitted
// from a retired record still runs: its checkpoint is in use on its node,
// which the reaper never removes.

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/metrics"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

const (
	// idleRecordAge is how long a record in a final state is kept with no
	// capture, verification or restore: past a week a configuration is
	// taken as gone, and one that comes back costs one cold start.
	idleRecordAge = 7 * 24 * time.Hour
	// pressureRecordMinIdle is how recently used a record must not be to
	// be retired for disk: a configuration scaling now keeps its capture.
	pressureRecordMinIdle = time.Hour
	// diskWantedFile, in the checkpoint directory, holds the free space a
	// capture refused on this node needed ("<bytes> <unix seconds>"). A dot
	// file, which the reaper's scan skips.
	diskWantedFile = ".disk-wanted"
	// diskWantedTTL is how long a noted need is acted on.
	diskWantedTTL = time.Hour
)

// Reasons a record is retired, for nvsnap_records_retired_total.
const (
	retireIdle = "idle"
	retireDisk = "disk"
)

// recordFinal reports a group record no capture or verification is under
// way for, that only a new capture changes.
func recordFinal(d map[string]string) bool {
	switch d["state"] {
	case criuGroupStateComplete, criuGroupStateFailed, criuGroupStateRestoreFailed, criuGroupStateGPUShareFailed, criuGroupStateAbandoned:
		return true
	}
	return false
}

// recordLastUse is when record r was last captured, verified, restored or
// given up on; its creation when it names no time. Zero when nothing
// tells: such a record is never taken as idle.
func recordLastUse(r *corev1.ConfigMap) time.Time {
	last := r.CreationTimestamp.Time
	later := func(s string) {
		if t, err := time.Parse(time.RFC3339, s); err == nil && t.After(last) {
			last = t
		}
	}
	for _, k := range []string{"startedAt", "verifiedAt", groupAbandonedKey} {
		later(r.Data[k])
	}
	for _, e := range strings.Fields(r.Data[groupRestoresKey]) {
		at, _, _ := strings.Cut(e, "=")
		later(at)
	}
	return last
}

// retireRecord deletes record r unless it changed since it was read.
func (a *Agent) retireRecord(ctx context.Context, r *corev1.ConfigMap, reason string, fields map[string]any) bool {
	rv := r.ResourceVersion
	err := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace()).Delete(ctx, r.Name,
		metav1.DeleteOptions{Preconditions: &metav1.Preconditions{ResourceVersion: &rv}})
	if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
		return false // another agent retired it, or it was used since
	}
	log := a.log.WithField("record", r.Name).WithField("reason", reason).WithField("state", r.Data["state"]).
		WithField("lastUse", recordLastUse(r).UTC().Format(time.RFC3339))
	for k, v := range fields {
		log = log.WithField(k, v)
	}
	if err != nil {
		log.WithError(err).Warn("record retirement: cannot delete the record; trying on the next sweep")
		return false
	}
	metrics.CountRecordRetired(reason)
	log.Info("record retirement: retired the record; the reaper reclaims the checkpoints it named")
	return true
}

// recordUnit is the records retired together: a configuration's record,
// with its identity pool's slots (identity_pool.go) when it has them,
// highest slot first and the configuration's own record last. A pool's
// lookups stop at its first missing slot, so a pool is retired whole and
// from the top: one that is only partly retired never has a gap below a
// slot it keeps.
type recordUnit []*corev1.ConfigMap

// recordUnits groups the group records in records by configuration.
func recordUnits(records []corev1.ConfigMap) []recordUnit {
	type member struct {
		r    *corev1.ConfigMap
		slot int
	}
	byBase := map[string][]member{}
	for i := range records {
		r := &records[i]
		key, ok := strings.CutPrefix(r.Name, criuGroupConfigMapPrefix)
		if !ok {
			continue
		}
		base, slot := key, 0
		if i := strings.LastIndex(key, "-s"); i > 0 {
			if k, ok := poolSlotOf(key[:i], key); ok {
				base, slot = key[:i], k
			}
		}
		byBase[base] = append(byBase[base], member{r, slot})
	}
	bases := make([]string, 0, len(byBase))
	for b := range byBase {
		bases = append(bases, b)
	}
	sort.Strings(bases)
	out := make([]recordUnit, 0, len(bases))
	for _, b := range bases {
		ms := byBase[b]
		sort.Slice(ms, func(i, j int) bool { return ms[i].slot > ms[j].slot })
		u := make(recordUnit, len(ms))
		for i, m := range ms {
			u[i] = m.r
		}
		out = append(out, u)
	}
	return out
}

// lastUse is the latest use of any record of u; zero when one's is unknown.
func (u recordUnit) lastUse() time.Time {
	var last time.Time
	for _, r := range u {
		t := recordLastUse(r)
		if t.IsZero() {
			return time.Time{}
		}
		if t.After(last) {
			last = t
		}
	}
	return last
}

// retire deletes u's records in order, stopping at the first it cannot:
// what is left has no gap. It reports how many it retired.
func (a *Agent) retireUnit(ctx context.Context, u recordUnit, reason string, fields map[string]any) int {
	n := 0
	for _, r := range u {
		if !a.retireRecord(ctx, r, reason, fields) {
			break
		}
		n++
	}
	return n
}

// retireIdleRecords deletes the configurations whose records are all in a
// final state and unused for idleRecordAge.
func (a *Agent) retireIdleRecords(ctx context.Context, records []corev1.ConfigMap, now time.Time) {
	for _, u := range recordUnits(records) {
		final := true
		for _, r := range u {
			final = final && recordFinal(r.Data)
		}
		last := u.lastUse()
		if !final || last.IsZero() || now.Sub(last) < idleRecordAge {
			continue
		}
		a.retireUnit(ctx, u, retireIdle, nil)
	}
}

// noteCaptureShortfall notes, from a capture's own preflight findings on
// this node, the free space its refused member needed: the kept-free
// reserve plus the member's whole estimate. A larger need noted within
// diskWantedTTL is kept.
func (a *Agent) noteCaptureShortfall(findings []PreflightFinding, now time.Time) {
	keep := a.config.CaptureDiskKeepPercent
	if keep <= 0 || keep >= 100 {
		return
	}
	var need int64
	for _, f := range findings {
		if f.Check == diskCheck && f.Severity == preflightBlock && f.Node == a.config.NodeName && f.DiskBytes > f.DiskRoom {
			need = max(need, f.DiskBytes)
		}
	}
	if need == 0 {
		return
	}
	_, total, err := diskSpace(a.config.CheckpointDir)
	if err != nil {
		a.log.WithError(err).Warn("record retirement: cannot read the checkpoint filesystem; the capture's shortfall is not noted")
		return
	}
	a.noteDiskWanted(int64(total/100*uint64(keep))+need, now) //nolint:gosec // keep checked to be 1..99
}

// noteDiskWanted keeps the free space want for the next sweeps
// (retireForDisk), unless a larger want is still noted.
func (a *Agent) noteDiskWanted(want int64, now time.Time) {
	if want <= 0 || a.config.CheckpointDir == "" {
		return
	}
	a.diskNoteMu.Lock()
	defer a.diskNoteMu.Unlock()
	if a.diskWanted(now) >= want {
		return
	}
	diskNoteBetween()
	// Written whole, then renamed: a sweep never reads a partial note.
	p := filepath.Join(a.config.CheckpointDir, diskWantedFile)
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, []byte(fmt.Sprintf("%d %d\n", want, now.Unix())), 0o644); err != nil { //nolint:gosec // node-local note, no secret
		a.log.WithError(err).Warn("record retirement: cannot note the free space a capture needs")
		return
	}
	if err := os.Rename(tmp, p); err != nil {
		_ = os.Remove(tmp)
		a.log.WithError(err).Warn("record retirement: cannot note the free space a capture needs")
	}
}

// diskNoteBetween runs between a note's read and its write; a hook for
// tests.
var diskNoteBetween = func() {}

// clearDiskWanted removes note, the one a sweep read and found met, unless
// another has replaced it since: a later capture's need stays.
func (a *Agent) clearDiskWanted(note diskNote) {
	a.diskNoteMu.Lock()
	defer a.diskNoteMu.Unlock()
	if cur, ok := a.readDiskNote(); !ok || cur != note {
		return
	}
	_ = os.Remove(filepath.Join(a.config.CheckpointDir, diskWantedFile))
}

// diskNote is a noted need: the free space wanted and when (unix seconds).
type diskNote struct{ want, at int64 }

// readDiskNote returns the note as written, however old.
func (a *Agent) readDiskNote() (diskNote, bool) {
	b, err := os.ReadFile(filepath.Join(a.config.CheckpointDir, diskWantedFile))
	if err != nil {
		return diskNote{}, false
	}
	f := strings.Fields(string(b))
	if len(f) != 2 {
		return diskNote{}, false
	}
	n, err1 := strconv.ParseInt(f[0], 10, 64)
	at, err2 := strconv.ParseInt(f[1], 10, 64)
	if err1 != nil || err2 != nil {
		return diskNote{}, false
	}
	return diskNote{n, at}, true
}

// currentDiskNote returns the note noted within diskWantedTTL.
func (a *Agent) currentDiskNote(now time.Time) (diskNote, bool) {
	n, ok := a.readDiskNote()
	if !ok || now.Sub(time.Unix(n.at, 0)) > diskWantedTTL {
		return diskNote{}, false
	}
	return n, true
}

// diskWanted returns the free space noted within diskWantedTTL; 0 when none.
func (a *Agent) diskWanted(now time.Time) int64 {
	n, _ := a.currentDiskNote(now)
	return n.want
}

// dirBytes is the space the files under dir take on disk.
func dirBytes(dir string) int64 {
	var n int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil //nolint:nilerr // a file gone or unreadable counts as nothing
		}
		if fi, err := d.Info(); err == nil {
			if st, ok := fi.Sys().(*syscall.Stat_t); ok {
				n += st.Blocks * 512
			} else {
				n += fi.Size()
			}
		}
		return nil
	})
	return n
}

// retireForDisk frees this node's cold namespace captures first
// (freeNSColdCaptures), then retires the configurations with complete
// captures on this node, least recently used first, until the free space a capture noted
// (diskWanted) is covered by what is free, what the reaper is about to
// remove, and what their checkpoints hold here. It reports whether
// anything is to be freed, so the reaper reclaims at once.
func (a *Agent) retireForDisk(ctx context.Context, records []corev1.ConfigMap, pods []corev1.Pod, now time.Time) bool {
	note, ok := a.currentDiskNote(now)
	want := note.want
	if !ok || want <= 0 {
		return false
	}
	avail, _, err := diskSpace(a.config.CheckpointDir)
	if err != nil {
		a.log.WithError(err).Warn("record retirement: cannot read the checkpoint filesystem; retiring nothing for disk")
		return false
	}
	// What the reaper removes this sweep at the pressure age: records
	// retired by the idle pass or an earlier sweep, not yet reclaimed.
	var pending int64
	if dead, err := a.retirableCheckpoints(ctx, pods, now, pressureRetireAge); err == nil {
		for id := range dead {
			pending += dirBytes(filepath.Join(a.config.CheckpointDir, id))
		}
	}
	need := want - int64(avail) - pending //nolint:gosec // bounded by the filesystem size
	if need <= 0 {
		if int64(avail) >= want { //nolint:gosec // bounded by the filesystem size
			a.clearDiskWanted(note)
		}
		return pending > 0
	}
	// A cold namespace's compile-cache captures go first: a cold pod
	// recompiles without one, while a group record serves restores.
	freedNSCold := a.freeNSColdCaptures(ctx, records, pods, need)
	inUse := map[string]bool{}
	for i := range pods {
		if id := pods[i].Annotations[webhook.CRIURestoreAnnotation]; id != "" && pods[i].DeletionTimestamp == nil {
			inUse[id] = true
		}
	}
	type candidate struct {
		u     recordUnit
		last  time.Time
		bytes int64
		// each is what u's records, in retirement order, hold here.
		each []int64
	}
	var cands []candidate
	for _, u := range recordUnits(records) {
		last := u.lastUse()
		if last.IsZero() || now.Sub(last) < pressureRecordMinIdle {
			continue
		}
		var bytes int64
		each := make([]int64, len(u))
		eligible := true
		for i, r := range u {
			if !recordFinal(r.Data) {
				eligible = false // a capture or a verification of it is under way
				break
			}
			if r.Data["state"] != criuGroupStateComplete {
				continue // names nothing the reaper keeps
			}
			for k, id := range r.Data {
				if !strings.HasPrefix(k, "checkpoint.") || id == "" {
					continue
				}
				if inUse[id] {
					eligible = false
					break
				}
				dir := filepath.Join(a.config.CheckpointDir, id)
				if _, err := os.Stat(dir); err == nil {
					each[i] += dirBytes(dir)
				}
			}
			if !eligible {
				break
			}
			bytes += each[i]
		}
		if eligible && bytes > 0 {
			cands = append(cands, candidate{u, last, bytes, each})
		}
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].last.Before(cands[j].last) })
	freed := freedNSCold
	retired := freedNSCold > 0
	for _, c := range cands {
		if freed >= need {
			break
		}
		fields := map[string]any{"node": a.config.NodeName, "bytes": c.bytes, "needed": need}
		// A pool retired only in part frees what its retired slots held.
		n := a.retireUnit(ctx, c.u, retireDisk, fields)
		for _, b := range c.each[:n] {
			freed += b
		}
		retired = retired || n > 0
	}
	if freed < need {
		a.log.WithField("needed", need).WithField("freed", freed).WithField("node", a.config.NodeName).
			Warn("record retirement: the checkpoint disk is still short; no other capture on this node may be retired (in use, or used within the last hour)")
	}
	// The note stays until the space is free: the next sweep counts what
	// this one retired (pending) before it takes more.
	return retired || pending > 0
}

// freeNSColdCaptures removes, until need bytes are freed, this node's
// complete cold namespace cachedir captures (cachedirOwnerNSCold) that no
// pod here is seeded from, ready marker first. For a rank this node
// captured, the rank is cleared first, so its next pod captures again
// rather than be seeded from a node without the files. It returns the
// bytes freed.
func (a *Agent) freeNSColdCaptures(ctx context.Context, records []corev1.ConfigMap, pods []corev1.Pod, need int64) int64 {
	named := map[string]bool{}
	for i := range pods {
		if id := pods[i].Annotations[webhook.FallbackCaptureAnnotation]; id != "" && pods[i].DeletionTimestamp == nil {
			named[id] = true
		}
	}
	type capture struct {
		key, id, gen string
		rank         int
		mine         bool
	}
	var freed int64
	// The detached copies of a freeing interrupted before their removal.
	if left, err := filepath.Glob(filepath.Join(a.config.CheckpointDir, nsColdFreeingPrefix+"*")); err == nil {
		for _, d := range left {
			bytes := dirBytes(d)
			if os.RemoveAll(d) == nil {
				freed += bytes
			}
		}
	}
	var caps []capture
	for i := range records {
		r := &records[i]
		key, ok := strings.CutPrefix(r.Name, cachedirRecordPrefix)
		if !ok {
			continue
		}
		for k, v := range r.Data {
			n, ok := strings.CutPrefix(k, "rank.")
			rank, err := strconv.Atoi(n)
			if !ok || err != nil || v != cachedirComplete || r.Data[cachedirOwnerPrefix+n] != cachedirOwnerNSCold {
				continue
			}
			id := webhook.FallbackCaptureID(key, rank)
			if named[id] {
				continue
			}
			if _, err := os.Stat(filepath.Join(a.config.CheckpointDir, id)); err != nil {
				continue
			}
			caps = append(caps, capture{key, id, r.Data[cachedirGenPrefix+n], rank, r.Data["node."+n] == a.config.NodeName})
		}
	}
	sort.Slice(caps, func(i, j int) bool { return caps[i].id < caps[j].id })
	for _, c := range caps {
		if freed >= need {
			break
		}
		log := a.log.WithFields(logrus.Fields{"capture": c.id, "node": a.config.NodeName})
		// A rank this node captured is marked freeing first, in one
		// compare-and-swap from the generation listed: admission no
		// longer offers it, and no pod claims it until it is released (or
		// the freeing goes stale), so nothing writes its directory
		// meanwhile. Another node's rank (this frees a fetched copy) is
		// checked again under the capture's lock, which a claim on this
		// node also holds through its write.
		still := func() (bool, error) { return a.takeNSColdRank(ctx, c.key, c.rank, c.gen) }
		if c.mine {
			marked, err := a.markNSColdFreeing(ctx, c.key, c.rank, c.gen)
			if err != nil || !marked {
				if err != nil {
					log.WithError(err).Warn("record retirement: cannot mark the cold namespace rank freeing; keeping its capture")
				}
				continue // changed since the list: it may be being written
			}
			still = func() (bool, error) { return true, nil }
		}
		dir := filepath.Join(a.config.CheckpointDir, c.id)
		bytes := dirBytes(dir)
		gone := filepath.Join(a.config.CheckpointDir, nsColdFreeingPrefix+c.id)
		// Markers and directory go under the capture's lock: a pod's
		// readyCachedirGen cannot mark the copy in between and leave a
		// marker naming a removed capture.
		if crashed, err := a.detachNSColdCapture(c.id, dir, gone, still); crashed {
			return freed
		} else if errors.Is(err, errNSColdRankChanged) {
			continue // changed since the list: it may be being written
		} else if err != nil {
			log.WithError(err).Warn("record retirement: cannot detach a cold namespace cachedir capture")
			continue
		}
		if err := os.RemoveAll(gone); err != nil {
			log.WithError(err).Warn("record retirement: cannot remove a cold namespace cachedir capture")
			continue
		}
		if c.mine {
			if err := a.finishNSColdFreeing(ctx, c.key, c.rank); err != nil {
				log.WithError(err).Warn("record retirement: cannot release the freed cold namespace rank; the next pass does")
			}
		}
		freed += bytes
		log.WithField("bytes", bytes).Info("record retirement: freed a cold namespace cachedir capture for disk")
	}
	return freed
}

// nsColdFreeingCrash, when set, is asked after each step of freeing a
// cold namespace capture ("detached"); true stops there, as a crash
// would. For tests.
var nsColdFreeingCrash func(step string) bool

// errNSColdRankChanged: the rank no longer names the capture as listed.
var errNSColdRankChanged = errors.New("the cold namespace rank changed since the list")

// detachNSColdCapture removes capture id's ready markers and renames its
// directory to gone, under the capture's lock, when still reports the
// rank unchanged; crashed when the test hook stopped it after the detach.
func (a *Agent) detachNSColdCapture(id, dir, gone string, still func() (bool, error)) (crashed bool, err error) {
	if nsColdFreeingCrash != nil {
		nsColdFreeingCrash("locking")
	}
	defer lockCachedirCapture(id)()
	if ok, err := still(); err != nil {
		return false, err
	} else if !ok {
		return false, errNSColdRankChanged
	}
	if err := a.removeCachedirMarkers(id); err != nil {
		return false, err
	}
	_ = os.RemoveAll(gone)
	if err := os.Rename(dir, gone); err != nil {
		return false, err
	}
	return nsColdFreeingCrash != nil && nsColdFreeingCrash("detached"), nil
}

// recoverNSColdFreeing finishes, on this node, the freeings a crash
// interrupted: a rank of this node left freeing loses its capture and is
// released, so its next pod captures again; detached copies are removed.
// Every reaper pass runs it, the first at start-up.
func (a *Agent) recoverNSColdFreeing(ctx context.Context, records []corev1.ConfigMap) {
	for i := range records {
		r := &records[i]
		key, ok := strings.CutPrefix(r.Name, cachedirRecordPrefix)
		if !ok {
			continue
		}
		for k, v := range r.Data {
			n, ok := strings.CutPrefix(k, "rank.")
			rank, err := strconv.Atoi(n)
			if !ok || err != nil || v != cachedirFreeing || r.Data["node."+n] != a.config.NodeName {
				continue
			}
			id := webhook.FallbackCaptureID(key, rank)
			// Fenced first: the freeing is renewed in a compare-and-swap
			// from this node's freeing, so no claim can take the rank (a
			// claim waits for a stale freeing) while its files go. A rank
			// claimed since the list fails the swap and keeps its files.
			if ok, err := a.renewNSColdFreeing(ctx, key, rank); err != nil || !ok {
				if err != nil {
					a.log.WithError(err).WithField("capture", id).Warn("record retirement: cannot renew an interrupted freeing; trying on the next pass")
				}
				continue
			}
			if err := a.removeNSColdCapture(id); err != nil {
				a.log.WithError(err).WithField("capture", id).Warn("record retirement: cannot remove an interrupted freeing's capture")
				continue
			}
			if err := a.finishNSColdFreeing(ctx, key, rank); err != nil {
				a.log.WithError(err).WithField("capture", id).Warn("record retirement: cannot release an interrupted freeing's rank")
			}
		}
	}
	if left, err := filepath.Glob(filepath.Join(a.config.CheckpointDir, nsColdFreeingPrefix+"*")); err == nil {
		for _, d := range left {
			_ = os.RemoveAll(d)
		}
	}
}

// removeNSColdCapture removes capture id's ready markers and directory on
// this node, under the capture's lock.
func (a *Agent) removeNSColdCapture(id string) error {
	defer lockCachedirCapture(id)()
	if err := a.removeCachedirMarkers(id); err != nil {
		return err
	}
	return os.RemoveAll(filepath.Join(a.config.CheckpointDir, id))
}

// renewNSColdFreeing restarts rank ordinal's freeing clock when it is
// still this node's freeing; false when it is not (claimed since, or
// released).
func (a *Agent) renewNSColdFreeing(ctx context.Context, key string, ordinal int) (bool, error) {
	cms := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace())
	n := strconv.Itoa(ordinal)
	renewed := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		renewed = false
		rec, err := cms.Get(ctx, cachedirRecordName(key), metav1.GetOptions{})
		if err != nil {
			return err
		}
		if rec.Data["rank."+n] != cachedirFreeing || rec.Data["node."+n] != a.config.NodeName {
			return nil
		}
		rec.Data["freeingAt."+n] = time.Now().UTC().Format(time.RFC3339)
		if _, err := cms.Update(ctx, rec, metav1.UpdateOptions{}); err != nil {
			return err
		}
		renewed = true
		return nil
	})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	return renewed, err
}

// markNSColdFreeing marks rank ordinal of key's record freeing, when it is
// still the complete cold namespace capture this node made, of generation
// gen; false when it changed.
func (a *Agent) markNSColdFreeing(ctx context.Context, key string, ordinal int, gen string) (bool, error) {
	cms := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace())
	n := strconv.Itoa(ordinal)
	marked := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		marked = false
		rec, err := cms.Get(ctx, cachedirRecordName(key), metav1.GetOptions{})
		if err != nil {
			return err
		}
		if rec.Data["rank."+n] != cachedirComplete || rec.Data[cachedirGenPrefix+n] != gen ||
			rec.Data[cachedirOwnerPrefix+n] != cachedirOwnerNSCold || rec.Data["node."+n] != a.config.NodeName {
			return nil
		}
		rec.Data["rank."+n], rec.Data["freeingAt."+n] = cachedirFreeing, time.Now().UTC().Format(time.RFC3339)
		if _, err := cms.Update(ctx, rec, metav1.UpdateOptions{}); err != nil {
			return err
		}
		marked = true
		return nil
	})
	if apierrors.IsNotFound(err) {
		return true, nil // no record names it: free the copy
	}
	return marked, err
}

// finishNSColdFreeing releases rank ordinal of key's record when it is
// still this node's freeing: the rank's entries go, so its next pod
// captures again.
func (a *Agent) finishNSColdFreeing(ctx context.Context, key string, ordinal int) error {
	cms := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace())
	n := strconv.Itoa(ordinal)
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		rec, err := cms.Get(ctx, cachedirRecordName(key), metav1.GetOptions{})
		if err != nil {
			return err
		}
		if rec.Data["rank."+n] != cachedirFreeing || rec.Data["node."+n] != a.config.NodeName {
			return nil // taken over once stale
		}
		for _, k := range []string{"rank.", "node.", "startedAt.", "bytes.", "freeingAt.", cachedirOwnerPrefix, cachedirGenPrefix} {
			delete(rec.Data, k+n)
		}
		_, err = cms.Update(ctx, rec, metav1.UpdateOptions{})
		return err
	})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// nsColdFreeingPrefix names a cold namespace capture detached for removal
// (freeNSColdCaptures); a dot name, which no sweep takes for a capture.
const nsColdFreeingPrefix = ".freeing-"

// takeNSColdRank reports whether rank ordinal of key's cachedir record is
// still the complete cold namespace capture of generation gen, as listed,
// so this node's copy of it may be freed. A record that is gone names the
// capture no more.
func (a *Agent) takeNSColdRank(ctx context.Context, key string, ordinal int, gen string) (bool, error) {
	n := strconv.Itoa(ordinal)
	rec, err := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace()).Get(ctx, cachedirRecordName(key), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return rec.Data["rank."+n] == cachedirComplete && rec.Data[cachedirGenPrefix+n] == gen &&
		rec.Data[cachedirOwnerPrefix+n] == cachedirOwnerNSCold, nil
}
