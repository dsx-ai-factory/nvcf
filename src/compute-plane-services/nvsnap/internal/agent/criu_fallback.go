// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// A configuration CRIU cannot serve falls back to the caches
// (docs/design/CRIU-CAPTURE-FALLBACK.md §2.2, §2.6, §2.7):
//   - the webhook asks criuFallbackFor whether the configuration of a pod
//     it admits falls back, and for the cachedir capture of its rank;
//   - the agent marks a configuration whose pods do not start under the
//     gpushare library (considerGPUShareFailure);
//   - the agent on a fallback rank's node captures that rank's cachedir
//     into the checkpoint directory (considerFallbackCapture), and the
//     agent on the node of a pod seeded from a capture fetches it there
//     the way it fetches a checkpoint (considerFallbackFetch).

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/sirupsen/logrus"
	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/metrics"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/modelvolume"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/rootfsonly"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

const (
	// criuGroupStateGPUShareFailed is a configuration whose pods do not
	// start under the gpushare library. groupGPUShareFailureKey holds the
	// last failed start; groupGPUSharePreviousKey the state it replaced
	// ("" for a record the mark created); groupGPUShareClearedKey the
	// bundle under which the mark was cleared, because pods without the
	// library failed the same way.
	criuGroupStateGPUShareFailed = webhook.FallbackGPUShareFailed
	groupGPUShareFailureKey      = "gpushareFailure"
	groupGPUSharePreviousKey     = "gpusharePreviousState"
	groupGPUShareClearedKey      = "gpushareCleared"
	// groupReconfiguredKey is set on a failed record, when a pod of another
	// process configuration than a slot's was admitted, to when it was:
	// the configuration changed, and no pod of the record's falls back
	// until a capture replaces the record or a failure under the library
	// marks it again (criuFallbackFor, markFailedConfiguration).
	groupReconfiguredKey = "reconfiguredAt"
	// gpushareFailedStarts is how many failed starts of a GPU container,
	// its pod never Ready, mark the configuration.
	gpushareFailedStarts = 2

	// cachedirRecordPrefix names the record of a configuration's cachedir
	// captures, one entry set per rank: rank.<n> (capturing, complete),
	// node.<n>, startedAt.<n>, bytes.<n>.
	cachedirRecordPrefix = "nvsnap-cachedir-"
	cachedirCapturing    = "capturing"
	cachedirComplete     = "complete"
	// cachedirOversize is a rank whose capture would pass nsColdMaxBytes:
	// nothing is copied, and the rank is not tried again while the record
	// stays.
	cachedirOversize = "oversize"
	// cachedirOwnerPrefix names, on a cachedir record, who claimed a
	// rank (owner.<n>): cachedirOwnerNSCold for the cachedir of a GPU pod
	// namespace capture admitted cold, which no group record backs; none
	// for a v1 fallback. Per rank: ranks of one key may be captured under
	// either. The reaper keeps a record with a young cold namespace rank
	// for idleRecordAge (retirableCachedirCaptures).
	cachedirOwnerPrefix = "owner."
	// cachedirGenPrefix names a complete FallbackNSCold rank's generation
	// (gen.<n>), also in its manifest: a node's copy seeds a pod only when
	// it is the generation the record names, and the pod waits for that
	// generation's marker (webhook.FallbackReadyGenFile).
	cachedirGenPrefix = "gen."
	// cachedirFreeing is a rank whose node is removing its capture for
	// disk (freeNSColdCaptures): never offered, claimed only once stale.
	cachedirFreeing     = "freeing"
	cachedirOwnerNSCold = webhook.FallbackNSCold
	// cachedirCaptureStale is how long a rank may be capturing before
	// another pod of it may take it over.
	cachedirCaptureStale = 30 * time.Minute
	// cachedirManifestFile, beside the tree in a capture, lists what the
	// capture holds. It is written last: a capture is complete when it
	// is there and every file it lists has its size.
	cachedirManifestFile = webhook.FallbackManifestFile
)

// cachedirWarmup is how long a fallback pod serves before its cachedir is
// captured, and cachedirSettle how long its tree must stay unchanged. The
// engine's first requests finish its lazy compiles. cachedirPodsRoot is
// the kubelet's pod directory in the agent's view of the host, where a
// pod's emptyDirs are. Variables for tests.
var (
	cachedirWarmup   = 60 * time.Second
	cachedirSettle   = 20 * time.Second
	cachedirPodsRoot = "/host/var/lib/kubelet/pods"
	// nsColdMaxBytes bounds what one rank's FallbackNSCold capture may
	// write, checked before the claim and again while copying. Fixed, not
	// a setting: 16 GiB is a placeholder until the gate measures real
	// compile-cache sizes.
	nsColdMaxBytes int64 = 16 << 30
)

func cachedirRecordName(key string) string { return cachedirRecordPrefix + key }

// errCachedirOversize is a FallbackNSCold capture past nsColdMaxBytes.
var errCachedirOversize = errors.New("the cachedir is larger than a cold namespace's capture may be")

// cachedirLimits are what a capture leaves out and may write. The zero
// value is the v1 capture: the whole cachedir, with no cap.
type cachedirLimits struct {
	// nsCold is a FallbackNSCold capture: it holds the compile caches
	// only (nsColdAllowed), with every entry's owner and mode.
	nsCold bool
	// maxBytes caps the bytes copied; 0 for no cap.
	maxBytes int64
	// gen is a FallbackNSCold capture's generation, written in its
	// manifest.
	gen string
}

// nsColdAllowed are the subtrees of a cachedir, relative to its root, a
// FallbackNSCold capture holds: the compile caches the default template
// points a cold namespace pod at (webhook nsColdEnv:
// TORCHINDUCTOR_CACHE_DIR, TRITON_CACHE_DIR, VLLM_CACHE_ROOT,
// CUDA_CACHE_PATH). Nothing else: a capture seeds pods of other
// namespaces running the same function version, so dotfiles and
// credentials (.netrc, .ssh, the Hugging Face token), the model and the
// Hugging Face cache stay out. Such a pod keeps its own HOME, so the
// caches engines keep under HOME (DeepGEMM, FlashInfer) are not in the
// cachedir. A template that moves a cache elsewhere captures less, never
// more.
var nsColdAllowed = []string{
	"cache/torchinductor",
	"cache/.triton/cache",
	"cache/.cache/vllm",
	"cache/.nv/ComputeCache",
}

// nsColdAllows reports whether a cold namespace capture holds rel, a
// slash path relative to the cachedir: anything in an nsColdAllowed
// subtree, and, when dir, a directory on the way to one (the cachedir
// itself included), without its other contents.
func nsColdAllows(rel string, dir bool) bool {
	rel = path.Clean(rel)
	if rel == "." {
		return dir
	}
	for _, p := range nsColdAllowed {
		if rel == p || strings.HasPrefix(rel, p+"/") || (dir && strings.HasPrefix(p, rel+"/")) {
			return true
		}
	}
	return false
}

// cachedirLimitsFor are the limits of a capture of pod's rank: a
// FallbackNSCold pod's holds the compile caches only and is capped; v1's
// are none.
func cachedirLimitsFor(pod *corev1.Pod) cachedirLimits {
	if pod.Annotations[webhook.FallbackReasonAnnotation] != webhook.FallbackNSCold {
		return cachedirLimits{}
	}
	return cachedirLimits{nsCold: true, maxBytes: nsColdMaxBytes}
}

// cachedirRankCapture returns the complete cachedir capture of rank
// ordinal of the configuration whose group record key is key, and the
// bytes it recorded; "" when the rank has none. One read: the record.
func (a *Agent) cachedirRankCapture(ctx context.Context, key string, ordinal int) (id string, bytes int64, err error) {
	r, err := a.cachedirRank(ctx, key, ordinal)
	return r.id, r.bytes, err
}

// cachedirRankInfo is what a record says of one rank.
type cachedirRankInfo struct {
	id    string // the complete capture; "" for none
	bytes int64
	owner string // cachedirOwnerPrefix
	gen   string // cachedirGenPrefix
}

// cachedirRank is cachedirRankCapture with the rank's owner and
// generation.
func (a *Agent) cachedirRank(ctx context.Context, key string, ordinal int) (cachedirRankInfo, error) {
	rec, err := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace()).Get(ctx, cachedirRecordName(key), metav1.GetOptions{})
	if err != nil {
		return cachedirRankInfo{}, err
	}
	n := strconv.Itoa(ordinal)
	r := cachedirRankInfo{owner: rec.Data[cachedirOwnerPrefix+n], gen: rec.Data[cachedirGenPrefix+n]}
	if rec.Data["rank."+n] != cachedirComplete {
		return r, nil
	}
	r.bytes, _ = strconv.ParseInt(rec.Data["bytes."+n], 10, 64)
	r.id = webhook.FallbackCaptureID(key, ordinal)
	return r, nil
}

// cachedirSeedFor is the webhook's seed lookup for a GPU pod namespace
// capture admitted cold (webhook.Mutator.CachedirSeed): the complete
// capture of the pod's rank under its configuration's key, and its bytes.
// ok is false when the namespace's scope cannot be read, so the pod is
// admitted plainly; a record that cannot be read gives no capture, so the
// pod gets the cachedir without a seed. Only a capture made under the
// cold namespace rules seeds, with the generation it recorded: one a v1
// fallback of the same key made holds the whole cachedir, model included,
// one past nsColdMaxBytes would outlast the seed's deadline, and one with
// no generation could not be told from an earlier one on a node.
func (a *Agent) cachedirSeedFor(ctx context.Context, ns, uri string, ordinal int) (webhook.CachedirSeed, bool) {
	scope, err := a.criuGroupScope(ctx, ns)
	if err != nil {
		a.log.WithError(err).WithField("namespace", ns).Warn("CRIU fallback: cannot read the namespace's scope; the cold pod gets no cachedir")
		return webhook.CachedirSeed{}, false
	}
	key := criuGroupKeyDriver(uri, scope, a.keyDriver(ctx))
	r, err := a.cachedirRank(ctx, key, ordinal)
	if err != nil && !apierrors.IsNotFound(err) {
		a.log.WithError(err).WithField("criuGroup", key).Warn("CRIU fallback: cannot read the cachedir record; the cold pod is not seeded")
	}
	if r.id == "" || r.owner != cachedirOwnerNSCold || r.bytes > nsColdMaxBytes || !webhook.ValidFallbackGen(r.gen) {
		return webhook.CachedirSeed{}, true
	}
	return webhook.CachedirSeed{Capture: r.id, Bytes: r.bytes, Gen: r.gen}, true
}

// criuFallbackReason is the reason a configuration falls back, from its
// group record, for an agent of node bundle version bundle; "" when it
// does not. A capture or restore that failed, or a workload that does not
// start under the library, falls back once CRIU will not try it again
// under this bundle: a new bundle gets one more try.
func criuFallbackReason(d map[string]string, now time.Time, bundle string) string {
	switch d["state"] {
	case criuGroupStateFailed, criuGroupStateRestoreFailed, criuGroupStateGPUShareFailed:
	default:
		return ""
	}
	if bundle == "" || criuGroupRecaptures(d, now, bundle) {
		return ""
	}
	return d["state"]
}

// criuFallbackFor is the webhook's view: why the configuration uri falls
// back in namespace ns's scope, and the complete cachedir capture of rank
// ordinal.
//
// processConfig is the pod's (webhook.ProcessConfig). A record whose slot
// for the pod's ordinal holds another process configuration, and that a
// capture may replace (replaceableRecord), is not this configuration's
// failure: the pod does not fall back, and its instance's capture replaces
// the record. The record is marked reconfigured (groupReconfiguredKey), so
// a rank whose own slot still matches, such as a leader when a redeploy
// changed only the workers, does not fall back either: a fallback leader
// would keep its instance from ever capturing again.
func (a *Agent) criuFallbackFor(ctx context.Context, ns, uri string, ordinal int, processConfig string) (webhook.CRIUFallback, bool) {
	scope, err := a.criuGroupScope(ctx, ns)
	if err != nil {
		return webhook.CRIUFallback{}, false
	}
	key := criuGroupKeyDriver(uri, scope, a.keyDriver(ctx))
	// The cluster's drivers keep CRIU from serving (driver_gate.go): the
	// configuration falls back whatever its record says, or with none.
	reason := ""
	if why := a.driverGate(ctx); why != "" {
		reason = webhook.FallbackDriver
	} else {
		data, err := a.groupRecordData(ctx, key)
		if err != nil {
			if !apierrors.IsNotFound(err) {
				a.log.WithError(err).WithField("criuGroup", key).Warn("CRIU fallback: cannot read the group record")
			}
			return webhook.CRIUFallback{}, false
		}
		a.nameRecordLater(key, ns)
		reason = criuFallbackReason(data, time.Now(), a.currentBundle())
		if reason != "" && otherConfiguration(data, ordinal, processConfig, time.Now()) {
			a.log.WithFields(logrus.Fields{"criuGroup": key, "state": data["state"]}).
				Info("CRIU fallback: the record is of another process configuration; the pod's instance captures again")
			reason = ""
			if data[groupReconfiguredKey] == "" {
				a.markReconfigured(ctx, key, ordinal, processConfig)
			}
		} else if reason != "" && data[groupReconfiguredKey] != "" && replaceableRecord(data, time.Now()) {
			a.log.WithFields(logrus.Fields{"criuGroup": key, "state": data["state"], "reconfiguredAt": data[groupReconfiguredKey]}).
				Info("CRIU fallback: a pod of another process configuration was admitted for the record; the pod's instance captures again")
			reason = ""
		}
	}
	if reason == "" {
		return webhook.CRIUFallback{}, false
	}
	fb := webhook.CRIUFallback{Reason: reason}
	if id, _, err := a.cachedirRankCapture(ctx, key, ordinal); err == nil {
		fb.Capture = id
	}
	return fb, true
}

// otherConfiguration reports whether a record's slot for rank ordinal holds
// another process configuration than processConfig, and the record may be
// replaced by a capture of this one.
func otherConfiguration(data map[string]string, ordinal int, processConfig string, now time.Time) bool {
	slot := data[fmt.Sprintf("processConfig.%d", ordinal)]
	if slot == "" || processConfig == "" || !replaceableRecord(data, now) {
		return false
	}
	return len(webhook.ProcessConfigChanges(slot, processConfig)) > 0
}

// markReconfigured marks the failed group record of key (its instance's
// through an alias) reconfigured, if its slot for rank ordinal still holds
// another process configuration than processConfig: a failure under the
// library may have rewritten the record to processConfig since the caller
// read it (markFailedConfiguration), and that configuration's pods must
// keep falling back. A failure to mark is logged: the pods that see the
// record unmarked fall back as before.
func (a *Agent) markReconfigured(ctx context.Context, key string, ordinal int, processConfig string) {
	cms := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace())
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cm, err := cms.Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{})
		if err == nil && cm.Data["state"] == criuGroupStateAlias {
			cm, err = cms.Get(ctx, criuGroupConfigMapName(cm.Data["alias"]), metav1.GetOptions{})
		}
		if err != nil {
			return err
		}
		switch cm.Data["state"] {
		case criuGroupStateFailed, criuGroupStateRestoreFailed, criuGroupStateGPUShareFailed:
		default:
			return nil // taken over meanwhile
		}
		if !otherConfiguration(cm.Data, ordinal, processConfig, time.Now()) {
			return nil // the record now holds this pod's configuration
		}
		if cm.Data[groupReconfiguredKey] != "" {
			return nil
		}
		cm.Data[groupReconfiguredKey] = time.Now().UTC().Format(time.RFC3339)
		_, err = cms.Update(ctx, cm, metav1.UpdateOptions{})
		return err
	})
	if err != nil {
		a.log.WithError(err).WithField("criuGroup", key).Warn("CRIU fallback: cannot mark the record reconfigured; its other ranks may still fall back")
	}
}

// markFailedConfiguration makes record data d, which a failure under the
// library of pod, rank ordinal, just marked, name the pod's process
// configuration as the one that failed: unless its slot already holds it,
// every slot is dropped (they may be of a configuration that no longer
// runs; an empty slot is not compared) and the pod's written, so the configuration's next pods fall back
// instead of failing under the library again. The reconfigured mark goes:
// the record is now of the configuration that runs.
func markFailedConfiguration(d map[string]string, pod *corev1.Pod, ordinal int) {
	delete(d, groupReconfiguredKey)
	if pod == nil || pod.Annotations[webhook.ProcessConfigAnnotation] == "" {
		return
	}
	slot := d[fmt.Sprintf("processConfig.%d", ordinal)]
	if slot != "" && len(webhook.ProcessConfigChanges(slot, pod.Annotations[webhook.ProcessConfigAnnotation])) == 0 {
		return
	}
	for k := range d {
		if strings.HasPrefix(k, "processConfig.") {
			delete(d, k)
		}
	}
	size, _ := strconv.Atoi(d["size"])
	recordProcessConfig(d, ordinal, pod, gpuContainer(pod), max(size, ordinal+1))
}

// groupRecordData returns the group record of key, through its alias when
// it is one: the instance's record a rank of several configurations
// belongs to.
func (a *Agent) groupRecordData(ctx context.Context, key string) (map[string]string, error) {
	cms := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace())
	cm, err := cms.Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if cm.Data["state"] != criuGroupStateAlias {
		return cm.Data, nil
	}
	if cm, err = cms.Get(ctx, criuGroupConfigMapName(cm.Data["alias"]), metav1.GetOptions{}); err != nil {
		return nil, err
	}
	return cm.Data, nil
}

// podFallbackKey returns the group record key of a pod's own configuration
// in its namespace's scope, and its rank, from the identity the webhook
// stamped. The scope is the agent's to read, so a pod names only a key of
// its own tenant.
func (a *Agent) podFallbackKey(ctx context.Context, pod *corev1.Pod) (key string, ordinal int, err error) {
	uri := criuURI(pod)
	if uri == "" {
		return "", 0, errors.New("the pod carries no configuration")
	}
	ordinal, err = strconv.Atoi(pod.Annotations[modelvolume.CacheOrdinalAnnotation])
	if err != nil || ordinal < 0 {
		return "", 0, fmt.Errorf("the pod carries no rank: %q", pod.Annotations[modelvolume.CacheOrdinalAnnotation])
	}
	scope, err := a.criuGroupScope(ctx, pod.Namespace)
	if err != nil {
		return "", 0, err
	}
	return criuGroupKeyDriver(uri, scope, a.keyDriver(ctx)), ordinal, nil
}

// considerFallback runs the fallback's part of the agent for a pod on this
// node.
func (c *criuAutoRestorer) considerFallback(ctx context.Context, pod *corev1.Pod) {
	if pod.DeletionTimestamp != nil {
		return
	}
	if rootfsonly.IsPodReady(pod) {
		c.seenReady.Store(pod.UID, struct{}{})
	}
	c.considerGPUShareFailure(ctx, pod)
	c.considerFallbackCapture(ctx, pod)
	c.considerFallbackFetch(ctx, pod)
}

// fallbackAttempts are the attempted-map prefixes of the fallback's work
// on a pod.
var fallbackAttempts = []string{"gpushare-start/", "cachedir-capture/", "cachedir-fetch/"}

// forgetFallback drops what the fallback kept about a deleted pod.
func (c *criuAutoRestorer) forgetFallback(uid types.UID) {
	c.seenReady.Delete(uid)
	for _, p := range fallbackAttempts {
		c.attempted.Delete(p + string(uid))
	}
}

// failedStart returns the last failed termination of the pod's GPU
// container once it has failed gpushareFailedStarts times, and the pod is
// not Ready: "" otherwise.
func failedStart(pod *corev1.Pod) string {
	name, t, failures := lastFailure(pod)
	if t == nil || failures < gpushareFailedStarts {
		return ""
	}
	s := fmt.Sprintf("container %s failed %d times; last: %s, exit code %d, signal %d", name, failures, t.Reason, t.ExitCode, t.Signal)
	if m := strings.TrimSpace(t.Message); m != "" {
		s += ": " + truncateMiddle(m, terminationMessageMax)
	}
	return s
}

// terminationMessageMax bounds a container's termination message in a
// failure.
const terminationMessageMax = 512

// lastFailure is the pod's GPU container, its last failed termination and
// how many times it has failed; nil when it has not failed or the pod is
// Ready.
func lastFailure(pod *corev1.Pod) (name string, last *corev1.ContainerStateTerminated, failures int) {
	name = gpuContainer(pod)
	if name == "" || rootfsonly.IsPodReady(pod) {
		return name, nil, 0
	}
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if cs.Name != name {
			continue
		}
		t := cs.LastTerminationState.Terminated
		failures = int(cs.RestartCount)
		if cur := cs.State.Terminated; cur != nil && (cur.ExitCode != 0 || cur.Signal != 0) {
			t = cur
			failures++
		}
		if t == nil || (t.ExitCode == 0 && t.Signal == 0) {
			return name, nil, 0
		}
		return name, t, failures
	}
	return name, nil, 0
}

// killedFromOutside is whether a termination is a SIGKILL its process did
// not choose and the kernel's OOM killer did not send: the kubelet's, as
// a probe failed, or another's.
func killedFromOutside(t *corev1.ContainerStateTerminated) bool {
	return t != nil && (t.ExitCode == 137 || t.Signal == int32(syscall.SIGKILL)) && t.Reason != "OOMKilled"
}

// kubeletKillEventsTimeout bounds the read of a pod's events.
const kubeletKillEventsTimeout = 5 * time.Second

// killEventSlack is how long after a run's end its kill's event may be
// stamped: the kubelet records it as it stops the container.
const killEventSlack = 5 * time.Second

// kubeletKill is why the kubelet killed container of pod in its failed
// run t, from the pod's events: the "Killing" (e.g. "Container main failed
// liveness probe, will be restarted") and the probe failure before it
// ("Liveness probe failed: …") that happened during t, from its start to
// its end (killEventSlack after it); "" when no event of t says so or the
// events cannot be read. Exit code 137 alone does not tell a probe's kill
// from any other SIGKILL, and an earlier run's kill is not t's.
func (a *Agent) kubeletKill(ctx context.Context, pod *corev1.Pod, container string, t *corev1.ContainerStateTerminated) string {
	if a.kubeClient == nil || t == nil || t.StartedAt.IsZero() || t.FinishedAt.IsZero() {
		return ""
	}
	during := func(e *corev1.Event) bool {
		// A repeated event keeps its first and its last time: it belongs to
		// t when any of it falls in t's run.
		first, last := e.FirstTimestamp.Time, eventTime(e)
		if first.IsZero() {
			first = last
		}
		return !last.Before(t.StartedAt.Time) && !first.After(t.FinishedAt.Add(killEventSlack))
	}
	ctx, cancel := context.WithTimeout(ctx, kubeletKillEventsTimeout)
	defer cancel()
	evs, err := a.kubeClient.CoreV1().Events(pod.Namespace).List(ctx, metav1.ListOptions{FieldSelector: "involvedObject.uid=" + string(pod.UID)})
	if err != nil {
		a.log.WithError(err).WithField("pod", pod.Namespace+"/"+pod.Name).Debug("cannot read the pod's events for why it was killed")
		return ""
	}
	fieldPath := "spec.containers{" + container + "}"
	var killing, unhealthy *corev1.Event
	for i := range evs.Items {
		e := &evs.Items[i]
		if e.InvolvedObject.UID != pod.UID || e.InvolvedObject.FieldPath != fieldPath || !during(e) {
			continue
		}
		switch e.Reason {
		case "Killing":
			if killing == nil || eventTime(e).After(eventTime(killing)) {
				killing = e
			}
		case "Unhealthy":
			if unhealthy == nil || eventTime(e).After(eventTime(unhealthy)) {
				unhealthy = e
			}
		}
	}
	if killing == nil {
		return ""
	}
	why := "the kubelet: " + killing.Message
	if unhealthy != nil && !eventTime(unhealthy).After(eventTime(killing)) {
		why += " (" + unhealthy.Message + ")"
	}
	return truncateMiddle(why, terminationMessageMax)
}

// eventTime is when an event last happened.
func eventTime(e *corev1.Event) time.Time {
	switch {
	case !e.LastTimestamp.IsZero():
		return e.LastTimestamp.Time
	case !e.EventTime.IsZero():
		return e.EventTime.Time
	default:
		return e.FirstTimestamp.Time
	}
}

// considerGPUShareFailure marks the configuration of a pod that does not
// start under the gpushare library, and deletes the pod so its replacement
// is admitted without it; and clears the mark when a pod admitted without
// the library fails the same way.
func (c *criuAutoRestorer) considerGPUShareFailure(ctx context.Context, pod *corev1.Pod) {
	if pod.Annotations[webhook.CRIURestoreAnnotation] != "" || pod.Annotations[webhook.CRIUGroupAnnotation] != "" {
		return // a placeholder: a failed restore is the restorer's
	}
	if _, seen := c.seenReady.Load(pod.UID); seen {
		return
	}
	failure := failedStart(pod)
	if failure == "" {
		return
	}
	withLib := c.a.gpushareEnabledFor(pod)
	without := pod.Annotations[webhook.FallbackReasonAnnotation] == webhook.FallbackGPUShareFailed && !withLib
	if !withLib && !without {
		return
	}
	attempt := "gpushare-start/" + string(pod.UID)
	if _, done := c.attempted.LoadOrStore(attempt, struct{}{}); done {
		return
	}
	// Once per pod: the events say why a SIGKILL came, which its exit code
	// does not.
	if name, t, _ := lastFailure(pod); killedFromOutside(t) {
		if why := c.a.kubeletKill(ctx, pod, name, t); why != "" {
			failure += "; " + why
		}
	}
	log := c.a.log.WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "failure": failure})
	key, ordinal, err := c.a.podFallbackKey(ctx, pod)
	if err != nil {
		log.WithError(err).Info("gpushare: a pod failed to start; its configuration cannot be named, so it is not marked")
		return
	}
	// A failure to read or write the record is tried again on the pod's
	// next event.
	retryLater := func() { c.attempted.Delete(attempt) }
	bundle := c.a.currentBundle()
	if bundle == "" {
		log.Warn("gpushare: a pod failed to start; the node bundle version is unknown, so its configuration is not marked")
		return
	}
	log = log.WithField("criuGroup", key)
	// A pod on a faulty GPU fails with the library or without it: its
	// failure says nothing about the library, either way.
	if onFaultyGPU(c.a.onPodGPUFault(ctx, pod, gpuContainer(pod), errors.New(failure), log)) != nil {
		log.Warn("gpushare: the pod failed on a faulty GPU; that says nothing about the library, so its configuration is left as it is")
		return
	}
	if without {
		cleared, err := c.clearGPUShareFailed(ctx, key, bundle, failure)
		switch {
		case err != nil:
			retryLater()
			log.WithError(err).Warn("gpushare: cannot clear the configuration's mark")
		case cleared:
			log.Warn("gpushare: the pod fails without the library as it did with it; the library was not the cause, so the configuration gets it again")
		}
		return
	}
	evidence := c.a.gpushareFailureEvidence(ctx, pod, log)
	marked, err := c.markGPUShareFailed(ctx, key, bundle, failure, evidence, pod, ordinal)
	if err != nil {
		retryLater()
		log.WithError(err).Warn("gpushare: cannot mark the configuration; the pod is left as it is")
		return
	}
	c.a.nameRecordLater(key, pod.Namespace)
	if !marked {
		return
	}
	c.observeGPUShareFailed(ctx, pod, log)
	if !podRecreatedOnDelete(pod) {
		// Deleted, it would just be gone. Left as it is, it goes on as it
		// would without nvsnap; its configuration's next pods start
		// without the library.
		log.Warn("gpushare: the pod never started under the library; its configuration falls back to the cachedir without it. Nothing would recreate the pod, so it is left as it is")
		return
	}
	log.Warn("gpushare: the pod never started under the library; its configuration falls back to the cachedir without it, and the pod is replaced")
	// Its logs go with it: the end of the failed run's, into the agent's.
	c.a.logFailedRunTail(ctx, pod, gpuContainer(pod), log)
	if err := c.a.deletePodRetrying(ctx, pod.Namespace, pod.Name, pod.UID); err != nil {
		log.WithError(err).Warn("gpushare: cannot delete the pod; its replacement will be admitted without the library")
	}
}

// markGPUShare records on group record data d that the configuration does
// not start under the library with bundle. A usable record (its pods
// restore and never start under the library), one being captured, or one
// whose mark was cleared under bundle, is left alone.
func markGPUShare(d map[string]string, bundle, failure string, now time.Time) bool {
	if recordUsable(d) || d[groupGPUShareClearedKey] == bundle {
		return false
	}
	switch d["state"] {
	case "", criuGroupStateFailed, criuGroupStateRestoreFailed:
		d[groupGPUSharePreviousKey] = d["state"]
	case criuGroupStateGPUShareFailed:
		if d[groupAgentBundleKey] == bundle {
			d[groupGPUShareFailureKey] = truncate(failure, groupReasonMax)
			return true
		}
	case criuGroupStateCapturing:
		started, err := time.Parse(time.RFC3339, d["startedAt"])
		if err == nil && now.Sub(started) <= criuGroupCaptureTimeout+10*time.Minute {
			return false
		}
		d[groupGPUSharePreviousKey] = criuGroupStateFailed
	default:
		return false
	}
	d["state"], d[groupAgentBundleKey] = criuGroupStateGPUShareFailed, bundle
	d[groupGPUShareFailureKey] = truncate(failure, groupReasonMax)
	return true
}

// clearGPUShare undoes the mark of bundle on d.
func clearGPUShare(d map[string]string, bundle, failure string) bool {
	if d["state"] != criuGroupStateGPUShareFailed || d[groupAgentBundleKey] != bundle {
		return false
	}
	d["state"] = d[groupGPUSharePreviousKey]
	if d["state"] == "" {
		// The mark made the record: it records nothing else.
		d["state"] = criuGroupStateFailed
	}
	d[groupGPUShareClearedKey] = bundle
	d[groupGPUShareFailureKey] = truncate("without the library too: "+failure, groupReasonMax)
	delete(d, groupGPUSharePreviousKey)
	return true
}

// markGPUShareFailed marks the group record of key (its instance's
// through an alias), creating it when there is none, and keeps the failed
// pod's evidence (gpushare_evidence.go) and process configuration
// (markFailedConfiguration; pod is rank ordinal) with the mark.
func (c *criuAutoRestorer) markGPUShareFailed(ctx context.Context, key, bundle, failure, evidence string, pod *corev1.Pod, ordinal int) (bool, error) {
	cms := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace())
	target := key
	if cm, err := cms.Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{}); err == nil && cm.Data["state"] == criuGroupStateAlias {
		target = cm.Data["alias"]
	} else if apierrors.IsNotFound(err) {
		d := map[string]string{}
		markGPUShare(d, bundle, failure, time.Now())
		keepEvidence(d, evidence)
		markFailedConfiguration(d, pod, ordinal)
		_, err := cms.Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: criuGroupConfigMapName(key), Labels: map[string]string{"app.kubernetes.io/managed-by": "nvsnap"}},
			Data:       d,
		}, metav1.CreateOptions{})
		if err == nil {
			return true, nil
		}
		if !apierrors.IsAlreadyExists(err) {
			return false, err
		}
	} else if err != nil {
		return false, err
	}
	marked := false
	err := c.updateGroupRecord(ctx, target, func(d map[string]string) bool {
		marked = markGPUShare(d, bundle, failure, time.Now())
		if marked {
			keepEvidence(d, evidence)
			markFailedConfiguration(d, pod, ordinal)
		}
		return marked
	})
	return marked, err
}

// clearGPUShareFailed clears the mark of bundle on the group record of key
// (its instance's through an alias).
func (c *criuAutoRestorer) clearGPUShareFailed(ctx context.Context, key, bundle, failure string) (bool, error) {
	cms := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace())
	target := key
	cm, err := cms.Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if cm.Data["state"] == criuGroupStateAlias {
		target = cm.Data["alias"]
	}
	cleared := false
	err = c.updateGroupRecord(ctx, target, func(d map[string]string) bool {
		cleared = clearGPUShare(d, bundle, failure)
		return cleared
	})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	return cleared, err
}

// cachedirManifest is what a cachedir capture holds, under its tree: the
// regular files with their sizes, the directories (empty ones included)
// and the symbolic links, which a fetch from another node does not carry.
type cachedirManifest struct {
	Files []cachedirFile    `json:"files"`
	Dirs  []string          `json:"dirs,omitempty"`
	Links map[string]string `json:"links,omitempty"`
	// Modes are the owner and mode of every entry of a FallbackNSCold
	// capture, "." included: a fetch applies them, so the seed copies
	// them as the engine left them (--keep-owners).
	Modes map[string]cachedirMode `json:"modes,omitempty"`
	// Gen is a FallbackNSCold capture's generation, also recorded on its
	// rank (gen.<n>): a node's copy seeds only the generation the record
	// names.
	Gen   string    `json:"gen,omitempty"`
	Bytes int64     `json:"bytes"`
	Node  string    `json:"node,omitempty"`
	At    time.Time `json:"capturedAt"`
}

// cachedirMode is an entry's owner and full mode in the pod's cachedir.
type cachedirMode struct {
	Mode uint32 `json:"mode"`
	UID  int    `json:"uid"`
	GID  int    `json:"gid"`
}

type cachedirFile struct {
	Path string `json:"path"`
	Size int64  `json:"size"`
	// Sha256 is the content's, hex: a cold namespace capture's copy is
	// checked against it, byte for byte, before it is marked ready or
	// seeded (the seed helper checks it too).
	Sha256 string `json:"sha256,omitempty"`
}

// claimCachedirRank makes this node the capturer of rank ordinal of key's
// cachedir: it creates the record or takes the rank over when nobody
// captured it or its capture went stale. False when another node holds or
// completed it, or the rank is oversize. A non-empty owner is written on
// the rank (cachedirOwnerPrefix); a v1 claim clears it.
func (c *criuAutoRestorer) claimCachedirRank(ctx context.Context, key string, ordinal int, now time.Time, owner string) (bool, error) {
	cms := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace())
	n := strconv.Itoa(ordinal)
	claim := func(d map[string]string) {
		d["rank."+n], d["node."+n], d["startedAt."+n] = cachedirCapturing, c.a.config.NodeName, now.UTC().Format(time.RFC3339)
		delete(d, "bytes."+n)
		delete(d, cachedirGenPrefix+n)
		delete(d, "freeingAt."+n)
		if owner != "" {
			d[cachedirOwnerPrefix+n] = owner
		} else {
			delete(d, cachedirOwnerPrefix+n)
		}
	}
	d := map[string]string{}
	claim(d)
	_, err := cms.Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: cachedirRecordName(key), Labels: map[string]string{"app.kubernetes.io/managed-by": "nvsnap"}},
		Data:       d,
	}, metav1.CreateOptions{})
	if err == nil {
		return true, nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return false, err
	}
	rec, err := cms.Get(ctx, cachedirRecordName(key), metav1.GetOptions{})
	if err != nil {
		return false, err
	}
	if rec.Data == nil {
		rec.Data = map[string]string{}
	}
	switch rec.Data["rank."+n] {
	case cachedirComplete, cachedirOversize:
		return false, nil
	case cachedirCapturing:
		started, err := time.Parse(time.RFC3339, rec.Data["startedAt."+n])
		if err == nil && now.Sub(started) < cachedirCaptureStale {
			return false, nil
		}
	case cachedirFreeing:
		at, err := time.Parse(time.RFC3339, rec.Data["freeingAt."+n])
		if err == nil && now.Sub(at) < cachedirCaptureStale {
			return false, nil
		}
	}
	claim(rec.Data)
	// The resource version makes the claim a compare-and-swap.
	if _, err := cms.Update(ctx, rec, metav1.UpdateOptions{}); err != nil {
		if apierrors.IsConflict(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// endCachedirRank records the end of this node's capture of rank ordinal:
// end is cachedirComplete or cachedirOversize, with its bytes, or "" to
// release the rank for another pod to capture. An oversize rank keeps its
// node and start, so the record is kept (retirableCachedirCaptures) and
// the rank is not tried again while it is.
func (c *criuAutoRestorer) endCachedirRank(ctx context.Context, key string, ordinal int, bytes int64, end string) error {
	return c.endCachedirRankGen(ctx, key, ordinal, bytes, end, "")
}

// endCachedirRankGen is endCachedirRank recording the capture's
// generation (cachedirGenPrefix) with a complete end.
func (c *criuAutoRestorer) endCachedirRankGen(ctx context.Context, key string, ordinal int, bytes int64, end, gen string) error {
	cms := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace())
	n := strconv.Itoa(ordinal)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		rec, err := cms.Get(ctx, cachedirRecordName(key), metav1.GetOptions{})
		if err != nil {
			return err
		}
		if rec.Data["rank."+n] != cachedirCapturing || rec.Data["node."+n] != c.a.config.NodeName {
			return nil // taken over
		}
		if end != "" {
			rec.Data["rank."+n], rec.Data["bytes."+n] = end, strconv.FormatInt(bytes, 10)
			if gen != "" {
				rec.Data[cachedirGenPrefix+n] = gen
			}
		} else {
			delete(rec.Data, "rank."+n)
			delete(rec.Data, "node."+n)
			delete(rec.Data, "startedAt."+n)
			delete(rec.Data, cachedirOwnerPrefix+n)
			delete(rec.Data, cachedirGenPrefix+n)
		}
		_, err = cms.Update(ctx, rec, metav1.UpdateOptions{})
		return err
	})
}

// cachedirSource is the host path, in the agent's view, of a pod's
// cachedir emptyDir.
func cachedirSource(pod *corev1.Pod) (string, error) {
	for i := range pod.Spec.Volumes {
		v := &pod.Spec.Volumes[i]
		if v.Name != webhook.CacheDirVolumeName {
			continue
		}
		if v.EmptyDir == nil {
			return "", fmt.Errorf("volume %s is not an emptyDir", v.Name)
		}
		return filepath.Join(cachedirPodsRoot, string(pod.UID), "volumes", "kubernetes.io~empty-dir", v.Name), nil
	}
	return "", fmt.Errorf("the pod has no %s volume", webhook.CacheDirVolumeName)
}

// considerFallbackCapture captures the cachedir of a fallback pod's rank
// once the pod has served for the warm-up and its tree has settled.
func (c *criuAutoRestorer) considerFallbackCapture(ctx context.Context, pod *corev1.Pod) {
	if pod.Annotations[webhook.FallbackReasonAnnotation] == "" || pod.Annotations[webhook.FallbackCaptureAnnotation] != "" ||
		!rootfsonly.IsPodReady(pod) {
		return
	}
	if _, busy := c.attempted.LoadOrStore("cachedir-capture/"+string(pod.UID), struct{}{}); busy {
		return
	}
	go func() {
		again, err := c.captureFallbackRank(ctx, pod)
		log := c.a.log.WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name})
		if err != nil {
			log.WithError(err).Warn("CRIU fallback: cachedir capture failed")
		}
		if again {
			c.attempted.Delete("cachedir-capture/" + string(pod.UID))
		}
	}()
}

// captureFallbackRank captures the pod's rank. again reports a capture
// that may succeed on a later event (the tree was still changing).
func (c *criuAutoRestorer) captureFallbackRank(ctx context.Context, pod *corev1.Pod) (again bool, err error) {
	defer metrics.Active("checkpoint")()
	key, ordinal, err := c.a.podFallbackKey(ctx, pod)
	if err != nil {
		return false, err
	}
	log := c.a.log.WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "criuGroup": key, "rank": ordinal})
	rec, err := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace()).Get(ctx, cachedirRecordName(key), metav1.GetOptions{})
	if err == nil && rec.Data["rank."+strconv.Itoa(ordinal)] == cachedirComplete {
		return false, nil // another pod of the rank was captured
	}
	src, err := cachedirSource(pod)
	if err != nil {
		return false, err
	}
	select {
	case <-time.After(cachedirWarmup):
	case <-ctx.Done():
		return false, ctx.Err()
	}
	lim := cachedirLimitsFor(pod)
	before, _, err := treeSignatureOf(src, lim)
	if err != nil {
		return true, err
	}
	select {
	case <-time.After(cachedirSettle):
	case <-ctx.Done():
		return false, ctx.Err()
	}
	after, size, err := treeSignatureOf(src, lim)
	if err != nil || after != before {
		log.Info("CRIU fallback: the cachedir is still changing; capturing on a later event")
		return true, err
	}
	owner := ""
	if lim.nsCold {
		owner = cachedirOwnerNSCold
	}
	id := webhook.FallbackCaptureID(key, ordinal)
	// Claim to record under the capture's lock: a pod's readyCachedirGen
	// or a disk freeing of this capture cannot interleave with a new
	// generation's write and publication.
	defer lockCachedirCapture(id)()
	ok, err := c.claimCachedirRank(ctx, key, ordinal, time.Now(), owner)
	if err != nil || !ok {
		return false, err
	}
	if lim.maxBytes > 0 && size > lim.maxBytes {
		// Checked before anything is copied: the rank ends oversize.
		log.WithFields(logrus.Fields{"bytes": size, "max": lim.maxBytes}).Warn("CRIU fallback: the cachedir is larger than a cold namespace's capture may be; not capturing the rank")
		return false, c.endCachedirRank(context.WithoutCancel(ctx), key, ordinal, size, cachedirOversize)
	}
	if lim.nsCold {
		if lim.gen, err = newCachedirGen(); err != nil {
			_ = c.endCachedirRank(context.WithoutCancel(ctx), key, ordinal, 0, "")
			return false, err
		}
	}
	start := time.Now()
	man, err := c.a.writeCachedirCapture(src, id, lim)
	if errors.Is(err, errCachedirOversize) {
		log.WithFields(logrus.Fields{"bytes": man.Bytes, "max": lim.maxBytes}).Warn("CRIU fallback: the cachedir grew past a cold namespace's cap while copied; not capturing the rank")
		return false, c.endCachedirRank(context.WithoutCancel(ctx), key, ordinal, man.Bytes, cachedirOversize)
	}
	if err == nil && lim.nsCold && len(man.Files) == 0 {
		// Nothing compiled yet (an engine may compile on its first
		// request): an empty generation would be every later pod's seed.
		// The rank stays open for a later pod.
		log.Info("CRIU fallback: the cold namespace cachedir has no compile cache yet; capturing on a later pod")
		rmErr := os.RemoveAll(filepath.Join(c.a.config.CheckpointDir, id))
		return false, errors.Join(rmErr, c.endCachedirRank(context.WithoutCancel(ctx), key, ordinal, 0, ""))
	}
	if err == nil {
		err = c.a.markCachedirReady(id)
	}
	if err == nil && lim.gen != "" {
		err = c.a.markCachedirReadyGen(id, lim.gen)
	}
	if err != nil {
		c.observeCachedirCapture(ctx, pod, 0, err, time.Since(start), log)
		if endErr := c.endCachedirRank(context.WithoutCancel(ctx), key, ordinal, 0, ""); endErr != nil {
			log.WithError(endErr).Warn("CRIU fallback: cannot release the rank")
		}
		return false, err
	}
	if c.a.config.CatalogURL != "" {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		if _, err := c.a.registerCheckpointInCatalog(rctx, id, pod.Namespace, pod.Name, gpuContainer(pod), "", man.Bytes, time.Since(start).Seconds(), false, CatalogInfo{}); err != nil {
			log.WithError(err).Warn("CRIU fallback: cannot register the capture; other nodes cannot fetch it")
		} else if err := c.a.registerAsPeer(rctx, id); err != nil {
			log.WithError(err).Warn("CRIU fallback: cannot advertise this node as the capture's source")
		}
		cancel()
	}
	if err := c.endCachedirRankGen(context.WithoutCancel(ctx), key, ordinal, man.Bytes, cachedirComplete, lim.gen); err != nil {
		return false, fmt.Errorf("record the rank complete: %w", err)
	}
	log.WithFields(logrus.Fields{"capture": id, "bytes": man.Bytes, "files": len(man.Files), "elapsed": time.Since(start).Round(time.Millisecond)}).
		Info("CRIU fallback: captured the rank's cachedir")
	c.observeCachedirCapture(ctx, pod, man.Bytes, nil, time.Since(start), log)
	return false, nil
}

// treeSignature summarizes a tree for the settle check: its entries, bytes
// and latest modification.
func treeSignature(root string) (string, error) {
	s, _, err := treeSignatureOf(root, cachedirLimits{})
	return s, err
}

// treeSignatureOf is treeSignature of what a capture under lim reads, with
// its bytes.
func treeSignatureOf(root string, lim cachedirLimits) (sig string, size int64, err error) {
	var files, bytes, latest int64
	err = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		// A missing or unreadable root is an error, whatever the filter.
		if p == root && err != nil {
			return err
		}
		if lim.nsCold {
			if rel, rerr := filepath.Rel(root, p); rerr == nil && !nsColdAllows(filepath.ToSlash(rel), d != nil && d.IsDir()) {
				if d != nil && d.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
		}
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		// A cold namespace capture skips a file of several hard links;
		// it counts neither toward the cap nor the signature.
		if lim.nsCold && info.Mode().IsRegular() && multiplyLinked(info) {
			return nil
		}
		files++
		if info.Mode().IsRegular() {
			bytes += info.Size()
		}
		if t := info.ModTime().UnixNano(); t > latest {
			latest = t
		}
		return nil
	})
	return fmt.Sprintf("%d/%d/%d", files, bytes, latest), bytes, err
}

// writeCachedirCapture copies the cachedir at src into capture id under
// the checkpoint directory, in place (a pod on this node may mount the
// directory already), with owners and modes; the manifest last. The pod
// can write src while it is read, so it is read through an os.Root: no
// path resolves outside it. Its symbolic links are recorded in the
// manifest only, never made in the checkpoint directory, which the peers
// serve; the seed makes them in the pod's own cachedir.
//
// The ready marker goes first: a seed on this node then waits for the
// rewrite rather than copy a torn tree. Under lim, the model is left out
// and a copy past the cap stops, removes the capture and returns
// errCachedirOversize with the bytes it reached.
//
// A FallbackNSCold capture (lim.nsCold) holds the nsColdAllowed subtrees
// only, and records every entry's owner and mode in the manifest.
func (a *Agent) writeCachedirCapture(src, id string, lim cachedirLimits) (cachedirManifest, error) {
	dir := filepath.Join(a.config.CheckpointDir, id)
	tree := filepath.Join(dir, webhook.FallbackCaptureTree)
	if err := a.removeCachedirMarkers(id); err != nil {
		return cachedirManifest{}, fmt.Errorf("remove the ready markers before the rewrite: %w", err)
	}
	_ = os.Remove(filepath.Join(dir, cachedirManifestFile))
	if err := os.RemoveAll(tree); err != nil {
		return cachedirManifest{}, err
	}
	root, err := os.OpenRoot(src)
	if err != nil {
		return cachedirManifest{}, err
	}
	defer func() { _ = root.Close() }()
	man := cachedirManifest{Links: map[string]string{}, Node: a.config.NodeName, At: time.Now().UTC()}
	if lim.nsCold {
		man.Modes, man.Gen = map[string]cachedirMode{}, lim.gen
	}
	err = fs.WalkDir(root.FS(), ".", func(rel string, d fs.DirEntry, walkErr error) error {
		if rel == "." && walkErr != nil {
			return walkErr
		}
		if lim.nsCold && !nsColdAllows(rel, d != nil && d.IsDir()) {
			if d != nil && d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if walkErr != nil {
			return walkErr
		}
		info, err := root.Lstat(rel)
		if err != nil {
			return err
		}
		dst := filepath.Join(tree, filepath.FromSlash(rel))
		switch {
		case info.IsDir():
			if err := os.MkdirAll(dst, 0o755); err != nil {
				return err
			}
			if rel != "." {
				man.Dirs = append(man.Dirs, rel)
			}
		case info.Mode()&os.ModeSymlink != 0:
			target, err := root.Readlink(rel)
			if err != nil {
				return err
			}
			man.Links[rel] = target
			return nil
		case info.Mode().IsRegular():
			if cachedirBeforeCopy != nil {
				cachedirBeforeCopy(rel)
			}
			if lim.nsCold && multiplyLinked(info) {
				return nil // skipped (copyConfinedFile): not counted either
			}
			limit := int64(-1)
			if lim.maxBytes > 0 {
				if man.Bytes+info.Size() > lim.maxBytes {
					man.Bytes += info.Size()
					return errCachedirOversize
				}
				limit = lim.maxBytes - man.Bytes
			}
			n, opened, err := copyConfinedFile(root, rel, dst, limit, lim.nsCold)
			if errors.Is(err, errCachedirOversize) {
				man.Bytes += n
				return err
			}
			if err != nil {
				return err
			}
			if n < 0 {
				return nil // no longer a regular file
			}
			f := cachedirFile{Path: rel, Size: n}
			if lim.nsCold { // v1 checks sizes: no second pass over a model
				if f.Sha256, err = fileSha256(dst); err != nil {
					return err
				}
			}
			man.Files = append(man.Files, f)
			man.Bytes += n
			// The owner and mode of the file the bytes came from, not of
			// the one the walk saw: it may have been replaced since.
			info = opened
		default:
			return nil // sockets, fifos: nothing an engine reads back
		}
		keepOwner(dst, info)
		if man.Modes != nil {
			if st, ok := info.Sys().(*syscall.Stat_t); ok {
				man.Modes[rel] = cachedirMode{Mode: st.Mode & 0o7777, UID: int(st.Uid), GID: int(st.Gid)}
				// The full mode, setgid and sticky included, as a fetch
				// gives it (keepOwner keeps the permission bits only).
				_ = syscall.Chmod(dst, st.Mode&0o7777)
			}
		}
		return nil
	})
	if errors.Is(err, errCachedirOversize) {
		_ = os.RemoveAll(dir)
		_ = os.RemoveAll(a.cachedirReadyDir(id))
		return cachedirManifest{Bytes: man.Bytes}, err
	}
	if err != nil {
		return cachedirManifest{}, err
	}
	b, err := json.Marshal(man)
	if err != nil {
		return cachedirManifest{}, err
	}
	tmp := filepath.Join(dir, "."+cachedirManifestFile+".tmp")
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return cachedirManifest{}, err
	}
	return man, os.Rename(tmp, filepath.Join(dir, cachedirManifestFile))
}

// cachedirBeforeCopy, when set, is called with each regular file's path
// between the walk's lstat and its copy. For tests.
var cachedirBeforeCopy func(rel string)

// copyConfinedFile copies rel, opened through root without blocking on
// anything but a regular file, to dst; it returns the bytes copied, -1
// when rel is no longer a regular file. With limit >= 0, a file that grew
// past limit bytes stops the copy with errCachedirOversize.
//
// With noLinks (a FallbackNSCold capture) no part of rel may be a
// symbolic link when it is opened (openat2 RESOLVE_NO_SYMLINKS, so a link
// swapped in after the walk read the entry fails the copy), and a file
// with more than one hard link is skipped (-1): either could put HOME's
// credentials under an allowlisted name.
func copyConfinedFile(root *os.Root, rel, dst string, limit int64, noLinks bool) (n int64, opened os.FileInfo, err error) {
	var in *os.File
	if noLinks {
		in, err = openNoLinks(root.Name(), rel)
	} else {
		in, err = root.OpenFile(rel, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOCTTY, 0)
	}
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = in.Close() }()
	st, serr := in.Stat()
	if serr != nil || !st.Mode().IsRegular() {
		return -1, nil, serr
	}
	if noLinks && multiplyLinked(st) {
		return -1, nil, nil
	}
	out, oerr := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, st.Mode().Perm())
	if oerr != nil {
		return 0, nil, oerr
	}
	var r io.Reader = in
	if limit >= 0 {
		r = io.LimitReader(in, limit+1)
	}
	n, err = io.Copy(out, r)
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err == nil && limit >= 0 && n > limit {
		err = errCachedirOversize
	}
	return n, st, err
}

// fileSha256 is p's content's sha256, hex; p is opened without following
// a link.
func fileSha256(p string) (string, error) {
	f, err := os.OpenFile(p, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// multiplyLinked reports a regular file with more than one hard link, or
// whose link count cannot be read.
func multiplyLinked(info os.FileInfo) bool {
	sys, ok := info.Sys().(*syscall.Stat_t)
	return !ok || sys.Nlink != 1
}

// openNoLinks opens rel under dir for reading, without blocking, with no
// symbolic link anywhere in rel and nothing outside dir.
func openNoLinks(dir, rel string) (*os.File, error) {
	d, err := unix.Open(dir, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = unix.Close(d) }()
	fd, err := unix.Openat2(d, rel, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_NONBLOCK | unix.O_NOCTTY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return nil, fmt.Errorf("open %s without links: %w", rel, err)
	}
	return os.NewFile(uintptr(fd), filepath.Join(dir, rel)), nil
}

// keepOwner gives dst the owner and mode src had; best effort, as the seed
// opens the copy to the engine's user anyway.
func keepOwner(dst string, info os.FileInfo) {
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		_ = os.Lchown(dst, int(st.Uid), int(st.Gid))
	}
	if info.Mode()&os.ModeSymlink == 0 {
		_ = os.Chmod(dst, info.Mode().Perm())
	}
}

// readCachedirManifest returns the manifest of capture dir.
func readCachedirManifest(dir string) (cachedirManifest, error) {
	var man cachedirManifest
	b, err := os.ReadFile(filepath.Join(dir, cachedirManifestFile))
	if err != nil {
		return man, err
	}
	err = json.Unmarshal(b, &man)
	return man, err
}

// completeCachedirCapture checks capture dir against its manifest, and
// makes the directories a fetch does not carry. Its links are the seed's
// to make.
//
// For a FallbackNSCold pod (lim.nsCold) the capture must hold nothing
// outside nsColdAllowed, links and modes included, and must record its
// entries' modes; a fetch gives every entry the owner and mode recorded,
// so the seed (--keep-owners) copies none of them wider than the engine
// left them.
func completeCachedirCapture(dir string, lim cachedirLimits) error {
	man, err := readCachedirManifest(dir)
	if err != nil {
		return err
	}
	// A manifest with modes is a cold namespace capture's, whichever pod
	// fetches it: a later cold pod on this node is seeded from this copy.
	cold := lim.nsCold || man.Modes != nil
	if cold {
		if err := nsColdManifestAllowed(man); err != nil {
			return err
		}
	}
	tree := filepath.Join(dir, webhook.FallbackCaptureTree)
	for _, f := range man.Files {
		p, err := joinWithinRoot(tree, f.Path)
		if err != nil {
			return err
		}
		fi, err := os.Lstat(p)
		if err != nil {
			return err
		}
		if !fi.Mode().IsRegular() {
			return fmt.Errorf("%s: mode %v", f.Path, fi.Mode())
		}
		// A cold capture's bytes are checked, not its sizes: a peer may
		// have served one generation's manifest and another's file.
		if cold {
			if sum, err := fileSha256(p); err != nil || sum != f.Sha256 {
				return errors.Join(fmt.Errorf("%s does not match the capture's sha256", f.Path), err)
			}
		} else if fi.Size() != f.Size {
			return fmt.Errorf("%s: %d bytes, the capture has %d", f.Path, fi.Size(), f.Size)
		}
	}
	for _, d := range man.Dirs {
		p, err := joinWithinRoot(tree, d)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(p, 0o755); err != nil {
			return err
		}
	}
	if cold {
		if err := nsColdTreeMatches(tree, man); err != nil {
			return err
		}
		return applyCachedirModes(tree, man.Modes)
	}
	return nil
}

// nsColdTreeMatches refuses a cold namespace capture's tree that holds
// anything its manifest does not list with a recorded owner and mode: the
// seed copies the whole tree, and a peer serves what is on its disk.
// Only regular files the manifest lists and directories with a mode may
// be there; links live in the manifest only.
func nsColdTreeMatches(tree string, man cachedirManifest) error {
	if _, ok := man.Modes["."]; !ok {
		return errors.New("a cold namespace capture without its root's mode")
	}
	files := make(map[string]bool, len(man.Files))
	for _, f := range man.Files {
		files[f.Path] = true
		if _, ok := man.Modes[f.Path]; !ok {
			return fmt.Errorf("a cold namespace capture lists %q without its mode", f.Path)
		}
	}
	return filepath.WalkDir(tree, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(tree, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		_, moded := man.Modes[rel]
		switch {
		case d.IsDir() && moded:
			return nil
		case d.Type().IsRegular() && files[rel]:
			return nil
		}
		return fmt.Errorf("a cold namespace capture's tree holds %q (%v), which its manifest does not list", rel, d.Type())
	})
}

// nsColdManifestAllowed refuses a cold namespace capture's manifest that
// names anything outside nsColdAllowed, or records no modes.
func nsColdManifestAllowed(man cachedirManifest) error {
	if man.Modes == nil {
		return errors.New("a cold namespace capture without its entries' modes")
	}
	outside := func(what, rel string) error {
		return fmt.Errorf("a cold namespace capture holds %s %q, outside its compile caches", what, rel)
	}
	for _, f := range man.Files {
		if !nsColdAllows(f.Path, false) {
			return outside("file", f.Path)
		}
	}
	for _, d := range man.Dirs {
		if !nsColdAllows(d, true) {
			return outside("directory", d)
		}
	}
	for rel := range man.Links {
		if !nsColdAllows(rel, false) {
			return outside("link", rel)
		}
	}
	for rel := range man.Modes {
		if !nsColdAllows(rel, true) {
			return outside("mode of", rel)
		}
	}
	return nil
}

// applyCachedirModes gives every entry of tree that modes names, tree
// itself for ".", the owner and then the mode recorded (a chown clears
// setuid and setgid). An entry that is missing or a link fails it.
func applyCachedirModes(tree string, modes map[string]cachedirMode) error {
	for rel, m := range modes {
		p := tree
		if path.Clean(rel) != "." {
			var err error
			if p, err = joinWithinRoot(tree, rel); err != nil {
				return err
			}
		}
		fi, err := os.Lstat(p)
		if err != nil {
			return err
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%s: a link where the capture has an entry", rel)
		}
		if err := os.Lchown(p, m.UID, m.GID); err != nil {
			return err
		}
		if err := syscall.Chmod(p, m.Mode&0o7777); err != nil {
			return err
		}
	}
	return nil
}

// cachedirReadyDir is the per-capture directory a seeding pod mounts.
func (a *Agent) cachedirReadyDir(id string) string {
	return filepath.Join(a.config.CheckpointDir, webhook.FallbackReadySubdir, id)
}

// newCachedirGen is a new capture generation: 32 random hex digits.
func newCachedirGen() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// removeCachedirMarkers removes every ready marker of capture id on this
// node, v1's and each generation's; the directory stays, as seeding pods
// mount it. A marker it cannot remove is an error: the capture must not
// change under it. No directory, or no marker, is no error.
func (a *Agent) removeCachedirMarkers(id string) error {
	dir := a.cachedirReadyDir(id)
	ents, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range ents {
		if n := e.Name(); n == webhook.FallbackReadyFile || strings.HasPrefix(n, webhook.FallbackReadyFile+"-") {
			if err := os.Remove(filepath.Join(dir, n)); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
	}
	return nil
}

// markCachedirReadyGen tells the cold namespace pods seeded from
// generation gen of capture id on this node that this node's copy is that
// generation, whole.
func (a *Agent) markCachedirReadyGen(id, gen string) error {
	if !webhook.ValidFallbackGen(gen) {
		return fmt.Errorf("generation %q", gen)
	}
	dir := a.cachedirReadyDir(id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, webhook.FallbackReadyGenFile(gen)), nil, 0o644)
}

// markCachedirReady tells the pods seeded from capture id on this node
// that it is whole.
func (a *Agent) markCachedirReady(id string) error {
	dir := a.cachedirReadyDir(id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, webhook.FallbackReadyFile), nil, 0o644)
}

// considerFallbackFetch brings the capture a pod is seeded from to this
// node and marks it ready. The pod may name only its own rank's capture.
func (c *criuAutoRestorer) considerFallbackFetch(ctx context.Context, pod *corev1.Pod) {
	id := pod.Annotations[webhook.FallbackCaptureAnnotation]
	if id == "" {
		return
	}
	if _, done := c.attempted.LoadOrStore("cachedir-fetch/"+string(pod.UID), struct{}{}); done {
		return
	}
	log := c.a.log.WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "capture": id})
	key, ordinal, err := c.a.podFallbackKey(ctx, pod)
	if err != nil || webhook.FallbackCaptureID(key, ordinal) != id {
		log.WithError(err).Warn("CRIU fallback: the pod names a capture that is not its own rank's; not fetching it")
		return
	}
	if pod.Annotations[webhook.FallbackReasonAnnotation] == webhook.FallbackNSCold {
		gen := pod.Annotations[webhook.FallbackGenerationAnnotation]
		if !webhook.ValidFallbackGen(gen) {
			log.Warn("CRIU fallback: a cold namespace pod names no valid capture generation; not fetching")
			return
		}
		go func() {
			start := time.Now()
			if err := c.a.readyCachedirGen(ctx, key, ordinal, id, gen); err != nil {
				log.WithError(err).WithField("generation", gen).Warn("CRIU fallback: cannot have the capture's generation on this node; the pod starts without it")
				return
			}
			log.WithFields(logrus.Fields{"generation": gen, "elapsed": time.Since(start).Round(time.Millisecond)}).Info("CRIU fallback: the capture's generation is on this node")
		}()
		return
	}
	if _, err := os.Stat(filepath.Join(c.a.cachedirReadyDir(id), webhook.FallbackReadyFile)); err == nil {
		return
	}
	go func() {
		start := time.Now()
		if err := c.a.fetchCachedirCapture(ctx, id, cachedirLimitsFor(pod)); err != nil {
			log.WithError(err).Warn("CRIU fallback: cannot bring the capture to this node; the pod starts without it")
			return
		}
		log.WithField("elapsed", time.Since(start).Round(time.Millisecond)).Info("CRIU fallback: the capture is on this node")
	}()
}

// fetchCachedirCapture fetches capture id like a checkpoint, checks it
// against its manifest and marks it ready.
// cachedirFetch brings capture id to this node; a variable for tests.
var cachedirFetch = func(ctx context.Context, a *Agent, id string) error { return a.EnsureLocal(ctx, id) }

func (a *Agent) fetchCachedirCapture(ctx context.Context, id string, lim cachedirLimits) error {
	if err := cachedirFetch(ctx, a, id); err != nil {
		return err
	}
	if err := completeCachedirCapture(filepath.Join(a.config.CheckpointDir, id), lim); err != nil {
		return fmt.Errorf("the fetched capture is not whole: %w", err)
	}
	return a.markCachedirReady(id)
}

// cachedirGenLocks serializes, per capture, what changes a capture's
// copy or markers on this node for cold namespace pods: readyCachedirGen
// and the disk freeing (record_retire.go).
var cachedirGenLocks sync.Map

// lockCachedirCapture takes capture id's lock; the returned func releases
// it.
func lockCachedirCapture(id string) func() {
	mu, _ := cachedirGenLocks.LoadOrStore(id, &sync.Mutex{})
	mu.(*sync.Mutex).Lock()
	return mu.(*sync.Mutex).Unlock
}

// errCachedirGenObsolete: the record no longer names the generation a pod
// was admitted for.
var errCachedirGenObsolete = errors.New("the record no longer names this generation")

// readyCachedirGen makes this node's copy of capture id (rank ordinal of
// key) generation gen, checked whole and against the cold namespace
// allowlist, and marks that generation ready. A request for a generation
// the record no longer names changes nothing: a newer generation's copy
// stays. A copy of another generation, or of none (v1's format), is
// emptied first, its markers before it, and the capture fetched again; a
// fetch that brings another generation marks nothing.
func (a *Agent) readyCachedirGen(ctx context.Context, key string, ordinal int, id, gen string) error {
	defer lockCachedirCapture(id)()
	marker := filepath.Join(a.cachedirReadyDir(id), webhook.FallbackReadyGenFile(gen))
	if _, err := os.Stat(marker); err == nil {
		return nil
	}
	r, rerr := a.cachedirRank(ctx, key, ordinal)
	if rerr != nil {
		return rerr
	}
	if r.id != id || r.gen != gen {
		return errCachedirGenObsolete
	}
	dir := filepath.Join(a.config.CheckpointDir, id)
	lim := cachedirLimits{nsCold: true}
	if man, merr := readCachedirManifest(dir); merr == nil && man.Gen == gen && completeCachedirCapture(dir, lim) == nil {
		return a.markCachedirReadyGen(id, gen)
	}
	// A cancelled rails fetch that may still write here keeps the
	// directory as it is; EnsureLocal would refuse the fetch anyway.
	if a.railsFetchStillRunning(ctx, id) {
		return fmt.Errorf("capture %s: %w", id, errRailsFetchRunning)
	}
	if err := a.removeCachedirMarkers(id); err != nil {
		return err
	}
	// Emptied, not removed: a seeding pod may have the directory mounted
	// already (hostPath), and would not see a new one at its path.
	if err := emptyDir(dir); err != nil {
		return err
	}
	// Each source's copy is checked before the fetch takes it (and this
	// node advertises it); a source whose copy fails is skipped.
	check := func(d string) error {
		err := completeCachedirCapture(d, lim)
		if man, merr := readCachedirManifest(d); err == nil && merr == nil && man.Gen != gen {
			err = fmt.Errorf("the fetched capture is generation %q, not %q", man.Gen, gen)
		}
		if err != nil {
			_ = emptyDir(d) // its directories too: they are not the next source's
		}
		return err
	}
	if err := cachedirFetch(withFetchCheck(ctx, check), a, id); err != nil {
		return err
	}
	if err := check(dir); err != nil {
		return fmt.Errorf("the fetched capture: %w", err)
	}
	return a.markCachedirReadyGen(id, gen)
}

// emptyDir removes everything in dir, keeping dir; a missing dir is
// empty.
func emptyDir(dir string) error {
	ents, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range ents {
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
			return err
		}
	}
	return nil
}

// cachedirCaptureComplete reports a cachedir capture whose manifest is in
// place: written last on the capturing node, and on a fetching node
// checked by fetchCachedirCapture before the capture is marked ready.
func cachedirCaptureComplete(dir string) bool {
	fi, err := os.Stat(filepath.Join(dir, cachedirManifestFile))
	return err == nil && fi.Size() > 0 && strings.HasPrefix(filepath.Base(dir), webhook.FallbackCapturePrefix)
}
