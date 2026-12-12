// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Tenant text never leaves the agent. A workload writes its container
// logs, its termination messages, the output its probes quote into the
// pod's events, and its probes' paths, commands and headers; any of it can
// hold a credential of any shape, and no list of shapes is complete. So
// nvsnap keeps none of it: no sink (the agent's log, a span, a Kubernetes
// event, a group record, an HTTP reply) receives a byte of it.
//
// What nvsnap keeps instead is derived, and typed so that it cannot hold
// tenant text:
//
//   - signatures: the IDs of the failures a fixed catalogue in code
//     (failureCatalogue) recognizes, each with how many lines matched;
//     never the matched text;
//   - a pointer to the log (logPointer): the pod's namespace, name and
//     UID, the container, its restart count and the run, so that a human
//     can read it with kubectl logs;
//   - of an event, its reason, type, count, times and container, and the
//     signatures of its message; never the message, not even a kubelet
//     template, which quotes an image or container name a tenant chose;
//   - of a probe, its shape: kind, handler, port and timings (probeShape).
//
// scanTenantLog is the only reader of a container's log; the line it reads
// goes to countSignatures only. redact_guard_test.go proves it: the types
// that leave this file hold no string but the derived types below, which
// only their constructors here make.

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"regexp"
	"regexp/syntax"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/redact"
)

// sigID names a failure signature. Its only values are failureCatalogue's.
type sigID string

// sigRule is a catalogue row: a failure, and the lines that show it.
type sigRule struct {
	id sigID
	re string
}

// failureCatalogue is every failure signature nvsnap recognizes in tenant
// text. A row's pattern is matched against one line at a time; a line
// counts once per row.
var failureCatalogue = []sigRule{
	{"cuda.oom", `CUDA out of memory|cudaErrorMemoryAllocation|CUDA_ERROR_OUT_OF_MEMORY`},
	{"cuda.illegal_address", `an illegal memory access was encountered|cudaErrorIllegalAddress|CUDA_ERROR_ILLEGAL_ADDRESS`},
	{"cuda.ecc_uncorrectable", `uncorrectable ECC error encountered|cudaErrorECCUncorrectable|CUDA_ERROR_ECC_UNCORRECTABLE`},
	{"cuda.launch_failure", `unspecified launch failure|cudaErrorLaunchFailure|CUDA_ERROR_LAUNCH_FAILED`},
	{"cuda.no_device", `no CUDA-capable device is detected|cudaErrorNoDevice|CUDA_ERROR_NO_DEVICE`},
	{"cuda.driver_too_old", `CUDA driver version is insufficient|cudaErrorInsufficientDriver`},
	{"cuda.not_initialized", `CUDA_ERROR_NOT_INITIALIZED|cudaErrorInitializationError`},
	{"xid.13", `\bXid \([^)]*\): 13\b`},
	{"xid.31", `\bXid \([^)]*\): 31\b`},
	{"xid.43", `\bXid \([^)]*\): 43\b`},
	{"xid.48", `\bXid \([^)]*\): 48\b`},
	{"xid.63", `\bXid \([^)]*\): 63\b`},
	{"xid.64", `\bXid \([^)]*\): 64\b`},
	{"xid.74", `\bXid \([^)]*\): 74\b`},
	{"xid.79", `\bXid \([^)]*\): 79\b`},
	{"xid.94", `\bXid \([^)]*\): 94\b`},
	{"xid.95", `\bXid \([^)]*\): 95\b`},
	{"nccl.system_error", `ncclSystemError|NCCL error[^\n]*unhandled system error`},
	{"nccl.internal_error", `ncclInternalError|NCCL error[^\n]*internal error`},
	{"nccl.unhandled_cuda_error", `ncclUnhandledCudaError|NCCL error[^\n]*unhandled cuda error`},
	{"nccl.remote_error", `ncclRemoteError|NCCL error[^\n]*remote process exited`},
	{"nccl.invalid_usage", `ncclInvalidUsage|NCCL error[^\n]*invalid usage`},
	{"nccl.watchdog_timeout", `Watchdog caught collective operation timeout`},
	{"py.RuntimeError", `\bRuntimeError:`},
	{"py.torch.OutOfMemoryError", `\btorch\.(?:cuda\.)?OutOfMemoryError\b`},
	{"py.ValueError", `\bValueError:`},
	{"py.KeyError", `\bKeyError:`},
	{"py.ImportError", `\bImportError:`},
	{"py.ModuleNotFoundError", `\bModuleNotFoundError:`},
	{"py.AssertionError", `\bAssertionError\b`},
	{"py.OSError", `\bOSError:`},
	{"py.FileNotFoundError", `\bFileNotFoundError:`},
	{"py.ConnectionError", `\bConnectionError:`},
	{"py.TimeoutError", `\bTimeoutError:`},
	{"py.EngineDeadError", `\bEngineDeadError\b`},
	{"hf.GatedRepoError", `\bGatedRepoError\b`},
	{"hf.RepositoryNotFoundError", `\bRepositoryNotFoundError\b`},
	{"proc.segfault", `Segmentation fault|SIGSEGV`},
	{"proc.core_dumped", `core dumped`},
	{"proc.bad_alloc", `std::bad_alloc`},
	{"proc.terminate_called", `terminate called after throwing`},
	{"proc.killed", `^Killed\s*$`},
	{"env.addr_in_use", `Address already in use|EADDRINUSE`},
	{"env.no_space", `No space left on device|ENOSPC`},
	{"env.permission_denied", `Permission denied|EACCES`},
	{"env.conn_refused", `Connection refused|ECONNREFUSED`},
	{"probe.liveness_failed", `^Liveness probe failed|failed liveness probe, will be restarted`},
	{"probe.readiness_failed", `^Readiness probe failed`},
	{"probe.startup_failed", `^Startup probe failed|failed startup probe, will be restarted`},
	{"probe.errored", `^(?:Liveness|Readiness|Startup) probe errored`},
}

// derivedTypes are the string types of this file: none holds tenant text.
// A group record of them is a redact.Record (tenantRecord).
var derivedTypes = []reflect.Type{
	reflect.TypeFor[sigID](), reflect.TypeFor[kubeName](), reflect.TypeFor[kubeReason](), reflect.TypeFor[word](),
	reflect.TypeFor[types.UID](), reflect.TypeFor[ourError](),
}

// tenantRecord is v, made of derived types, as a group record keeps it.
// A time.Time encodes as RFC 3339.
func tenantRecord(v any) (redact.Record, error) {
	return redact.JSONOf(v, append([]reflect.Type{reflect.TypeFor[time.Time]()}, derivedTypes...)...)
}

// pyOther is a Python exception no row names: a traceback's last line.
const pyOther sigID = "py.other"

// catalogueRow is a compiled catalogue row. A regexp pass over a line
// costs about 30 MB/s, a literal search over 1 GB/s: a row's pattern runs
// only on a line holding one of its keys, the literals one of which every
// match of it holds (requiredLiterals).
type catalogueRow struct {
	id   sigID
	re   *regexp.Regexp
	keys [][]byte
}

var (
	catalogueRows = func() []catalogueRow {
		rows := make([]catalogueRow, len(failureCatalogue))
		for i, r := range failureCatalogue {
			rows[i] = catalogueRow{id: r.id, re: regexp.MustCompile(r.re)}
			parsed, err := syntax.Parse(r.re, syntax.Perl)
			if err != nil {
				panic(err)
			}
			for _, k := range requiredLiterals(parsed) {
				rows[i].keys = append(rows[i].keys, []byte(k))
			}
		}
		return rows
	}()
	pyExceptionRE = regexp.MustCompile(`^(?:(?:[A-Za-z_]\w*\.)*[A-Z]\w*(?:Error|Exception)|Exception):`)
)

// requiredLiterals is a set of literals one of which every match of re
// holds; nil when there is none, and every line is matched.
func requiredLiterals(re *syntax.Regexp) []string {
	switch re.Op {
	case syntax.OpLiteral:
		if re.Flags&syntax.FoldCase != 0 {
			return nil
		}
		return []string{string(re.Rune)}
	case syntax.OpCapture, syntax.OpPlus:
		return requiredLiterals(re.Sub[0])
	case syntax.OpRepeat:
		if re.Min >= 1 {
			return requiredLiterals(re.Sub[0])
		}
	case syntax.OpAlternate:
		var out []string
		for _, sub := range re.Sub {
			l := requiredLiterals(sub)
			if l == nil {
				return nil
			}
			out = append(out, l...)
		}
		return out
	case syntax.OpConcat:
		// Every part is matched: the one whose shortest literal is longest
		// is the most selective.
		var best []string
		for _, sub := range re.Sub {
			if l := requiredLiterals(sub); l != nil && (best == nil || shortest(l) > shortest(best)) {
				best = l
			}
		}
		return best
	}
	return nil
}

// shortest is the length of the shortest of ls.
func shortest(ls []string) int {
	n := len(ls[0])
	for _, l := range ls[1:] {
		n = min(n, len(l))
	}
	return n
}

// mayMatch is whether line holds one of r's keys: false only when r's
// pattern cannot match it.
func (r *catalogueRow) mayMatch(line []byte) bool {
	if r.keys == nil {
		return true
	}
	for _, k := range r.keys {
		if bytes.Contains(line, k) {
			return true
		}
	}
	return false
}

// signature is a catalogue failure and how many lines showed it.
type signature struct {
	ID    sigID `json:"id"`
	Count int   `json:"count"`
}

// countSignatures adds the signatures in line to counts. A line counts
// once per row.
func countSignatures(line []byte, counts map[sigID]int) {
	py := false
	for i := range catalogueRows {
		if r := &catalogueRows[i]; r.mayMatch(line) && r.re.Match(line) {
			counts[r.id]++
			// A named Python exception: a py. row, or a library's (hf.).
			py = py || strings.HasPrefix(string(r.id), "py.") || strings.HasPrefix(string(r.id), "hf.")
		}
	}
	if !py && pyExceptionRE.Match(line) {
		counts[pyOther]++
	}
}

// signaturesOf is counts, in catalogue order.
func signaturesOf(counts map[sigID]int) []signature {
	var out []signature
	for _, r := range failureCatalogue {
		if n := counts[r.id]; n > 0 {
			out = append(out, signature{r.id, n})
		}
	}
	if n := counts[pyOther]; n > 0 {
		out = append(out, signature{pyOther, n})
	}
	return out
}

// scanText is the signatures in s, a termination message or an event's
// message: tenant text.
func scanText(s string) []signature {
	counts := map[sigID]int{}
	for line := range strings.SplitSeq(s, "\n") {
		countSignatures([]byte(line), counts)
	}
	return signaturesOf(counts)
}

// formatSignatures is sigs as the agent logs them ("cuda.oom x2, …"), or
// "none".
func formatSignatures(sigs []signature) string {
	if len(sigs) == 0 {
		return "none"
	}
	parts := make([]string, len(sigs))
	for i, s := range sigs {
		parts[i] = fmt.Sprintf("%s x%d", s.ID, s.Count)
	}
	return strings.Join(parts, ", ")
}

// kubeName is a Kubernetes object or container name: a DNS label or
// subdomain. kubeNameOf makes one; anything else is notAName.
type kubeName string

const notAName kubeName = "(not a name)"

var kubeNameRE = regexp.MustCompile(`^[a-z0-9](?:[-a-z0-9.]{0,251}[a-z0-9])?$`)

func kubeNameOf(s string) kubeName {
	if kubeNameRE.MatchString(s) {
		return kubeName(s)
	}
	return notAName
}

// kubeReason is a Kubernetes reason (an event's, a termination's), a
// CamelCase word. kubeReasonOf makes one; anything else is otherReason.
type kubeReason string

const otherReason kubeReason = "Other"

var kubeReasonRE = regexp.MustCompile(`^[A-Z][A-Za-z]{0,63}$`)

func kubeReasonOf(s string) kubeReason {
	if kubeReasonRE.MatchString(s) {
		return kubeReason(s)
	}
	return otherReason
}

// word is one of nvsnap's own constant words: a run, a probe's kind or
// handler.
type word string

const (
	runPrevious word = "previous"
	runCurrent  word = "current"
)

// ourError is the redacted text of an error nvsnap or the API server
// made, never tenant text: a log read's, an events read's.
type ourError struct{ t redact.Text }

func ourErr(err error) ourError                 { return ourError{redact.Of(err.Error())} }
func (e ourError) String() string               { return e.t.String() }
func (e ourError) Empty() bool                  { return e.t.Empty() }
func (e ourError) MarshalJSON() ([]byte, error) { return e.t.MarshalJSON() }

// UnmarshalJSON reads a record's error back, redacting it again.
func (e *ourError) UnmarshalJSON(b []byte) error { return e.t.UnmarshalJSON(b) }

// logPointer is where a human reads a run's log: kubectl logs -n
// Namespace Pod -c Container [--previous], while the pod is UID.
type logPointer struct {
	Namespace    kubeName  `json:"namespace"`
	Pod          kubeName  `json:"pod"`
	UID          types.UID `json:"uid"`
	Container    kubeName  `json:"container"`
	RestartCount int32     `json:"restartCount"`
	Run          word      `json:"run"`
	// Unverified: the container restarted during the read, so the run read
	// may be a later one.
	Unverified bool `json:"unverified,omitempty"`
}

// logScan is what nvsnap keeps of a run's log: where it is, and the
// failures it shows.
type logScan struct {
	Pointer    logPointer  `json:"pointer"`
	Signatures []signature `json:"signatures,omitempty"`
	Lines      int         `json:"lines"`
	// LongLines counts lines over tenantLineMax, scanned by their head.
	LongLines int `json:"longLines,omitempty"`
	// Cut: the read stopped at tenantLogBytes, before the log's end.
	Cut bool     `json:"cut,omitempty"`
	Err ourError `json:"error,omitzero"`
}

// fields is s as the agent logs it.
func (s logScan) fields() map[string]any {
	f := map[string]any{
		"logPod":          string(s.Pointer.Namespace) + "/" + string(s.Pointer.Pod),
		"logUID":          string(s.Pointer.UID),
		"logContainer":    string(s.Pointer.Container),
		"logRestartCount": s.Pointer.RestartCount,
		"logRun":          string(s.Pointer.Run),
		"logLines":        s.Lines,
		"logSignatures":   formatSignatures(s.Signatures),
	}
	if s.Pointer.Unverified {
		f["logRunUnverified"] = "the container restarted during the read; the run read may be a later one"
	}
	if s.LongLines > 0 {
		f["logLongLines"] = s.LongLines
	}
	if s.Cut {
		f["logCut"] = "the read stopped at its byte bound, before the log's end"
	}
	if !s.Err.Empty() {
		f["logError"] = s.Err.String()
	}
	return f
}

const (
	// tenantLogLines bounds a log read: its last lines.
	tenantLogLines = 2000
	// tenantLogBytes bounds what the scan reads of them. The server's
	// LimitBytes would keep the start of the window and cut its end, where
	// a failure says why; the scan stops here instead, and says so (Cut).
	tenantLogBytes = 64 << 20
	// tenantLineMax bounds a line scanned: a longer one is scanned by its
	// head.
	tenantLineMax = 64 << 10
	// tenantLogScans bounds the tenant logs an agent scans at once; a scan
	// past them waits for a slot until its deadline, then is skipped.
	tenantLogScans = 2
)

// tenantLogOptions reads container's run: its previous run or its current
// one.
func tenantLogOptions(container string, run word) *corev1.PodLogOptions {
	lines := int64(tenantLogLines)
	return &corev1.PodLogOptions{Container: container, Previous: run == runPrevious, TailLines: &lines}
}

const (
	// tenantScanKeep is how long a run's scan is kept for its next reader:
	// the evidence and the agent's log of one failure ask within it.
	tenantScanKeep = 10 * time.Minute
	// tenantScanKept bounds the scans kept.
	tenantScanKept = 256
)

// errScanBusy: every scan slot stayed taken until the scan's deadline.
var errScanBusy = errors.New("scan skipped: busy")

// tenantScanState is an agent's tenant log scans: the slots that bound
// them (tenantLogScans), and the scans kept by run (tenantScanKeep).
type tenantScanState struct {
	once  sync.Once
	slots chan struct{}
	mu    sync.Mutex
	kept  map[scanKey]keptScan
}

// scanKey names a run of a pod's container.
type scanKey struct {
	uid          types.UID
	container    string
	restartCount int32
	run          word
}

type keptScan struct {
	s  logScan
	at time.Time
}

func (t *tenantScanState) init() {
	t.once.Do(func() {
		t.slots = make(chan struct{}, tenantLogScans)
		t.kept = map[scanKey]keptScan{}
	})
}

// acquire takes a slot, waiting for one until ctx is done.
func (t *tenantScanState) acquire(ctx context.Context) error {
	t.init()
	select {
	case t.slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return errScanBusy
	}
}

func (t *tenantScanState) release() { <-t.slots }

// get is the scan kept for k, if any.
func (t *tenantScanState) get(k scanKey, now time.Time) (logScan, bool) {
	t.init()
	t.mu.Lock()
	defer t.mu.Unlock()
	e, ok := t.kept[k]
	if !ok || now.Sub(e.at) > tenantScanKeep {
		return logScan{}, false
	}
	return e.s, true
}

// keep keeps s for k: only a scan that read a log through, and found
// lines in it (an empty log may be one the kubelet does not have yet).
func (t *tenantScanState) keep(k scanKey, s logScan, now time.Time) {
	if !s.Err.Empty() || s.Lines == 0 {
		return
	}
	t.init()
	t.mu.Lock()
	defer t.mu.Unlock()
	for key, e := range t.kept {
		if now.Sub(e.at) > tenantScanKeep {
			delete(t.kept, key)
		}
	}
	if len(t.kept) >= tenantScanKept {
		clear(t.kept)
	}
	t.kept[k] = keptScan{s: s, at: now}
}

// scanTenantLog reads container's run of pod and keeps its signatures and
// where it is: the only reader of a container's log. The log is read by
// the pod's name, and the pod under that name can be a replacement (a
// StatefulSet's, a restore's) by then or become one during the read: a
// replacement's log is not pod's, so its UID is checked before the read
// and after it, and a read of another pod keeps nothing. At most
// tenantLogScans scans read at once; one that finds no slot free by its
// deadline is skipped (errScanBusy). A previous run read through to
// lines is kept tenantScanKeep, by the pod's UID, the container, its
// restart count and the run: the evidence and the agent's log of one
// failure read it once.
func (a *Agent) scanTenantLog(ctx context.Context, pod *corev1.Pod, container string, run word) logScan {
	restarts, _ := containerRestartCount(pod, container)
	s := logScan{Pointer: logPointer{Namespace: kubeNameOf(pod.Namespace), Pod: kubeNameOf(pod.Name), UID: pod.UID,
		Container: kubeNameOf(container), RestartCount: restarts, Run: run}}
	if err := a.tenantScans.acquire(ctx); err != nil {
		s.Err = ourErr(err)
		return s
	}
	defer a.tenantScans.release()
	live, err := a.samePod(ctx, pod)
	if err != nil {
		s.Err = ourErr(err)
		return s
	}
	// The run is named by the live pod's restart count: a run read
	// through once is not read again (tenantScanKeep).
	liveRestarts, known := containerRestartCount(live, container)
	key := scanKey{uid: pod.UID, container: container, restartCount: liveRestarts, run: run}
	if k, ok := a.tenantScans.get(key, time.Now()); known && ok {
		s.Signatures, s.Lines, s.LongLines, s.Cut = k.Signatures, k.Lines, k.LongLines, k.Cut
		return s
	}
	r, err := a.kubeClient.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, tenantLogOptions(container, run)).Stream(ctx)
	if err != nil {
		s.Err = ourErr(err)
		return s
	}
	counts := map[sigID]int{}
	br := bufio.NewReaderSize(r, tenantLineMax)
	read, ended := 0, false
	for !ended && read <= tenantLogBytes {
		line, err := br.ReadSlice('\n')
		read += len(line)
		if len(line) > 0 {
			s.Lines++
			countSignatures(line, counts)
		}
		if err == bufio.ErrBufferFull { // a long line: the rest of it is skipped
			s.LongLines++
			for err == bufio.ErrBufferFull && read <= tenantLogBytes {
				var rest []byte
				rest, err = br.ReadSlice('\n')
				read += len(rest)
			}
		}
		if err != nil && err != bufio.ErrBufferFull {
			if err != io.EOF {
				s.Err = ourErr(err)
			}
			ended = true
		}
	}
	s.Cut = !ended
	_ = r.Close()
	after, err := a.samePod(ctx, pod)
	if err != nil {
		return logScan{Pointer: s.Pointer, Err: ourErr(err)}
	}
	s.Signatures = signaturesOf(counts)
	// A current run that ended with no container ID: the kubelet can serve
	// an earlier run's log for it.
	if run == runCurrent && !currentRunNamed(live, container) {
		s.Pointer.Unverified = true
	}
	// Kept only for a previous run (the kubelet's last terminated
	// container, which a restart does not change; a current run's log
	// grows, and the kubelet picks it by its own status, which can change
	// before the API shows it) when the container did not restart during
	// the read: the run read is then the one key names.
	if now, ok := containerRestartCount(after, container); run == runPrevious && known && ok && now == liveRestarts {
		a.tenantScans.keep(key, s, time.Now())
	}
	return s
}

// currentRunNamed reports whether container's current run in pod is
// named: running or waiting, or ended with a container ID.
func currentRunNamed(pod *corev1.Pod, container string) bool {
	for i := range pod.Status.ContainerStatuses {
		if cs := &pod.Status.ContainerStatuses[i]; cs.Name == container {
			return cs.State.Terminated == nil || cs.State.Terminated.ContainerID != ""
		}
	}
	return true
}

// eventShape is what nvsnap keeps of a pod's event.
type eventShape struct {
	At        time.Time  `json:"at"`
	Reason    kubeReason `json:"reason"`
	Type      kubeReason `json:"type,omitempty"`
	Count     int32      `json:"count,omitempty"`
	Container kubeName   `json:"container,omitempty"`
	// Signatures are the failures its message shows. The message itself is
	// never kept: a kubelet template quotes an image or a container name,
	// and a tenant chooses both.
	Signatures []signature `json:"signatures,omitempty"`
}

var fieldPathRE = regexp.MustCompile(`^spec\.(?:initContainers|containers|ephemeralContainers)\{([a-z0-9-]+)\}$`)

// eventShapeOf is ev as nvsnap keeps it.
func eventShapeOf(ev *corev1.Event) eventShape {
	e := eventShape{At: eventTime(ev).UTC(), Reason: kubeReasonOf(ev.Reason), Type: kubeReasonOf(ev.Type), Count: ev.Count}
	if ev.Type == "" {
		e.Type = ""
	}
	if m := fieldPathRE.FindStringSubmatch(ev.InvolvedObject.FieldPath); m != nil {
		e.Container = kubeNameOf(m[1])
	}
	e.Signatures = scanText(ev.Message)
	return e
}

// String is e on one line, for a failure's reason.
func (e eventShape) String() string {
	s := string(e.Reason)
	if len(e.Signatures) > 0 {
		s += " (" + formatSignatures(e.Signatures) + ")"
	}
	return s
}

// probeShape is what nvsnap keeps of a probe: never its path, command or
// headers, which are the workload's.
type probeShape struct {
	Kind             word     `json:"kind"`
	Handler          word     `json:"handler"`
	Port             int32    `json:"port,omitempty"`
	PortName         kubeName `json:"portName,omitempty"`
	InitialDelayS    int32    `json:"initialDelaySeconds"`
	PeriodS          int32    `json:"periodSeconds"`
	TimeoutS         int32    `json:"timeoutSeconds"`
	FailureThreshold int32    `json:"failureThreshold"`
}

const (
	probeLiveness  word = "liveness"
	probeReadiness word = "readiness"
	probeStartup   word = "startup"
)

// probeShapeOf is p's shape; kind is liveness, readiness or startup.
func probeShapeOf(kind word, p *corev1.Probe) probeShape {
	s := probeShape{Kind: kind, Handler: "unknown", InitialDelayS: p.InitialDelaySeconds, PeriodS: p.PeriodSeconds,
		TimeoutS: p.TimeoutSeconds, FailureThreshold: p.FailureThreshold}
	port := func(p intstr.IntOrString) {
		if p.Type == intstr.String {
			s.PortName = kubeNameOf(p.StrVal)
		} else {
			s.Port = p.IntVal
		}
	}
	switch {
	case p.HTTPGet != nil:
		s.Handler = "http"
		port(p.HTTPGet.Port)
	case p.TCPSocket != nil:
		s.Handler = "tcp"
		port(p.TCPSocket.Port)
	case p.GRPC != nil:
		s.Handler, s.Port = "grpc", p.GRPC.Port
	case p.Exec != nil:
		s.Handler = "exec"
	}
	return s
}

// String is s on one line.
func (s probeShape) String() string {
	h := string(s.Handler)
	switch {
	case s.Port > 0:
		h += fmt.Sprintf(" :%d", s.Port)
	case s.PortName != "":
		h += " :" + string(s.PortName)
	}
	return fmt.Sprintf("%s %s initialDelay=%ds period=%ds timeout=%ds failureThreshold=%d",
		s.Kind, h, s.InitialDelayS, s.PeriodS, s.TimeoutS, s.FailureThreshold)
}

// terminationShape is what nvsnap keeps of a container's termination:
// never its message, which is the workload's; the failures it shows.
type terminationShape struct {
	Reason     kubeReason  `json:"reason"`
	ExitCode   int32       `json:"exitCode"`
	Signal     int32       `json:"signal,omitempty"`
	StartedAt  time.Time   `json:"startedAt"`
	FinishedAt time.Time   `json:"finishedAt"`
	Signatures []signature `json:"signatures,omitempty"`
}

func terminationShapeOf(t *corev1.ContainerStateTerminated) terminationShape {
	return terminationShape{Reason: kubeReasonOf(t.Reason), ExitCode: t.ExitCode, Signal: t.Signal,
		StartedAt: t.StartedAt.UTC(), FinishedAt: t.FinishedAt.UTC(), Signatures: scanText(t.Message)}
}

// sortedEvents is evs, oldest first.
func sortedEvents(evs []corev1.Event) []corev1.Event {
	sorted := append([]corev1.Event(nil), evs...)
	sort.SliceStable(sorted, func(i, j int) bool { return eventTime(&sorted[i]).Before(eventTime(&sorted[j])) })
	return sorted
}
