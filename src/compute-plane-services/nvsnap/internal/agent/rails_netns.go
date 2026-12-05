// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Rails over the NICs pods already hold (RailsConfig.PodNICs). On a cluster
// whose workers take every device-plugin NIC of their node (OCI GB300:
// nvidia.com/mlnxnics, 4 SR-IOV VFs per node, one per GPU), no rails pod
// can get a NIC on a node that runs a worker, and the restoring pod holds
// its node's VFs before the restore fetches. So bedrock-peer runs inside
// pods' own network namespaces instead:
//
//   - destination: the restore placeholder the restorer admitted for this
//     checkpoint (restore_trust.go). Its VFs are in its network namespace
//     from the moment its sandbox exists, before its app starts.
//   - source: a running pod on the source node that holds VFs and whose
//     namespace has the tenant scope the checkpoint was captured under
//     (webhook.CRIUScopeMismatch, the rule a restore is admitted by). Only
//     that checkpoint's directory is served, on the pod's rail address,
//     for the time a fetch asked for.
//
// The agent starts bedrock-peer with nsenter: the pod's network namespace,
// and the mount namespace of the agent pod's rails-tools container (the
// bedrock-peer image: its binary and libraries, the checkpoint directory
// at /data, the node's /dev/infiniband). The process stays in the agent's
// cgroup, which may open the device files; it is told the exact devices of
// that pod (railsNetnsNICs), and bedrock-peer opens only those (nvstor
// --devices NAME,...). It runs with no new privileges and a capability
// bounding set of what a copy needs. It writes nothing into the pod and
// sees nothing of it but its network namespace.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/mux"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// railsNetnsWait bounds finding a pod's process and its VFs' routable GIDs
// before a copy over the pod's NICs is given up for the next tier. The VFs
// are moved into the pod when its sandbox is created; their IPv6 GID comes
// from SLAAC: a router advertisement answered within 0.5 s of the link
// coming up (RFC 4861, MAX_RA_DELAY_TIME) and 1 s of duplicate address
// detection. 15 s is several times that, and small against the minutes an
// HTTP copy of a rails-sized checkpoint takes. A variable for tests.
var railsNetnsWait = 15 * time.Second

// railsNetnsServeReady bounds a server's start in a source pod: opening
// the devices and registering its buffers (about 9 GB). A variable for
// tests.
var railsNetnsServeReady = time.Minute

// railsNetnsSourceWait bounds how long a fetch in a pod's namespace waits
// for its sources (bedrock-peer --wait-s; its default is 30 min).
const railsNetnsSourceWait = time.Minute

// railsNetnsCaps is the capability bounding set of bedrock-peer started in
// a pod's network namespace: lock its registered buffers, and read and
// write checkpoint files with their owners and modes.
const railsNetnsCaps = "-all,+ipc_lock,+chown,+fowner,+dac_override,+dac_read_search,+fsetid"

// railsToolsPIDFile is the file in RailsConfig.ToolsDir where the
// rails-tools container writes its process id.
const railsToolsPIDFile = "tools.pid"

const railsSysfsIB = "/sys/class/infiniband"

// railsPodKey carries, in a fetch's context, the restore placeholder the
// restorer admitted for the checkpoint being fetched.
type railsPodKey struct{}

func withRailsPod(ctx context.Context, pod *corev1.Pod) context.Context {
	return context.WithValue(ctx, railsPodKey{}, pod)
}

func railsPodFrom(ctx context.Context) *corev1.Pod {
	p, _ := ctx.Value(railsPodKey{}).(*corev1.Pod)
	return p
}

func (c RailsConfig) podNICs() bool { return c.PodNICs && c.resourceNICs() && c.ToolsDir != "" }

// railsNIC is an RDMA device of a pod's network namespace and its routable
// RoCE v2 address there.
type railsNIC struct {
	dev  string
	addr net.IP
}

// railsNetnsNICs lists the RDMA devices whose routable RoCE v2 GID is an
// address of process pid's network namespace: that pod's VFs, by device
// name. sysfsIB is /sys/class/infiniband; procBase the node's /proc.
func railsNetnsNICs(procBase, sysfsIB string, pid int) ([]railsNIC, error) {
	addrs, err := netnsAddrs(procBase, pid)
	if err != nil {
		return nil, err
	}
	devs, err := os.ReadDir(sysfsIB)
	if err != nil {
		return nil, err
	}
	var out []railsNIC
	for _, d := range devs {
		port := filepath.Join(sysfsIB, d.Name(), "ports", "1")
		gids, err := os.ReadDir(filepath.Join(port, "gids"))
		if err != nil {
			continue
		}
		var best net.IP
		for _, g := range gids {
			t, _ := os.ReadFile(filepath.Join(port, "gid_attrs", "types", g.Name())) //nolint:gosec // sysfs, names from its listing
			if strings.TrimSpace(string(t)) != "RoCE v2" {
				continue
			}
			b, err := os.ReadFile(filepath.Join(port, "gids", g.Name())) //nolint:gosec // as above
			if err != nil {
				continue
			}
			ip := net.ParseIP(strings.TrimSpace(string(b)))
			if ip == nil || ip.IsUnspecified() || ip.IsLinkLocalUnicast() || !addrs[ip.String()] {
				continue
			}
			// An IPv4 GID (::ffff:a.b.c.d) is preferred, as bedrock-peer
			// prefers it.
			if best == nil || (ip.To4() != nil && best.To4() == nil) {
				best = ip
			}
		}
		if best != nil {
			out = append(out, railsNIC{dev: d.Name(), addr: best})
		}
	}
	slices.SortFunc(out, func(x, y railsNIC) int { return strings.Compare(x.dev, y.dev) })
	return out, nil
}

// netnsAddrs is the set of addresses (net.IP.String) of process pid's
// network namespace: IPv6 from net/if_inet6, IPv4 from the local host
// routes of net/fib_trie.
func netnsAddrs(procBase string, pid int) (map[string]bool, error) {
	base := filepath.Join(procBase, strconv.Itoa(pid), "net")
	addrs := map[string]bool{}
	b, err := os.ReadFile(filepath.Join(base, "if_inet6")) //nolint:gosec // the node's /proc
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	for _, line := range strings.Split(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) < 6 || len(f[0]) != 32 {
			continue
		}
		raw, err := hex.DecodeString(f[0])
		if err != nil {
			continue
		}
		addrs[net.IP(raw).String()] = true
	}
	if t, err := os.ReadFile(filepath.Join(base, "fib_trie")); err == nil { //nolint:gosec // the node's /proc
		for a := range fibTrieLocal(string(t)) {
			addrs[a] = true
		}
	}
	return addrs, nil
}

// fibTrieLocal reads the local addresses (/32 host LOCAL) of a
// /proc/<pid>/net/fib_trie.
func fibTrieLocal(text string) map[string]bool {
	out := map[string]bool{}
	var last string
	sc := bufio.NewScanner(strings.NewReader(text))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		switch {
		case strings.HasPrefix(line, "|-- "):
			last = strings.TrimPrefix(line, "|-- ")
		case strings.HasPrefix(line, "/32 host LOCAL") && last != "":
			if ip := net.ParseIP(last); ip != nil {
				out[ip.String()] = true
			}
		}
	}
	return out
}

// notHostNetns refuses a process that shares the node's network namespace
// (a hostNetwork pod): its NICs are not the pod's own.
func notHostNetns(procBase string, pid int) error {
	var host, theirs syscall.Stat_t
	if err := syscall.Stat(filepath.Join(procBase, "1", "ns", "net"), &host); err != nil {
		return err
	}
	if err := syscall.Stat(filepath.Join(procBase, strconv.Itoa(pid), "ns", "net"), &theirs); err != nil {
		return err
	}
	if host.Ino == theirs.Ino && host.Dev == theirs.Dev {
		return errors.New("the pod shares the node's network namespace")
	}
	return nil
}

// railsPodPID finds a running container's process of pod, waiting for one
// to start until ctx ends. Every container of a pod shares its network
// namespace; the placeholder's first init container starts right after its
// sandbox.
func (a *Agent) railsPodPID(ctx context.Context, pod *corev1.Pod) (int, error) {
	if a.runtime == nil {
		return 0, errors.New("no container runtime client")
	}
	var names []string
	for _, c := range pod.Spec.InitContainers {
		names = append(names, c.Name)
	}
	for _, c := range pod.Spec.Containers {
		names = append(names, c.Name)
	}
	for {
		for _, n := range names {
			info, err := a.runtime.FindContainerByPod(ctx, pod.Namespace, pod.Name, n)
			if err == nil && info != nil && info.PID > 0 {
				return int(info.PID), nil
			}
		}
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("no running container of pod %s/%s: %w", pod.Namespace, pod.Name, ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// railsToolsPID is the rails-tools container's process, whose mount
// namespace bedrock-peer runs in.
func (a *Agent) railsToolsPID() (int, error) {
	b, err := os.ReadFile(filepath.Join(a.config.Rails.ToolsDir, railsToolsPIDFile))
	if err != nil {
		return 0, fmt.Errorf("the rails-tools container: %w", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil || pid <= 1 {
		return 0, fmt.Errorf("the rails-tools container wrote pid %q", strings.TrimSpace(string(b)))
	}
	return pid, nil
}

// railsNetnsArgs is the command that runs bedrock-peer with args in the
// network namespace of netPID and the mount namespace of toolsPID, with no
// new privileges and the railsNetnsCaps bounding set. files go at
// descriptors 3 onward (exec.Cmd.ExtraFiles).
func railsNetnsArgs(procBase string, netPID, toolsPID int, args []string) (cmd []string, files []*os.File, err error) {
	netArgs, netFiles, err := nsenterByFD(procBase, netPID, []string{"net"}, false, 3)
	if err != nil {
		return nil, nil, fmt.Errorf("the pod's network namespace: %w", err)
	}
	mntArgs, mntFiles, err := nsenterByFD(procBase, toolsPID, []string{"mnt"}, false, 3+len(netFiles))
	if err != nil {
		closeFiles(netFiles)
		return nil, nil, fmt.Errorf("the rails-tools mount namespace: %w", err)
	}
	cmd = append(cmd, "nsenter")
	cmd = append(cmd, netArgs...)
	cmd = append(cmd, mntArgs...)
	cmd = append(cmd, "--", "setpriv", "--no-new-privs", "--inh-caps=-all", "--bounding-set="+railsNetnsCaps,
		"--", "bedrock-peer")
	cmd = append(cmd, args...)
	return cmd, append(netFiles, mntFiles...), nil
}

// railsNetnsEnv is bedrock-peer's environment: the rails secret and a
// path; nothing else of the agent's.
func railsNetnsEnv(secret string) []string {
	return []string{"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin", "BEDROCK_PEER_SECRET=" + secret}
}

// railsNetnsCommand builds the exec.Cmd of railsNetnsArgs. The caller
// closes files once the command has started.
func (a *Agent) railsNetnsCommand(ctx context.Context, netPID int, args []string) (*exec.Cmd, []*os.File, error) {
	secret := os.Getenv("BEDROCK_PEER_SECRET")
	if secret == "" {
		return nil, nil, errors.New("no rails secret in the agent's environment (BEDROCK_PEER_SECRET)")
	}
	tools, err := a.railsToolsPID()
	if err != nil {
		return nil, nil, err
	}
	procBase := hostProcBase()
	if err := notHostNetns(procBase, netPID); err != nil {
		return nil, nil, err
	}
	argv, files, err := railsNetnsArgs(procBase, netPID, tools, args)
	if err != nil {
		return nil, nil, err
	}
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...) //nolint:gosec // fixed tool; the arguments are built here
	cmd.ExtraFiles = files
	cmd.Env = railsNetnsEnv(secret)
	// Gone with the agent: nothing keeps a copy or a server in a pod's
	// namespace once the agent that bounds it is gone.
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	return cmd, files, nil
}

// waitRailsNetnsNICs waits, until ctx ends, for pid's namespace to show
// want NICs with a routable GID, and returns the ones it shows then (none
// is an error).
func waitRailsNetnsNICs(ctx context.Context, procBase string, pid int, want int64) ([]railsNIC, error) {
	var nics []railsNIC
	var err error
	for {
		nics, err = railsNetnsNICs(procBase, railsSysfsIB, pid)
		if err == nil && int64(len(nics)) >= max(want, 1) {
			return nics, nil
		}
		select {
		case <-ctx.Done():
			if len(nics) > 0 {
				return nics, nil
			}
			if err == nil {
				err = errors.New("no RDMA NIC with a routable RoCE v2 address")
			}
			return nil, fmt.Errorf("%w after %s", err, railsNetnsWait)
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func nicNames(nics []railsNIC) string {
	n := make([]string, len(nics))
	for i, x := range nics {
		n[i] = x.dev
	}
	return strings.Join(n, ",")
}

// fetchInPodNetns copies checkpointID from sources into localDir with
// bedrock-peer in pod's network namespace, on pod's NICs.
func (a *Agent) fetchInPodNetns(ctx context.Context, pod *corev1.Pod, checkpointID string, sources []string, timeout time.Duration) (*railsFetchResult, error) {
	wctx, cancel := context.WithTimeout(ctx, railsNetnsWait)
	pid, err := a.railsPodPID(wctx, pod)
	var nics []railsNIC
	if err == nil {
		nics, err = waitRailsNetnsNICs(wctx, hostProcBase(), pid, podResourceRequest(pod, corev1.ResourceName(a.config.Rails.NICResource)))
	}
	cancel()
	if err != nil {
		return nil, fmt.Errorf("%w: pod %s/%s: %w", errRailsUnavailable, pod.Namespace, pod.Name, err)
	}
	args := []string{"fetch"}
	for _, s := range sources {
		args = append(args, "--source", s)
	}
	// --wait-s: the sources reported listening just before; one that
	// cannot be reached in a minute will not be, and the next tier is
	// waiting.
	args = append(args, "--wait-s", strconv.Itoa(int(railsNetnsSourceWait/time.Second)), "--prefix", checkpointID, "--devices", nicNames(nics),
		"--dest", railsMountPath+"/"+checkpointID, "--connections", strconv.Itoa(a.config.Rails.connections()), "--json")
	fctx, fcancel := context.WithTimeout(ctx, timeout)
	defer fcancel()
	cmd, files, err := a.railsNetnsCommand(fctx, pid, args)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errRailsUnavailable, err)
	}
	var out, stderr bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &limitedBuffer{buf: &stderr, max: 64 << 10}
	a.log.WithFields(map[string]interface{}{"checkpoint_id": checkpointID, "pod": pod.Namespace + "/" + pod.Name,
		"devices": nicNames(nics), "sources": sources}).Info("rails: fetch started in the restoring pod's network namespace")
	err = cmd.Start()
	closeFiles(files)
	if err != nil {
		return nil, fmt.Errorf("%w: start bedrock-peer: %w", errRailsUnavailable, err)
	}
	werr := cmd.Wait()
	exit := 0
	var ee *exec.ExitError
	if errors.As(werr, &ee) {
		exit = ee.ExitCode()
	} else if werr != nil {
		exit = -1
	}
	reason := strings.TrimSpace(lastLine(stderr.String()))
	if fctx.Err() != nil {
		reason = "timed out after " + timeout.String()
	}
	return parseFetchOutput(exit, out.String(), reason)
}

func lastLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.LastIndexByte(s, '\n'); i >= 0 {
		return s[i+1:]
	}
	return s
}

// limitedBuffer keeps the first max bytes written to it.
type limitedBuffer struct {
	buf *bytes.Buffer
	max int
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	if room := l.max - l.buf.Len(); room > 0 {
		l.buf.Write(p[:min(len(p), room)])
	}
	return len(p), nil
}

// ── Source side ─────────────────────────────────────────────────────────

// railsPodServe is a bedrock-peer server this agent runs in a pod's
// network namespace for one checkpoint.
type railsPodServe struct {
	pod   types.UID
	slot  int
	addr  string
	until time.Time
	cmd   *exec.Cmd
	done  chan struct{}
}

// railsPodServes are the servers this agent runs, by checkpoint id.
type railsPodServes struct {
	mu sync.Mutex
	m  map[string]*railsPodServe
}

// railsPodServeSlots is how many checkpoints one pod serves at once; each
// takes its own ports (four rails from Port + 4·slot).
const railsPodServeSlots = 4

// podServeRequest is the body of POST /v1/rails/pod-serve/{id}.
type podServeRequest struct {
	Until time.Time `json:"until"`
}

// podServeResponse names the server: the pod's rail address and port.
type podServeResponse struct {
	Address string `json:"address"`
}

// railsPodServeHandler serves a checkpoint of this node from the network
// namespace of a pod here that holds NICs and is of the checkpoint's
// tenant scope, until the time asked (at most the rails pod's limit).
func (a *Agent) railsPodServeHandler(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	var req podServeRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req); err != nil || id == "" {
		http.Error(w, "checkpoint id and until required", http.StatusBadRequest)
		return
	}
	if !a.config.Rails.podNICs() {
		http.Error(w, "rails over pod NICs is off", http.StatusNotFound)
		return
	}
	until := req.Until
	if limit := time.Now().Add(railsServeMaxLife); until.After(limit) {
		until = limit
	}
	addr, err := a.podServe(r.Context(), id, until)
	if err != nil {
		a.log.WithError(err).WithField("checkpoint_id", id).Info("rails: cannot serve the checkpoint from a pod's NICs")
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(podServeResponse{Address: addr})
}

// podServe starts, or extends, a server of checkpoint id in a pod of its
// scope on this node, and returns its address.
func (a *Agent) podServe(ctx context.Context, id string, until time.Time) (string, error) {
	s := &a.railsPodServes
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.m == nil {
		s.m = map[string]*railsPodServe{}
	}
	if cur, ok := s.m[id]; ok {
		select {
		case <-cur.done:
			delete(s.m, id)
		default:
			if until.After(cur.until) {
				cur.until = until
			}
			return cur.addr, nil
		}
	}
	if !localCheckpointComplete(a.config.CheckpointDir, id) {
		return "", fmt.Errorf("checkpoint %s is not complete on this node", id)
	}
	scopeOf, err := a.checkpointScope(ctx, id)
	if err != nil {
		return "", err
	}
	pods, err := a.railsServeCandidates(ctx, scopeOf)
	if err != nil {
		return "", err
	}
	for _, p := range pods {
		slot := s.freeSlot(p.UID)
		if slot < 0 {
			continue
		}
		srv, err := a.startPodServe(ctx, p, id, slot, until)
		if err != nil {
			a.log.WithError(err).WithFields(map[string]interface{}{"pod": p.Namespace + "/" + p.Name, "checkpoint_id": id}).
				Info("rails: cannot serve from this pod's NICs; trying the next")
			continue
		}
		s.m[id] = srv
		go a.reapPodServe(id, srv)
		return srv.addr, nil
	}
	return "", fmt.Errorf("no running pod on this node holds %s in the checkpoint's tenant scope", a.config.Rails.NICResource)
}

func (s *railsPodServes) freeSlot(pod types.UID) int {
	used := map[int]bool{}
	for _, v := range s.m {
		select {
		case <-v.done:
			continue
		default:
		}
		if v.pod == pod {
			used[v.slot] = true
		}
	}
	for i := range railsPodServeSlots {
		if !used[i] {
			return i
		}
	}
	return -1
}

// checkpointScope returns a check of a namespace's tenant scope against
// the capture record of checkpoint id: "" when the namespace may hold it.
func (a *Agent) checkpointScope(ctx context.Context, id string) (func(ns string) (string, error), error) {
	c := a.criuRestorer()
	hash, err := c.checkpointHash(ctx, id)
	if err != nil || hash == "" {
		return nil, fmt.Errorf("checkpoint %s: no content hash to find its capture record (%v)", id, err)
	}
	man, found, err := c.captureRecord(ctx, hash)
	if err != nil || !found {
		return nil, fmt.Errorf("checkpoint %s: no capture record (%v)", id, err)
	}
	if got := webhook.CRIUCheckpointID(man); got != id {
		return nil, fmt.Errorf("the capture record of checkpoint %s names %q", id, got)
	}
	return func(ns string) (string, error) {
		scope, err := a.criuGroupScope(ctx, ns)
		if err != nil {
			return "", err
		}
		return webhook.CRIUScopeMismatch(man, scope), nil
	}, nil
}

// railsServeCandidates are the pods on this node whose network namespace
// may serve a checkpoint: running, not on the host network, holding
// NICResource, of the checkpoint's tenant scope.
func (a *Agent) railsServeCandidates(ctx context.Context, scopeOf func(ns string) (string, error)) ([]*corev1.Pod, error) {
	list, err := a.kubeClient.CoreV1().Pods("").List(ctx, metav1.ListOptions{FieldSelector: "spec.nodeName=" + a.config.NodeName})
	if err != nil {
		return nil, err
	}
	res := corev1.ResourceName(a.config.Rails.NICResource)
	var out []*corev1.Pod
	for i := range list.Items {
		p := &list.Items[i]
		if p.Spec.NodeName != a.config.NodeName || p.Status.Phase != corev1.PodRunning || p.DeletionTimestamp != nil ||
			p.Spec.HostNetwork || podResourceRequest(p, res) < 1 || p.Namespace == a.config.Rails.Namespace {
			continue
		}
		why, err := scopeOf(p.Namespace)
		if err != nil || why != "" {
			continue
		}
		out = append(out, p)
	}
	slices.SortFunc(out, func(x, y *corev1.Pod) int { return strings.Compare(x.Namespace+"/"+x.Name, y.Namespace+"/"+y.Name) })
	return out, nil
}

// startPodServe starts bedrock-peer serve of checkpoint id in pod's network
// namespace: that directory only, on the pod's first rail address, on the
// ports of slot, and waits for it to listen.
func (a *Agent) startPodServe(ctx context.Context, pod *corev1.Pod, id string, slot int, until time.Time) (*railsPodServe, error) {
	cfg := a.config.Rails
	wctx, cancel := context.WithTimeout(ctx, railsNetnsWait)
	pid, err := a.railsPodPID(wctx, pod)
	var nics []railsNIC
	if err == nil {
		nics, err = waitRailsNetnsNICs(wctx, hostProcBase(), pid, podResourceRequest(pod, corev1.ResourceName(cfg.NICResource)))
	}
	cancel()
	if err != nil {
		return nil, err
	}
	port := cfg.port() + 4*slot
	ready := filepath.Join(cfg.ToolsDir, "serve-"+id+".ready")
	_ = os.Remove(ready)
	args := railsPodServeArgs(cfg, id, nics, port, ready)
	// Not the request's context: the server outlives the request.
	cmd, files, err := a.railsNetnsCommand(context.WithoutCancel(ctx), pid, args)
	if err != nil {
		return nil, err
	}
	cmd.Stdout, cmd.Stderr = io.Discard, &limitedBuffer{buf: &bytes.Buffer{}, max: 64 << 10}
	err = cmd.Start()
	closeFiles(files)
	if err != nil {
		return nil, err
	}
	srv := &railsPodServe{pod: pod.UID, slot: slot, until: until, cmd: cmd, done: make(chan struct{}),
		addr: net.JoinHostPort(nics[0].addr.String(), strconv.Itoa(port))}
	go func() { _ = cmd.Wait(); close(srv.done) }()
	deadline := time.Now().Add(railsNetnsServeReady)
	for {
		if _, err := os.Stat(ready); err == nil {
			a.log.WithFields(map[string]interface{}{"pod": pod.Namespace + "/" + pod.Name, "checkpoint_id": id,
				"address": srv.addr, "devices": nicNames(nics), "until": until.UTC().Format(time.RFC3339)}).
				Info("rails: serving a checkpoint from a pod's network namespace")
			return srv, nil
		}
		select {
		case <-srv.done:
			return nil, fmt.Errorf("bedrock-peer serve exited before listening")
		case <-time.After(250 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			<-srv.done
			return nil, fmt.Errorf("bedrock-peer serve not listening after %s", railsNetnsServeReady)
		}
	}
}

// railsPodServeArgs serves checkpoint id's directory only, as the
// directory id (so a fetch names it with --prefix as from a rails pod), on
// the pod's first rail address, from the exact devices of the pod.
func railsPodServeArgs(cfg RailsConfig, id string, nics []railsNIC, port int, ready string) []string {
	return []string{"serve", "--root", railsMountPath + "/" + id, "--export-as", id,
		"--listen", nics[0].addr.String(), "--port", strconv.Itoa(port), "--devices", nicNames(nics),
		"--max-fetchers", strconv.Itoa(cfg.serveMaxFetchers()), "--ready-file", ready}
}

// reapPodServe stops srv once its time has passed.
func (a *Agent) reapPodServe(id string, srv *railsPodServe) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-srv.done:
			a.dropPodServe(id, srv)
			return
		case <-t.C:
		}
		a.railsPodServes.mu.Lock()
		over := time.Now().After(srv.until)
		a.railsPodServes.mu.Unlock()
		if over {
			_ = srv.cmd.Process.Kill()
			<-srv.done
			a.dropPodServe(id, srv)
			a.log.WithField("checkpoint_id", id).Info("rails: stopped serving a checkpoint from a pod's network namespace; its time passed")
			return
		}
	}
}

func (a *Agent) dropPodServe(id string, srv *railsPodServe) {
	a.railsPodServes.mu.Lock()
	defer a.railsPodServes.mu.Unlock()
	if a.railsPodServes.m[id] == srv {
		delete(a.railsPodServes.m, id)
	}
}

// requestPodServe asks the agent at base to serve checkpoint id from a pod
// of its node until until; it returns the server's address.
func requestPodServe(ctx context.Context, client *http.Client, base, id string, until time.Time) (string, error) {
	body, _ := json.Marshal(podServeRequest{Until: until})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/rails/pod-serve/"+url.PathEscape(id), bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(b)))
	}
	var out podServeResponse
	if err := json.Unmarshal(b, &out); err != nil || out.Address == "" {
		return "", fmt.Errorf("no server address in %q", strings.TrimSpace(string(b)))
	}
	if _, _, err := net.SplitHostPort(out.Address); err != nil {
		return "", fmt.Errorf("server address %q: %w", out.Address, err)
	}
	return out.Address, nil
}
