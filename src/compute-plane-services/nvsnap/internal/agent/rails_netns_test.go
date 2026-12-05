// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"

	"github.com/sirupsen/logrus"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/runtime"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func podNICsRailsConfig(t *testing.T) RailsConfig {
	cfg := resourceRailsConfig()
	cfg.PodNICs = true
	cfg.ToolsDir = t.TempDir()
	cfg.AgentPod, cfg.AgentPodNamespace, cfg.AgentPodUID = "nvsnap-agent-x", "nvsnap-system", "agent-uid"
	cfg.SecretFile = "/run/nvsnap-rails-secret/secret"
	return cfg
}

// fakeIB writes a /sys/class/infiniband: per device, GID index → (GID,
// type).
func fakeIB(t *testing.T, devs map[string]map[int][2]string) string {
	t.Helper()
	root := t.TempDir()
	for dev, gids := range devs {
		port := filepath.Join(root, dev, "ports", "1")
		for _, d := range []string{"gids", "gid_attrs/types"} {
			if err := os.MkdirAll(filepath.Join(port, d), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		for i, g := range gids {
			_ = os.WriteFile(filepath.Join(port, "gids", strconv.Itoa(i)), []byte(g[0]+"\n"), 0o600)
			_ = os.WriteFile(filepath.Join(port, "gid_attrs", "types", strconv.Itoa(i)), []byte(g[1]+"\n"), 0o600)
		}
	}
	return root
}

// fakeProcNet writes <procBase>/<pid>/net/{if_inet6,fib_trie}.
func fakeProcNet(t *testing.T, procBase string, pid int, ifInet6, fibTrie string) {
	t.Helper()
	d := filepath.Join(procBase, strconv.Itoa(pid), "net")
	if err := os.MkdirAll(d, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(d, "if_inet6"), []byte(ifInet6), 0o600)
	_ = os.WriteFile(filepath.Join(d, "fib_trie"), []byte(fibTrie), 0o600)
}

const zeroGID = "0000:0000:0000:0000:0000:0000:0000:0000"

// The pod's NICs are the devices whose routable RoCE v2 GID is an address
// of its network namespace, read on a GB300 cluster 2026-12-04: this pod's four VFs,
// not another pod's VF, not the physical functions (no GIDs), not a
// link-local or RoCE v1 entry.
func TestRailsNetnsNICs_ThePodsVFsOnly(t *testing.T) {
	ib := fakeIB(t, map[string]map[int][2]string{
		"rdma_vf_rail0": {
			0: {"fe80:0000:0000:0000:009f:6bff:fef9:309d", "IB/RoCE v1"},
			1: {"fe80:0000:0000:0000:009f:6bff:fef9:309d", "RoCE v2"},
			2: {"fdcd:8200:3957:40ea:009f:6bff:fef9:309d", "IB/RoCE v1"},
			3: {"fdcd:8200:3957:40ea:009f:6bff:fef9:309d", "RoCE v2"},
		},
		"rdma_vf_rail1": {3: {"fdcd:8200:3a57:40ea:004c:dfff:fe8e:3dcd", "RoCE v2"}},
		"other_pod_vf":  {3: {"fdcd:8200:3957:40de:003a:2fff:fe4c:65f3", "RoCE v2"}},
		"rdma_rail0":    {0: {zeroGID, ""}},
		"ipv4_vf":       {3: {"0000:0000:0000:0000:0000:ffff:c0a8:0105", "RoCE v2"}},
	})
	proc := t.TempDir()
	fakeProcNet(t, proc, 42,
		"fe80000000000000009f6bfffef9309d 1c 40 20 80     net3\n"+
			"fdcd8200395740ea009f6bfffef9309d 1c 40 00 00     net3\n"+
			"fdcd82003a5740ea004cdffffe8e3dcd 1d 40 00 00     net4\n",
		"Local:\n  +-- 0.0.0.0/0 3 0 5\n     |-- 192.168.1.5\n        /32 host LOCAL\n     |-- 192.168.1.0\n        /24 link UNICAST\n")
	nics, err := railsNetnsNICs(proc, ib, 42, sameNetns)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, n := range nics {
		got = append(got, n.dev+"="+n.addr.String())
	}
	want := []string{
		"ipv4_vf=192.168.1.5",
		"rdma_vf_rail0=fdcd:8200:3957:40ea:9f:6bff:fef9:309d",
		"rdma_vf_rail1=fdcd:8200:3a57:40ea:4c:dfff:fe8e:3dcd",
	}
	if !slices.Equal(got, want) {
		t.Errorf("NICs %v, want %v", got, want)
	}
}

func TestFibTrieLocal(t *testing.T) {
	got := fibTrieLocal("Main:\n  +-- 0.0.0.0/0\n     |-- 10.245.46.75\n        /32 host LOCAL\n     |-- 10.245.46.0\n        /24 link UNICAST\n")
	if !got["10.245.46.75"] || len(got) != 1 {
		t.Errorf("local %v, want only 10.245.46.75", got)
	}
}

// A pod on the node's network namespace is refused: its NICs are the
// node's.
func TestNotHostNetns(t *testing.T) {
	proc := t.TempDir()
	for _, p := range []string{"1", "7", "8"} {
		_ = os.MkdirAll(filepath.Join(proc, p, "ns"), 0o755)
	}
	_ = os.WriteFile(filepath.Join(proc, "1", "ns", "net"), nil, 0o600)
	_ = os.WriteFile(filepath.Join(proc, "7", "ns", "net"), nil, 0o600)
	if err := os.Link(filepath.Join(proc, "1", "ns", "net"), filepath.Join(proc, "8", "ns", "net")); err != nil {
		t.Fatal(err)
	}
	if err := notHostNetns(proc, 7); err != nil {
		t.Errorf("own namespace refused: %v", err)
	}
	if err := notHostNetns(proc, 8); err == nil {
		t.Error("the node's namespace accepted")
	}
}

// selfContainer is a "container id" this test process's cgroup holds, for
// pidInContainer.
func selfContainer(t *testing.T) railsProc {
	t.Helper()
	b, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		t.Skipf("no /proc/self/cgroup: %v", err)
	}
	last := strings.TrimSpace(string(b))
	last = last[strings.LastIndexAny(last, "/:")+1:]
	if len(last) < 12 {
		t.Skipf("this process's cgroup %q is too short to stand for a container id", last)
	}
	return railsProc{pid: os.Getpid(), container: last}
}

// bedrock-peer runs in the pod's network namespace and the tools mount
// namespace, both by descriptor, with no new privileges and only the
// capabilities a copy needs.
func TestRailsNetnsArgs(t *testing.T) {
	self := selfContainer(t)
	if os.Getpid() <= 1 {
		t.Skip("runs as pid 1")
	}
	argv, files, err := railsNetnsArgs("/proc", self, self, []string{"fetch", "--json"})
	if err != nil {
		if strings.Contains(err.Error(), "node's network namespace") {
			t.Skip("this test runs in the node's network namespace")
		}
		t.Skipf("cannot open this process's namespaces here: %v", err)
	}
	defer closeFiles(files)
	want := []string{"nsenter", "--net=/proc/self/fd/3", "--mount=/proc/self/fd/4", "--",
		"setpriv", "--no-new-privs", "--inh-caps=-all", "--bounding-set=" + railsNetnsCaps, "--", "bedrock-peer", "fetch", "--json"}
	if !slices.Equal(argv, want) {
		t.Errorf("argv %q\nwant %q", argv, want)
	}
	if len(files) != 2 {
		t.Errorf("%d descriptors, want 2", len(files))
	}
	env := railsNetnsEnv("s3cret")
	if len(env) != 2 || !slices.Contains(env, "BEDROCK_PEER_SECRET=s3cret") {
		t.Errorf("env %v: want only PATH and the secret", env)
	}
}

// The bounding set keeps nothing that reads what file modes forbid beyond
// the checkpoint copy, administers the system or the network.
func TestRailsNetnsCaps(t *testing.T) {
	for _, c := range []string{"dac_read_search", "sys_admin", "net_admin", "net_raw", "sys_ptrace", "setuid", "setgid"} {
		if strings.Contains(railsNetnsCaps, "+"+c) {
			t.Errorf("bounding set keeps %s", c)
		}
	}
}

// A process that is not the container the runtime named (its pid reused,
// or a stale record) is refused before any namespace is entered.
func TestRailsNetnsArgs_RefusesAProcessOutsideItsContainer(t *testing.T) {
	self := selfContainer(t)
	stale := railsProc{pid: self.pid, container: "0123456789abcdef0123456789abcdef"}
	if _, _, err := railsNetnsArgs("/proc", self, stale, []string{"fetch"}); err == nil || !strings.Contains(err.Error(), "is not container") {
		t.Errorf("a tools process outside its container: %v", err)
	}
	if _, _, err := railsNetnsArgs("/proc", stale, self, []string{"fetch"}); err == nil || !strings.Contains(err.Error(), "is not container") {
		t.Errorf("a pod process outside its container: %v", err)
	}
}

func TestPidInContainer(t *testing.T) {
	proc := t.TempDir()
	const id = "4f1c2a9e8b7d6c5b4a39281706f5e4d3c2b1a0918273645546372819a0b1c2d3"
	write := func(pid int, text string) {
		_ = os.MkdirAll(filepath.Join(proc, strconv.Itoa(pid)), 0o755)
		_ = os.WriteFile(filepath.Join(proc, strconv.Itoa(pid), "cgroup"), []byte(text), 0o600)
	}
	write(10, "0::/kubepods.slice/kubepods-pod1.slice/crio-"+id+".scope\n")
	write(11, "0::/kubepods/burstable/pod1/"+id+"\n")
	write(12, "0::/kubepods.slice/kubepods-pod2.slice/crio-ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff.scope\n")
	for pid, want := range map[int]bool{10: true, 11: true, 12: false, 13: false} {
		if got := pidInContainer(proc, pid, id); got != want {
			t.Errorf("pid %d: %v, want %v", pid, got, want)
		}
	}
	if pidInContainer(proc, 10, "") || pidInContainer(proc, 10, "crio") {
		t.Error("an empty or short id matched")
	}
	if pidInContainer(proc, 1, id) {
		t.Error("pid 1 matched")
	}
}

// labelRuntime answers FindContainerByPod with one container.
type labelRuntime struct {
	pidRuntime
	podUID string
}

func (r labelRuntime) FindContainerByPod(_ context.Context, _, _, name string) (*runtime.ContainerInfo, error) {
	return &runtime.ContainerInfo{Name: name, PID: r.pid, ID: r.id, Labels: map[string]string{"io.kubernetes.pod.uid": r.podUID}}, nil
}

// The tools container is found through the runtime by the agent's pod and
// checked: another pod of that name, or a pid no longer the container's
// (a stale record), is refused.
func TestRailsToolsProc(t *testing.T) {
	proc := t.TempDir()
	const id = "4f1c2a9e8b7d6c5b4a39281706f5e4d3c2b1a0918273645546372819a0b1c2d3"
	_ = os.MkdirAll(filepath.Join(proc, "77"), 0o755)
	_ = os.WriteFile(filepath.Join(proc, "77", "cgroup"), []byte("0::/kubepods.slice/crio-"+id+".scope\n"), 0o600)
	c := newRailsCluster(t)
	a, _ := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	for name, tc := range map[string]struct {
		rt   labelRuntime
		want bool
	}{
		"the tools container": {labelRuntime{pidRuntime{pid: 77, id: id}, "agent-uid"}, true},
		"another pod":         {labelRuntime{pidRuntime{pid: 77, id: id}, "other-uid"}, false},
		"stale pid":           {labelRuntime{pidRuntime{pid: 77, id: "ffffffffffffffffffffffffffffffff"}, "agent-uid"}, false},
		"not running":         {labelRuntime{pidRuntime{pid: 0, id: id}, "agent-uid"}, false},
	} {
		a.runtime = tc.rt
		p, err := a.railsContainerProc(t.Context(), proc, "nvsnap-system", "nvsnap-agent-x", "agent-uid", railsToolsContainer)
		if (err == nil) != tc.want || (tc.want && p.pid != 77) {
			t.Errorf("%s: %+v %v, want ok=%v", name, p, err, tc.want)
		}
	}
}

// Pdeathsig fires when the thread that started the child exits. A copy
// started from a goroutine whose locked thread then exits must live on.
func TestStartPinned_SurvivesTheStartersThread(t *testing.T) {
	cmd := exec.Command("sleep", "30")
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	started := make(chan (<-chan error), 1)
	go func() {
		goruntime.LockOSThread()
		// Never unlocked: the runtime ends this thread when the goroutine
		// returns, as companion_tools.go's does.
		done, err := startPinned(cmd)
		if err != nil {
			t.Error(err)
			close(started)
			return
		}
		started <- done
	}()
	done, ok := <-started
	if !ok {
		return
	}
	select {
	case err := <-done:
		t.Fatalf("the copy died with its starter's thread: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
	_ = cmd.Process.Kill()
	<-done
}

// A copy or a server in a pod's namespace stops once its pod is gone,
// being deleted, or replaced by another of that name.
func TestStopWhenPodGone(t *testing.T) {
	defer func(d time.Duration) { railsPodCheck = d }(railsPodCheck)
	railsPodCheck = 10 * time.Millisecond
	live := nicWorker("decode", "receiver-node", 4, corev1.PodRunning)
	live.UID = "u1"
	for name, tc := range map[string]struct {
		mut  func(*railsCluster)
		want string
	}{
		"deleted": {func(c *railsCluster) {
			_ = c.kube.CoreV1().Pods("workload").Delete(context.Background(), "decode", metav1.DeleteOptions{})
		}, "gone"},
		"replaced": {func(c *railsCluster) {
			p := live.DeepCopy()
			p.UID = "u2"
			_, _ = c.kube.CoreV1().Pods("workload").Update(context.Background(), p, metav1.UpdateOptions{})
		}, "replaced"},
		"ended": {func(c *railsCluster) {
			p := live.DeepCopy()
			p.Status.Phase = corev1.PodFailed
			_, _ = c.kube.CoreV1().Pods("workload").Update(context.Background(), p, metav1.UpdateOptions{})
		}, "ended"},
	} {
		c := newRailsCluster(t, live.DeepCopy())
		a, _ := railsAgent(t, "", c)
		got := make(chan string, 1)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		go a.stopWhenPodGone(ctx, "workload", "decode", "u1", func(why string) { got <- why })
		select {
		case why := <-got:
			t.Errorf("%s: stopped before the change: %s", name, why)
		case <-time.After(50 * time.Millisecond):
		}
		tc.mut(c)
		select {
		case why := <-got:
			if !strings.Contains(why, tc.want) {
				t.Errorf("%s: why %q", name, why)
			}
		case <-ctx.Done():
			t.Errorf("%s: not stopped", name)
		}
		cancel()
	}
}

// A server in a pod's namespace is killed when its pod goes, not at the
// end of its claim.
func TestReapPodServe_StopsWithItsPod(t *testing.T) {
	defer func(d time.Duration) { railsPodCheck = d }(railsPodCheck)
	railsPodCheck = 10 * time.Millisecond
	c := newRailsCluster(t)
	a, _ := railsAgent(t, "", c)
	cmd := exec.Command("sleep", "30")
	waited, err := startPinned(cmd)
	if err != nil {
		t.Fatal(err)
	}
	srv := &railsPodServe{pod: "u1", ns: "workload", name: "decode", until: time.Now().Add(time.Hour), cmd: cmd, done: make(chan struct{})}
	go func() { <-waited; close(srv.done) }()
	a.railsPodServes.m = map[string]*railsPodServe{"ck": srv}
	go a.reapPodServe("ck", srv)
	select {
	case <-srv.done:
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("the server outlived its pod")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		a.railsPodServes.mu.Lock()
		_, listed := a.railsPodServes.m["ck"]
		a.railsPodServes.mu.Unlock()
		if !listed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the stopped server is still listed")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A server's time is capped at what a fetch of its checkpoint may take,
// not the 12 h a rails pod may live.
func TestPodServeLimit(t *testing.T) {
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	got := podServeLimit(now, 500<<30).Sub(now)
	want := railsNetnsServeReady + railsNetnsWait + 500*time.Second + railsFetchSlack + railsServeClaimSlack
	if got != want || got > time.Hour {
		t.Errorf("limit %s, want %s", got, want)
	}
}

// A source pod serves only the checkpoint's own directory, as that
// directory, on its rail address and the slot's ports, from its devices.
func TestRailsPodServeArgs(t *testing.T) {
	cfg := podNICsRailsConfig(t)
	nics := []railsNIC{{dev: "rdma_vf_rail0", addr: mustIP("fdcd:8200:3957:40ea::1")}, {dev: "rdma_vf_rail1", addr: mustIP("fdcd:8200:3a57:40ea::1")}}
	got := strings.Join(railsPodServeArgs(cfg, "ck-1", nics, 9894, "/run/nvsnap-rails/serve-ck-1.ready"), " ")
	want := "serve --root /data/ck-1 --export-as ck-1 --listen fdcd:8200:3957:40ea::1 --port 9894 --devices rdma_vf_rail0,rdma_vf_rail1 --max-fetchers 4 --slots 32 --ready-file /run/nvsnap-rails/serve-ck-1.ready"
	if got != want {
		t.Errorf("serve args %q\nwant %q", got, want)
	}
}

// Only a running pod on this node, on its own network, holding NICs, of
// the checkpoint's tenant scope, and not nvsnap's own, may serve.
func TestRailsServeCandidates(t *testing.T) {
	running := func(name, ns string, nics int64) *corev1.Pod {
		p := nicWorker(name, "receiver-node", nics, corev1.PodRunning)
		p.Namespace = ns
		return p
	}
	hostNet := running("hostnet", "tenant-a", 4)
	hostNet.Spec.HostNetwork = true
	pending := running("pending", "tenant-a", 4)
	pending.Status.Phase = corev1.PodPending
	gone := running("gone", "tenant-a", 4)
	now := metav1.Now()
	gone.DeletionTimestamp = &now
	gone.Finalizers = []string{"x"}
	ended := running("ended", "tenant-a", 4)
	ended.Status.Phase = corev1.PodSucceeded
	elsewhere := nicWorker("elsewhere", "node-B", 4, corev1.PodRunning)
	elsewhere.Namespace = "tenant-a"
	c := newRailsCluster(t,
		running("decode", "tenant-a", 4), running("prefill", "tenant-a", 2), running("cpu-only", "tenant-a", 0),
		running("other-tenant", "tenant-b", 4), running("rails", "nvsnap-system", 4),
		hostNet, pending, gone, elsewhere, ended)
	a, _ := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	scopeOf := func(ns string) (string, error) {
		if ns == "tenant-a" || ns == "nvsnap-system" {
			return "", nil
		}
		return "the capture belongs to another tenant scope", nil
	}
	pods, err := a.railsServeCandidates(t.Context(), scopeOf)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, p := range pods {
		got = append(got, p.Namespace+"/"+p.Name)
	}
	// A pod still starting (a new instance's restore placeholder in its
	// init containers) already holds its VFs in its sandbox: a candidate,
	// after the running ones.
	if want := []string{"tenant-a/decode", "tenant-a/prefill", "tenant-a/pending"}; !slices.Equal(got, want) {
		t.Errorf("candidates %v, want %v", got, want)
	}
	// A scope that cannot be read refuses the pod.
	pods, _ = a.railsServeCandidates(t.Context(), func(string) (string, error) { return "", errors.New("no labels") })
	if len(pods) != 0 {
		t.Errorf("candidates %d with an unreadable scope, want none", len(pods))
	}
}

// The restoring pod's process never shows: the copy gives up within the
// bound and falls through, without starting anything.
func TestFetchInPodNetns_NoProcessFallsThroughInTime(t *testing.T) {
	defer func(d time.Duration) { railsNetnsWait = d }(railsNetnsWait)
	railsNetnsWait = 100 * time.Millisecond
	c := newRailsCluster(t)
	a, _ := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	a.runtime = pidRuntime{}
	pod := nicWorker("decode", "receiver-node", 4, corev1.PodPending)
	start := time.Now()
	_, err := a.fetchInPodNetns(t.Context(), pod, "ck", []string{"[fdcd::1]:9890"}, time.Minute)
	if !errors.Is(err, errRailsUnavailable) {
		t.Errorf("err %v, want errRailsUnavailable", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("gave up after %s, want about %s", d, railsNetnsWait)
	}
}

// A fetch for an admitted restoring pod asks the source nodes' agents for
// a server in a pod of theirs; when none has one, the fetch goes on to the
// rails pods (here: none free, so the next tier) without entering the pod.
func TestFetchOverRails_PodNICsNoSourcePodFallsBack(t *testing.T) {
	peerURL, id, _ := newPeerAgent(t)
	var asked []string
	target, _ := url.Parse(peerURL)
	proxy := httputil.NewSingleHostReverseProxy(target)
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/v1/rails/pod-serve/") {
			asked = append(asked, r.URL.Path)
			http.Error(w, "no running pod on this node holds nvidia.com/mlnxnics in the checkpoint's tenant scope", http.StatusConflict)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	defer src.Close()
	c := newRailsCluster(t,
		nicNode("receiver-node", 4), nicNode("node-A", 4),
		nicWorker("decode", "receiver-node", 4, corev1.PodRunning))
	a, dir := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	local := filepath.Join(dir, id)
	if err := os.MkdirAll(local, 0o755); err != nil {
		t.Fatal(err)
	}
	pod := nicWorker("decode", "receiver-node", 4, corev1.PodRunning)
	ctx := withRailsPod(t.Context(), pod)
	// node-A's agent: lists the checkpoint, has no pod to serve it from.
	peers := []peerInfo{{NodeName: "node-A", AgentURL: src.URL}}
	err := a.fetchOverRails(ctx, id, local, peers)
	if !errors.Is(err, errRailsNoNICs) {
		t.Errorf("err %v, want the rails pods' no-NIC fall-through", err)
	}
	if len(asked) != 1 || asked[0] != "/v1/rails/pod-serve/"+id {
		t.Errorf("pod-serve requests %v, want one for %s", asked, id)
	}
	if len(c.createdNames()) != 0 {
		t.Errorf("created %v, want no pod", c.createdNames())
	}
}

// The pod-serve endpoint is off unless the agent copies over pod NICs.
func TestRailsPodServeHandler_Off(t *testing.T) {
	c := newRailsCluster(t)
	a, _ := railsAgent(t, "", c)
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/v1/rails/pod-serve/ck", strings.NewReader(`{"until":"2030-01-01T00:00:00Z"}`))
	r = mux.SetURLVars(r, map[string]string{"id": "ck"})
	a.railsPodServeHandler(w, r)
	if w.Code != http.StatusNotFound {
		t.Errorf("status %d, want 404 with pod NICs off", w.Code)
	}
}

func TestRequestPodServe(t *testing.T) {
	var body string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b := make([]byte, 256)
		n, _ := r.Body.Read(b)
		body = string(b[:n])
		_, _ = w.Write([]byte(`{"address":"[fdcd:8200:3957:40ea::1]:9890"}`))
	}))
	defer srv.Close()
	until := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	addr, err := requestPodServe(context.Background(), srv.Client(), srv.URL, "ck", until)
	if err != nil || addr != "[fdcd:8200:3957:40ea::1]:9890" {
		t.Errorf("addr %q %v", addr, err)
	}
	if !strings.Contains(body, "2026-12-04T12:00:00Z") {
		t.Errorf("body %q does not carry until", body)
	}
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"address":"not an address"}`))
	}))
	defer bad.Close()
	if _, err := requestPodServe(context.Background(), bad.Client(), bad.URL, "ck", until); err == nil {
		t.Error("a malformed address was taken")
	}
}

func mustIP(s string) net.IP {
	ip := net.ParseIP(s)
	if ip == nil {
		panic(s)
	}
	return ip
}

func TestRailsPodNICsValidate(t *testing.T) {
	cfg := podNICsRailsConfig(t)
	if err := cfg.Validate(); err != nil {
		t.Errorf("pod NICs: %v", err)
	}
	noDir := cfg
	noDir.ToolsDir = ""
	claim := testRailsConfig()
	claim.PodNICs, claim.ToolsDir = true, "/run/nvsnap-rails"
	for name, c := range map[string]RailsConfig{"no tools dir": noDir, "claim mode": claim} {
		if c.Validate() == nil {
			t.Errorf("%s validated", name)
		}
	}
}

// A server being started holds up a second request for that checkpoint,
// which waits for it, but no request for another one.
func TestPodServes_StartHoldsNoOtherRequest(t *testing.T) {
	var s railsPodServes
	s.m = map[string]*railsPodServe{}
	ph, addr, err := s.reserve("ck-a", "u1", 2)
	if err != nil || ph == nil || addr != "" {
		t.Fatalf("reserve: %v %v %q", ph, err, addr)
	}
	// Another checkpoint: answered at once, the lock is free.
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, ok, err := s.existing(context.Background(), "ck-b", time.Now()); ok || err != nil {
			t.Errorf("ck-b: %v %v", ok, err)
		}
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("a request for another checkpoint waited for a start")
	}
	// The same checkpoint: waits, then gets the server.
	got := make(chan string, 1)
	go func() {
		addr, _, _ := s.existing(context.Background(), "ck-a", time.Now().Add(time.Minute))
		got <- addr
	}()
	select {
	case a := <-got:
		t.Fatalf("answered %q before the server was up", a)
	case <-time.After(50 * time.Millisecond):
	}
	if _, _, err := s.reserve("ck-a", "u1", 2); !errors.Is(err, errServeStarting) {
		t.Errorf("a second start of ck-a: %v, want errServeStarting", err)
	}
	srv := &railsPodServe{pod: "u1", slot: ph.slot, addr: "[fdcd::1]:9890", until: time.Now(), done: make(chan struct{})}
	s.settle("ck-a", ph, srv)
	select {
	case a := <-got:
		if a != "[fdcd::1]:9890" {
			t.Errorf("waiter got %q", a)
		}
	case <-time.After(time.Second):
		t.Fatal("the waiter was not woken")
	}
}

// A node runs at most podServeMax servers, and a pod at most four
// checkpoints' worth of ports.
func TestPodServes_Limits(t *testing.T) {
	var s railsPodServes
	s.m = map[string]*railsPodServe{}
	for i := range 2 {
		if ph, _, err := s.reserve("ck-"+strconv.Itoa(i), "u1", 2); err != nil || ph == nil {
			t.Fatalf("reserve %d: %v %v", i, ph, err)
		}
	}
	if _, _, err := s.reserve("ck-2", "u2", 2); err == nil || !strings.Contains(err.Error(), "limit") {
		t.Errorf("third server on the node: %v, want the limit", err)
	}
	var t2 railsPodServes
	t2.m = map[string]*railsPodServe{}
	for i := range railsPodServeSlots {
		if ph, _, _ := t2.reserve("ck-"+strconv.Itoa(i), "u1", 99); ph == nil || ph.slot != i {
			t.Fatalf("slot %d: %+v", i, ph)
		}
	}
	if ph, _, err := t2.reserve("ck-x", "u1", 99); ph != nil || err != nil {
		t.Errorf("fifth checkpoint in one pod: %+v %v, want no slot", ph, err)
	}
	if ph, _, _ := t2.reserve("ck-x", "u2", 99); ph == nil || ph.slot != 0 {
		t.Errorf("another pod: %+v, want slot 0", ph)
	}
}

// Copies over pods' NICs past the node's limit go to the next tier
// without touching any pod.
func TestFetchInPodNetns_Limit(t *testing.T) {
	c := newRailsCluster(t)
	a, _ := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	a.config.Rails.PodFetchMax = 1
	a.railsNetnsFetches.Store(1)
	a.runtime = nil // reaching the runtime would panic the test
	_, err := a.fetchInPodNetns(t.Context(), nicWorker("decode", "receiver-node", 4, corev1.PodRunning), "ck", []string{"[fdcd::1]:9890"}, time.Minute)
	if !errors.Is(err, errRailsUnavailable) || !strings.Contains(err.Error(), "limit") {
		t.Errorf("err %v, want the limit", err)
	}
	if a.railsNetnsFetches.Load() != 1 {
		t.Errorf("count %d after a refused copy, want 1", a.railsNetnsFetches.Load())
	}
}

// The rails secret is read from its file when a command is built, never
// from the agent's environment.
func TestRailsNetnsCommand_SecretFromFile(t *testing.T) {
	c := newRailsCluster(t)
	a, _ := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	a.config.Rails.SecretFile = filepath.Join(t.TempDir(), "secret")
	t.Setenv("BEDROCK_PEER_SECRET", "from-env")
	if _, _, err := a.railsNetnsCommand(t.Context(), railsProc{pid: 99}, []string{"fetch"}); err == nil || !strings.Contains(err.Error(), "no rails secret") {
		t.Errorf("without the file: %v, want no rails secret (the environment is not read)", err)
	}
}

// A checkpoint not complete on this node is not served.
func TestPodServe_IncompleteCheckpoint(t *testing.T) {
	c := newRailsCluster(t)
	a, dir := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	_ = os.MkdirAll(filepath.Join(dir, "ck-partial"), 0o755)
	if _, err := a.podServe(t.Context(), "ck-partial", time.Now().Add(time.Minute)); err == nil || !strings.Contains(err.Error(), "not complete") {
		t.Errorf("err %v, want not complete", err)
	}
}

// A malformed id is refused by the agent's router guard and by the
// handler itself.
func TestRailsPodServeHandler_BadID(t *testing.T) {
	c := newRailsCluster(t)
	a, _ := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	r := mux.NewRouter()
	r.Use(pathVarGuard)
	r.HandleFunc("/v1/rails/pod-serve/{id}", a.railsPodServeHandler).Methods("POST")
	for _, path := range []string{"/v1/rails/pod-serve/..", "/v1/rails/pod-serve/%2E%2E", "/v1/rails/pod-serve/a%2Fb"} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"until":"2030-01-01T00:00:00Z"}`)))
		if w.Code == http.StatusOK {
			t.Errorf("%s: served", path)
		}
	}
	w := httptest.NewRecorder()
	req := mux.SetURLVars(httptest.NewRequest(http.MethodPost, "/x", strings.NewReader(`{"until":"2030-01-01T00:00:00Z"}`)), map[string]string{"id": ".."})
	a.railsPodServeHandler(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("handler with id ..: %d, want 400", w.Code)
	}
}

// The scope check reads the checkpoint's capture record through the real
// lookup: no hash, no record, a record naming another checkpoint are
// refusals; a namespace of the captured scope passes and another does not.
func TestCheckpointScope(t *testing.T) {
	const hash = "d9a846172fb1663b4e26ea05c4425ab454386b7dd45d5c01bafbd42445439f93"
	local, err := checkpointstore.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	c := newRailsCluster(t,
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-a"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-b"}})
	a, dir := railsAgent(t, "", c)
	cm := checkpointstore.NewConfigMapBackend(local, c.kube, "nvsnap-system", logrus.New())
	a.captureBackend = cm
	writeMeta := func(id, h string) {
		_ = os.MkdirAll(filepath.Join(dir, id), 0o755)
		b, _ := json.Marshal(CheckpointMetadata{Hash: h})
		_ = os.WriteFile(filepath.Join(dir, id, "metadata.json"), b, 0o600)
	}
	writeMeta("ck-nohash", "")
	if _, err := a.checkpointScope(t.Context(), "ck-nohash"); err == nil {
		t.Error("no hash: scoped")
	}
	writeMeta("ck-norecord", hash)
	if _, err := a.checkpointScope(t.Context(), "ck-norecord"); err == nil {
		t.Error("no record: scoped")
	}
	// The record recordCRIUCapture writes for a capture in tenant-a.
	if err := cm.RecordManifest(t.Context(), hash, checkpointstore.Manifest{Hash: hash, CaptureMethod: "criu",
		SourcePodMeta: map[string]string{"engine": "criu", "checkpoint_id": "ck-recorded",
			checkpointstore.CRIUScopeMetaKey: webhook.CRIUNamespaceScope("tenant-a")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.checkpointScope(t.Context(), "ck-norecord"); err == nil || !strings.Contains(err.Error(), "names") {
		t.Errorf("record of another checkpoint: %v", err)
	}
	writeMeta("ck-recorded", hash)
	scopeOf, err := a.checkpointScope(t.Context(), "ck-recorded")
	if err != nil {
		t.Fatal(err)
	}
	if why, err := scopeOf("tenant-a"); err != nil || why != "" {
		t.Errorf("own scope: %q %v", why, err)
	}
	if why, err := scopeOf("tenant-b"); err != nil || why == "" {
		t.Errorf("other tenant: %q %v, want a refusal", why, err)
	}
	// A rank of an instance (group) capture: served from pods of its scope
	// (the lone-pod restore guard refuses such ranks; rails must not).
	const rankHash = "e9a846172fb1663b4e26ea05c4425ab454386b7dd45d5c01bafbd42445439f93"
	if err := cm.RecordManifest(t.Context(), rankHash, checkpointstore.Manifest{Hash: rankHash, CaptureMethod: "criu",
		SourcePodMeta: map[string]string{"engine": "criu", "checkpoint_id": "ck-rank",
			checkpointstore.InstanceCaptureMetaKey: "true",
			checkpointstore.CRIUScopeMetaKey:       webhook.CRIUNamespaceScope("tenant-a")}}); err != nil {
		t.Fatal(err)
	}
	writeMeta("ck-rank", rankHash)
	scopeOf, err = a.checkpointScope(t.Context(), "ck-rank")
	if err != nil {
		t.Fatal(err)
	}
	if why, err := scopeOf("tenant-a"); err != nil || why != "" {
		t.Errorf("instance-capture rank, own scope: %q %v", why, err)
	}
	if why, err := scopeOf("tenant-b"); err != nil || why == "" {
		t.Errorf("instance-capture rank, other tenant: %q %v, want a refusal", why, err)
	}
	// A record without a scope serves from no pod.
	const noScopeHash = "f9a846172fb1663b4e26ea05c4425ab454386b7dd45d5c01bafbd42445439f93"
	if err := cm.RecordManifest(t.Context(), noScopeHash, checkpointstore.Manifest{Hash: noScopeHash, CaptureMethod: "criu",
		SourcePodMeta: map[string]string{"engine": "criu", "checkpoint_id": "ck-noscope"}}); err != nil {
		t.Fatal(err)
	}
	writeMeta("ck-noscope", noScopeHash)
	if _, err := a.checkpointScope(t.Context(), "ck-noscope"); err == nil {
		t.Error("no scope recorded: scoped")
	}
}

// initOnlyRuntime has one running container in the pod: an init one.
type initOnlyRuntime struct {
	runtime.Runtime
	proc   railsProc
	podUID string
}

func (r initOnlyRuntime) FindContainerByPod(_ context.Context, _, _, name string) (*runtime.ContainerInfo, error) {
	if name != "nvsnap-reserve-pids" {
		return nil, runtime.ErrNotFound
	}
	return &runtime.ContainerInfo{Name: name, PID: uint32(r.proc.pid), ID: r.proc.container, //nolint:gosec // a test pid
		Labels: map[string]string{"io.kubernetes.pod.uid": r.podUID}}, nil
}

// A restoring placeholder (destination) or a new instance's placeholder
// (source) still in its init containers is entered through its running
// init container: its network namespace is the sandbox's, VFs and all.
func TestRailsPodProc_InitContainerOfAStartingPod(t *testing.T) {
	self := selfContainer(t)
	c := newRailsCluster(t)
	a, _ := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	pod := nicWorker("placeholder", "receiver-node", 4, corev1.PodPending)
	pod.UID = "p1"
	pod.Spec.InitContainers = []corev1.Container{{Name: "nvsnap-reserve-pids"}}
	a.runtime = initOnlyRuntime{proc: self, podUID: "p1"}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	p, err := a.railsPodProc(ctx, pod)
	if err != nil || p.pid != self.pid {
		t.Errorf("proc %+v %v, want the init container's", p, err)
	}
}

// sameNetns is the netnsEnterer of tests: the fake sysfs is read as is.
func sameNetns(_ string, _ int, fn func() error) error { return fn() }

// enterProcNetns runs fn in the namespace of the pid given and returns the
// thread to its own: entering this process's own namespace (needs
// CAP_SYS_ADMIN) leaves the namespace of later code unchanged, and fn sees
// the target's namespace on its thread.
func TestEnterProcNetns(t *testing.T) {
	before, err := os.Readlink("/proc/thread-self/ns/net")
	if err != nil {
		t.Skip(err)
	}
	target, _ := os.Readlink("/proc/" + strconv.Itoa(os.Getpid()) + "/ns/net")
	var inside string
	err = enterProcNetns("/proc", os.Getpid(), func() error {
		inside, _ = os.Readlink("/proc/thread-self/ns/net")
		return errors.New("fn's error")
	})
	if errors.Is(err, unix.EPERM) {
		t.Skip("no CAP_SYS_ADMIN")
	}
	if err == nil || err.Error() != "fn's error" || inside != target {
		t.Fatalf("got %v inside=%q, want fn's error in %q", err, inside, target)
	}
	if after, _ := os.Readlink("/proc/thread-self/ns/net"); after != before {
		t.Errorf("namespace changed: %s -> %s", before, after)
	}
	if err := enterProcNetns(t.TempDir(), 42, func() error { return nil }); err == nil {
		t.Error("no such process: entered")
	}
}

// The order of setns calls around fn, unprivileged: enter the target's
// namespace, run fn there, go back to the thread's own; a failed enter runs
// nothing, a failed return is an error even when fn succeeded.
func TestEnterProcNetnsWith_Order(t *testing.T) {
	type call struct{ fd, nstype int }
	run := func(fail int) (calls []call, ranAt int, err error) {
		ranAt = -1
		setns := func(fd, nstype int) error {
			calls = append(calls, call{fd, nstype})
			if len(calls) == fail {
				return unix.EINVAL
			}
			return nil
		}
		err = enterProcNetnsWith(setns, "/proc", os.Getpid(), func() error { ranAt = len(calls); return nil })
		return calls, ranAt, err
	}
	calls, ranAt, err := run(0)
	if err != nil || len(calls) != 2 || ranAt != 1 {
		t.Fatalf("ok path: calls=%v ranAt=%d err=%v, want 2 calls with fn between", calls, ranAt, err)
	}
	for _, c := range calls {
		if c.nstype != unix.CLONE_NEWNET {
			t.Errorf("setns type %#x, want CLONE_NEWNET", c.nstype)
		}
	}
	if calls[0].fd == calls[1].fd {
		t.Errorf("entered and left through the same fd %d", calls[0].fd)
	}
	if calls, ranAt, err := run(1); err == nil || ranAt != -1 || len(calls) != 1 {
		t.Errorf("failed enter: calls=%v ranAt=%d err=%v, want error and fn not run", calls, ranAt, err)
	}
	if _, ranAt, err := run(2); err == nil || !strings.Contains(err.Error(), "leave") || ranAt != 1 {
		t.Errorf("failed leave: ranAt=%d err=%v, want a leave error after fn ran", ranAt, err)
	}
}

// Time runs out while the process is being looked up again: the NICs an
// earlier try found are still used (fewer than wanted beats none).
func TestWaitRailsNetnsNICs_KeepsPartialNICsWhenLookupTimesOut(t *testing.T) {
	calls := 0
	resolve := func(ctx context.Context) (railsProc, error) {
		calls++
		if calls == 1 {
			return railsProc{pid: 7}, nil
		}
		<-ctx.Done()
		return railsProc{}, ctx.Err()
	}
	one := []railsNIC{{dev: "rdma_vf_rail0", addr: net.ParseIP("fdcd::1")}}
	read := func(int) ([]railsNIC, error) { return one, nil }
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	proc, nics, err := waitRailsNetnsNICs(ctx, resolve, read, 4)
	if err != nil || proc.pid != 7 || len(nics) != 1 {
		t.Fatalf("got pid=%d nics=%v err=%v, want pid 7 with 1 NIC", proc.pid, nics, err)
	}
}

// The process found first ends (a starting pod's init container): the
// wait finds the pod's process again and reads that one's namespace.
func TestWaitRailsNetnsNICs_FindsTheProcessAgain(t *testing.T) {
	procs := []int{101, 202}
	calls := 0
	resolve := func(context.Context) (railsProc, error) {
		p := procs[min(calls, len(procs)-1)]
		calls++
		return railsProc{pid: p}, nil
	}
	read := func(pid int) ([]railsNIC, error) {
		if pid == 101 {
			return nil, os.ErrNotExist // the init container ended
		}
		return []railsNIC{{dev: "rdma_vf_rail0", addr: net.ParseIP("fdcd::1")}, {dev: "rdma_vf_rail1", addr: net.ParseIP("fdcd::2")}}, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	p, nics, err := waitRailsNetnsNICs(ctx, resolve, read, 2)
	if err != nil || p.pid != 202 || len(nics) != 2 {
		t.Fatalf("got %+v %v %v, want pid 202 and 2 NICs", p, nics, err)
	}
	// A namespace that never shows a NIC: an error once ctx ends.
	ctx2, cancel2 := context.WithTimeout(t.Context(), 600*time.Millisecond)
	defer cancel2()
	if _, _, err := waitRailsNetnsNICs(ctx2, resolve, func(int) ([]railsNIC, error) { return nil, nil }, 1); err == nil {
		t.Error("no NIC: no error")
	}
	// The first read's ended process is not returned when ctx ends.
	ctx3, cancel3 := context.WithTimeout(t.Context(), 600*time.Millisecond)
	defer cancel3()
	if _, _, err := waitRailsNetnsNICs(ctx3, func(context.Context) (railsProc, error) { return railsProc{pid: 101}, nil }, read, 1); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("ended process: %v, want ErrNotExist", err)
	}
}

// An app container is looked up before an init one, which may end.
func TestRailsPodProc_PrefersAppContainers(t *testing.T) {
	self := selfContainer(t)
	c := newRailsCluster(t)
	a, _ := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	pod := nicWorker("placeholder", "receiver-node", 4, corev1.PodRunning)
	pod.UID = "p1"
	pod.Spec.InitContainers = []corev1.Container{{Name: "nvsnap-reserve-pids"}}
	r := &orderRuntime{proc: self, podUID: "p1"}
	a.runtime = r
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := a.railsPodProc(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if len(r.asked) == 0 || r.asked[0] != pod.Spec.Containers[0].Name {
		t.Errorf("looked up %v, want the app container first", r.asked)
	}
}

// orderRuntime records the containers looked up; every one is self.
type orderRuntime struct {
	runtime.Runtime
	proc   railsProc
	podUID string
	asked  []string
}

func (r *orderRuntime) FindContainerByPod(_ context.Context, _, _, name string) (*runtime.ContainerInfo, error) {
	r.asked = append(r.asked, name)
	return &runtime.ContainerInfo{Name: name, PID: uint32(r.proc.pid), ID: r.proc.container, //nolint:gosec // a test pid
		Labels: map[string]string{"io.kubernetes.pod.uid": r.podUID}}, nil
}

// A source node where a pod of the restoring pod's namespace is scheduled
// but not serving yet (its sandbox still starting) is asked again, within
// railsPodSourceWait, before the fetch falls through: on a fresh restore
// the source's tenant pod is often a placeholder admitted moments before.
func TestFetchOverRails_PodNICsAsksAStartingSourceAgain(t *testing.T) {
	defer func(w, e time.Duration) { railsPodSourceWait, railsPodSourceRetry = w, e }(railsPodSourceWait, railsPodSourceRetry)
	railsPodSourceWait, railsPodSourceRetry = 300*time.Millisecond, 50*time.Millisecond
	peerURL, id, _ := newPeerAgent(t)
	var asked atomic.Int32
	target, _ := url.Parse(peerURL)
	proxy := httputil.NewSingleHostReverseProxy(target)
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/v1/rails/pod-serve/") {
			asked.Add(1)
			http.Error(w, "no running pod on this node holds nvidia.com/mlnxnics in the checkpoint's tenant scope", http.StatusConflict)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	defer src.Close()
	starting := nicWorker("prefill-src", "node-A", 4, corev1.PodPending)
	c := newRailsCluster(t,
		nicNode("receiver-node", 4), nicNode("node-A", 4),
		nicWorker("decode", "receiver-node", 4, corev1.PodRunning), starting)
	a, dir := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	local := filepath.Join(dir, id)
	if err := os.MkdirAll(local, 0o755); err != nil {
		t.Fatal(err)
	}
	pod := nicWorker("decode", "receiver-node", 4, corev1.PodRunning)
	ctx := withRailsPod(t.Context(), pod)
	start := time.Now()
	err := a.fetchOverRails(ctx, id, local, []peerInfo{{NodeName: "node-A", AgentURL: src.URL}})
	if !errors.Is(err, errRailsNoNICs) {
		t.Errorf("err %v, want the fall-through once the wait is over", err)
	}
	if n := asked.Load(); n < 3 {
		t.Errorf("asked the source %d times, want it asked again while its tenant pod starts", n)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("waited %s, want about %s", d, railsPodSourceWait)
	}
}

// Of the nodes holding the checkpoint, one running a pod of the restoring
// pod's namespace comes first: only it can serve from a pod's NICs.
func TestRailsSources_PrefersANodeWithATenantPod(t *testing.T) {
	has, id, _ := newPeerAgent(t)
	other := nicWorker("other-tenant", "node-other", 4, corev1.PodRunning)
	other.Namespace = "someone-else"
	c := newRailsCluster(t, nicWorker("prefill-src", "node-tenant", 4, corev1.PodRunning), other)
	a, _ := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	a.config.Rails.MaxSources = 1
	pod := nicWorker("decode", "receiver-node", 4, corev1.PodRunning)
	ctx := withRailsPod(t.Context(), pod)
	peers := []peerInfo{{NodeName: "node-plain", AgentURL: has}, {NodeName: "node-other", AgentURL: has}, {NodeName: "node-tenant", AgentURL: has}}
	got, _ := a.railsSources(ctx, id, peers, a.log.WithField("t", "tenant"))
	if strings.Join(got, ",") != "node-tenant" {
		t.Errorf("sources %v, want node-tenant", got)
	}
	// Without a restoring pod (not a pod-NIC fetch): catalog order.
	got, _ = a.railsSources(t.Context(), id, peers, a.log.WithField("t", "plain"))
	if strings.Join(got, ",") != "node-plain" {
		t.Errorf("sources %v, want node-plain", got)
	}
}

// A source node whose tenant pod is Ready and did not serve is not asked
// again: being asked again will not change its answer.
func TestFetchOverRails_PodNICsDoesNotWaitOnAReadySource(t *testing.T) {
	defer func(w, e time.Duration) { railsPodSourceWait, railsPodSourceRetry = w, e }(railsPodSourceWait, railsPodSourceRetry)
	railsPodSourceWait, railsPodSourceRetry = 2*time.Second, 50*time.Millisecond
	peerURL, id, _ := newPeerAgent(t)
	var asked atomic.Int32
	target, _ := url.Parse(peerURL)
	proxy := httputil.NewSingleHostReverseProxy(target)
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/v1/rails/pod-serve/") {
			asked.Add(1)
			http.Error(w, "the capture belongs to another tenant scope", http.StatusConflict)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	defer src.Close()
	ready := nicWorker("prefill-src", "node-A", 4, corev1.PodRunning)
	ready.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", Ready: true}}
	c := newRailsCluster(t, nicNode("receiver-node", 4), nicNode("node-A", 4),
		nicWorker("decode", "receiver-node", 4, corev1.PodRunning), ready)
	a, dir := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	local := filepath.Join(dir, id)
	if err := os.MkdirAll(local, 0o755); err != nil {
		t.Fatal(err)
	}
	ctx := withRailsPod(t.Context(), nicWorker("decode", "receiver-node", 4, corev1.PodRunning))
	_ = a.fetchOverRails(ctx, id, local, []peerInfo{{NodeName: "node-A", AgentURL: src.URL}})
	if n := asked.Load(); n != 1 {
		t.Errorf("asked %d times, want once", n)
	}
}

// A node fetching for itself stays last behind any other node, tenant or
// not, and is taken only alone.
func TestRailsSources_BusyNodeStaysLastWithTenantRanking(t *testing.T) {
	has, id, _ := newPeerAgent(t)
	busy := fetchPodReading("f1", corev1.PodRunning)
	busy.Labels[railsLabelFor] = "node-busy"
	c := newRailsCluster(t, busy, nicWorker("prefill-src", "node-busy", 4, corev1.PodRunning))
	a, _ := railsAgent(t, "", c)
	a.config.Rails = podNICsRailsConfig(t)
	a.config.Rails.MaxSources = 2
	ctx := withRailsPod(t.Context(), nicWorker("decode", "receiver-node", 4, corev1.PodRunning))
	peers := []peerInfo{{NodeName: "node-busy", AgentURL: has}, {NodeName: "node-plain", AgentURL: has}}
	got, _ := a.railsSources(ctx, id, peers, a.log.WithField("t", "busy"))
	if strings.Join(got, ",") != "node-plain" {
		t.Errorf("sources %v, want node-plain only", got)
	}
}
