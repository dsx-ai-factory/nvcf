// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"

	dto "github.com/prometheus/client_model/go"
	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/metrics"
)

// fakeFS maps paths to a device; a path absent from it does not exist, and
// one mapped to an error returns it.
type fakeFS struct {
	dev  map[string]uint64
	errs map[string]error
}

func (f fakeFS) stat(p string) (uint64, error) {
	if err, ok := f.errs[p]; ok {
		return 0, err
	}
	if d, ok := f.dev[p]; ok {
		return d, nil
	}
	return 0, &fs.PathError{Op: "stat", Path: p, Err: syscall.ENOENT}
}

const (
	devRoot    = 1 // the root disk: /var/lib/kubelet
	devImage   = 2 // a separate image volume (/var/lib/containers on GB300)
	devNVMe    = 3 // a dedicated data disk
	devOverlay = 4
)

// The GB300 layout: CRI-O's /var/lib/containers is its own 4 TB volume,
// /var/lib/kubelet is on the root disk.
func gb300(extra map[string]uint64) fakeFS {
	f := fakeFS{dev: map[string]uint64{
		"/host/var/lib/containers/storage": devImage,
		"/host/var/lib/kubelet":            devRoot,
	}}
	for k, v := range extra {
		f.dev[k] = v
	}
	return f
}

func crioCheck(f fakeFS, dirs ...DataDir) DataFSCheck {
	return DataFSCheck{
		DataDirs:     dirs,
		ImageStorage: append([]string{"/var/lib/containers/storage"}, WellKnownImageStorage...),
		KubeletRoot:  "/var/lib/kubelet",
		HostRoot:     "/host",
		Stat:         f.stat,
	}
}

func TestCheckDataFS(t *testing.T) {
	ckpt := DataDir{Name: "checkpoints", Path: "/var/lib/nvsnap/checkpoints"}
	cache := DataDir{Name: "cache", Path: "/var/lib/kubelet/nvsnap/cache"}
	mcache := DataDir{Name: "model-cache", Path: "/var/lib/kubelet/nvsnap/model-cache"}
	for _, tc := range []struct {
		name       string
		check      DataFSCheck
		wantResult string
		wantReady  bool
		wantOn     []string
	}{
		{
			// The incident: checkpoints under /var/lib/containers.
			name: "data on a separate image volume blocks",
			check: crioCheck(gb300(map[string]uint64{
				"/var/lib/nvsnap/checkpoints":   devImage,
				"/var/lib/kubelet/nvsnap/cache": devRoot,
			}), ckpt, cache),
			wantResult: DataFSOnImage, wantOn: []string{"checkpoints"},
		},
		{
			name: "every data dir on the kubelet volume is ok",
			check: crioCheck(gb300(map[string]uint64{
				"/var/lib/nvsnap/checkpoints":         devRoot,
				"/var/lib/kubelet/nvsnap/cache":       devRoot,
				"/var/lib/kubelet/nvsnap/model-cache": devRoot,
			}), ckpt, cache, mcache),
			wantResult: DataFSOK, wantReady: true,
		},
		{
			name: "a dedicated data disk is ok",
			check: crioCheck(gb300(map[string]uint64{
				"/var/lib/nvsnap/checkpoints": devNVMe,
			}), ckpt),
			wantResult: DataFSOK, wantReady: true,
		},
		{
			// A single-disk node: image storage and kubelet on one filesystem.
			// There is nowhere else to put the data; refusing helps nothing.
			name: "image filesystem shared with the kubelet runs",
			check: DataFSCheck{
				DataDirs:     []DataDir{ckpt},
				ImageStorage: append([]string{"/var/lib/containerd"}, WellKnownImageStorage...),
				KubeletRoot:  "/var/lib/kubelet", HostRoot: "/host",
				Stat: fakeFS{dev: map[string]uint64{
					"/host/var/lib/containerd":    devRoot,
					"/host/var/lib/kubelet":       devRoot,
					"/var/lib/nvsnap/checkpoints": devRoot,
				}}.stat,
			},
			wantResult: DataFSShared, wantReady: true, wantOn: []string{"checkpoints"},
		},
		{
			// The chart says containerd, the node runs CRI-O: the well-known
			// CRI-O path still finds the image volume.
			name: "wrong configured runtime still finds the image volume",
			check: DataFSCheck{
				DataDirs:     []DataDir{mcache},
				ImageStorage: append([]string{"/var/lib/containerd"}, WellKnownImageStorage...),
				KubeletRoot:  "/var/lib/kubelet", HostRoot: "/host",
				Stat: gb300(map[string]uint64{"/var/lib/kubelet/nvsnap/model-cache": devImage}).stat,
			},
			wantResult: DataFSOnImage, wantOn: []string{"model-cache"},
		},
		{
			name: "escape hatch runs with data on the image volume",
			check: func() DataFSCheck {
				c := crioCheck(gb300(map[string]uint64{"/var/lib/nvsnap/checkpoints": devImage}), ckpt)
				c.Allow = true
				return c
			}(),
			wantResult: DataFSOnImageAllowed, wantReady: true, wantOn: []string{"checkpoints"},
		},
		{
			// Not created yet: judged by the filesystem it will be created on.
			name: "missing data dir is judged by its parent",
			check: crioCheck(gb300(map[string]uint64{
				"/var/lib/containers": devImage,
			}), DataDir{Name: "cache", Path: "/var/lib/containers/nvsnap-cache"}),
			wantResult: DataFSOnImage, wantOn: []string{"cache"},
		},
		{
			// Fail closed: an unreadable data dir cannot be cleared.
			name: "unreadable data dir blocks",
			check: func() DataFSCheck {
				f := gb300(nil)
				f.errs = map[string]error{"/var/lib/nvsnap/checkpoints": &fs.PathError{Op: "stat", Path: "x", Err: syscall.EACCES}}
				return crioCheck(f, ckpt)
			}(),
			wantResult: DataFSUnknown,
		},
		{
			name: "no image storage on the node blocks",
			check: DataFSCheck{
				DataDirs: []DataDir{ckpt}, ImageStorage: []string{"/var/lib/rancher/containerd"},
				KubeletRoot: "/var/lib/kubelet", HostRoot: "/host",
				Stat: fakeFS{dev: map[string]uint64{"/var/lib/nvsnap/checkpoints": devRoot, "/host/var/lib/kubelet": devRoot}}.stat,
			},
			wantResult: DataFSUnknown,
		},
		{
			name: "escape hatch runs when the check cannot tell",
			check: DataFSCheck{
				DataDirs: []DataDir{ckpt}, ImageStorage: []string{"/nope"},
				KubeletRoot: "/var/lib/kubelet", HostRoot: "/host", Allow: true,
				Stat: fakeFS{dev: map[string]uint64{"/var/lib/nvsnap/checkpoints": devRoot}}.stat,
			},
			wantResult: DataFSUnknownAllowed, wantReady: true,
		},
		{
			// Data on the image filesystem is never excused as shared when
			// the kubelet root cannot be read.
			name: "unreadable kubelet root gives no shared exemption",
			check: DataFSCheck{
				DataDirs: []DataDir{ckpt}, ImageStorage: []string{"/var/lib/containerd"},
				KubeletRoot: "/var/lib/kubelet", HostRoot: "/host",
				Stat: fakeFS{dev: map[string]uint64{
					"/host/var/lib/containerd":    devRoot,
					"/var/lib/nvsnap/checkpoints": devRoot,
				}}.stat,
			},
			wantResult: DataFSOnImage, wantOn: []string{"checkpoints"},
		},
		{
			// An on-image finding outranks an unreadable directory.
			name: "on image outranks unknown",
			check: func() DataFSCheck {
				f := gb300(map[string]uint64{"/var/lib/nvsnap/checkpoints": devImage})
				f.errs = map[string]error{"/var/lib/kubelet/nvsnap/cache": errors.New("boom")}
				return crioCheck(f, ckpt, cache)
			}(),
			wantResult: DataFSOnImage, wantOn: []string{"checkpoints"},
		},
		{
			name: "overlay root on its own fs and empty paths are fine",
			check: crioCheck(gb300(map[string]uint64{
				"/var/lib/kubelet/nvsnap/overlays": devOverlay,
			}), DataDir{Name: "overlays", Path: "/var/lib/kubelet/nvsnap/overlays"}, DataDir{Name: "unset"}),
			wantResult: DataFSOK, wantReady: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := CheckDataFS(tc.check)
			if v.Result != tc.wantResult || v.Ready != tc.wantReady {
				t.Fatalf("result=%s ready=%v, want %s %v (reason: %s)", v.Result, v.Ready, tc.wantResult, tc.wantReady, v.Reason)
			}
			var on []string
			for _, d := range v.OnImage {
				on = append(on, d.Name)
			}
			if strings.Join(on, ",") != strings.Join(tc.wantOn, ",") {
				t.Errorf("onImage=%v, want %v", on, tc.wantOn)
			}
			if v.Reason == "" {
				t.Error("empty reason")
			}
		})
	}
}

// The reason names the offending directory and the image storage, so the
// pod's /ready answer and the log say what to move and from where.
func TestCheckDataFSReasonNamesBothPaths(t *testing.T) {
	v := CheckDataFS(crioCheck(gb300(map[string]uint64{"/var/lib/nvsnap/checkpoints": devImage}),
		DataDir{Name: "checkpoints", Path: "/var/lib/nvsnap/checkpoints"}))
	for _, want := range []string{"checkpoints=/var/lib/nvsnap/checkpoints", "/var/lib/containers/storage", "agent.dataRoot"} {
		if !strings.Contains(v.Reason, want) {
			t.Errorf("reason %q lacks %q", v.Reason, want)
		}
	}
	if v.ImageStorage != "/var/lib/containers/storage" {
		t.Errorf("imageStorage=%q", v.ImageStorage)
	}
}

func dataFSGauge(t *testing.T, result string) float64 {
	t.Helper()
	var m dto.Metric
	if err := metrics.DataFSCheck.WithLabelValues(result).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetGauge().GetValue()
}

func TestReportDataFSSetsGaugeAndLogsError(t *testing.T) {
	log, hook := logtest.NewNullLogger()
	c := crioCheck(gb300(map[string]uint64{"/var/lib/nvsnap/checkpoints": devImage}),
		DataDir{Name: "checkpoints", Path: "/var/lib/nvsnap/checkpoints"})
	v := CheckDataFS(c)
	ReportDataFS(v, c, log)
	for _, r := range DataFSResults {
		want := 0.0
		if r == DataFSOnImage {
			want = 1
		}
		if got := dataFSGauge(t, r); got != want {
			t.Errorf("nvsnap_agent_data_fs_check{result=%q}=%v, want %v", r, got, want)
		}
	}
	e := hook.LastEntry()
	if e == nil || e.Level != logrus.ErrorLevel {
		t.Fatalf("want an error log, got %+v", e)
	}
	if e.Data["data_dirs"] != "checkpoints=/var/lib/nvsnap/checkpoints" || !strings.Contains(e.Data["image_storage"].(string), "/var/lib/containers/storage") {
		t.Errorf("log fields lack both paths: %v", e.Data)
	}

	// A later healthy verdict moves the 1.
	ok := CheckDataFS(crioCheck(gb300(map[string]uint64{"/var/lib/nvsnap/checkpoints": devRoot}),
		DataDir{Name: "checkpoints", Path: "/var/lib/nvsnap/checkpoints"}))
	ReportDataFS(ok, c, log)
	if dataFSGauge(t, DataFSOnImage) != 0 || dataFSGauge(t, DataFSOK) != 1 {
		t.Error("gauge did not move to ok")
	}
}

func TestDataFSBlockedHandler(t *testing.T) {
	v := DataFSVerdict{Result: DataFSOnImage, Reason: "nvsnap data checkpoints=/x is on /var/lib/containers/storage"}
	srv := httptest.NewServer(dataFSBlockedHandler(v))
	defer srv.Close()
	get := func(p string) (int, string) {
		resp, err := http.Get(srv.URL + p) //nolint:noctx // test
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, _ := get("/health"); code != http.StatusOK {
		t.Errorf("/health=%d, want 200: liveness must pass or the pod restarts in a loop", code)
	}
	code, body := get("/ready")
	if code != http.StatusServiceUnavailable {
		t.Errorf("/ready=%d, want 503", code)
	}
	var got DataFSVerdict
	if err := json.Unmarshal([]byte(body), &got); err != nil || got.Reason != v.Reason || got.Result != DataFSOnImage {
		t.Errorf("/ready body %q, want the verdict", body)
	}
	if code, _ := get("/v1/checkpoint"); code != http.StatusServiceUnavailable {
		t.Errorf("/v1/checkpoint=%d, want 503: a blocked agent serves no API", code)
	}
	metrics.RegisterAgent()
	metrics.DataFSCheck.WithLabelValues(DataFSOnImage).Set(1)
	if code, body := get("/metrics"); code != http.StatusOK || !strings.Contains(body, `nvsnap_agent_data_fs_check{result="on_image_fs"} 1`) {
		t.Errorf("/metrics=%d lacks the gauge", code)
	}
}

func TestConfigDataDirs(t *testing.T) {
	var c Config
	c.CheckpointDir = "/var/lib/nvsnap/checkpoints"
	c.RootfsCapture.CacheDir = "/c"
	c.OverlayRoot = "/o"
	names := func() string {
		var n []string
		for _, d := range c.DataDirs() {
			n = append(n, d.Name+"="+d.Path)
		}
		return strings.Join(n, ",")
	}
	if got := names(); got != "checkpoints=/var/lib/nvsnap/checkpoints,cache=/c,overlays=/o" {
		t.Errorf("base: %s", got)
	}
	c.ModelVolume.Enabled = true
	c.NodeModelCache.Enabled = true
	c.NodeModelCache.Root = "/mc"
	if got := names(); !strings.HasSuffix(got, ",models="+defaultModelVolumeHostRoot+",model-cache=/mc") {
		t.Errorf("features on: %s", got)
	}
}

// The real stat: one filesystem gives one device, and a missing path is
// fs.ErrNotExist, which the walk to the parent relies on.
func TestStatDevReal(t *testing.T) {
	dir := t.TempDir()
	a, errA := statDev(dir)
	b, errB := statExisting(statDev, dir+"/not/yet/created")
	if errA != nil || errB != nil || a != b {
		t.Fatalf("dev(%s)=%d,%v; dev(missing child)=%d,%v; want equal", dir, a, errA, b, errB)
	}
	if _, err := statDev(dir + "/missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing path: %v, want fs.ErrNotExist", err)
	}
	v := CheckDataFS(DataFSCheck{
		DataDirs:     []DataDir{{Name: "checkpoints", Path: dir + "/checkpoints"}},
		ImageStorage: []string{dir},
		KubeletRoot:  "/no-such-kubelet-root",
	})
	if v.Result != DataFSOnImage || v.Ready {
		t.Fatalf("data under the image dir on the real filesystem: %+v", v)
	}
}
