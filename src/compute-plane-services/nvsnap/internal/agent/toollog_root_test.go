// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// The tool logs hold bytes the agent did not write; they stay on the node
// (docs/design/FAILURE-VISIBILITY.md, I1). Everything that serves or
// copies data off the node reads under a served directory (servedDirs):
// the node rails serve exports checkpointHostDir (rails_serve.go,
// railsServePod), L2 promote copies <CheckpointDir>/<id> (checkpoint.go,
// checkpointHostPath), the shared filesystem publish copies the same
// (checkpoint.go, fsStore.publish), the cascade fetch writes
// <CheckpointDir>/<validated id> (cascade_fetch.go), and the reaper,
// record retire, bundle scan and list read or remove entries of
// CheckpointDir (checkpoint_reaper.go, record_retire.go,
// bundle_versions.go, agent.go listCheckpointsHandler). A failed
// capture's own logs (CRIU's dump.log) are tool output too, kept under the
// tool log directory (failure_logs.go). So the logs stay
// on the node exactly when their directory is under none of the served
// ones, which these tests hold.

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/toollog"
)

// servedFields are the Config fields servedDirs returns.
var servedFields = []string{
	"CheckpointDir", "CheckpointHostDir", "PreviousCheckpointDirs",
	"RootfsCapture.CacheDir", "RootfsCapture.PodCacheDir", "OverlayRoot", "FSStorePath",
	"ModelVolume.HostRoot", "NodeModelCache.Root", "NodeModelCache.PodsRoot",
	"Webhook.HostBundleRoot", "Rails.ToolsDir",
}

// notServed are the other path fields of Config, each with why the tool
// logs may sit beside it.
var notServed = map[string]string{
	"ToolLogDir":                    "the tool log directory itself",
	"RecordDir":                     "recovery records: the agent's own, mounted by no other pod",
	"ContainerdSocket":              "a socket, not a directory",
	"CudaCheckpointPath":            "a binary",
	"CRIUPath":                      "a binary",
	"RootfsCapture.PodCacheEnvFile": "a file the agent reads",
	"Webhook.Path":                  "an HTTP path",
	"Webhook.CertFile":              "a file the agent reads",
	"Webhook.KeyFile":               "a file the agent reads",
	"Rails.SecretFile":              "a file the agent reads",
}

// pathField matches the names of Config fields that hold a path.
var pathField = regexp.MustCompile(`(Dir|Dirs|Root|Path|Paths|File|Socket)$`)

// configPathFields is every string or []string field of Config, nested
// structs included, whose name says it holds a path, by dotted name.
func configPathFields() []string {
	var out []string
	var walk func(prefix string, ty reflect.Type)
	walk = func(prefix string, ty reflect.Type) {
		for i := range ty.NumField() {
			f := ty.Field(i)
			name := prefix + f.Name
			switch {
			case f.Type.Kind() == reflect.Struct && f.Type.PkgPath() != "time":
				walk(name+".", f.Type)
			case f.Type.Kind() == reflect.Ptr && f.Type.Elem().Kind() == reflect.Struct:
				walk(name+".", f.Type.Elem())
			case (f.Type.Kind() == reflect.String || f.Type == reflect.TypeOf([]string(nil))) && pathField.MatchString(f.Name):
				out = append(out, name)
			}
		}
	}
	walk("", reflect.TypeOf(Config{}))
	return out
}

// setField sets c's dotted field to v.
func setField(t *testing.T, c *Config, name, v string) {
	t.Helper()
	f := reflect.ValueOf(c).Elem()
	for _, part := range strings.Split(name, ".") {
		if f.Kind() == reflect.Ptr {
			if f.IsNil() {
				f.Set(reflect.New(f.Type().Elem()))
			}
			f = f.Elem()
		}
		f = f.FieldByName(part)
		if !f.IsValid() {
			t.Fatalf("Config has no field %s", name)
		}
	}
	if f.Kind() == reflect.Slice {
		f.Set(reflect.ValueOf([]string{v}))
		return
	}
	f.SetString(v)
}

// A new path field of Config is classified: served (servedDirs, which the
// tool logs must stay out of) or not, with a reason. Each served field is
// what servedDirs returns, and no other.
func TestConfigPathFields_Classified(t *testing.T) {
	for _, name := range configPathFields() {
		_, quiet := notServed[name]
		if served := slices.Contains(servedFields, name); served == quiet {
			t.Errorf("Config.%s: add it to servedFields (and servedDirs) if what is under it is served, copied off the node or mounted into a pod; else to notServed, with the reason", name)
		}
	}
	for _, name := range append(slices.Clone(servedFields), slices.Collect(maps.Keys(notServed))...) {
		if !slices.Contains(configPathFields(), name) {
			t.Errorf("%s is listed but is no path field of Config", name)
		}
	}
	for _, name := range configPathFields() {
		var c Config
		setField(t, &c, name, "/probe/"+name)
		if got := slices.Contains(c.servedDirs(), "/probe/"+name); got != slices.Contains(servedFields, name) {
			t.Errorf("servedDirs() includes Config.%s = %v; servedFields says %v", name, got, !got)
		}
	}
}

// The tool log root the agent configures is under no served directory,
// nor contains one: for the defaults the agent and chart use, and for
// any tool log directory CheckToolLogDir accepts.
func TestToolLogRoot_OutsideServedDirs(t *testing.T) {
	chart := Config{
		CheckpointDir:          "/var/lib/nvsnap/checkpoints",
		CheckpointHostDir:      "/var/lib/kubelet/nvsnap/checkpoints",
		PreviousCheckpointDirs: []string{"/var/lib/nvsnap/previous-checkpoints-0"},
		OverlayRoot:            "/var/lib/kubelet/nvsnap/overlays",
		NodeName:               "n0",
	}
	chart.RootfsCapture.CacheDir = "/var/lib/kubelet/nvsnap/cache"
	chart.RootfsCapture.PodCacheDir = "/opt/nvsnap"
	chart.NodeModelCache.Root = "/var/lib/kubelet/nvsnap/model-cache"
	chart.NodeModelCache.PodsRoot = "/var/lib/kubelet/pods"
	chart.Webhook.HostBundleRoot = "/var/lib/containerd/nvsnap-bundle"
	chart.Rails.ToolsDir = "/run/nvsnap-rails"
	own := chart
	own.ToolLogDir = "/mnt/nvme/nvsnap/tool-logs"
	for name, c := range map[string]Config{"flag defaults": {CheckpointDir: "/var/lib/nvsnap/checkpoints", NodeName: "n0"},
		"chart": chart, "own directory": own} {
		if err := c.CheckToolLogDir(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		restore := ConfigureToolLog(c)
		root := toollog.Root()
		restore()
		if root == "" {
			t.Fatalf("%s: no tool log root configured", name)
		}
		for _, d := range c.servedDirs() {
			if d != "" && (pathWithin(root, d) || pathWithin(d, root)) {
				t.Errorf("%s: tool log root %s and served %s nest", name, root, d)
			}
		}
	}
}

// CheckToolLogDir refuses a tool log directory under, equal to or above
// any served directory, and a relative one.
func TestCheckToolLogDir_Refuses(t *testing.T) {
	for _, name := range servedFields {
		for _, tl := range []string{"/srv/x/.logs", "/srv/x", "/srv"} {
			c := Config{ToolLogDir: tl}
			setField(t, &c, name, "/srv/x")
			if err := c.CheckToolLogDir(); err == nil {
				t.Errorf("Config.%s=/srv/x, ToolLogDir=%s accepted", name, tl)
			}
		}
	}
	if err := (Config{ToolLogDir: "tool-logs"}).CheckToolLogDir(); err == nil {
		t.Error("a relative tool log directory was accepted")
	}
	if err := (Config{CheckpointDir: "/srv/x", ToolLogDir: "/srv/xy"}).CheckToolLogDir(); err != nil {
		t.Errorf("a sibling sharing a name prefix was refused: %v", err)
	}
}

// The node rails serve pod (the one way the node exports a directory to
// other nodes) mounts no directory holding a tool log: a failed tool's
// output, written under the agent's configuration, is not under the serve
// pod's host path, and no file there holds it.
func TestRailsServe_ExportsNoToolLog(t *testing.T) {
	c := newRailsCluster(t)
	a, _ := railsAgent(t, "", c)
	// The host path and the agent's path of the checkpoints are one here,
	// so what the serve pod exports is what the test can walk.
	a.config.CheckpointDir = t.TempDir()
	a.config.CheckpointHostDir = a.config.CheckpointDir
	a.config.ToolLogDir = t.TempDir()
	a.config.NodeName = "n0"
	t.Cleanup(ConfigureToolLog(a.config))
	out := []byte("TOOL-OUTPUT-7f3a\n")
	te, _ := failingTool(t, "ckpt-a", out)
	logFile := toollog.Path(te.LogRef)
	if b, err := os.ReadFile(logFile); err != nil || !bytes.Contains(b, out) { //nolint:gosec // the test's own temp dir
		t.Fatalf("tool log %s = %q, %v", logFile, b, err)
	}
	if _, err := a.acquireServePod(t.Context(), "n0", time.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	var serve []string
	c.mu.Lock()
	created := slices.Clone(c.created)
	c.mu.Unlock()
	for _, p := range created {
		if p.Labels[railsLabelComponent] != "rails-serve" {
			continue
		}
		for _, v := range p.Spec.Volumes {
			if v.HostPath != nil {
				serve = append(serve, v.HostPath.Path)
			}
		}
	}
	if !slices.Contains(serve, a.config.CheckpointHostDir) {
		t.Fatalf("serve pod host paths %v lack the checkpoints %s", serve, a.config.CheckpointHostDir)
	}
	for _, d := range serve {
		if pathWithin(logFile, filepath.Clean(d)) {
			t.Errorf("the serve pod exports %s, which holds the tool log %s", d, logFile)
		}
		_ = filepath.WalkDir(d, func(p string, e os.DirEntry, err error) error {
			if err != nil || e.IsDir() {
				return nil
			}
			if b, rerr := os.ReadFile(p); rerr == nil && bytes.Contains(b, out) { //nolint:gosec // the test's own temp dir
				t.Errorf("served file %s holds a tool's output", p)
			}
			return nil
		})
	}
}

// A failed capture's logs (CRIU's dump.log: tool output) are kept in the
// tool log directory: every call that keeps them, outside tests, passes
// toollog.Root() as the root, never a served directory.
func TestFailedCaptureLogs_KeptInToolLogDir(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	calls := 0
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, f, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			fn, ok := call.Fun.(*ast.Ident)
			if !ok || (fn.Name != "keepFailedCapture" && fn.Name != "keepFailureLogs") || len(call.Args) == 0 {
				return true
			}
			if f == "failure_logs.go" && fn.Name == "keepFailureLogs" {
				return true // keepFailedCapture passes its own root on
			}
			calls++
			got := exprString(call.Args[0])
			if c, ok := call.Args[0].(*ast.CallExpr); ok {
				got = exprString(c.Fun) + "()"
			}
			if got != "toollog.Root()" {
				t.Errorf("%s: %s keeps a failed capture's logs under %s, not toollog.Root()", fset.Position(call.Pos()), fn.Name, got)
			}
			return true
		})
	}
	if calls == 0 {
		t.Error("no call keeps a failed capture's logs: the check went stale")
	}
	// And keepFailedCapture puts them under that root.
	logRoot, ckpt := t.TempDir(), t.TempDir()
	dir := filepath.Join(ckpt, "abc__20261213-000000")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "dump.log"), []byte("criu output\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = keepFailedCapture(logRoot, dir, nil, logrus.NewEntry(logrus.New()))
	if _, err := os.Stat(filepath.Join(logRoot, failureLogsDir, "abc__20261213-000000", "dump.log")); err != nil {
		t.Errorf("dump.log not kept under the tool log directory: %v", err)
	}
	if _, err := os.Stat(filepath.Join(ckpt, failureLogsDir)); !os.IsNotExist(err) {
		t.Errorf("a failed-logs directory under the checkpoints: %v", err)
	}
	if got := keepFailureLogs("", dir, logrus.NewEntry(logrus.New())); got != "" {
		t.Errorf("no tool log directory kept the logs in %q", got)
	}
}
