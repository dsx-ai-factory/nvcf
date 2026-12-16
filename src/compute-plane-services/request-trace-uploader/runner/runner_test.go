// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runner

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	colmetricpb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/protobuf/proto"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/config"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/service"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/telemetry"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/telemetry/otlp"

	_ "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/backend/debug"
)

func lookupOf(env map[string]string) config.LookupFunc {
	return func(name string) (string, bool) {
		value, ok := env[name]
		return value, ok
	}
}

func environOf(env map[string]string) []string {
	environ := make([]string, 0, len(env))
	for name, value := range env {
		environ = append(environ, name+"="+value)
	}
	return environ
}

func TestLoadConfigAppliesTheOptions(t *testing.T) {
	const secret = "value-marker-41c"
	debug, objectstore := string(config.BackendDebug), string(config.BackendObjectStore)
	tests := map[string]struct {
		env     map[string]string
		opts    []Option
		backend config.Backend
		rules   int
		// named is the setting the error must name; empty means no error.
		named string
	}{
		"default backend when none is set": {
			env: map[string]string{}, opts: []Option{WithDefaultBackend(config.BackendDebug)}, backend: config.BackendDebug,
		},
		"default backend when the setting is blank": {
			env: map[string]string{config.EnvBackend: " "}, opts: []Option{WithDefaultBackend(config.BackendDebug)}, backend: config.BackendDebug,
		},
		"a set backend wins over the default": {
			env: map[string]string{config.EnvBackend: debug}, opts: []Option{WithDefaultBackend(config.Backend(objectstore))}, backend: config.BackendDebug,
		},
		"no backend and no default": {
			env: map[string]string{}, named: config.EnvBackend,
		},
		"required setting absent": {
			env: map[string]string{config.EnvBackend: debug}, opts: []Option{WithRequiredSettings(config.EnvSuppressNCAIDs)}, named: config.EnvSuppressNCAIDs,
		},
		"required setting empty": {
			env: map[string]string{config.EnvBackend: debug, config.EnvSuppressNCAIDs: ""}, opts: []Option{WithRequiredSettings(config.EnvSuppressNCAIDs)}, backend: config.BackendDebug,
		},
		"required setting set": {
			env: map[string]string{config.EnvBackend: debug, config.EnvSuppressNCAIDs: "nca-acme-nca", config.EnvSuppressNCAHeaders: "nvcf-ncaid"}, opts: []Option{WithRequiredSettings(config.EnvSuppressNCAIDs)}, backend: config.BackendDebug, rules: 1,
		},
		"unknown setting": {
			env: map[string]string{config.EnvBackend: debug, "REQUEST_TRACE_UPLOADER_SCAN_INTERVL": secret}, named: "REQUEST_TRACE_UPLOADER_SCAN_INTERVL",
		},
		"invalid value": {
			env: map[string]string{config.EnvBackend: debug, config.EnvScanInterval: secret}, named: config.EnvScanInterval,
		},
		"backend not linked into this build": {
			env: map[string]string{config.EnvBackend: secret}, named: config.EnvBackend,
		},
		"default backend not linked into this build": {
			env: map[string]string{}, opts: []Option{WithDefaultBackend(secret)}, named: config.EnvBackend,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			tt.env[config.EnvSourceDir] = "/spool"
			cfg, err := loadConfig(lookupOf(tt.env), environOf(tt.env), collect(tt.opts))
			if tt.named != "" {
				if err == nil || !strings.Contains(err.Error(), tt.named) || strings.Contains(err.Error(), secret) {
					t.Fatalf("loadConfig() error = %v, want one naming %s and no value", err, tt.named)
				}
				return
			}
			if err != nil {
				t.Fatalf("loadConfig() error = %v", err)
			}
			if cfg.Backend != tt.backend || len(cfg.Suppression.Rules) != tt.rules {
				t.Fatalf("backend = %q with %d suppression rules, want %q with %d", cfg.Backend, len(cfg.Suppression.Rules), tt.backend, tt.rules)
			}
		})
	}
}

// lockedBuffer is a bytes.Buffer safe for the service's goroutines to log
// into while a test reads it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func captureLog(t *testing.T) *lockedBuffer {
	t.Helper()
	buf := &lockedBuffer{}
	original := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(buf, nil)))
	t.Cleanup(func() { slog.SetDefault(original) })
	return buf
}

func freeAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	return addr
}

// validEnv is a configuration that starts with the debug backend, names no
// backend so a test can default it, and drains within a second.
func validEnv(t *testing.T) map[string]string {
	t.Helper()
	secrets := filepath.Join(t.TempDir(), "secrets.json")
	if err := os.WriteFile(secrets, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	return map[string]string{
		config.EnvSourceDir:    t.TempDir(),
		config.EnvHealthAddr:   freeAddr(t),
		config.EnvSecretsFile:  secrets,
		config.EnvDrainTimeout: "1s",
	}
}

// serve runs run until the service is ready, then cancels it as a signal
// would and returns the exit code.
func serve(t *testing.T, env map[string]string, distribution string, opts ...Option) int {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	exited := make(chan int, 1)
	go func() { exited <- run(ctx, lookupOf(env), environOf(env), distribution, collect(opts)) }()

	deadline := time.Now().Add(10 * time.Second)
	for {
		request, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+env[config.EnvHealthAddr]+"/readyz", nil)
		if response, err := http.DefaultClient.Do(request); err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				break
			}
		}
		select {
		case code := <-exited:
			t.Fatalf("run exited %d before it was ready", code)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("not ready after 10 s")
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	select {
	case code := <-exited:
		return code
	case <-time.After(15 * time.Second):
		t.Fatal("run still running 15 s after shutdown")
		return -1
	}
}

func TestRunServesUntilShutdownThenExitsZero(t *testing.T) {
	logs := captureLog(t)

	if code := serve(t, validEnv(t), "test-build", WithDefaultBackend(config.BackendDebug)); code != 0 {
		t.Fatalf("exit = %d after shutdown, want 0\n%s", code, logs.String())
	}
	out := logs.String()
	for _, want := range []string{`"msg":"request trace uploader starting"`, `"backend":"debug"`, `"distribution":"test-build"`} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %s\n%s", want, out)
		}
	}
}

// fastStartRetry shortens the wait between startup attempts for a test.
func fastStartRetry(t *testing.T) {
	t.Helper()
	first, limit := startRetryFirst, startRetryMax
	startRetryFirst, startRetryMax = 20*time.Millisecond, 40*time.Millisecond
	t.Cleanup(func() { startRetryFirst, startRetryMax = first, limit })
}

// A sidecar that exits makes its pod unready, which takes the frontend it
// shares a pod with out of serving. So a startup error keeps the process
// running and retrying, uploading nothing. The log names the bad setting
// and never prints a configured value.
func TestRunStaysUpAndRetriesOnABadConfiguration(t *testing.T) {
	fastStartRetry(t)
	const marker = "value-marker-41c"
	tests := map[string]struct {
		env   map[string]string
		opts  []Option
		named string
	}{
		"unknown setting": {
			env:   map[string]string{"REQUEST_TRACE_UPLOADER_SCAN_INTERVL": marker},
			named: "REQUEST_TRACE_UPLOADER_SCAN_INTERVL",
		},
		"invalid value": {
			env:   map[string]string{config.EnvScanInterval: marker},
			named: config.EnvScanInterval,
		},
		"backend not linked into this build": {
			env:   map[string]string{config.EnvBackend: marker},
			named: config.EnvBackend,
		},
		"required setting absent": {
			opts:  []Option{WithRequiredSettings(config.EnvSuppressNCAIDs)},
			named: config.EnvSuppressNCAIDs,
		},
		"extension refused": {
			opts: []Option{WithExtension(func(Setup) (service.Extension, error) {
				return service.Extension{}, errors.New("TEST_EXTENSION_KEY must be set")
			})},
			named: "TEST_EXTENSION_KEY",
		},
		"metrics endpoint without protocol": {
			env:   map[string]string{otlp.EnvMetricsEndpoint: "http://" + marker + ":4318/v1/metrics"},
			named: otlp.EnvMetricsProtocol,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			logs := captureLog(t)
			env := validEnv(t)
			for k, v := range tt.env {
				env[k] = v
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			exited := make(chan int, 1)
			go func() {
				exited <- run(ctx, lookupOf(env), environOf(env), "test-build", collect(append(tt.opts, WithDefaultBackend(config.BackendDebug))))
			}()
			deadline := time.Now().Add(5 * time.Second)
			for strings.Count(logs.String(), "invalid request trace uploader configuration") < 3 {
				select {
				case code := <-exited:
					t.Fatalf("run exited %d on a bad configuration, want it to stay up\n%s", code, logs.String())
				default:
				}
				if time.Now().After(deadline) {
					t.Fatalf("fewer than 3 startup attempts in 5 s\n%s", logs.String())
				}
				time.Sleep(10 * time.Millisecond)
			}
			cancel()
			select {
			case code := <-exited:
				if code != 1 {
					t.Fatalf("exit after shutdown = %d, want 1 for a run that never started\n%s", code, logs.String())
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("run still running 5 s after shutdown\n%s", logs.String())
			}
			out := logs.String()
			if !strings.Contains(out, `"msg":"request trace uploader did not start; retrying"`) {
				t.Fatalf("log = %s, want the retry logged", out)
			}
			if !strings.Contains(out, tt.named) {
				t.Fatalf("log = %s, want the configuration error naming %s", out, tt.named)
			}
			if strings.Contains(out, "request trace uploader starting") {
				t.Fatalf("log = %s, want no start", out)
			}
			if strings.Contains(out, marker) {
				t.Fatalf("log = %s, contains the configured value", out)
			}
		})
	}
}

// collector keeps the backend label of each metric an OTLP/HTTP export
// carried.
type collector struct {
	mu       sync.Mutex
	backends map[string]string
}

func (c *collector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var export colmetricpb.ExportMetricsServiceRequest
	if err := proto.Unmarshal(body, &export); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	c.mu.Lock()
	for _, rm := range export.GetResourceMetrics() {
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				for _, point := range m.GetSum().GetDataPoints() {
					for _, kv := range point.GetAttributes() {
						if kv.GetKey() == telemetry.BackendLabel {
							c.backends[m.GetName()] = kv.GetValue().GetStringValue()
						}
					}
				}
			}
		}
	}
	c.mu.Unlock()
	out, _ := proto.Marshal(&colmetricpb.ExportMetricsServiceResponse{})
	_, _ = w.Write(out)
}

func (c *collector) backend(name string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	backend, ok := c.backends[name]
	return backend, ok
}

// The export interval is a minute, so what the collector gets in this test
// is the final export after the drain.
func TestRunSendsTheLastMetricsAfterTheDrain(t *testing.T) {
	logs := captureLog(t)
	received := &collector{backends: map[string]string{}}
	server := httptest.NewServer(received)
	defer server.Close()
	env := validEnv(t)
	env[otlp.EnvMetricsEndpoint] = server.URL + "/v1/metrics"
	env[otlp.EnvMetricsProtocol] = "http/protobuf"

	if code := serve(t, env, "test-build", WithDefaultBackend(config.BackendDebug)); code != 0 {
		t.Fatalf("exit = %d after shutdown, want 0\n%s", code, logs.String())
	}
	name := otlp.MetricPrefix + telemetry.SubmitsAmbiguous
	if backend, ok := received.backend(name); !ok || backend != string(config.BackendDebug) {
		t.Fatalf("collector got %s with backend %q (%v), want it from the final export with backend debug\n%s", name, backend, ok, logs.String())
	}
}

// A cause that clears, such as a volume that is not writable yet, needs no
// restart: the next attempt starts the uploader.
func TestRunStartsOnceAStartupFaultClears(t *testing.T) {
	fastStartRetry(t)
	logs := captureLog(t)
	env := validEnv(t)
	blocker := filepath.Join(t.TempDir(), "not-a-directory-yet")
	if err := os.WriteFile(blocker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	env[config.EnvStateDir] = filepath.Join(blocker, "state")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	exited := make(chan int, 1)
	go func() {
		exited <- run(ctx, lookupOf(env), environOf(env), "test-build", collect([]Option{WithDefaultBackend(config.BackendDebug)}))
	}()
	deadline := time.Now().Add(5 * time.Second)
	for strings.Count(logs.String(), `"msg":"request trace uploader did not start; retrying"`) < 2 {
		select {
		case code := <-exited:
			t.Fatalf("run exited %d while the state dir cannot be created, want it to stay up\n%s", code, logs.String())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("fewer than 2 retries in 5 s\n%s", logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	for {
		request, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+env[config.EnvHealthAddr]+"/readyz", nil)
		if response, err := http.DefaultClient.Do(request); err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline.Add(5 * time.Second)) {
			t.Fatalf("not ready after the state dir could be created\n%s", logs.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	select {
	case code := <-exited:
		if code != 0 {
			t.Fatalf("exit = %d after shutdown of a started uploader, want 0\n%s", code, logs.String())
		}
	case <-time.After(15 * time.Second):
		t.Fatal("run still running 15 s after shutdown")
	}
}

// Shutdown while waiting to retry does not wait out the backoff.
func TestRunStopsPromptlyWhileWaitingToRetry(t *testing.T) {
	logs := captureLog(t)
	env := validEnv(t)
	env[config.EnvScanInterval] = "not-a-duration"
	ctx, cancel := context.WithCancel(context.Background())
	exited := make(chan int, 1)
	go func() {
		exited <- run(ctx, lookupOf(env), environOf(env), "test-build", collect([]Option{WithDefaultBackend(config.BackendDebug)}))
	}()
	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(logs.String(), "did not start; retrying") {
		if time.Now().After(deadline) {
			t.Fatalf("no retry logged in 5 s\n%s", logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case <-exited:
	case <-time.After(2 * time.Second):
		t.Fatalf("run waited out the %v backoff after shutdown", startRetryFirst)
	}
}

// An extension is built from the loaded configuration and its own settings,
// and its listener serves while the uploader runs.
func TestRunServesTheExtensionItBuilds(t *testing.T) {
	env := validEnv(t)
	env["TEST_EXTENSION_ADDR"] = freeAddr(t)
	var got Setup
	build := func(setup Setup) (service.Extension, error) {
		got = setup
		addr, _ := setup.Lookup("TEST_EXTENSION_ADDR")
		mux := http.NewServeMux()
		mux.HandleFunc("GET /hook", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
		return service.Extension{Addr: addr, Handler: mux}, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	var code int
	done := make(chan struct{})
	go func() {
		defer close(done)
		code = run(ctx, lookupOf(env), environOf(env), "test-build", collect([]Option{WithDefaultBackend(config.BackendDebug), WithExtension(build)}))
	}()
	// Stop run and wait for it even when the test fails before it does, so
	// the temporary directories are not removed under it.
	t.Cleanup(func() { cancel(); <-done })
	deadline := time.Now().Add(10 * time.Second)
	for {
		request, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+env["TEST_EXTENSION_ADDR"]+"/hook", nil)
		if response, err := http.DefaultClient.Do(request); err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusNoContent {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("extension not served after 10 s")
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
	if code != 0 {
		t.Fatalf("exit = %d, want 0", code)
	}
	if got.Config.SourceDir != env[config.EnvSourceDir] || got.Metrics == nil || got.Context == nil {
		t.Fatalf("setup = %+v, want the loaded config, a recorder and a context", got)
	}
}

// A setting a linked module reads is declared, so strict loading accepts it
// instead of refusing it as unknown.
func TestRunAcceptsSettingsALinkedModuleDeclares(t *testing.T) {
	env := validEnv(t)
	env["REQUEST_TRACE_UPLOADER_TEST_EXTENSION_SETTING"] = "on"
	if code := serve(t, env, "test-build", WithDefaultBackend(config.BackendDebug), WithSettings("REQUEST_TRACE_UPLOADER_TEST_EXTENSION_SETTING")); code != 0 {
		t.Fatalf("exit = %d, want 0", code)
	}
}

// ctxSpool records whether its context was still live at each flush.
type ctxSpool struct {
	ctx      context.Context
	mu       sync.Mutex
	lastLive bool
	flushed  int
}

func (s *ctxSpool) Sweep(context.Context) error { return nil }

func (s *ctxSpool) Flush(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flushed++
	s.lastLive = s.ctx.Err() == nil
	return nil
}

func (s *ctxSpool) FlushInterval() time.Duration { return time.Hour }

// Each startup attempt gives its extension a context of its own: it ends
// when that attempt fails, so what a failed attempt started stops, and it
// stays live through a started attempt's drain.
func TestEachAttemptGivesItsExtensionItsOwnContext(t *testing.T) {
	fastStartRetry(t)
	logs := captureLog(t)
	env := validEnv(t)
	blocker := filepath.Join(t.TempDir(), "not-a-directory-yet")
	if err := os.WriteFile(blocker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	env[config.EnvStateDir] = filepath.Join(blocker, "state")
	var mu sync.Mutex
	var contexts []context.Context
	var last *ctxSpool
	build := func(setup Setup) (service.Extension, error) {
		mu.Lock()
		defer mu.Unlock()
		contexts = append(contexts, setup.Context)
		last = &ctxSpool{ctx: setup.Context}
		return service.Extension{Spool: last}, nil
	}
	attempts := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(contexts)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var code int
	done := make(chan struct{})
	go func() {
		defer close(done)
		code = run(ctx, lookupOf(env), environOf(env), "test-build", collect([]Option{WithDefaultBackend(config.BackendDebug), WithExtension(build)}))
	}()
	// Stop run and wait for it even when the test fails before it does.
	t.Cleanup(func() { cancel(); <-done })
	deadline := time.Now().Add(5 * time.Second)
	for attempts() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("fewer than 2 attempts in 5 s\n%s", logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	first := contexts[0]
	mu.Unlock()
	if first.Err() == nil {
		t.Error("the failed attempt's extension context is still live")
	}
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	for {
		request, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+env[config.EnvHealthAddr]+"/readyz", nil)
		if response, err := http.DefaultClient.Do(request); err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline.Add(5 * time.Second)) {
			t.Fatalf("not ready after the state dir could be created\n%s", logs.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
	if code != 0 {
		t.Fatalf("exit = %d, want 0", code)
	}
	mu.Lock()
	final, finalCtx := last, contexts[len(contexts)-1]
	mu.Unlock()
	final.mu.Lock()
	defer final.mu.Unlock()
	if final.flushed == 0 || !final.lastLive {
		t.Errorf("final flush ran %d times, last with a live context = %v; want it live through the drain", final.flushed, final.lastLive)
	}
	if finalCtx.Err() == nil {
		t.Error("the extension context is still live after run returned")
	}
}
