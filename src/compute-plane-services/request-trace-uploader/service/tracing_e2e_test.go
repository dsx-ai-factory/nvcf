// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package service_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/backend"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/backend/backendtest"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/config"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/service"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/telemetry"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/uploadertest"
)

// boundedSpanAttributes are the only span attributes the pipeline sets. None
// can hold an id, a path or a value from a record.
var boundedSpanAttributes = []string{"backend", "status", "class", "scope", "reason", "operation"}

func tracedUploader(t *testing.T, client backend.Client, metrics telemetry.Metrics) (*service.Uploader, *tracetest.SpanRecorder) {
	t.Helper()
	spool, _ := spoolWith(t, []string{uploadertest.RequestEnd("a", 1)})
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	opts := service.Options{Tracer: provider.Tracer("test")}
	if metrics != nil {
		opts.Metrics = metrics
	}
	return newUploader(t, spool, client, opts, nil), recorder
}

func spansNamed(recorder *tracetest.SpanRecorder, name string) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, span := range recorder.Ended() {
		if span.Name() == name {
			out = append(out, span)
		}
	}
	return out
}

func TestPipelineSpansCarryOnlyBoundedAttributes(t *testing.T) {
	uploader, recorder := tracedUploader(t, backendtest.NewFake(), nil)
	if err := uploader.Pass(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := uploader.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"request-trace-uploader.prepare", "request-trace-uploader.submit", "request-trace-uploader.poll"} {
		if len(spansNamed(recorder, name)) == 0 {
			t.Errorf("no %s span", name)
		}
	}
	for _, span := range recorder.Ended() {
		for _, kv := range span.Attributes() {
			if !slices.Contains(boundedSpanAttributes, string(kv.Key)) {
				t.Errorf("span %s has attribute %s=%v, want only %v", span.Name(), kv.Key, kv.Value.Emit(), boundedSpanAttributes)
			}
		}
		if span.Status().Code == codes.Error {
			t.Errorf("span %s has error status on a clean run", span.Name())
		}
	}
}

func TestAFailedSubmitSpanHasErrorStatus(t *testing.T) {
	fake := backendtest.NewFake()
	fake.Script(backendtest.SubmitStep{Outcome: backendtest.Refuse, Err: &backend.Fault{Class: backend.ClassRetryable, Scope: backend.ScopeBackend, Reason: backend.ReasonUnavailable}})
	uploader, recorder := tracedUploader(t, fake, nil)
	if err := uploader.Pass(context.Background()); err != nil {
		t.Fatal(err)
	}
	spans := spansNamed(recorder, "request-trace-uploader.submit")
	if len(spans) == 0 {
		t.Fatal("no submit span")
	}
	span := spans[0]
	if span.Status().Code != codes.Error || span.Status().Description != string(backend.ReasonUnavailable) {
		t.Fatalf("status = %+v, want error with the bounded reason only", span.Status())
	}
	attrs := map[string]string{}
	for _, kv := range span.Attributes() {
		attrs[string(kv.Key)] = kv.Value.Emit()
	}
	if attrs["class"] != "retryable" || attrs["scope"] != "backend" || attrs["reason"] != "unavailable" || attrs["status"] != "failure" {
		t.Fatalf("attributes = %v, want class, scope, reason and status failure", attrs)
	}
	if len(span.Events()) != 0 {
		t.Fatalf("events = %v, want none: an error event would carry its text", span.Events())
	}
}

// httpBackend is a backend that calls its destination over HTTP through the
// transport the uploader hands it.
type httpBackend struct {
	*backendtest.Fake
	url    string
	client *http.Client
}

func (b *httpBackend) UseTransport(wrap telemetry.TransportWrapper) {
	b.client = &http.Client{Transport: wrap("submit", http.DefaultTransport)}
}

func (b *httpBackend) Submit(ctx context.Context, request backend.SubmitRequest) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.url, nil)
	if err != nil {
		return "", err
	}
	resp, err := b.client.Do(req)
	if err != nil {
		return "", err
	}
	_ = resp.Body.Close()
	return b.Fake.Submit(ctx, request)
}

func TestABackendHTTPCallIsAChildSpanAndCounted(t *testing.T) {
	var traceparent string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traceparent = r.Header.Get("traceparent")
	}))
	defer server.Close()
	metrics := newMetrics(t)
	client := &httpBackend{Fake: backendtest.NewFake(), url: server.URL}
	uploader, recorder := tracedUploader(t, client, metrics)
	if client.client == nil {
		t.Fatal("the backend was not given a transport")
	}
	if err := uploader.Pass(context.Background()); err != nil {
		t.Fatal(err)
	}

	calls := spansNamed(recorder, "request-trace-uploader.backend_call")
	submits := spansNamed(recorder, "request-trace-uploader.submit")
	if len(calls) != 1 || len(submits) != 1 {
		t.Fatalf("backend_call spans = %d submit spans = %d, want one each", len(calls), len(submits))
	}
	if calls[0].Parent().SpanID() != submits[0].SpanContext().SpanID() {
		t.Fatal("the backend call is not a child of the submit span")
	}
	if traceparent == "" {
		t.Fatal("the call did not carry the trace context")
	}
	if got, _ := metrics.Value(telemetry.BackendCalls, telemetry.Labels{"operation": "submit", "status": "2xx"}); got != 1 {
		t.Fatalf("backend_calls{submit,2xx} = %v, want 1", got)
	}
	if count, _ := samples(metrics, telemetry.BackendCallDuration, telemetry.Labels{"operation": "submit", "status": "2xx"}); count != 1 {
		t.Fatalf("backend_call.duration samples = %d, want 1", count)
	}
}

// A transport the wrapper returns can be called directly with a request that
// has no header map; it still adds the trace context, leaves the caller's
// request unchanged, and calls the next transport.
func TestTheBackendTransportHandlesARequestWithNoHeaderMap(t *testing.T) {
	var got http.Header
	next := roundTripper(func(req *http.Request) (*http.Response, error) {
		got = req.Header
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
	})
	var wrap telemetry.TransportWrapper
	client := &transportCatcher{Fake: backendtest.NewFake(), got: &wrap}
	_, _ = tracedUploader(t, client, nil)
	provider := sdktrace.NewTracerProvider()
	ctx, span := provider.Tracer("test").Start(context.Background(), "parent")
	defer span.End()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://store.invalid/", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header = nil
	resp, err := wrap("upload", next).RoundTrip(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("RoundTrip() = %v, %v", resp, err)
	}
	if req.Header != nil {
		t.Fatal("the caller's request was changed")
	}
	if got.Get("traceparent") == "" {
		t.Fatal("the next transport got no trace context")
	}
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// transportCatcher keeps the wrapper the uploader hands it.
type transportCatcher struct {
	*backendtest.Fake
	got *telemetry.TransportWrapper
}

func (c *transportCatcher) UseTransport(wrap telemetry.TransportWrapper) { *c.got = wrap }

// pinnedRecorder records every span with fixed limits, so OTEL_TRACES_SAMPLER
// or OTEL_SPAN_* settings in the environment cannot hide what a test checks.
func pinnedRecorder(t *testing.T) (*tracetest.SpanRecorder, *sdktrace.TracerProvider) {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSpanProcessor(recorder),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithRawSpanLimits(sdktrace.SpanLimits{
			AttributeValueLengthLimit:   -1,
			AttributeCountLimit:         128,
			EventCountLimit:             128,
			LinkCountLimit:              128,
			AttributePerEventCountLimit: 128,
			AttributePerLinkCountLimit:  128,
		}))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	return recorder, provider
}

// Each request on the extension's listener is a server span, a child of
// the sender's W3C trace context, that the handler's own spans can join.
// It carries the status class as the metric does, with an error status for
// a 5xx, and only bounded attributes.
func TestEachExtensionRequestIsAServerSpanWithItsStatus(t *testing.T) {
	spool, _ := spoolWith(t, []string{uploadertest.RequestEnd("a", 1)})
	recorder, provider := pinnedRecorder(t)
	var handlerSawSpan atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("POST /ok", func(w http.ResponseWriter, r *http.Request) {
		handlerSawSpan.Store(trace.SpanFromContext(r.Context()).SpanContext().IsValid())
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /fail", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "no", http.StatusInternalServerError)
	})
	health, base := listen(t)
	extra, extraURL := listen(t)
	uploader := newUploader(t, spool, backendtest.NewFake(), service.Options{
		Tracer: provider.Tracer("test"), Listener: health, ExtraListener: extra,
		Extension: service.Extension{Addr: "127.0.0.1:0", Handler: mux},
	}, map[string]string{config.EnvScanInterval: "1h", config.EnvStatusInterval: "1h"})
	ctx, cancel := context.WithCancel(context.Background())
	exited := make(chan struct{})
	go func() { defer close(exited); _ = uploader.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-exited })
	waitFor(t, "readiness", func() bool { return statusOf(base+"/readyz") == http.StatusOK })
	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	for _, path := range []string{"/ok", "/fail"} {
		req, err := http.NewRequest(http.MethodPost, extraURL+path, strings.NewReader("{}"))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("traceparent", "00-"+traceID+"-00f067aa0ba902b7-01")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}
	cancel()
	<-exited
	spans := spansNamed(recorder, "request-trace-uploader.extension_request")
	if len(spans) != 2 {
		t.Fatalf("%d extension request spans, want 2", len(spans))
	}
	if !handlerSawSpan.Load() {
		t.Error("the handler's request context carries no span")
	}
	statuses := map[string]codes.Code{}
	for _, span := range spans {
		if span.SpanKind() != trace.SpanKindServer {
			t.Errorf("span kind %v, want server", span.SpanKind())
		}
		if got := span.SpanContext().TraceID().String(); got != traceID {
			t.Errorf("trace id %s, want the sender's %s", got, traceID)
		}
		for _, kv := range span.Attributes() {
			if !slices.Contains(boundedSpanAttributes, string(kv.Key)) {
				t.Errorf("attribute %s=%v, want only %v", kv.Key, kv.Value.Emit(), boundedSpanAttributes)
			}
			if kv.Key == "status" {
				statuses[kv.Value.AsString()] = span.Status().Code
			}
		}
	}
	if code, ok := statuses["2xx"]; !ok || code == codes.Error {
		t.Errorf("2xx span: present %v, status %v; want present without error", ok, code)
	}
	if code, ok := statuses["5xx"]; !ok || code != codes.Error {
		t.Errorf("5xx span: present %v, status %v; want error", ok, code)
	}
}

// An extension request span exports nothing the caller or the handler
// chose beyond the trace and parent ids: a handler's panic text is not
// recorded, and the caller's vendor tracestate is dropped.
func TestAnExtensionRequestSpanKeepsNoPanicTextOrTraceState(t *testing.T) {
	spool, _ := spoolWith(t, []string{uploadertest.RequestEnd("a", 1)})
	recorder, provider := pinnedRecorder(t)
	const marker = "private-request-marker"
	mux := http.NewServeMux()
	mux.HandleFunc("POST /ok", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("POST /panic", func(w http.ResponseWriter, r *http.Request) { panic(marker) })
	health, base := listen(t)
	extra, extraURL := listen(t)
	uploader := newUploader(t, spool, backendtest.NewFake(), service.Options{
		Tracer: provider.Tracer("test"), Listener: health, ExtraListener: extra,
		Extension: service.Extension{Addr: "127.0.0.1:0", Handler: mux},
	}, map[string]string{config.EnvScanInterval: "1h", config.EnvStatusInterval: "1h"})
	ctx, cancel := context.WithCancel(context.Background())
	exited := make(chan struct{})
	go func() { defer close(exited); _ = uploader.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-exited })
	waitFor(t, "readiness", func() bool { return statusOf(base+"/readyz") == http.StatusOK })
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	for _, path := range []string{"/ok", "/panic"} {
		req, err := http.NewRequest(http.MethodPost, extraURL+path, strings.NewReader("{}"))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
		req.Header.Set("tracestate", "vendor="+marker)
		if resp, err := client.Do(req); err == nil {
			resp.Body.Close()
		}
	}
	cancel()
	<-exited
	spans := spansNamed(recorder, "request-trace-uploader.extension_request")
	if len(spans) != 2 {
		t.Fatalf("%d extension request spans, want 2", len(spans))
	}
	for _, span := range spans {
		if state := span.SpanContext().TraceState().String(); state != "" {
			t.Errorf("span tracestate %q, want none", state)
		}
		if state := span.Parent().TraceState().String(); state != "" {
			t.Errorf("parent tracestate %q, want none", state)
		}
		if !span.Parent().IsValid() {
			t.Error("the span lost the sender's parent")
		}
		for _, event := range span.Events() {
			for _, kv := range event.Attributes {
				if strings.Contains(kv.Value.Emit(), marker) {
					t.Errorf("event %s keeps %s=%q", event.Name, kv.Key, kv.Value.Emit())
				}
			}
		}
	}
}
