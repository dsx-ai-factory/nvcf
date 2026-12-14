// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package service

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/config"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/segment"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/telemetry"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/transform"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/transform/redact"
)

// Extension adds a linked module's parts to the pipeline, as a backend
// adds its destination. Every field may be left empty.
type Extension struct {
	// Media keeps media its decider covers instead of redacting it. A
	// segment whose decision is not ready is skipped and read again on a
	// later pass; the drain decides without waiting.
	Media *transform.MediaConfig
	// MediaDecisions, when set, gets the media decisions of each segment
	// the journal records as prepared or empty, counted by decision, once
	// per recorded preparation (see transform.MediaDecision.Done for when
	// a segment is prepared again). It is not called for a segment that
	// holds, fails or is quarantined. It is called from one goroutine at a
	// time.
	MediaDecisions func(map[redact.Decision]int)
	// Addr and Handler serve a second HTTP listener, apart from health, for
	// the life of Run. Its handler is reached only while the spool is held
	// and the uploader is not stopping: a request that arrives before the
	// spool is open, or after the stop request, gets 503, and the listener
	// closes soon after the stop request, unless UngatedPaths keeps it
	// serving those paths. So when Spool is set, a Flush
	// call follows every request the handler takes; whether that write
	// succeeds is the task's. At the stop request it stops
	// taking requests and lets those in flight finish within the first half
	// of the drain timeout, while the pipeline's work in progress ends
	// apart from it. A request still running then is cut off, which ends
	// its context; its handler must then return promptly. It gets up to a
	// second, less when little of the listener's half is left, and what it
	// adds after that is not flushed. A handler that took its connection
	// over is waited for too, within the listener's half, since the
	// server's own shutdown does not wait for it. The final Spool flush
	// follows within the drain timeout, before the final intake.
	// A handler that panics has its connection closed, unless it took the
	// connection over, and only the panic's type is logged, or its kind for
	// a type with no name; a panic with http.ErrAbortHandler is not logged. One that cannot serve is logged and counted,
	// and the uploader runs without it. Set both or neither.
	Addr    string
	Handler http.Handler
	// UngatedPaths name request paths, matched exactly against the URL
	// path, that the listener serves apart from the rules above, for a
	// callback that must stay reachable while the uploader starts and
	// drains. A request on one reaches the handler from the start of Run
	// until Run returns, whether or not the spool is held or the stop
	// request has come, and is not waited for before the final flush. One
	// still running when Run returns is cut off, its context ending and its
	// connection closing, within what is left of the drain timeout, or
	// within 5 s when Run returns without a drain. Nothing flushes what
	// such a handler takes, so it must not write to the spool or hand
	// anything to Spool. Its requests are counted, traced and guarded
	// against panics as the others are. With ungated paths, a request on
	// another path still running at the listener's deadline above has its
	// connection closed, as when the listener closes. Each path starts
	// with "/", none repeats, and they need Handler.
	UngatedPaths []string
	// Spool writes side files to the spool for intake to read.
	Spool SpoolTask
	// SidePrefixes name the families of the files Spool writes. Each must
	// differ from the segment prefixes and every other side prefix, and
	// none may extend another with a dot.
	SidePrefixes []string
}

// SpoolTask writes files to the spool while the uploader holds it. A
// Sweep or Flush error is logged only by its type and any system error it
// wraps, never by its text.
type SpoolTask interface {
	// Sweep tidies what an earlier process left. It is called once, after
	// the spool lock is held and before the first Flush. The extension's
	// handler may already be taking requests while it runs.
	Sweep(ctx context.Context) error
	// Flush writes what is pending. Calls never overlap. A periodic call
	// still running when the extension's listener stops has its context
	// ended, so it should keep what it did not write for the next call. The
	// last one, which is FinalFlush when the task implements FinalFlusher,
	// comes after that and before the drain's final intake, without
	// waiting for a backend call in progress; none comes after the spool is
	// released.
	Flush(ctx context.Context) error
	// FlushInterval is the time between Flush calls. It must be positive.
	FlushInterval() time.Duration
}

// FinalFlusher is a hook a SpoolTask may implement to learn which flush is
// its last. When it does, FinalFlush runs once in place of the last Flush,
// on the same terms, and the uploader calls nothing on the task after it.
// Nothing the task holds after FinalFlush returns is written: what a failed
// or cut-off final flush kept, and what a handler that outlived the
// listener's stop adds later. The task should count those itself, once
// each. A task without the hook gets a last Flush instead.
type FinalFlusher interface {
	FinalFlush(ctx context.Context) error
}

// checkExtension refuses an extension the uploader cannot run. Errors name
// the field, never a value.
func checkExtension(cfg config.Config, ext Extension) error {
	switch {
	case (ext.Addr == "") != (ext.Handler == nil):
		return errors.New("an extension listener needs both an address and a handler")
	case ext.Addr != "" && ext.Addr == cfg.HealthAddr:
		return fmt.Errorf("the extension listener address must differ from %s", config.EnvHealthAddr)
	case ext.Spool != nil && ext.Spool.FlushInterval() <= 0:
		return errors.New("the extension spool flush interval must be positive")
	case len(ext.UngatedPaths) > 0 && ext.Handler == nil:
		return errors.New("extension ungated paths need a handler")
	}
	seen := make(map[string]bool, len(ext.UngatedPaths))
	for _, path := range ext.UngatedPaths {
		if !strings.HasPrefix(path, "/") || seen[path] {
			return errors.New("each extension ungated path must start with / and appear once")
		}
		seen[path] = true
	}
	if len(ext.SidePrefixes) > 0 {
		if err := segment.ValidatePrefixes(append(cfg.Prefixes(), ext.SidePrefixes...)); err != nil {
			return errors.New("extension side prefixes must have no path separator, and none may equal or extend with a dot another side or segment prefix")
		}
	}
	return nil
}

// serveExtra starts the extension's listener, if it has one. On a gated
// path it answers 503 until admit is called, and again once stopReq ends
// or a stop begins; an ungated path is served until stop. It returns
// admit, which does nothing after either; stopGated, which refuses new
// gated requests at once and waits, within ctx, for those in flight; and
// stop, which does the same for every request and closes the listener.
// With no ungated paths the two stops are one. A listener that cannot
// serve is logged and counted.
func (u *Uploader) serveExtra(stopReq context.Context) (admit func(), stopGated, stop func(context.Context)) {
	noStop := func(context.Context) {}
	if u.ext.Handler == nil {
		return func() {}, noStop, noStop
	}
	listener := u.extraLn
	if listener == nil {
		var err error
		if listener, err = net.Listen("tcp", u.ext.Addr); err != nil {
			u.metrics.Add(telemetry.ExtraListenerFailures, 1, nil)
			slog.Error("listen for the extension; running without it", "error", err)
			return func() {}, noStop, noStop
		}
	}
	gate := &requestGate{stop: stopReq}
	ungated := make(map[string]bool, len(u.ext.UngatedPaths))
	for _, path := range u.ext.UngatedPaths {
		ungated[path] = true
	}
	// cutGated ends the gated requests still running at their deadline and
	// closes their connections, while the listener keeps serving the
	// ungated paths. It is used only when there are ungated paths.
	gatedBase, cutGated := context.WithCancel(context.Background())
	// closed is set when the listener's stop deadline passes, just before
	// the server closes the connections of requests still running. A
	// handler that returns without writing from then on is counted as an
	// error: its connection is closed or about to be.
	var closed atomic.Bool
	handler := u.ext.Handler
	propagator := propagation.TraceContext{}
	server := newHTTPServer(u.ext.Addr, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		// Each request is a server span, a child of the sender's W3C trace
		// context, and the handler's request context carries it. Only the
		// sender's trace and parent ids are kept: its vendor tracestate is
		// caller data, so it is dropped.
		parent := r.Context()
		if sc := trace.SpanContextFromContext(propagator.Extract(parent, propagation.HeaderCarrier(r.Header))); sc.IsValid() {
			parent = trace.ContextWithRemoteSpanContext(parent, sc.WithTraceState(trace.TraceState{}))
		}
		ctx, span := u.tracer.Start(parent, spanPrefix+"extension_request",
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(attribute.String("backend", u.name)))
		r = r.WithContext(ctx)
		status := &statusWriter{ResponseWriter: w}
		gated := !ungated[r.URL.Path]
		defer func() {
			// A handler that panics, or returns cut off before it wrote
			// anything, sends no response: count it as an error and let
			// the panic go on to the server. A connection the handler
			// took over is its own, and its response is not seen, so it
			// is not counted unless the handler panicked.
			// The span ends here, after the panic is recovered, so the
			// tracer never records the panic's value, which can hold
			// request data. For the same reason only its type is logged,
			// and the server aborts the connection without logging it.
			if p := recover(); p != nil {
				failSpan(span, "error", "")
				span.End()
				u.recordExtraRequest("error", time.Since(started))
				if p != http.ErrAbortHandler {
					slog.Error("extension handler panicked", "panic_type", boundedType(p))
				}
				panic(http.ErrAbortHandler)
			}
			defer span.End()
			if status.hijacked {
				return
			}
			class := status.class(closed.Load() || (gated && len(ungated) > 0 && gatedBase.Err() != nil))
			span.SetAttributes(attrStatus(class))
			if class == "error" || class == "5xx" {
				span.SetStatus(codes.Error, class)
			}
			u.recordExtraRequest(class, time.Since(started))
		}()
		if !gated {
			handler.ServeHTTP(status, r)
			return
		}
		if !gate.enter() {
			http.Error(status, "not accepting requests", http.StatusServiceUnavailable)
			return
		}
		defer gate.leave()
		if len(ungated) > 0 {
			// The listener outlives this request's deadline, so cutting
			// it off closes its connection and ends its context here, as
			// closing the listener would. The connection closes first, so
			// a handler that returns as soon as its context ends sends
			// nothing, and the request does not end while a cutoff is under
			// way, so the server never reuses a connection about to close.
			conn, _ := r.Context().Value(extraConnKey{}).(net.Conn)
			ctx, cancel := context.WithCancel(r.Context())
			defer cancel()
			cutDone := make(chan struct{})
			stopCut := context.AfterFunc(gatedBase, func() {
				defer close(cutDone)
				if conn != nil {
					_ = conn.Close()
				}
				cancel()
			})
			defer func() {
				if !stopCut() {
					<-cutDone
				}
			}()
			r = r.WithContext(ctx)
		}
		handler.ServeHTTP(status, r)
	}))
	if len(ungated) > 0 {
		server.ConnContext = func(ctx context.Context, conn net.Conn) context.Context {
			return context.WithValue(ctx, extraConnKey{}, conn)
		}
	}
	// Every request's context derives from base, so cutting requests off
	// ends their contexts whether or not a handler has read its body.
	base, cutOff := context.WithCancel(context.Background())
	server.BaseContext = func(net.Listener) context.Context { return base }
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			u.metrics.Add(telemetry.ExtraListenerFailures, 1, nil)
			slog.Error("serve the extension; running without it", "error", err)
		}
	}()
	// The stop runs once, on whichever goroutine calls it first.
	var stopped atomic.Bool
	stop = func(ctx context.Context) {
		if !stopped.CompareAndSwap(false, true) {
			return
		}
		// Every request is cut off here, so the gated ones' own cutoff is
		// no longer needed.
		defer cutGated()
		gate.closeAndWait(0)
		// Requests still running at the cutoff are cut off, which ends
		// their contexts, and their handlers get a short grace to return.
		// The grace comes out of ctx, so the stop ends by its deadline.
		grace := handlerGrace
		shutdownCtx := ctx
		if deadline, ok := ctx.Deadline(); ok {
			grace = min(grace, time.Until(deadline)/2)
			var cancel context.CancelFunc
			shutdownCtx, cancel = context.WithDeadline(ctx, deadline.Add(-grace))
			defer cancel()
		}
		if err := server.Shutdown(shutdownCtx); err != nil {
			closed.Store(true)
			_ = server.Close()
			cutOff()
			slog.Warn("extension requests cut short at shutdown", "error", err, "handlers_still_running", gate.closeAndWait(grace))
			return
		}
		// Shutdown does not wait for a handler that took its connection
		// over, so wait here, within what is left of ctx, for each
		// admitted handler to return before the last flush runs.
		cutOff()
		if deadline, ok := ctx.Deadline(); ok {
			grace = time.Until(deadline)
		}
		if running := gate.closeAndWait(grace); running > 0 {
			slog.Warn("extension handlers still running at shutdown", "handlers_still_running", running)
		}
	}
	if len(ungated) == 0 {
		return gate.open, stop, stop
	}
	var gatedStopped atomic.Bool
	stopGated = func(ctx context.Context) {
		if !gatedStopped.CompareAndSwap(false, true) {
			return
		}
		// As stop does, but the listener keeps serving the ungated paths:
		// wait for the gated requests alone, and cut off those still
		// running a grace before ctx's deadline, out of ctx.
		grace := handlerGrace
		waitCtx := ctx
		if deadline, ok := ctx.Deadline(); ok {
			grace = min(grace, time.Until(deadline)/2)
			var cancel context.CancelFunc
			waitCtx, cancel = context.WithDeadline(ctx, deadline.Add(-grace))
			defer cancel()
		}
		for gate.closeAndWait(0) > 0 {
			select {
			case <-waitCtx.Done():
				cutGated()
				slog.Warn("extension requests cut short at shutdown", "handlers_still_running", gate.closeAndWait(grace))
				return
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	return gate.open, stopGated, stop
}

// extraConnKey carries a request's connection on the extension's listener
// when it has ungated paths, so a gated request can be cut off alone.
type extraConnKey struct{}

// boundedType names a value's type for a log line: a named type, or a
// pointer to one, by name, and any other type only by its kind. A type
// with no name, such as one built at run time, can spell request data in
// its struct tags.
func boundedType(p any) string {
	t := reflect.TypeOf(p)
	switch {
	case t == nil:
		return "nil"
	case t.Name() != "", t.Kind() == reflect.Pointer && t.Elem().Name() != "":
		return t.String()
	default:
		return t.Kind().String()
	}
}

// recordExtraRequest counts and times one request on the extension's
// listener by status class.
func (u *Uploader) recordExtraRequest(class string, took time.Duration) {
	labels := telemetry.Labels{"status": class}
	u.metrics.Add(telemetry.ExtraListenerRequests, 1, labels)
	u.metrics.Observe(telemetry.ExtraListenerRequestDuration, took.Seconds(), labels)
}

// statusWriter remembers the status the server commits for a request. It
// keeps the writer's Flusher and Hijacker, so a handler that asserts them
// works as without it, and ResponseController reaches the rest through
// Unwrap.
type statusWriter struct {
	http.ResponseWriter
	status   int
	hijacked bool
}

func (w *statusWriter) WriteHeader(code int) {
	// 1xx codes other than 101 are interim; the final status follows.
	if w.status == 0 && (code >= http.StatusOK || code == http.StatusSwitchingProtocols) {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	w.commit()
	return w.ResponseWriter.Write(b)
}

// Flush flushes, ignoring the error, for a handler that asserts
// http.Flusher.
func (w *statusWriter) Flush() { _ = w.FlushError() }

// FlushError flushes and returns the writer's error, so a handler using
// ResponseController sees a failed or unsupported flush. A supported
// flush commits an implicit 200, as the server does, even when it fails.
func (w *statusWriter) FlushError() error {
	err := http.NewResponseController(w.ResponseWriter).Flush()
	if !errors.Is(err, http.ErrNotSupported) {
		w.commit()
	}
	return err
}

// Hijack hands the connection to the handler. Its response from then on
// is not seen, so a request taken over before a status is not counted.
func (w *statusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err == nil && w.status == 0 {
		w.hijacked = true
	}
	return conn, rw, err
}

// Unwrap lets http.ResponseController reach the connection's writer.
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusWriter) commit() {
	if w.status == 0 {
		w.status = http.StatusOK
	}
}

// class is the committed status class. A handler that wrote nothing gets
// the server's implicit 200, unless the listener had begun closing
// connections at its stop deadline: error. A request context that ended
// for another reason, such as a client that stopped sending, still gets
// the 200.
func (w *statusWriter) class(closed bool) string {
	if w.status == 0 {
		if closed {
			return "error"
		}
		return "2xx"
	}
	return strconv.Itoa(w.status/100) + "xx"
}

// handlerGrace is how long a cut-off extension handler has to return.
const handlerGrace = time.Second

// stopExtension stops the extension's gated requests, letting those in
// flight finish within stopCtx, then ends the flush loop, cutting off a
// periodic flush still running, and flushes its spool task once more within
// flushCtx, through FinalFlush when the task has it. It runs apart from
// the pipeline's join, so a backend call in progress does not hold it
// back, and the returned channel closes when it is done.
func (u *Uploader) stopExtension(stopCtx, flushCtx context.Context, stopGated func(context.Context), endFlushLoop func()) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		stopGated(stopCtx)
		endFlushLoop()
		if u.ext.Spool != nil {
			u.finalFlushSpool(flushCtx)
		}
	}()
	return done
}

// finalFlushSpool runs the extension's last flush, logged as flushSpool
// logs a periodic one.
func (u *Uploader) finalFlushSpool(ctx context.Context) {
	final, ok := u.ext.Spool.(FinalFlusher)
	if !ok {
		_ = u.flushSpool(ctx)
		return
	}
	if err := final.FinalFlush(ctx); err != nil && ctx.Err() == nil {
		slog.Warn("flush extension spool files", spoolErrorAttrs(err)...)
	}
}

// sweepSpool runs the extension's sweep once the spool is held.
func (u *Uploader) sweepSpool(ctx context.Context) {
	if u.ext.Spool == nil {
		return
	}
	if err := u.ext.Spool.Sweep(ctx); err != nil {
		slog.Warn("sweep extension spool files", spoolErrorAttrs(err)...)
	}
}

// spoolErrorAttrs describes a spool task's error for a log line by its
// type and, when it wraps one, its system error. The task is the linked
// module's code, so its error text can hold request data and is never
// logged.
func spoolErrorAttrs(err error) []any {
	attrs := []any{"error_type", boundedType(err)}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		attrs = append(attrs, "errno", errno.Error())
	}
	return attrs
}

// flushSpool runs one extension flush. Its failure is logged, never
// returned, so the loop does not log it again.
func (u *Uploader) flushSpool(ctx context.Context) error {
	if err := u.ext.Spool.Flush(ctx); err != nil && ctx.Err() == nil {
		slog.Warn("flush extension spool files", spoolErrorAttrs(err)...)
	}
	return nil
}

// requestGate admits extension requests from when it opens until it
// closes, and counts those admitted and not yet returned. It never opens
// again once closed.
type requestGate struct {
	// stop is the uploader's stop request; once it ends, nothing is
	// admitted, whether or not the listener has begun to stop.
	stop   context.Context
	mu     sync.Mutex
	opened bool
	closed bool
	active int
}

func (g *requestGate) open() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.opened = !g.closed && g.stop.Err() == nil
}

func (g *requestGate) enter() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.opened || g.closed || g.stop.Err() != nil {
		return false
	}
	g.active++
	return true
}

func (g *requestGate) leave() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.active--
}

// closeAndWait admits no more requests and waits up to grace for those
// admitted to return. It returns how many are still running.
func (g *requestGate) closeAndWait(grace time.Duration) int {
	deadline := time.Now().Add(grace)
	for {
		g.mu.Lock()
		g.closed = true
		active := g.active
		g.mu.Unlock()
		left := time.Until(deadline)
		if active == 0 || left <= 0 {
			return active
		}
		time.Sleep(min(10*time.Millisecond, left))
	}
}
