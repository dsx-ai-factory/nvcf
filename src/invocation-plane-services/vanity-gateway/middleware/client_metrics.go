/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package middleware

import (
	"context"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Bounded values of the gateway_call_kind client metric label.
const (
	CallKindInference   = "inference"
	CallKindPoll        = "poll"
	CallKindHealth      = "health"
	CallKindModelAccess = "model_access"
)

// Instrument names. The Prometheus exporter appends the unit, so they are
// exported with a _seconds suffix.
const (
	responseCompleteMetricName  = "nvcf_vanity_gateway_upstream_response_complete"
	responseCompleteDescription = "Time from sending the upstream request to the end of the response body. error.type is set to aborted or read_error when the body was closed before EOF."
	firstEventMetricName        = "nvcf_vanity_gateway_upstream_first_event"
	firstEventDescription       = "Time from sending the upstream request to the first complete event with data in a text/event-stream response. error.type is set to canceled or timeout when the request had ended, even if an event arrived, or else to read_error, aborted or no_data when the stream ended before one."
)

type callKindContextKey struct{}

// ContextWithCallKind marks an outbound call for client metrics. Only
// CallKindPoll, CallKindHealth, and CallKindModelAccess change the label; any
// other value is recorded as CallKindInference.
func ContextWithCallKind(ctx context.Context, kind string) context.Context {
	return context.WithValue(ctx, callKindContextKey{}, kind)
}

func clientMetricContext(ctx context.Context) context.Context {
	// A server labeler may be inherited through the proxy. Copy its attributes
	// into a fresh labeler so results from this outbound call cannot leak back
	// into server metrics, shadow replays, or another call using the same context.
	labeler := &otelhttp.Labeler{}
	if parent, ok := otelhttp.LabelerFromContext(ctx); ok {
		labeler.Add(parent.Get()...)
	}
	kind := CallKindInference
	switch marked, _ := ctx.Value(callKindContextKey{}).(string); marked {
	case CallKindPoll, CallKindHealth, CallKindModelAccess:
		kind = marked
	}
	labeler.Add(attribute.String("gateway_call_kind", kind))
	return otelhttp.ContextWithLabeler(ctx, labeler)
}

// responseCompleteHistogramBoundaries are the buckets of the response complete
// histogram. They add finer edges (0.05, 1.5, 2.5 and 3 seconds) to the shared
// HTTP duration buckets so SLO thresholds such as a 1.5s p99 can be expressed
// without changing the existing HTTP duration histograms.
var responseCompleteHistogramBoundaries = []float64{
	0.05, 0.1, 0.25, 0.5, 0.75, 1, 1.5, 2, 2.5,
	3, 5, 10, 15, 30, 60, 120, 300, 600, 900,
}

// newUpstreamHistogram creates a histogram of the time from sending the
// upstream request to a point in the response body. It returns nil if the
// instrument cannot be created, which disables recording.
func newUpstreamHistogram(mp metric.MeterProvider, name, description string) metric.Float64Histogram {
	histogram, err := mp.Meter("vanity-gateway/middleware").Float64Histogram(
		name,
		metric.WithUnit("s"),
		metric.WithDescription(description),
		metric.WithExplicitBucketBoundaries(responseCompleteHistogramBoundaries...),
	)
	if err != nil {
		otel.Handle(err)
		return nil
	}
	return histogram
}

type clientMetricsRoundTripper struct {
	http.RoundTripper
	// complete records the duration to end of body. It may be nil.
	complete metric.Float64Histogram
	// firstEvent records the duration to the first event of a streamed
	// response. It may be nil.
	firstEvent metric.Float64Histogram
}

func (rt clientMetricsRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	start := time.Now()
	response, err := rt.RoundTripper.RoundTrip(r)
	labeler, _ := otelhttp.LabelerFromContext(r.Context())
	if err != nil {
		kind := "transport_error"
		var networkError net.Error
		switch {
		case errors.Is(err, context.Canceled), errors.Is(r.Context().Err(), context.Canceled):
			kind = "canceled"
		case errors.Is(err, context.DeadlineExceeded), errors.Is(r.Context().Err(), context.DeadlineExceeded), errors.As(err, &networkError) && networkError.Timeout():
			kind = "timeout"
		}
		labeler.Add(attribute.String("error.type", kind))
	} else if response != nil && (response.StatusCode < 200 || response.StatusCode >= 300) {
		source := response.Header.Get(ErrorSourceHeader)
		switch source {
		case ErrorSourceInvocationService, ErrorSourceWorker:
		default:
			source = "unknown"
		}
		labeler.Add(attribute.String("error_source", source))
	}

	// otelhttp records http.client.request.duration when headers arrive, so
	// streamed bodies are invisible to it. Record the end-of-body duration
	// separately when the body reaches EOF or is closed.
	//
	// A 101 Switching Protocols body is the upgraded connection and must stay an
	// io.Writer for httputil.ReverseProxy, so it is not wrapped.
	if (rt.complete != nil || rt.firstEvent != nil) && err == nil && response != nil && response.Body != nil &&
		response.StatusCode != http.StatusSwitchingProtocols {
		observe := func(histogram metric.Float64Histogram, errorType string) {
			attrs := completeAttributes(r, response, labeler)
			if errorType != "" {
				attrs = append(attrs, attribute.String("error.type", errorType))
			}
			histogram.Record(r.Context(), time.Since(start).Seconds(),
				metric.WithAttributes(attrs...))
		}
		body := &completeTimingBody{ReadCloser: response.Body, record: func(string) {}}
		if rt.complete != nil {
			body.record = func(errorType string) { observe(rt.complete, errorType) }
		}
		// Upstreams can send headers and keep-alive comments long before the
		// first event, so neither marks the first token of a streamed call.
		if rt.firstEvent != nil && isEventStream(response.Header) {
			body.firstEvent = func(errorType string) {
				observe(rt.firstEvent, firstEventErrorType(r.Context(), errorType))
			}
		}
		response.Body = body
	}
	return response, err
}

// isEventStream reports whether the body is an event stream the scanner can
// read: a compressed body is passed through as is, so it is skipped.
func isEventStream(h http.Header) bool {
	for _, encoding := range h.Values("Content-Encoding") {
		if encoding != "" && !strings.EqualFold(encoding, "identity") {
			return false
		}
	}
	mediaType, _, _ := mime.ParseMediaType(h.Get("Content-Type"))
	return mediaType == "text/event-stream"
}

// firstEventErrorType labels a first event observation. The request context
// decides first: a caller that went away or a passed deadline also fails the
// upstream read, and an event read after that never reached the caller.
func firstEventErrorType(ctx context.Context, errorType string) string {
	switch err := ctx.Err(); {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case err != nil:
		return "timeout"
	}
	return errorType
}

// sseDataScanner finds the end of the first event with data in a server-sent
// event stream read in chunks: the blank line after a line that starts with
// "data:" or is just "data", which is when a client dispatches the event. Comment lines such as
// ": ping" and other fields are not data. As the SSE format requires, CR, LF
// and CRLF all end a line, and one leading byte order mark is skipped. Its
// zero value is ready to use.
type sseDataScanner struct {
	bom     int  // bytes of a leading byte order mark seen so far
	started bool // past the point where a byte order mark can occur
	midLine bool // the current line is neither blank nor a data line
	matched int  // bytes of "data:" matched at the start of the current line
	hasData bool // the pending event has a data line
	cr      bool // the last byte was a CR, so an LF now ends no line
	found   bool
}

// scan reports true only for the chunk that ends the first event with data.
func (s *sseDataScanner) scan(p []byte) bool {
	const field, bom = "data:", "\xef\xbb\xbf"
	if s.found {
		return false
	}
	for _, c := range p {
		if !s.started {
			if c == bom[s.bom] {
				s.bom++
				s.started = s.bom == len(bom)
				continue
			}
			// A partial mark is not one, so the first line is not data.
			s.started, s.midLine = true, s.bom > 0
		}
		if c == '\n' && s.cr {
			s.cr = false
			continue
		}
		s.cr = c == '\r'
		switch {
		case c == '\n' || c == '\r':
			switch {
			case s.matched == len(field) || (s.matched == len(field)-1 && !s.midLine):
				s.hasData = true
			case !s.midLine && s.matched == 0 && s.hasData:
				s.found = true
				return true
			}
			s.midLine, s.matched = false, 0
		case s.midLine || s.matched == len(field):
		case c == field[s.matched]:
			s.matched++
		default:
			s.midLine = true
		}
	}
	return false
}

// Bounded values of the error.type label on the response complete and first
// event histograms. A body that reaches EOF carries no error.type on the
// response complete histogram, and no_data on the first event histogram if no
// event came first.
const (
	completeErrorAborted   = "aborted"
	completeErrorReadError = "read_error"
	firstEventErrorNoData  = "no_data"
)

// completeTimingBody calls record once: on io.EOF with no error type, or on
// Close without EOF, tagged completeErrorReadError if a read failed or
// completeErrorAborted otherwise (for example the client went away).
//
// firstEvent, when set, is called once: with no error type when the first
// server-sent event with data is read, or when the body ends first, at that
// moment: firstEventErrorNoData on EOF, completeErrorReadError on a failed
// read, or completeErrorAborted on Close.
type completeTimingBody struct {
	io.ReadCloser
	once       sync.Once
	readFailed atomic.Bool
	record     func(errorType string)

	firstEvent     func(errorType string)
	firstEventOnce sync.Once
	sse            sseDataScanner
}

func (b *completeTimingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if b.firstEvent != nil && b.sse.scan(p[:n]) {
		b.recordFirstEvent("")
	}
	switch {
	case err == io.EOF:
		b.recordFirstEvent(firstEventErrorNoData)
		b.once.Do(func() { b.record("") })
	case err != nil:
		b.readFailed.Store(true)
		b.recordFirstEvent(completeErrorReadError)
	}
	return n, err
}

func (b *completeTimingBody) Close() error {
	err := b.ReadCloser.Close()
	b.recordFirstEvent(completeErrorAborted)
	b.once.Do(func() {
		if b.readFailed.Load() {
			b.record(completeErrorReadError)
		} else {
			b.record(completeErrorAborted)
		}
	})
	return err
}

func (b *completeTimingBody) recordFirstEvent(errorType string) {
	if b.firstEvent != nil {
		b.firstEventOnce.Do(func() { b.firstEvent(errorType) })
	}
}

// completeAttributes mirrors the labels otelhttp v0.65.0 puts on
// http.client.request.duration so both series can be compared per label set.
// Re-check it against HTTPClient.MetricAttributes when otelhttp is upgraded.
// Not mirrored: method normalization to _OTHER, defaulting an empty scheme, and
// the Host fallback for server.address.
func completeAttributes(r *http.Request, response *http.Response, labeler *otelhttp.Labeler) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.String("http.request.method", r.Method),
		attribute.String("url.scheme", r.URL.Scheme),
		attribute.String("server.address", r.URL.Hostname()),
		attribute.Int("http.response.status_code", response.StatusCode),
	}
	if port := r.URL.Port(); port != "" {
		if n, err := strconv.Atoi(port); err == nil && !isDefaultPort(r.URL.Scheme, n) {
			attrs = append(attrs, attribute.Int("server.port", n))
		}
	}
	if version, ok := strings.CutPrefix(r.Proto, "HTTP/"); ok && version != "" {
		attrs = append(attrs,
			attribute.String("network.protocol.name", "http"),
			attribute.String("network.protocol.version", version),
		)
	}
	attrs = append(attrs, shadowMetricAttributes(r)...)
	if labeler != nil {
		attrs = append(attrs, labeler.Get()...)
	}
	return attrs
}

// isDefaultPort reports whether port is the default for the URL scheme.
// otelhttp omits server.port in that case, so the response-complete
// histogram does the same to keep both label sets identical.
func isDefaultPort(scheme string, port int) bool {
	return (scheme == "https" && port == 443) || (scheme == "http" && port == 80)
}
