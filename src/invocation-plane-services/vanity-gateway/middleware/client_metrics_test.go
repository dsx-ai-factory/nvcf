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
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelprom "go.opentelemetry.io/otel/exporters/prometheus"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

type clientMetricTestTransport func(*http.Request) (*http.Response, error)

func (f clientMetricTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestClientMetricClassification(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		status                int
		source                string
		err                   error
		wantSource, wantError string
		shadow                bool
	}{
		{name: "success", status: 200},
		{name: "success ignores source", status: 204, source: "worker"},
		{name: "redirect", status: 302, source: "worker", wantSource: "worker"},
		{name: "invocation service", status: 400, source: "invocation_service", wantSource: "invocation_service"},
		{name: "worker", status: 500, source: "worker", wantSource: "worker"},
		{name: "missing source", status: 503, wantSource: "unknown"},
		{name: "unbounded source", status: 500, source: "arbitrary-worker-123", wantSource: "unknown"},
		{name: "canceled", err: context.Canceled, wantError: "canceled"},
		{name: "wrapped cancellation", err: fmt.Errorf("request: %w", context.Canceled), wantError: "canceled"},
		{name: "deadline", err: context.DeadlineExceeded, wantError: "timeout"},
		{name: "network timeout", err: &net.DNSError{IsTimeout: true}, wantError: "timeout"},
		{name: "transport", err: errors.New("connection failed"), wantError: "transport_error"},
		{name: "shadow inference", status: 500, source: "worker", wantSource: "worker", shadow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			provider := newHTTPMeterProvider(reader)
			previous := otel.GetMeterProvider()
			otel.SetMeterProvider(provider)
			t.Cleanup(func() { otel.SetMeterProvider(previous); require.NoError(t, provider.Shutdown(context.Background())) })
			transport := TracedRoundTripper(clientMetricTestTransport(func(*http.Request) (*http.Response, error) {
				if tc.err != nil {
					return nil, tc.err
				}
				h := http.Header{}
				h.Set(ErrorSourceHeader, tc.source)
				return &http.Response{StatusCode: tc.status, Header: h, Body: io.NopCloser(strings.NewReader("response"))}, nil
			}))
			req, err := http.NewRequest(http.MethodPost, "http://upstream.test/infer", nil)
			require.NoError(t, err)
			if tc.shadow {
				req = req.WithContext(ShadowTelemetryContext(req.Context()))
			}
			resp, err := transport.RoundTrip(req)
			if tc.err != nil {
				require.ErrorIs(t, err, tc.err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.status, resp.StatusCode)
				require.Equal(t, tc.source, resp.Header.Get(ErrorSourceHeader))
				body, readErr := io.ReadAll(resp.Body)
				require.NoError(t, readErr)
				require.Equal(t, "response", string(body))
				require.NoError(t, resp.Body.Close())
			}
			var points []metricdata.HistogramDataPoint[float64]
			for _, m := range collectMetrics(t, reader) {
				if m.Name == "http.client.request.duration" {
					points = append(points, m.Data.(metricdata.Histogram[float64]).DataPoints...)
				}
			}
			require.Len(t, points, 1)
			require.EqualValues(t, 1, points[0].Count)
			shadow, present := points[0].Attributes.Value("nvcf.shadow")
			require.True(t, present)
			require.Equal(t, tc.shadow, shadow.AsBool())
			for key, want := range map[attribute.Key]string{"gateway_call_kind": "inference", "error_source": tc.wantSource, "error.type": tc.wantError} {
				got, present := points[0].Attributes.Value(key)
				if want == "" {
					require.False(t, present, "unexpected %s: %s", key, got.AsString())
				} else {
					require.True(t, present, "missing %s", key)
					require.Equal(t, want, got.AsString(), "%s", key)
				}
			}
		})
	}
}

func TestClientMetricHTTPClientTimeout(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := newHTTPMeterProvider(reader)
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() { otel.SetMeterProvider(previous); require.NoError(t, provider.Shutdown(context.Background())) })
	// http.Client.Timeout cancels the request context and the transport reports
	// a plain request canceled error that matches neither context sentinel.
	client := &http.Client{Timeout: 20 * time.Millisecond, Transport: TracedRoundTripper(clientMetricTestTransport(func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done()
		return nil, errors.New("net/http: request canceled")
	}))}
	_, err := client.Get("http://upstream.test/slow")
	require.Error(t, err)
	require.True(t, hasMetricPointWithAttributes(collectMetrics(t, reader), "http.client.request.duration", map[attribute.Key]attribute.Value{
		"error.type": attribute.StringValue("timeout"),
	}))
}

func TestClientMetricContextCancellation(t *testing.T) {
	for _, transportError := range []error{io.EOF, errors.New("net/http: request canceled"), fmt.Errorf("read: %w", io.EOF)} {
		t.Run(transportError.Error(), func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			provider := newHTTPMeterProvider(reader)
			previous := otel.GetMeterProvider()
			otel.SetMeterProvider(provider)
			t.Cleanup(func() { otel.SetMeterProvider(previous); require.NoError(t, provider.Shutdown(context.Background())) })

			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			started := make(chan struct{})
			transport := TracedRoundTripper(clientMetricTestTransport(func(r *http.Request) (*http.Response, error) {
				close(started)
				<-r.Context().Done()
				return nil, transportError
			}))
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://upstream.test/slow", nil)
			require.NoError(t, err)
			result := make(chan error, 1)
			go func() {
				_, err := transport.RoundTrip(req)
				result <- err
			}()
			<-started
			cancel()
			require.ErrorIs(t, <-result, transportError)
			require.True(t, hasMetricPointWithAttributes(collectMetrics(t, reader), "http.client.request.duration", map[attribute.Key]attribute.Value{
				"error.type": attribute.StringValue("canceled"),
			}))
		})
	}
}

func TestClientMetricCallKind(t *testing.T) {
	for _, tc := range []struct {
		name, kind, want string
		mark             bool
	}{
		{name: "unmarked", want: CallKindInference},
		{name: "poll", kind: CallKindPoll, want: CallKindPoll, mark: true},
		{name: "health", kind: CallKindHealth, want: CallKindHealth, mark: true},
		{name: "model access", kind: CallKindModelAccess, want: CallKindModelAccess, mark: true},
		{name: "unrecognized", kind: "arbitrary", want: CallKindInference, mark: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			provider := newHTTPMeterProvider(reader)
			previous := otel.GetMeterProvider()
			otel.SetMeterProvider(provider)
			t.Cleanup(func() { otel.SetMeterProvider(previous); require.NoError(t, provider.Shutdown(context.Background())) })
			ctx := context.Background()
			if tc.mark {
				ctx = ContextWithCallKind(ctx, tc.kind)
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://upstream.test", nil)
			require.NoError(t, err)
			res, err := TracedRoundTripper(clientMetricTestTransport(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 200, Header: http.Header{}, Body: http.NoBody}, nil
			})).RoundTrip(req)
			require.NoError(t, err)
			require.NoError(t, res.Body.Close())
			require.True(t, hasMetricPointWithAttributes(collectMetrics(t, reader), "http.client.request.duration", map[attribute.Key]attribute.Value{
				"gateway_call_kind": attribute.StringValue(tc.want),
			}))
		})
	}
}

func TestClientMetricLabelsDoNotContaminateParentOrNextCall(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := newHTTPMeterProvider(reader)
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() { otel.SetMeterProvider(previous); require.NoError(t, provider.Shutdown(context.Background())) })
	parent := &otelhttp.Labeler{}
	parent.Add(attribute.String("existing", "retained"))
	ctx := otelhttp.ContextWithLabeler(context.Background(), parent)
	transport := TracedRoundTripper(clientMetricTestTransport(func(r *http.Request) (*http.Response, error) {
		h := http.Header{}
		h.Set(ErrorSourceHeader, "worker")
		status := 500
		if r.URL.Path == "/success" {
			status = 200
		}
		return &http.Response{StatusCode: status, Header: h, Body: http.NoBody}, nil
	}))
	for _, path := range []string{"/failure", "/success"} {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://upstream.test"+path, nil)
		require.NoError(t, err)
		res, err := transport.RoundTrip(req)
		require.NoError(t, err)
		require.NoError(t, res.Body.Close())
	}
	require.Equal(t, []attribute.KeyValue{attribute.String("existing", "retained")}, parent.Get())
	metrics := collectMetrics(t, reader)
	require.True(t, hasMetricPointWithAttributes(metrics, "http.client.request.duration", map[attribute.Key]attribute.Value{
		"http.response.status_code": attribute.Int64Value(500), "gateway_call_kind": attribute.StringValue("inference"),
		"error_source": attribute.StringValue("worker"), "existing": attribute.StringValue("retained"),
	}))
	require.True(t, hasMetricPointWithoutAttribute(metrics, "http.client.request.duration", map[attribute.Key]attribute.Value{
		"http.response.status_code": attribute.Int64Value(200), "gateway_call_kind": attribute.StringValue("inference"),
		"existing": attribute.StringValue("retained"),
	}, "error_source"))
}

func TestClientMetricPrometheusLabels(t *testing.T) {
	registry := prometheus.NewRegistry()
	exporter, err := otelprom.New(otelprom.WithRegisterer(registry))
	require.NoError(t, err)
	provider := newHTTPMeterProvider(exporter)
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() { otel.SetMeterProvider(previous); require.NoError(t, provider.Shutdown(context.Background())) })
	req, err := http.NewRequest(http.MethodGet, "http://upstream.test", nil)
	require.NoError(t, err)
	_, err = TracedRoundTripper(clientMetricTestTransport(func(*http.Request) (*http.Response, error) { return nil, context.Canceled })).RoundTrip(req)
	require.ErrorIs(t, err, context.Canceled)
	families, err := registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "http_client_request_duration_seconds" {
			continue
		}
		require.Len(t, family.Metric, 1)
		labels := map[string]string{}
		for _, label := range family.Metric[0].Label {
			labels[label.GetName()] = label.GetValue()
		}
		require.Equal(t, "canceled", labels["error_type"])
		require.Equal(t, "inference", labels["gateway_call_kind"])
		require.Equal(t, "false", labels["nvcf_shadow"])
		require.NotContains(t, labels, "error_source")
		return
	}
	t.Fatal("client duration histogram missing from Prometheus export")
}

func TestClientMetricDefaultTransport(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := newHTTPMeterProvider(reader)
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() { otel.SetMeterProvider(previous); require.NoError(t, provider.Shutdown(context.Background())) })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(ErrorSourceHeader, "worker")
		w.WriteHeader(502)
	}))
	t.Cleanup(server.Close)
	client := http.Client{Transport: TracedRoundTripper(nil)}
	res, err := client.Get(server.URL)
	require.NoError(t, err)
	require.NoError(t, res.Body.Close())
	require.Equal(t, 502, res.StatusCode)
	require.True(t, hasMetricPointWithAttributes(collectMetrics(t, reader), "http.client.request.duration", map[attribute.Key]attribute.Value{
		"gateway_call_kind": attribute.StringValue("inference"), "error_source": attribute.StringValue("worker"),
	}))
}

const completeMetricName = "nvcf_vanity_gateway_upstream_response_complete"

func histogramPoints(t *testing.T, reader *sdkmetric.ManualReader, name string) []metricdata.HistogramDataPoint[float64] {
	t.Helper()
	var points []metricdata.HistogramDataPoint[float64]
	for _, m := range collectMetrics(t, reader) {
		if m.Name == name {
			points = append(points, m.Data.(metricdata.Histogram[float64]).DataPoints...)
		}
	}
	return points
}

func useTestMeterProvider(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := newHTTPMeterProvider(reader)
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() { otel.SetMeterProvider(previous); require.NoError(t, provider.Shutdown(context.Background())) })
	return reader
}

// gatedBody blocks every Read until the gate is closed, then serves the payload.
type gatedBody struct {
	gate   <-chan struct{}
	reader io.Reader
}

func (b *gatedBody) Read(p []byte) (int, error) { <-b.gate; return b.reader.Read(p) }
func (b *gatedBody) Close() error               { return nil }

func completeTestRequest(t *testing.T) *http.Request {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "http://upstream.test:8080/infer", nil)
	require.NoError(t, err)
	return req
}

func TestResponseCompleteRecordedAtEndOfBody(t *testing.T) {
	reader := useTestMeterProvider(t)
	gate := make(chan struct{})
	transport := TracedRoundTripper(clientMetricTestTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: &gatedBody{gate: gate, reader: strings.NewReader("stream")}}, nil
	}))

	resp, err := transport.RoundTrip(completeTestRequest(t))
	require.NoError(t, err)

	// Headers are back: the existing metric has a point, the new one does not.
	require.Len(t, histogramPoints(t, reader, "http.client.request.duration"), 1)
	require.Empty(t, histogramPoints(t, reader, completeMetricName))

	const bodyDelay = 60 * time.Millisecond
	time.AfterFunc(bodyDelay, func() { close(gate) })
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, "stream", string(body))
	require.NoError(t, resp.Body.Close())

	points := histogramPoints(t, reader, completeMetricName)
	require.Len(t, points, 1)
	require.EqualValues(t, 1, points[0].Count)
	require.GreaterOrEqual(t, points[0].Sum, bodyDelay.Seconds())
	require.Equal(t, responseCompleteHistogramBoundaries, points[0].Bounds)

	// A body read to EOF is a completed response and has no error.type.
	_, hasErrorType := points[0].Attributes.Value("error.type")
	require.False(t, hasErrorType)

	// The existing client histogram keeps the shared buckets.
	client := histogramPoints(t, reader, "http.client.request.duration")
	require.Len(t, client, 1)
	require.Equal(t, httpDurationHistogramBoundaries, client[0].Bounds)
}

func TestResponseCompleteRecordsOnceOnReadThenClose(t *testing.T) {
	reader := useTestMeterProvider(t)
	transport := TracedRoundTripper(clientMetricTestTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	}))
	resp, err := transport.RoundTrip(completeTestRequest(t))
	require.NoError(t, err)
	_, err = io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.NoError(t, resp.Body.Close())

	points := histogramPoints(t, reader, completeMetricName)
	require.Len(t, points, 1)
	require.EqualValues(t, 1, points[0].Count)
}

func requireCompleteErrorType(t *testing.T, point metricdata.HistogramDataPoint[float64], want string) {
	t.Helper()
	got, present := point.Attributes.Value("error.type")
	require.True(t, present)
	require.Equal(t, want, got.AsString())
}

func TestResponseCompleteTagsCloseWithoutReadingAsAborted(t *testing.T) {
	reader := useTestMeterProvider(t)
	transport := TracedRoundTripper(clientMetricTestTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("unread"))}, nil
	}))
	resp, err := transport.RoundTrip(completeTestRequest(t))
	require.NoError(t, err)
	require.Empty(t, histogramPoints(t, reader, completeMetricName))
	require.NoError(t, resp.Body.Close())

	points := histogramPoints(t, reader, completeMetricName)
	require.Len(t, points, 1)
	require.EqualValues(t, 1, points[0].Count)
	requireCompleteErrorType(t, points[0], completeErrorAborted)
}

// A client that goes away mid-stream makes ReverseProxy stop copying and close
// the upstream body after a partial read with no error.
func TestResponseCompleteTagsCloseAfterPartialReadAsAborted(t *testing.T) {
	reader := useTestMeterProvider(t)
	transport := TracedRoundTripper(clientMetricTestTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("streaming body"))}, nil
	}))
	resp, err := transport.RoundTrip(completeTestRequest(t))
	require.NoError(t, err)
	n, err := resp.Body.Read(make([]byte, 4))
	require.NoError(t, err)
	require.Equal(t, 4, n)
	require.Empty(t, histogramPoints(t, reader, completeMetricName))
	require.NoError(t, resp.Body.Close())

	points := histogramPoints(t, reader, completeMetricName)
	require.Len(t, points, 1)
	requireCompleteErrorType(t, points[0], completeErrorAborted)
}

func TestResponseCompleteSkipsUpgradeResponses(t *testing.T) {
	reader := useTestMeterProvider(t)
	transport := TracedRoundTripper(clientMetricTestTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusSwitchingProtocols, Header: http.Header{}, Body: upgradeBody{strings.NewReader("")}}, nil
	}))
	resp, err := transport.RoundTrip(completeTestRequest(t))
	require.NoError(t, err)

	// ReverseProxy needs a writable body to complete an upgrade.
	_, writable := resp.Body.(io.Writer)
	require.True(t, writable, "upgrade response body must stay an io.Writer, got %T", resp.Body)
	require.NoError(t, resp.Body.Close())
	require.Empty(t, histogramPoints(t, reader, completeMetricName))
}

// upgradeBody stands in for the read-write body of a 101 response.
type upgradeBody struct{ io.Reader }

func (upgradeBody) Write(p []byte) (int, error) { return len(p), nil }
func (upgradeBody) Close() error                { return nil }

func TestResponseCompleteTagsReadErrorOnClose(t *testing.T) {
	reader := useTestMeterProvider(t)
	transport := TracedRoundTripper(clientMetricTestTransport(func(*http.Request) (*http.Response, error) {
		body := io.NopCloser(io.MultiReader(strings.NewReader("par"), iotest.ErrReader(io.ErrUnexpectedEOF)))
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: body}, nil
	}))
	resp, err := transport.RoundTrip(completeTestRequest(t))
	require.NoError(t, err)
	_, err = io.ReadAll(resp.Body)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)

	// A failed read is not a completed body, so nothing is recorded yet.
	require.Empty(t, histogramPoints(t, reader, completeMetricName))

	// Close records the sample, tagged so it is not mistaken for a completion.
	require.NoError(t, resp.Body.Close())
	points := histogramPoints(t, reader, completeMetricName)
	require.Len(t, points, 1)
	require.EqualValues(t, 1, points[0].Count)
	requireCompleteErrorType(t, points[0], completeErrorReadError)
}

func TestResponseCompleteSkippedOnTransportError(t *testing.T) {
	reader := useTestMeterProvider(t)
	transport := TracedRoundTripper(clientMetricTestTransport(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("connection failed")
	}))
	_, err := transport.RoundTrip(completeTestRequest(t))
	require.Error(t, err)
	require.Empty(t, histogramPoints(t, reader, completeMetricName))
}

func TestResponseCompleteLabelsMatchClientDuration(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     int
		source     string
		wantSource string
		shadow     bool
		url        string
		wantPort   int
	}{
		{name: "success", status: 200, wantPort: 8080},
		{name: "worker error", status: 500, source: "worker", wantSource: "worker", wantPort: 8080},
		{name: "unknown source", status: 503, wantSource: "unknown", wantPort: 8080},
		{name: "shadow", status: 200, shadow: true, wantPort: 8080},
		{name: "http default port", status: 200, url: "http://upstream.test:80/infer"},
		{name: "https default port", status: 200, url: "https://upstream.test:443/infer"},
		{name: "https non-default port", status: 200, url: "https://upstream.test:8443/infer", wantPort: 8443},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := useTestMeterProvider(t)
			transport := TracedRoundTripper(clientMetricTestTransport(func(*http.Request) (*http.Response, error) {
				h := http.Header{}
				h.Set(ErrorSourceHeader, tc.source)
				return &http.Response{StatusCode: tc.status, Header: h, Body: io.NopCloser(strings.NewReader("body"))}, nil
			}))
			req := completeTestRequest(t)
			if tc.url != "" {
				var reqErr error
				req, reqErr = http.NewRequest(http.MethodPost, tc.url, nil)
				require.NoError(t, reqErr)
			}
			if tc.shadow {
				req = req.WithContext(ShadowTelemetryContext(req.Context()))
			}
			resp, err := transport.RoundTrip(req)
			require.NoError(t, err)
			_, err = io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			client := histogramPoints(t, reader, "http.client.request.duration")
			complete := histogramPoints(t, reader, completeMetricName)
			require.Len(t, client, 1)
			require.Len(t, complete, 1)
			require.Equal(t, client[0].Attributes.ToSlice(), complete[0].Attributes.ToSlice())

			got, present := complete[0].Attributes.Value("error_source")
			if tc.wantSource == "" {
				require.False(t, present)
			} else {
				require.True(t, present)
				require.Equal(t, tc.wantSource, got.AsString())
			}
			port, present := complete[0].Attributes.Value("server.port")
			require.Equal(t, tc.wantPort != 0, present)
			if present {
				require.EqualValues(t, tc.wantPort, port.AsInt64())
			}
			kind, present := complete[0].Attributes.Value("gateway_call_kind")
			require.True(t, present)
			require.Equal(t, CallKindInference, kind.AsString())
		})
	}
}

func TestSSEDataScanner(t *testing.T) {
	for _, tc := range []struct {
		name   string
		chunks []string
		want   int // index of the chunk that ends the first event with data, -1 for none
	}{
		{name: "data first", chunks: []string{"data: {}\n\n"}, want: 0},
		{name: "after ping", chunks: []string{": ping\n\n", "data: {}\n\n"}, want: 1},
		{name: "after other field", chunks: []string{"event: message\ndata: {}\n\n"}, want: 0},
		{name: "carriage return", chunks: []string{": ping\r\rdata:x\r\r"}, want: 0},
		{name: "CRLF", chunks: []string{": ping\r\n\r\ndata: x\r\n", "\r\n"}, want: 1},
		{name: "CRLF is one line end", chunks: []string{"data: x\r\n"}, want: -1},
		{name: "CRLF split across reads", chunks: []string{"data: x\r", "\n"}, want: -1},
		{name: "split across reads", chunks: []string{": ping\n\nda", "ta: {", "}\n", "\n"}, want: 3},
		{name: "data line without its blank line", chunks: []string{"data: {}\n"}, want: -1},
		{name: "multiline event", chunks: []string{"data: a\n", "data: b\n", "\n"}, want: 2},
		{name: "blank lines without data", chunks: []string{": ping\n\n", "event: x\n\n"}, want: -1},
		{name: "unterminated data line", chunks: []string{"data: {"}, want: -1},
		{name: "byte order mark", chunks: []string{"\xef\xbb\xbfdata: {}\n\n"}, want: 0},
		{name: "byte order mark split across reads", chunks: []string{"\xef", "\xbb\xbfda", "ta: {}\n", "\n"}, want: 3},
		{name: "partial byte order mark", chunks: []string{"\xefdata: a\n\n", "data: b\n\n"}, want: 1},
		{name: "byte order mark after the start", chunks: []string{": ping\n\xef\xbb\xbfdata: x\n\n"}, want: -1},
		{name: "comment mentioning data", chunks: []string{": data: x\n\n"}, want: -1},
		{name: "not at line start", chunks: []string{"xdata: x\n\n"}, want: -1},
		{name: "field without colon", chunks: []string{"data\n\n"}, want: 0},
		{name: "field without colon split across reads", chunks: []string{"dat", "a\n", "\n"}, want: 2},
		{name: "longer field name", chunks: []string{"datax\n\n"}, want: -1},
		{name: "only once", chunks: []string{"data: a\n\n", "data: b\n\n"}, want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var s sseDataScanner
			got := -1
			for i, chunk := range tc.chunks {
				if s.scan([]byte(chunk)) {
					require.Equal(t, -1, got, "scan matched twice")
					got = i
				}
			}
			require.Equal(t, tc.want, got)
		})
	}
}

func streamTransport(contentType, contentEncoding string, headerDelay time.Duration, body io.Reader) http.RoundTripper {
	return clientMetricTestTransport(func(*http.Request) (*http.Response, error) {
		time.Sleep(headerDelay)
		h := http.Header{}
		h.Set("Content-Type", contentType)
		if contentEncoding != "" {
			h.Set("Content-Encoding", contentEncoding)
		}
		return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(body)}, nil
	})
}

func TestFirstEventRecordedAtFirstDataLine(t *testing.T) {
	reader := useTestMeterProvider(t)
	const headerDelay, dataDelay = 30 * time.Millisecond, 60 * time.Millisecond
	gate := make(chan struct{})
	// MultiReader returns one part per Read, like chunks off the wire.
	body := io.MultiReader(strings.NewReader(": ping\n\n"), &gatedBody{gate: gate, reader: strings.NewReader("data: {}\n\n")}, strings.NewReader("data: [DONE]\n\n"))
	transport := TracedRoundTripper(streamTransport("text/event-stream; charset=utf-8", "", headerDelay, body))
	resp, err := transport.RoundTrip(completeTestRequest(t))
	require.NoError(t, err)

	_, err = resp.Body.Read(make([]byte, 64))
	require.NoError(t, err)
	require.Empty(t, histogramPoints(t, reader, firstEventMetricName), "a ping is not an event")

	time.AfterFunc(dataDelay, func() { close(gate) })
	_, err = resp.Body.Read(make([]byte, 64))
	require.NoError(t, err)
	points := histogramPoints(t, reader, firstEventMetricName)
	require.Len(t, points, 1)
	require.GreaterOrEqual(t, points[0].Sum, (headerDelay + dataDelay).Seconds())

	_, err = io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	points = histogramPoints(t, reader, firstEventMetricName)
	require.Len(t, points, 1)
	require.EqualValues(t, 1, points[0].Count)
	require.Equal(t, responseCompleteHistogramBoundaries, points[0].Bounds)
	_, hasErrorType := points[0].Attributes.Value("error.type")
	require.False(t, hasErrorType)
	client := histogramPoints(t, reader, "http.client.request.duration")
	require.Len(t, client, 1)
	require.Equal(t, client[0].Attributes.ToSlice(), points[0].Attributes.ToSlice())
	require.Len(t, histogramPoints(t, reader, completeMetricName), 1)
}

func TestFirstEventTagsStreamsEndedBeforeData(t *testing.T) {
	for _, tc := range []struct {
		name       string
		body       io.Reader
		cancel     bool
		deadline   bool
		closeEarly bool
		wantError  string
	}{
		{name: "caller canceled after a partial data line", body: strings.NewReader("data: {"), cancel: true, wantError: "canceled"},
		{name: "data line read after the caller canceled", body: strings.NewReader("data: {}\n\n"), cancel: true, wantError: "canceled"},
		{name: "deadline", body: strings.NewReader(": ping\n\n"), deadline: true, wantError: "timeout"},
		{name: "read error", body: io.MultiReader(strings.NewReader(": ping\n\n"), iotest.ErrReader(io.ErrUnexpectedEOF)), wantError: "read_error"},
		{name: "ended with only pings", body: strings.NewReader(": ping\n\n"), wantError: "no_data"},
		{name: "ended before the blank line", body: strings.NewReader("data: {}\n"), wantError: "no_data"},
		{name: "closed before the end", body: strings.NewReader(": ping\n\n"), closeEarly: true, wantError: "aborted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := useTestMeterProvider(t)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			if tc.deadline {
				var stop context.CancelFunc
				ctx, stop = context.WithDeadline(ctx, time.Now())
				t.Cleanup(stop)
			}
			req := completeTestRequest(t).WithContext(ctx)
			resp, err := TracedRoundTripper(streamTransport("text/event-stream", "", 0, tc.body)).RoundTrip(req)
			require.NoError(t, err)
			if tc.cancel {
				cancel()
			}
			if !tc.closeEarly {
				_, _ = io.ReadAll(resp.Body)
				// Recorded when the body ended, so a later cancel or a slow
				// Close cannot change it.
				require.Len(t, histogramPoints(t, reader, firstEventMetricName), 1)
				cancel()
			}
			require.NoError(t, resp.Body.Close())

			points := histogramPoints(t, reader, firstEventMetricName)
			require.Len(t, points, 1)
			require.EqualValues(t, 1, points[0].Count)
			requireCompleteErrorType(t, points[0], tc.wantError)
		})
	}
}

// Each histogram may be nil, so the first event is timed without the other.
func TestFirstEventRecordedWithoutCompleteHistogram(t *testing.T) {
	reader := useTestMeterProvider(t)
	transport := clientMetricsRoundTripper{
		RoundTripper: streamTransport("text/event-stream", "", 0, strings.NewReader("data: {}\n\n")),
		firstEvent:   newUpstreamHistogram(otel.GetMeterProvider(), firstEventMetricName, firstEventDescription),
	}
	resp, err := transport.RoundTrip(completeTestRequest(t))
	require.NoError(t, err)
	_, err = resp.Body.Read(make([]byte, 64))
	require.NoError(t, err)

	points := histogramPoints(t, reader, firstEventMetricName)
	require.Len(t, points, 1)
	_, hasErrorType := points[0].Attributes.Value("error.type")
	require.False(t, hasErrorType)
	require.NoError(t, resp.Body.Close())
}

func TestFirstEventSkipsBodiesItCannotRead(t *testing.T) {
	for _, tc := range []struct{ name, contentType, contentEncoding string }{
		{name: "json", contentType: "application/json"},
		{name: "compressed stream", contentType: "text/event-stream", contentEncoding: "gzip"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := useTestMeterProvider(t)
			transport := TracedRoundTripper(streamTransport(tc.contentType, tc.contentEncoding, 0, strings.NewReader("\x1f\x8b data: {}\n")))
			resp, err := transport.RoundTrip(completeTestRequest(t))
			require.NoError(t, err)
			_, err = io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			require.Empty(t, histogramPoints(t, reader, firstEventMetricName))
			require.Len(t, histogramPoints(t, reader, completeMetricName), 1)
		})
	}
}

// A caller that gives up before the first token, through a real proxy, is
// recorded as canceled at the time it went away.
func TestFirstEventRecordsCallerCancelThroughProxy(t *testing.T) {
	reader := useTestMeterProvider(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, ": ping\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(upstream.Close)
	target, err := url.Parse(upstream.URL)
	require.NoError(t, err)
	proxy := httptest.NewServer(&httputil.ReverseProxy{
		Rewrite:   func(pr *httputil.ProxyRequest) { pr.SetURL(target) },
		Transport: TracedRoundTripper(http.DefaultTransport),
	})
	t.Cleanup(proxy.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, proxy.URL+"/v1/chat/completions", nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, ": ping\n", line)
	require.Empty(t, histogramPoints(t, reader, firstEventMetricName))

	cancel()
	_ = resp.Body.Close()
	require.Eventually(t, func() bool { return len(histogramPoints(t, reader, firstEventMetricName)) == 1 }, 5*time.Second, 10*time.Millisecond)
	requireCompleteErrorType(t, histogramPoints(t, reader, firstEventMetricName)[0], "canceled")
}
