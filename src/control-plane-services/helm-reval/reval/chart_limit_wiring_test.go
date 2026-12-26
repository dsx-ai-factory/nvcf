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

package reval

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/helm-reval/reval/chartlimit"
)

// TestRunHelmTemplateRejectsOversizedOCIChart checks the wiring: the chart
// pull uses the size limiter, the typed error reaches the caller without
// retrying other credentials, and the rejection is logged with the
// request-scoped logger.
func TestRunHelmTemplateRejectsOversizedOCIChart(t *testing.T) {
	origPlain := plainHTTP
	plainHTTP = true
	t.Cleanup(func() { plainHTTP = origPlain })
	origDisable := disableSafeDialer
	disableSafeDialer = true
	t.Cleanup(func() { disableSafeDialer = origDisable })

	digestOf := func(b []byte) string {
		sum := sha256.Sum256(b)
		return "sha256:" + hex.EncodeToString(sum[:])
	}
	type descriptor struct {
		MediaType string `json:"mediaType"`
		Digest    string `json:"digest"`
		Size      int64  `json:"size"`
	}
	const manifestMediaType = "application/vnd.oci.image.manifest.v1+json"
	config := []byte(`{"name":"test","version":"1.0.0","apiVersion":"v2"}`)
	configDesc := descriptor{MediaType: "application/vnd.cncf.helm.config.v1+json", Digest: digestOf(config), Size: int64(len(config))}
	layerDesc := descriptor{
		MediaType: "application/vnd.cncf.helm.chart.content.v1.tar+gzip",
		Digest:    digestOf([]byte("oversized chart layer")),
		Size:      64 * 1024 * 1024,
	}
	manifest, err := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     manifestMediaType,
		"config":        configDesc,
		"layers":        []descriptor{layerDesc},
	})
	require.NoError(t, err)
	manifestDigest := digestOf(manifest)

	var layerRequests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/charts/test/manifests/1.0.0", "/v2/charts/test/manifests/" + manifestDigest:
			w.Header().Set("Content-Type", manifestMediaType)
			w.Header().Set("Docker-Content-Digest", manifestDigest)
			w.Header().Set("Content-Length", strconv.Itoa(len(manifest)))
			if r.Method == http.MethodGet {
				_, _ = w.Write(manifest)
			}
		case "/v2/charts/test/blobs/" + configDesc.Digest:
			_, _ = w.Write(config)
		case "/v2/charts/test/blobs/" + layerDesc.Digest:
			layerRequests.Add(1)
			w.Header().Set("Content-Length", strconv.FormatInt(layerDesc.Size, 10))
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	srvURL, err := url.Parse(srv.URL)
	require.NoError(t, err)

	core, logs := observer.New(zap.WarnLevel)
	h, err := NewHandler(zap.New(core), "reval", HandlerOptions{MaxOCIChartBlobBytes: 1024})
	require.NoError(t, err)

	settings, settingsDir, err := initHelmEnv()
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(settingsDir) })

	ctx := logIntoContext(context.Background(), zap.New(core).With(zap.String("request_id", "req-1")))
	err = h.runHelmTemplate(ctx, Config{
		ChartURL:    "oci://" + srvURL.Host + "/charts/test:1.0.0",
		ReleaseName: "test",
		Namespace:   "default",
		Values:      json.RawMessage(`{}`),
	}, settings, t.TempDir(), io.Discard)

	require.ErrorIs(t, err, chartlimit.ErrTooLarge)
	assert.Equal(t, int64(1), layerRequests.Load(), "a size rejection must not be retried with other credentials")

	rejections := logs.FilterMessage("Rejected OCI chart above the size limit").All()
	require.Len(t, rejections, 1)
	fields := rejections[0].ContextMap()
	assert.Equal(t, "req-1", fields["request_id"])
	assert.Equal(t, srvURL.Host, fields["registry_host"])
	assert.Equal(t, chartlimit.ScopeBlob, fields["limit_scope"])
	assert.Equal(t, layerDesc.Size, fields["size_bytes"])
	assert.Equal(t, int64(1024), fields["limit_bytes"])
}

func TestNewChartRegistryClientUsesConfiguredLimits(t *testing.T) {
	h, err := NewHandler(zap.NewNop(), "reval", HandlerOptions{
		MaxOCIChartBlobBytes:   4096,
		MaxOCIChartConfigBytes: 512,
		MaxOCIChartPullBytes:   8192,
	})
	require.NoError(t, err)
	_, limiter := h.newChartRegistryClient()
	assert.Equal(t, chartlimit.Limits{MaxBlobBytes: 4096, MaxConfigBytes: 512, MaxPullBytes: 8192}, limiter.Limits())
}

const presignedSecret = "presigned-secret-7f3a"

// presignedRedirectFixture serves a chart whose layer redirects over HTTPS to
// object storage with a presigned query string. Both servers use
// *.example.com names, which the httptest certificate covers and the chart
// URL validation accepts.
type presignedRedirectFixture struct {
	h              *Handler
	cfg            Config
	registryHost   string
	logs           *observer.ObservedLogs
	core           zapcore.Core
	spans          *tracetest.SpanRecorder
	objectRequests atomic.Int64
}

func newPresignedRedirectFixture(t *testing.T, object http.HandlerFunc) *presignedRedirectFixture {
	t.Helper()
	origDisable := disableSafeDialer
	disableSafeDialer = true
	t.Cleanup(func() { disableSafeDialer = origDisable })

	f := &presignedRedirectFixture{spans: tracetest.NewSpanRecorder()}
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(f.spans))
	origTP := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		otel.SetTracerProvider(origTP)
		_ = tp.Shutdown(context.Background())
	})

	digestOf := func(b []byte) string {
		sum := sha256.Sum256(b)
		return "sha256:" + hex.EncodeToString(sum[:])
	}
	type descriptor struct {
		MediaType string `json:"mediaType"`
		Digest    string `json:"digest"`
		Size      int64  `json:"size"`
	}
	const manifestMediaType = "application/vnd.oci.image.manifest.v1+json"
	config := []byte(`{"name":"test","version":"1.0.0","apiVersion":"v2"}`)
	configDesc := descriptor{MediaType: chartlimit.HelmConfigMediaType, Digest: digestOf(config), Size: int64(len(config))}
	layerDesc := descriptor{
		MediaType: "application/vnd.cncf.helm.chart.content.v1.tar+gzip",
		Digest:    digestOf([]byte("chart layer")),
		Size:      512,
	}
	manifest, err := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     manifestMediaType,
		"config":        configDesc,
		"layers":        []descriptor{layerDesc},
	})
	require.NoError(t, err)
	manifestDigest := digestOf(manifest)

	objects := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("X-Amz-Signature") != presignedSecret {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.objectRequests.Add(1)
		object(w, r)
	}))
	t.Cleanup(objects.Close)
	_, objectsPort, err := net.SplitHostPort(objects.Listener.Addr().String())
	require.NoError(t, err)
	presigned := fmt.Sprintf("https://objects.example.com:%s/bucket/layer?X-Amz-Credential=key&X-Amz-Signature=%s", objectsPort, presignedSecret)

	reg := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/charts/test/manifests/1.0.0", "/v2/charts/test/manifests/" + manifestDigest:
			w.Header().Set("Content-Type", manifestMediaType)
			w.Header().Set("Docker-Content-Digest", manifestDigest)
			w.Header().Set("Content-Length", strconv.Itoa(len(manifest)))
			if r.Method == http.MethodGet {
				_, _ = w.Write(manifest)
			}
		case "/v2/charts/test/blobs/" + configDesc.Digest:
			_, _ = w.Write(config)
		case "/v2/charts/test/blobs/" + layerDesc.Digest:
			http.Redirect(w, r, presigned, http.StatusTemporaryRedirect)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(reg.Close)
	_, regPort, err := net.SplitHostPort(reg.Listener.Addr().String())
	require.NoError(t, err)
	f.registryHost = "registry.example.com:" + regPort

	f.core, f.logs = observer.New(zap.DebugLevel)
	f.h, err = NewHandler(zap.New(f.core), "reval", HandlerOptions{MaxOCIChartBlobBytes: 1024})
	require.NoError(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(reg.Certificate())
	f.h.safeTransport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	var dialer net.Dialer
	f.h.safeTransport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		if !strings.HasSuffix(host, ".example.com") {
			return nil, fmt.Errorf("unexpected dial to %q", host)
		}
		return dialer.DialContext(ctx, network, net.JoinHostPort("127.0.0.1", port))
	}

	f.cfg = Config{
		ChartURL:    "oci://" + f.registryHost + "/charts/test:1.0.0",
		ReleaseName: "test",
		Namespace:   "default",
		Values:      json.RawMessage(`{}`),
	}
	return f
}

// download runs the chart download the way Run does and returns its error.
func (f *presignedRedirectFixture) download(t *testing.T) error {
	t.Helper()
	settings, settingsDir, err := initHelmEnv()
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(settingsDir) })
	return f.h.runHelmTemplate(logIntoContext(context.Background(), zap.New(f.core)), f.cfg, settings, t.TempDir(), io.Discard)
}

// assertSecretNotRecorded checks every log entry and every recorded span,
// and returns the names of spans whose error status mentions wantStatus.
func (f *presignedRedirectFixture) assertSecretNotRecorded(t *testing.T, wantStatus string) map[string]bool {
	t.Helper()
	for _, entry := range f.logs.All() {
		assert.NotContains(t, entry.Message, presignedSecret)
		for k, v := range entry.ContextMap() {
			assert.NotContains(t, fmt.Sprint(v), presignedSecret, "log %q field %q", entry.Message, k)
		}
	}
	ended := f.spans.Ended()
	require.NotEmpty(t, ended)
	failed := map[string]bool{}
	for _, span := range ended {
		texts := []string{span.Name(), span.Status().Description}
		for _, a := range span.Attributes() {
			texts = append(texts, a.Value.Emit())
		}
		for _, ev := range span.Events() {
			texts = append(texts, ev.Name)
			for _, a := range ev.Attributes {
				texts = append(texts, a.Value.Emit())
			}
		}
		for _, text := range texts {
			assert.NotContains(t, text, presignedSecret, "span %q", span.Name())
		}
		if span.Status().Code == codes.Error && strings.Contains(span.Status().Description, wantStatus) {
			failed[span.Name()] = true
		}
	}
	return failed
}

// TestRunKeepsPresignedRedirectOutOfSizeRejection covers an object store that
// declares an oversized body. net/http wraps the limiter's rejection in a
// *url.Error that holds the presigned URL. The typed rejection must reach the
// caller, and the secret must not appear in the returned errors, the logs or
// the recorded spans.
func TestRunKeepsPresignedRedirectOutOfSizeRejection(t *testing.T) {
	const layerSize = 64 * 1024 * 1024
	f := newPresignedRedirectFixture(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(layerSize))
		w.WriteHeader(http.StatusOK)
	})

	err := f.download(t)
	var lerr *chartlimit.LimitError
	require.ErrorAs(t, err, &lerr)
	assert.Equal(t, chartlimit.ScopeBlob, lerr.Scope)
	assert.Equal(t, f.registryHost, lerr.Host, "the rejection names the registry, not the redirect target")
	assert.Equal(t, int64(layerSize), lerr.Bytes)
	assert.NotContains(t, err.Error(), presignedSecret)
	assert.NotContains(t, err.Error(), "objects.example.com")

	// The API reports the rejection as a validation error.
	result, err := f.h.Run(context.Background(), f.cfg, io.Discard)
	require.NoError(t, err)
	assert.False(t, result.Valid)
	require.Len(t, result.ValidationErrors, 1)
	assert.Contains(t, result.ValidationErrors[0].Error(), chartlimit.ErrTooLarge.Error())
	assert.NotContains(t, result.ValidationErrors[0].Error(), presignedSecret)

	assert.Equal(t, int64(2), f.objectRequests.Load(), "each pull must follow the redirect with the presigned query")
	assert.Len(t, f.logs.FilterMessage("Rejected OCI chart above the size limit").All(), 2, "each rejection is logged once")

	failed := f.assertSecretNotRecorded(t, chartlimit.ErrTooLarge.Error())
	for _, name := range []string{"reval.handler.run", "reval.handler.helm.runDownload", "reval.handler.helm.locateChartWithEnvCreds"} {
		assert.True(t, failed[name], "span %q must record the rejection with error status", name)
	}
}

// TestRunRedactsPresignedURLFromDownloadErrors covers an object store that
// refuses the presigned request. ORAS puts the response URL in its error, so
// the query string must be removed before the error is traced, logged or
// reported.
func TestRunRedactsPresignedURLFromDownloadErrors(t *testing.T) {
	f := newPresignedRedirectFixture(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	})

	err := f.download(t)
	require.Error(t, err)
	assert.NotErrorIs(t, err, chartlimit.ErrTooLarge)
	assert.Contains(t, err.Error(), "objects.example.com", "the redacted error still names the failing host")
	assert.Contains(t, err.Error(), "?REDACTED")
	assert.NotContains(t, err.Error(), presignedSecret)

	result, err := f.h.Run(context.Background(), f.cfg, io.Discard)
	require.NoError(t, err)
	assert.False(t, result.Valid)
	require.Len(t, result.ValidationErrors, 1)
	assert.NotContains(t, result.ValidationErrors[0].Error(), presignedSecret)

	// Unlike a size rejection, the failure is retried with the public
	// credentials, so each of the two pulls fetches the object twice.
	assert.Equal(t, int64(4), f.objectRequests.Load(), "each attempt must follow the redirect with the presigned query")
	failed := f.assertSecretNotRecorded(t, "403")
	assert.True(t, failed["reval.handler.helm.runDownload"], "the download span must record the failure with error status")
}
