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
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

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
