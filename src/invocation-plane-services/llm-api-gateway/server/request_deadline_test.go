/*
SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/nvcf"
)

const uploadChatPayload = `{"model":"fn-alpha/company-name/model-name","messages":[{"role":"user","content":"hello"}],"stream":false}`

// stubAuthClient authorizes every caller for any function, or fails with err.
type stubAuthClient struct {
	err   error
	calls atomic.Int64
}

func (s *stubAuthClient) AuthorizeInvocation(_ context.Context, _, routingKey string) (*nvcf.InvocationAuthResponse, error) {
	s.calls.Add(1)
	if s.err != nil {
		return nil, s.err
	}
	return &nvcf.InvocationAuthResponse{
		RoutingKey:   routingKey,
		RateLimitKey: "org-test",
		AuthContext:  map[string]string{"ncaId": "org-test"},
		ModelSpecs:   map[string]nvcf.ModelSpec{"company-name/model-name": {RoutingMethod: "random"}},
	}, nil
}

// upload is a request body sent in parts, gap apart: chunked, or with a
// Content-Length when length is set. With stall the body stays open after the
// last part until the response arrives.
type upload struct {
	parts  []string
	gap    time.Duration
	stall  bool
	length int64
	bearer string
}

// splitPayload cuts payload into n parts of about equal size.
func splitPayload(payload string, n int) []string {
	parts := make([]string, 0, n)
	size := (len(payload) + n - 1) / n
	for len(payload) > size {
		parts = append(parts, payload[:size])
		payload = payload[size:]
	}
	return append(parts, payload)
}

func (g *testGateway) postUpload(ctx context.Context, path string, up upload) (int, string, error) {
	body, writer := io.Pipe()
	defer body.Close()
	done := make(chan struct{})
	defer close(done)
	// The client waits for its body writer when a request fails, so the
	// upload ends with the request context as well as after the response.
	go func() {
		abandon := func() { writer.CloseWithError(errors.New("upload abandoned")) }
		for i, part := range up.parts {
			if i > 0 {
				select {
				case <-time.After(up.gap):
				case <-done:
					abandon()
					return
				case <-ctx.Done():
					abandon()
					return
				}
			}
			if _, err := io.WriteString(writer, part); err != nil {
				return
			}
		}
		if up.stall {
			select {
			case <-done:
			case <-ctx.Done():
			}
			abandon()
			return
		}
		writer.Close()
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.url+path, body)
	if err != nil {
		return 0, "", err
	}
	req.ContentLength = up.length
	req.Header.Set("Content-Type", "application/json")
	if up.bearer != "" {
		req.Header.Set("Authorization", "Bearer "+up.bearer)
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err == nil && g.client.Transport.(*http.Transport).Protocols != nil && resp.ProtoMajor != 2 {
		err = fmt.Errorf("response protocol = %s, want HTTP/2", resp.Proto)
	}
	return resp.StatusCode, string(respBody), err
}

// An upload that outlasts the server write timeout still gets its response,
// whether the gateway accepts the request or rejects it after the read.
func TestSlowUploadGetsItsResponseAfterServerWriteTimeout(t *testing.T) {
	t.Parallel()

	for _, proto := range protocols {
		t.Run(proto.name, func(t *testing.T) {
			t.Parallel()

			// Four gaps of half the write timeout: the upload takes twice
			// as long as the server write timeout.
			up := upload{parts: splitPayload(uploadChatPayload, 5), gap: testWriteTimeout / 2, bearer: "caller-key"}
			for _, tc := range []struct {
				name     string
				maxBytes int64
				authErr  error
				want     int
			}{
				{name: "accepted", want: http.StatusOK},
				{name: "body over the limit", maxBytes: int64(len(uploadChatPayload) - 1), want: http.StatusRequestEntityTooLarge},
				{name: "authorization denied", authErr: status.Error(codes.PermissionDenied, "denied"), want: http.StatusForbidden},
			} {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					cfg := testConfig(pacedStargate(t, nil).URL)
					if tc.maxBytes > 0 {
						cfg.Server.MaxRequestBodyBytes = tc.maxBytes
					}
					gateway := startGatewayWithAuth(t, cfg, proto, &stubAuthClient{err: tc.authErr})

					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					start := time.Now()
					code, body, err := gateway.postUpload(ctx, "/v1/chat/completions", up)
					if err != nil {
						t.Fatalf("request failed after %s: %v", time.Since(start), err)
					}
					if code != tc.want {
						t.Fatalf("status = %d, want %d (body %q)", code, tc.want, body)
					}
				})
			}
		})
	}
}

// A request without a credential gets its 401 while the client is still
// uploading, without waiting for the rest of the body.
func TestMissingCredentialGets401BeforeTheUploadEnds(t *testing.T) {
	t.Parallel()

	for _, proto := range protocols {
		t.Run(proto.name, func(t *testing.T) {
			t.Parallel()

			auth := &stubAuthClient{}
			gateway := startGatewayWithAuth(t, testConfig(pacedStargate(t, nil).URL), proto, auth)

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			code, body, err := gateway.postUpload(ctx, "/v1/chat/completions", upload{parts: []string{uploadChatPayload[:16]}, stall: true})
			if err != nil {
				t.Fatalf("no response while the upload was open: %v", err)
			}
			if code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401 (body %q)", code, body)
			}
			if calls := auth.calls.Load(); calls != 0 {
				t.Fatalf("authorize calls = %d, want 0", calls)
			}
		})
	}
}

// repeatByte reads as an endless run of one byte.
type repeatByte byte

func (r repeatByte) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = byte(r)
	}
	return len(p), nil
}

// A client still sending a large body when the 401 arrives can read it before
// the gateway closes the connection.
func TestMissingCredential401ReachesAClientStillUploading(t *testing.T) {
	t.Parallel()

	for _, proto := range protocols {
		t.Run(proto.name, func(t *testing.T) {
			t.Parallel()

			auth := &stubAuthClient{}
			gateway := startGatewayWithAuth(t, testConfig(pacedStargate(t, nil).URL), proto, auth)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			// Chunked, 64 MiB, sent as fast as the gateway takes it.
			body := io.MultiReader(strings.NewReader(uploadChatPayload[:16]), io.LimitReader(repeatByte('a'), 64<<20))
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, gateway.url+"/v1/chat/completions", body)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := gateway.client.Do(req)
			if err != nil {
				t.Fatalf("no response while the upload was running: %v", err)
			}
			defer resp.Body.Close()
			respBody, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatalf("reading the response: %v", err)
			}
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401 (body %q)", resp.StatusCode, respBody)
			}
			if calls := auth.calls.Load(); calls != 0 {
				t.Fatalf("authorize calls = %d, want 0", calls)
			}
		})
	}
}

// A stalled upload ends at the inference read timeout, not the longer server
// read timeout.
func TestStalledUploadEndsAtInferenceReadTimeout(t *testing.T) {
	t.Parallel()

	for _, proto := range protocols {
		t.Run(proto.name, func(t *testing.T) {
			t.Parallel()

			cfg := testConfig(pacedStargate(t, nil).URL)
			cfg.Server.WriteTimeout = 10 * time.Second
			cfg.Server.ReadTimeout = 10 * time.Second
			cfg.Server.InferenceReadTimeout = 300 * time.Millisecond
			gateway := startGatewayWithConfig(t, cfg, proto)

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			code, body, err := gateway.postUpload(ctx, "/v1/chat/completions", upload{parts: []string{uploadChatPayload[:16]}, stall: true})
			if err != nil {
				t.Fatalf("stalled upload got no response: %v", err)
			}
			if code != http.StatusRequestTimeout {
				t.Fatalf("status = %d, want 408 (body %q)", code, body)
			}
		})
	}
}

// The inference read timeout bounds only the upload. A response that ends
// after it, once the body has arrived, is not cut off.
func TestInferenceResponsesOutliveInferenceReadTimeout(t *testing.T) {
	t.Parallel()

	for _, proto := range protocols {
		t.Run(proto.name, func(t *testing.T) {
			t.Parallel()

			cfg := testConfig(slowStargate(t).URL)
			cfg.Server.InferenceReadTimeout = testUpstreamDuration / 4
			gateway := startGatewayWithConfig(t, cfg, proto)
			for _, tc := range []struct{ name, path, payload, want string }{
				{
					name:    "streaming chat",
					path:    "/v1/chat/completions",
					payload: `{"model":"fn-alpha/company-name/model-name","messages":[{"role":"user","content":"hello"}],"stream":true}`,
					want:    "data: [DONE]",
				},
				{
					name:    "embeddings proxy",
					path:    "/v1/embeddings",
					payload: `{"model":"fn-alpha/company-name/model-name","input":"hello"}`,
					want:    `"embedding"`,
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					status, body, err := gateway.post(tc.path, tc.payload)
					if err != nil {
						t.Fatalf("request failed: %v (partial body %q)", err, body)
					}
					if status != http.StatusOK || !strings.Contains(body, tc.want) {
						t.Fatalf("status = %d, body %q, want 200 with %q", status, body, tc.want)
					}
				})
			}
		})
	}
}

// An upload slower than the server read timeout succeeds when it finishes
// within the inference read timeout.
func TestUploadWithinInferenceReadTimeoutOutlastsServerReadTimeout(t *testing.T) {
	t.Parallel()

	for _, proto := range protocols {
		t.Run(proto.name, func(t *testing.T) {
			t.Parallel()

			cfg := testConfig(pacedStargate(t, nil).URL)
			cfg.Server.WriteTimeout = 10 * time.Second
			cfg.Server.ReadTimeout = 300 * time.Millisecond
			cfg.Server.InferenceReadTimeout = 10 * time.Second
			gateway := startGatewayWithConfig(t, cfg, proto)

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			// Four gaps of 200 ms: the upload takes 800 ms.
			code, body, err := gateway.postUpload(ctx, "/v1/chat/completions", upload{parts: splitPayload(uploadChatPayload, 5), gap: 200 * time.Millisecond})
			if err != nil {
				t.Fatalf("request failed: %v", err)
			}
			if code != http.StatusOK {
				t.Fatalf("status = %d, want 200 (body %q)", code, body)
			}
		})
	}
}
