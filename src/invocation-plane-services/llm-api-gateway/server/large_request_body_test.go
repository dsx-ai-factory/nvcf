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
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/nvcf"
)

const (
	listedFunction   = "0f0e5c4d-1a2b-4c3d-8e9f-001122334455"
	testDefaultLimit = 1 << 10
	testLargeLimit   = 1 << 20
)

func largeBodyTestConfig(upstreamURL string) *config.Config {
	cfg := testConfig(upstreamURL)
	cfg.Server.MaxRequestBodyBytes = testDefaultLimit
	cfg.Server.LargeRequestBodyFunctionID = listedFunction
	cfg.Server.LargeRequestBodyBytes = testLargeLimit
	cfg.Server.LargeRequestBodyReservationBytes = config.RequestBodyReservationBytes(testLargeLimit, 1024)
	return cfg
}

// The gateway checks callers with its own auth client, so a caller that NVCF
// admits can send the listed function a body over the default limit.
func TestGatewayServesLargeBodiesForTheListedFunction(t *testing.T) {
	t.Parallel()

	payload := `{"model":"` + listedFunction + `/company-name/model-name","messages":[{"role":"user","content":"` +
		strings.Repeat("a", 512<<10) + `"}],"stream":false}`
	for _, proto := range protocols {
		for _, length := range []int64{0, int64(len(payload))} {
			t.Run(proto.name+lengthName(length), func(t *testing.T) {
				t.Parallel()

				auth := &stubAuthClient{}
				gateway := startGatewayWithAuth(t, largeBodyTestConfig(pacedStargate(t, nil).URL), proto, auth)

				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				code, body, err := gateway.postUpload(ctx, "/v1/chat/completions", upload{parts: splitPayload(payload, 8), length: length, bearer: "caller-key"})
				if err != nil {
					t.Fatal(err)
				}
				if code != http.StatusOK {
					t.Fatalf("status = %d, want 200 (body %q)", code, body)
				}
				if calls := auth.calls.Load(); calls != 2 {
					t.Fatalf("authorize calls = %d, want the check before the read and the authorization after it", calls)
				}
			})
		}
	}
}

// A caller that the check refuses gets its reply while it is still uploading.
// The gateway does not wait for a client that pauses.
func TestRefusedLargeBodyIsAnsweredWhileTheUploadIsOpen(t *testing.T) {
	t.Parallel()

	for _, proto := range protocols {
		for _, tc := range []struct {
			name string
			code codes.Code
			want int
		}{
			{name: "denied", code: codes.PermissionDenied, want: http.StatusRequestEntityTooLarge},
			{name: "auth service down", code: codes.Unavailable, want: http.StatusServiceUnavailable},
		} {
			for _, length := range []int64{0, testLargeLimit} {
				t.Run(proto.name+"/"+tc.name+lengthName(length), func(t *testing.T) {
					t.Parallel()

					auth := &stubAuthClient{err: status.Error(tc.code, "refused")}
					gateway := startGatewayWithAuth(t, largeBodyTestConfig(pacedStargate(t, nil).URL), proto, auth)

					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					code, body, err := gateway.postUpload(ctx, "/v1/chat/completions", upload{
						parts: []string{strings.Repeat("a", testDefaultLimit+1)}, stall: true, length: length, bearer: "caller-key",
					})
					if err != nil {
						t.Fatalf("no response while the upload was open: %v", err)
					}
					if code != tc.want {
						t.Fatalf("status = %d, want %d (body %q)", code, tc.want, body)
					}
					if calls := auth.calls.Load(); calls != 1 {
						t.Fatalf("authorize calls = %d, want 1", calls)
					}
				})
			}
		}
	}
}

// slowAuthClient admits every caller. It reports when it was first asked and
// takes delay to answer.
type slowAuthClient struct {
	stubAuthClient
	asked chan time.Time
	delay time.Duration
}

func (s *slowAuthClient) AuthorizeInvocation(ctx context.Context, token, routingKey string) (*nvcf.InvocationAuthResponse, error) {
	if s.calls.Load() == 0 {
		s.asked <- time.Now()
		time.Sleep(s.delay)
	}
	return s.stubAuthClient.AuthorizeInvocation(ctx, token, routingKey)
}

// The check runs on the upload's own time. Here the check takes most of the
// time limit, and the client sends the rest of its body just after the limit.
// A limit that started again after the check would let that body in.
func TestCallerCheckCountsTowardTheUploadTimeLimit(t *testing.T) {
	t.Parallel()

	const (
		limit = 500 * time.Millisecond
		late  = 100 * time.Millisecond
	)
	payload := `{"model":"` + listedFunction + `/company-name/model-name","messages":[{"role":"user","content":"` +
		strings.Repeat("a", 512<<10) + `"}],"stream":false}`
	for _, proto := range protocols {
		for _, length := range []int64{0, int64(len(payload))} {
			t.Run(proto.name+lengthName(length), func(t *testing.T) {
				t.Parallel()

				cfg := largeBodyTestConfig(pacedStargate(t, nil).URL)
				cfg.Server.WriteTimeout = 10 * time.Second
				cfg.Server.ReadTimeout = 10 * time.Second
				cfg.Server.InferenceReadTimeout = limit
				auth := &slowAuthClient{asked: make(chan time.Time, 1), delay: limit - late}
				gateway := startGatewayWithAuth(t, cfg, proto, auth)

				body, writer := io.Pipe()
				defer body.Close()
				go func() {
					defer writer.Close()
					_, _ = io.WriteString(writer, payload[:testDefaultLimit+1])
					// The time limit started before the check was asked.
					asked := <-auth.asked
					time.Sleep(time.Until(asked.Add(limit + late)))
					_, _ = io.WriteString(writer, payload[testDefaultLimit+1:])
				}()
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, gateway.url+"/v1/chat/completions", body)
				if err != nil {
					t.Fatal(err)
				}
				req.ContentLength = length
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer caller-key")
				resp, err := gateway.client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				if resp.StatusCode != http.StatusRequestTimeout {
					t.Fatalf("status = %d, want 408", resp.StatusCode)
				}
			})
		}
	}
}

func lengthName(length int64) string {
	if length == 0 {
		return " chunked"
	}
	return " with Content-Length"
}
