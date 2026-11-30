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

package api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	echo "github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/provider"
)

// A chat completion forwards the client's X-Max-Wait-Ms to Stargate only
// under the configured cap, and only then relays Stargate's overload reason.
func TestChatCompletionsForwardsCappedWaitBudgetAndOverloadReason(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		cap        time.Duration
		clientWait string
		wantWait   string
	}{
		{"under the cap", 5 * time.Second, "2000", "2000"},
		{"clamped to the cap", 5 * time.Second, "9000", "5000"},
		{"zero means do not wait", 5 * time.Second, "0", "0"},
		{"no client budget", 5 * time.Second, "", ""},
		{"not a whole number", 5 * time.Second, "1.5", ""},
		{"cap off", 0, "2000", ""},
	} {
		for _, stream := range []string{"false", "true"} {
			t.Run(tc.name+"/stream="+stream, func(t *testing.T) {
				t.Parallel()

				var gotWait []string
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.Copy(io.Discard, r.Body)
					gotWait = r.Header.Values("X-Max-Wait-Ms")
					w.Header().Set("X-Stargate-Error-Code", "overloaded_error")
					w.Header().Set("X-Stargate-Overload-Reason", "routing_capacity_unavailable")
					w.Header().Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = io.WriteString(w, `{"error":{"code":"overloaded_error","message":"Inference capacity is temporarily unavailable.","param":"","type":"overloaded_error"}}`)
				}))
				t.Cleanup(upstream.Close)

				stargate, err := provider.NewStargateProvider(config.StargateConfig{URL: upstream.URL, MaxClientWait: tc.cap})
				require.NoError(t, err)
				e := echo.New()
				e.Use(NewContextMiddleware(config.Default()))
				RegisterRoutes(e, NewHandlers(config.Default(), stargate, nil, nil))

				body := `{"model":"fn-alpha/company-name/model-name","messages":[{"role":"user","content":"hi"}],"stream":` + stream + `}`
				req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
				req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
				if tc.clientWait != "" {
					req.Header.Set("X-Max-Wait-Ms", tc.clientWait)
				}
				rec := httptest.NewRecorder()
				e.ServeHTTP(rec, req)

				require.Equal(t, 529, rec.Code, rec.Body.String())
				if tc.wantWait == "" {
					require.Empty(t, gotWait)
					require.Empty(t, rec.Header().Get("X-Stargate-Overload-Reason"))
					return
				}
				require.Equal(t, []string{tc.wantWait}, gotWait)
				require.Equal(t, "routing_capacity_unavailable", rec.Header().Get("X-Stargate-Overload-Reason"))
			})
		}
	}
}
