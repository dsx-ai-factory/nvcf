// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/telemetry"
)

type callerRequestIDCase struct {
	name   string
	ids    []string
	kept   string
	reason string
}

func callerRequestIDCases() []callerRequestIDCase {
	return []callerRequestIDCase{
		{"missing", nil, "", ""},
		{"empty", []string{""}, "", ""},
		{"valid punctuation", []string{"caller._:-1"}, "caller._:-1", ""},
		{"maximum length", []string{strings.Repeat("a", 128)}, strings.Repeat("a", 128), ""},
		{"too long", []string{strings.Repeat("a", 129)}, "", "too_long"},
		{"length first", []string{strings.Repeat("+", 129)}, "", "too_long"},
		{"invalid ASCII", []string{"bad+id"}, "", "invalid_character"},
		{"invalid UTF-8", []string{"abc\xff"}, "", "invalid_character"},
		{"good first", []string{"good-1", "bad id"}, "good-1", ""},
		{"bad first", []string{"bad id", "good-2"}, "", "invalid_character"},
		{"empty first", []string{"", "good-3"}, "", ""},
	}
}

func requireCallerRequestID(t *testing.T, header http.Header, tc callerRequestIDCase, messages bool) string {
	t.Helper()
	ids := header.Values(HeaderRequestID)
	require.Len(t, ids, 1)
	id := ids[0]
	if tc.kept != "" {
		require.Equal(t, tc.kept, id)
	} else {
		_, err := uuid.Parse(id)
		require.NoError(t, err)
		for _, supplied := range tc.ids {
			require.NotEqual(t, supplied, id)
		}
	}
	if messages {
		require.Equal(t, []string{id}, header.Values(headerMessagesRequestID))
	}
	return id
}

func TestMessagesCallerRequestIDError(t *testing.T) {
	for _, tc := range callerRequestIDCases() {
		t.Run(tc.name, func(t *testing.T) {
			reader := installDecisionMetricReader(t)
			telemetry.InitializeMetrics()
			e, _ := messagesTestAPI(t, "http://127.0.0.1:1", config.Default(), nil, nil)
			req := messagesHTTPRequest(messagesTestBody)
			req.Header.Del("Authorization")
			req.Header.Del("X-API-Key")
			for _, id := range tc.ids {
				req.Header.Add(HeaderRequestID, id)
			}
			rec := httptest.NewRecorder()
			e.ServeHTTP(rec, req)
			require.Equal(t, http.StatusUnauthorized, rec.Code, rec.Body.String())
			id := requireCallerRequestID(t, rec.Header(), tc, true)
			var body struct {
				RequestID string `json:"request_id"`
			}
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
			require.Equal(t, id, body.RequestID)
			want := map[string]int64{"too_long": 0, "invalid_character": 0}
			if tc.reason != "" {
				want[tc.reason]++
			}
			require.Equal(t, want, counterSeries(t, reader, "llm_api_gateway_caller_request_ids_replaced_total", nil, "reason"))
		})
	}
}

func TestCallerRequestIDForwarding(t *testing.T) {
	for _, path := range []string{"/v1/messages", "/v1/embeddings"} {
		for _, tc := range callerRequestIDCases() {
			t.Run(path+"/"+tc.name, func(t *testing.T) {
				requests := make(chan http.Header, 1)
				messages := path == "/v1/messages"
				backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					requests <- r.Header.Clone()
					w.Header().Set("Content-Type", "application/json")
					if messages {
						w.Header().Set(HeaderRequestID, "backend-request")
						w.Header().Set(headerMessagesRequestID, "backend-request")
						_, _ = io.WriteString(w, `{"type":"message","content":[],"usage":{"input_tokens":1,"output_tokens":1}}`)
					} else {
						_, _ = io.WriteString(w, `{"object":"list","data":[],"usage":{"prompt_tokens":1,"total_tokens":1}}`)
					}
				}))
				defer backend.Close()
				e, _ := messagesTestAPI(t, backend.URL, config.Default(), nil, nil)
				body := messagesTestBody
				if !messages {
					body = `{"model":"fn-alpha/company-name/model-name","input":"x"}`
				}
				req := messagesHTTPRequest(body)
				req.URL.Path = path
				for _, id := range tc.ids {
					req.Header.Add(HeaderRequestID, id)
				}
				rec := httptest.NewRecorder()
				e.ServeHTTP(rec, req)
				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
				id := requireCallerRequestID(t, rec.Header(), tc, messages)
				select {
				case received := <-requests:
					require.Equal(t, []string{id}, received.Values(HeaderRequestID))
				default:
					t.Fatal("no upstream request captured")
				}
			})
		}
	}
}
