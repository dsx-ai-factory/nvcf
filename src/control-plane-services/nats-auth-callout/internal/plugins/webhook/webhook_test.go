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

package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/plugins/types"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/nvkit/audit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
)

// Test server response types for different scenarios.
type testServerResponse struct {
	statusCode   int
	responseBody any
	delay        time.Duration
}

// createTestServer creates an HTTP test server with configurable responses.
func createTestServer(responses []testServerResponse) *httptest.Server {
	requestCount := 0
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requestCount >= len(responses) {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		response := responses[requestCount]
		requestCount++
		if response.delay > 0 {
			time.Sleep(response.delay)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(response.statusCode)
		if response.responseBody != nil {
			json.NewEncoder(w).Encode(response.responseBody)
		}
	}))
}

// createSuccessfulResponse creates a successful webhook response.
func createSuccessfulResponse() Response {
	return Response{
		UserID:  "test-user-123",
		Account: "test-account",
		Permissions: &types.Permissions{
			Publish: &types.PubPermissions{
				Allow: []string{"test.>"},
			},
			Subscribe: &types.SubPermissions{
				Allow: []string{"test.>"},
			},
		},
		TTL: time.Hour,
	}
}

func TestWebhookPlugin(t *testing.T) {
	logger := zaptest.NewLogger(t)

	t.Run("Configuration Validation", func(t *testing.T) {
		t.Run("when URL is missing", func(t *testing.T) {
			configData := map[string]any{}
			_, err := NewPlugin(configData, logger)
			assert.ErrorContains(t, err, "url is required")
		})
		t.Run("when configuration has empty URL", func(t *testing.T) {
			configData := Config{URL: ""}
			_, err := NewPlugin(configData, logger)
			assert.ErrorContains(t, err, "url is required")
		})
		t.Run("with valid configuration applies defaults", func(t *testing.T) {
			configData := map[string]any{"url": "https://example.com/webhook"}
			plugin, err := NewPlugin(configData, logger)
			assert.NoError(t, err)
			assert.NotNil(t, plugin)
			assert.Equal(t, "https://example.com/webhook", plugin.config.URL)
			assert.Equal(t, 30*time.Second, plugin.config.Timeout)
			assert.Equal(t, 3, plugin.config.RetryAttempts)
		})
		t.Run("with map[string]any configuration parses correctly", func(t *testing.T) {
			configData := map[string]any{
				"url":                  "https://example.com/webhook",
				"timeout":              "30s",
				"retry_attempts":       5,
				"insecure_skip_verify": false,
			}
			plugin, err := NewPlugin(configData, logger)
			assert.NoError(t, err)
			assert.NotNil(t, plugin)
			assert.Equal(t, "https://example.com/webhook", plugin.config.URL)
			assert.Equal(t, 30*time.Second, plugin.config.Timeout)
			assert.Equal(t, 5, plugin.config.RetryAttempts)
		})
		t.Run("when TLS certificate verification is disabled", func(t *testing.T) {
			configData := map[string]any{
				"url":                  "https://example.com/webhook",
				"insecure_skip_verify": true,
			}
			plugin, err := NewPlugin(configData, logger)
			assert.Nil(t, plugin)
			assert.ErrorContains(t, err, "webhook TLS certificate verification is required")
		})
		t.Run("with struct configuration parses correctly", func(t *testing.T) {
			configData := Config{
				URL:           "https://example.com/webhook",
				Timeout:       25 * time.Second,
				RetryAttempts: 2,
			}
			plugin, err := NewPlugin(configData, logger)
			assert.NoError(t, err)
			assert.NotNil(t, plugin)
			assert.Equal(t, "https://example.com/webhook", plugin.config.URL)
			assert.Equal(t, 25*time.Second, plugin.config.Timeout)
			assert.Equal(t, 2, plugin.config.RetryAttempts)
		})
	})

	t.Run("Authentication Flow", func(t *testing.T) {
		t.Run("successful authentication with valid response", func(t *testing.T) {
			successResponse := createSuccessfulResponse()
			server := createTestServer([]testServerResponse{{statusCode: http.StatusOK, responseBody: successResponse}})
			defer server.Close()
			plugin, err := NewPlugin(Config{URL: server.URL, Timeout: 5 * time.Second, RetryAttempts: 1}, logger)
			assert.NoError(t, err)
			assert.NotNil(t, plugin)
			authReq := &types.Request{Account: "test-account", PluginName: "webhook", Payload: "test-token"}
			result, err := plugin.Authenticate(context.Background(), authReq)
			assert.NoError(t, err)
			assert.NotNil(t, result)
			assert.Equal(t, "test-user-123", result.UserID)
			assert.Equal(t, "test-account", result.Account)
			assert.Equal(t, time.Hour, result.TTL)
			assert.NotNil(t, result.Permissions)
			assert.Equal(t, []string{"test.>"}, result.Permissions.Publish.Allow)
			assert.Equal(t, []string{"test.>"}, result.Permissions.Subscribe.Allow)
		})

		t.Run("should send correct request format", func(t *testing.T) {
			var receivedRequest types.Request
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" {
					t.Errorf("expected POST method, got %s", r.Method)
				}
				if r.Header.Get("Content-Type") != "application/json" {
					t.Errorf("expected Content-Type application/json, got %s", r.Header.Get("Content-Type"))
				}
				if r.Header.Get("User-Agent") != "auth-callout-service/1.0" {
					t.Errorf("expected User-Agent auth-callout-service/1.0, got %s", r.Header.Get("User-Agent"))
				}
				err := json.NewDecoder(r.Body).Decode(&receivedRequest)
				if err != nil {
					t.Fatalf("failed to decode request body: %v", err)
				}
				response := createSuccessfulResponse()
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				json.NewEncoder(w).Encode(response)
			}))
			defer server.Close()

			plugin, err := NewPlugin(Config{URL: server.URL, Timeout: 5 * time.Second, RetryAttempts: 1}, logger)
			assert.NoError(t, err)
			assert.NotNil(t, plugin)
			authReq := &types.Request{Account: "my-account", PluginName: "my-plugin", Payload: "my-token"}
			_, err = plugin.Authenticate(context.Background(), authReq)
			assert.NoError(t, err)
			assert.Equal(t, "my-account", receivedRequest.Account)
			assert.Equal(t, "my-plugin", receivedRequest.PluginName)
			assert.Equal(t, "my-token", receivedRequest.Payload)
		})
	})

	t.Run("Error Handling", func(t *testing.T) {
		t.Run("authentication failures", func(t *testing.T) {
			t.Run("should reject an untrusted TLS certificate", func(t *testing.T) {
				server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					json.NewEncoder(w).Encode(createSuccessfulResponse())
				}))
				defer server.Close()

				plugin, err := NewPlugin(Config{URL: server.URL, Timeout: 5 * time.Second, RetryAttempts: 1}, logger)
				assert.NoError(t, err)
				authReq := &types.Request{Account: "test-account", PluginName: "webhook", Payload: "test-token"}
				result, err := plugin.Authenticate(context.Background(), authReq)
				assert.Nil(t, result)
				assert.ErrorContains(t, err, "certificate")
			})

			t.Run("should return unauthorized error for 401 status", func(t *testing.T) {
				server := createTestServer([]testServerResponse{{statusCode: http.StatusUnauthorized}})
				defer server.Close()
				plugin, err := NewPlugin(Config{URL: server.URL, Timeout: 5 * time.Second, RetryAttempts: 1}, logger)
				assert.NoError(t, err)
				authReq := &types.Request{Account: "test-account", PluginName: "webhook", Payload: "invalid-token"}
				_, err = plugin.Authenticate(context.Background(), authReq)
				assert.Error(t, err)
				var authErr *types.Error
				assert.True(t, errors.As(err, &authErr), "expected error to be of type *types.Error, got %T", err)
				assert.Equal(t, types.ErrTypeUnauthorized, authErr.Type)
				assert.Equal(t, 401, authErr.Code)
				assert.False(t, authErr.IsRetryable())
			})

			t.Run("should return unauthorized error for 403 status", func(t *testing.T) {
				server := createTestServer([]testServerResponse{{statusCode: http.StatusForbidden}})
				defer server.Close()
				plugin, err := NewPlugin(Config{URL: server.URL, Timeout: 5 * time.Second, RetryAttempts: 1}, logger)
				assert.NoError(t, err)
				authReq := &types.Request{Account: "test-account", PluginName: "webhook", Payload: "forbidden-token"}
				_, err = plugin.Authenticate(context.Background(), authReq)
				assert.Error(t, err)
				var authErr *types.Error
				assert.True(t, errors.As(err, &authErr), "expected error to be of type *types.Error, got %T", err)
				assert.Equal(t, types.ErrTypeUnauthorized, authErr.Type)
				assert.Equal(t, 403, authErr.Code)
				assert.False(t, authErr.IsRetryable())
			})

			t.Run("should return internal error for 500 status", func(t *testing.T) {
				server := createTestServer([]testServerResponse{{statusCode: http.StatusInternalServerError}})
				defer server.Close()
				plugin, err := NewPlugin(Config{URL: server.URL, Timeout: 5 * time.Second, RetryAttempts: 1}, logger)
				assert.NoError(t, err)
				authReq := &types.Request{Account: "test-account", PluginName: "webhook", Payload: "test-token"}
				_, err = plugin.Authenticate(context.Background(), authReq)
				assert.Error(t, err)
				var authErr *types.Error
				assert.True(t, errors.As(err, &authErr), "expected error to be of type *types.Error, got %T", err)
				assert.Equal(t, types.ErrTypeInternalError, authErr.Type)
				assert.Equal(t, 500, authErr.Code)
			})

			t.Run("should return internal error for malformed JSON response", func(t *testing.T) {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					w.Write([]byte("invalid-json{"))
				}))
				defer server.Close()
				plugin, err := NewPlugin(Config{URL: server.URL, Timeout: 5 * time.Second, RetryAttempts: 1}, logger)
				assert.NoError(t, err)
				authReq := &types.Request{Account: "test-account", PluginName: "webhook", Payload: "test-token"}
				_, err = plugin.Authenticate(context.Background(), authReq)
				assert.Error(t, err)
				var authErr *types.Error
				assert.True(t, errors.As(err, &authErr), "expected error to be of type *types.Error, got %T", err)
				assert.Equal(t, types.ErrTypeInternalError, authErr.Type)
				assert.Equal(t, 500, authErr.Code)
				assert.Contains(t, authErr.Message, "failed to decode webhook response")
			})
		})
	})

	t.Run("Retry Logic", func(t *testing.T) {
		t.Run("successful retry after failure", func(t *testing.T) {
			t.Run("should succeed on second attempt after first failure", func(t *testing.T) {
				successResponse := createSuccessfulResponse()
				server := createTestServer([]testServerResponse{
					{statusCode: http.StatusInternalServerError},
					{statusCode: http.StatusOK, responseBody: successResponse},
				})
				defer server.Close()
				plugin, err := NewPlugin(Config{URL: server.URL, Timeout: 5 * time.Second, RetryAttempts: 3}, logger)
				assert.NoError(t, err)
				authReq := &types.Request{Account: "test-account", PluginName: "webhook", Payload: "test-token"}
				result, err := plugin.Authenticate(context.Background(), authReq)
				assert.NoError(t, err)
				assert.NotNil(t, result)
				assert.Equal(t, "test-user-123", result.UserID)
			})
		})

		t.Run("retry exhaustion", func(t *testing.T) {
			t.Run("should fail after max retry attempts", func(t *testing.T) {
				server := createTestServer([]testServerResponse{
					{statusCode: http.StatusInternalServerError},
					{statusCode: http.StatusInternalServerError},
					{statusCode: http.StatusInternalServerError},
				})
				defer server.Close()
				plugin, err := NewPlugin(Config{URL: server.URL, Timeout: 5 * time.Second, RetryAttempts: 3}, logger)
				assert.NoError(t, err)
				assert.NotNil(t, plugin)
				authReq := &types.Request{Account: "test-account", PluginName: "webhook", Payload: "test-token"}
				_, err = plugin.Authenticate(context.Background(), authReq)
				var authErr *types.Error
				assert.ErrorAs(t, err, &authErr)
				assert.Equal(t, types.ErrTypeInternalError, authErr.Type)
			})
		})

		t.Run("no retry for authentication errors", func(t *testing.T) {
			t.Run("should not retry 401 errors", func(t *testing.T) {
				callCount := 0
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					callCount++
					w.WriteHeader(http.StatusUnauthorized)
				}))
				defer server.Close()
				plugin, err := NewPlugin(map[string]any{"url": server.URL, "timeout": "5s", "retry_attempts": 3}, logger)
				assert.NoError(t, err)
				assert.NotNil(t, plugin)
				authReq := &types.Request{Account: "test-account", PluginName: "webhook", Payload: "test-token"}
				_, err = plugin.Authenticate(context.Background(), authReq)
				assert.Error(t, err)
				assert.Equal(t, 1, callCount)
			})

			t.Run("should not retry 403 errors", func(t *testing.T) {
				callCount := 0
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					callCount++
					w.WriteHeader(http.StatusForbidden)
				}))
				defer server.Close()
				plugin, err := NewPlugin(map[string]any{"url": server.URL, "timeout": "5s", "retry_attempts": 3}, logger)
				assert.NoError(t, err)
				assert.NotNil(t, plugin)
				authReq := &types.Request{Account: "test-account", PluginName: "webhook", Payload: "test-token"}
				_, err = plugin.Authenticate(context.Background(), authReq)
				assert.Error(t, err)
				assert.Equal(t, 1, callCount)
			})

			t.Run("should not retry other 4xx client errors", func(t *testing.T) {
				callCount := 0
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					callCount++
					w.WriteHeader(http.StatusBadRequest) // 400
				}))
				defer server.Close()
				plugin, err := NewPlugin(map[string]any{"url": server.URL, "timeout": "5s", "retry_attempts": 3}, logger)
				assert.NoError(t, err)
				authReq := &types.Request{Account: "test-account", PluginName: "webhook", Payload: "test-token"}
				_, err = plugin.Authenticate(context.Background(), authReq)
				assert.Error(t, err)
				assert.Equal(t, 1, callCount)
			})

			t.Run("should not retry 408 timeout errors", func(t *testing.T) {
				callCount := 0
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					callCount++
					w.WriteHeader(http.StatusRequestTimeout) // 408
				}))
				defer server.Close()
				plugin, err := NewPlugin(map[string]any{"url": server.URL, "timeout": "5s", "retry_attempts": 2}, logger)
				assert.NoError(t, err)
				authReq := &types.Request{Account: "test-account", PluginName: "webhook", Payload: "test-token"}
				_, err = plugin.Authenticate(context.Background(), authReq)
				assert.Error(t, err)
				assert.Equal(t, 1, callCount)
			})

			t.Run("should retry 429 rate limit errors", func(t *testing.T) {
				callCount := 0
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					callCount++
					w.WriteHeader(http.StatusTooManyRequests) // 429
				}))
				defer server.Close()
				plugin, err := NewPlugin(map[string]any{"url": server.URL, "timeout": "5s", "retry_attempts": 2}, logger)
				assert.NoError(t, err)
				authReq := &types.Request{Account: "test-account", PluginName: "webhook", Payload: "test-token"}
				_, err = plugin.Authenticate(context.Background(), authReq)
				assert.Error(t, err)
				assert.Equal(t, 3, callCount)
			})
		})
	})
}

// auditRecorder collects the audit events recorded by the plugin.
type auditRecorder struct {
	events []audit.AuditPayload
}

func (r *auditRecorder) RecordEvent(event *audit.AuditPayload) {
	r.events = append(r.events, *event)
}

// TestWebhookPluginAuditLog checks the audit event recorded for allowed and denied requests.
func TestWebhookPluginAuditLog(t *testing.T) {
	tests := []struct {
		name     string
		response testServerResponse
		wantErr  bool
		want     audit.AuditPayload
	}{
		{
			name:     "allow",
			response: testServerResponse{statusCode: http.StatusOK, responseBody: createSuccessfulResponse()},
			want: audit.AuditPayload{
				Operation: "authenticate",
				Type:      "webhook",
				ObjectID:  "test-account",
				ActorID:   "test-user-123",
				Result:    "allow",
				Summary:   "Webhook authentication via plugin webhook-alias",
			},
		},
		{
			name:     "deny",
			response: testServerResponse{statusCode: http.StatusUnauthorized},
			wantErr:  true,
			want: audit.AuditPayload{
				Operation: "authenticate",
				Type:      "webhook",
				ObjectID:  "test-account",
				Result:    "deny",
				Summary:   "Webhook authentication via plugin webhook-alias",
				Data:      audit.AuditRequestData{ErrorMessage: "webhook authentication failed"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := createTestServer([]testServerResponse{tt.response})
			defer server.Close()
			plugin, err := NewPlugin(Config{URL: server.URL, Timeout: 5 * time.Second, RetryAttempts: 1}, zaptest.NewLogger(t))
			require.NoError(t, err)
			recorder := &auditRecorder{}
			plugin.auditor = recorder

			authReq := &types.Request{Account: "test-account", PluginName: "webhook-alias", Payload: "test-token"}
			_, err = plugin.Authenticate(context.Background(), authReq)
			assert.Equal(t, tt.wantErr, err != nil, "Authenticate error: %v", err)

			require.Len(t, recorder.events, 1)
			assert.Equal(t, tt.want, recorder.events[0])
		})
	}
}

// TestWebhookPluginAuditLogOmitsURLCredentials checks that a failed request does not
// record credentials from the configured webhook URL or a redirect Location in the
// audit event or the error.
func TestWebhookPluginAuditLogOmitsURLCredentials(t *testing.T) {
	secrets := []string{"audit-user", "audit-password", "audit-query-secret", "redirect-secret"}
	tests := []struct {
		name      string
		handler   http.HandlerFunc
		timeout   time.Duration
		wantError string
	}{
		{
			name: "transport failure",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				conn, _, err := w.(http.Hijacker).Hijack()
				if err == nil {
					conn.Close()
				}
			},
			wantError: "webhook request failed: Post: connection failed",
		},
		{
			name: "timeout",
			handler: func(_ http.ResponseWriter, r *http.Request) {
				// Reading the body lets the server notice the client hanging up.
				_, _ = io.Copy(io.Discard, r.Body)
				<-r.Context().Done()
			},
			timeout:   50 * time.Millisecond,
			wantError: "webhook request failed: Post: timeout",
		},
		{
			name: "malformed redirect location",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Location", "http://[::1%zz?token="+secrets[3])
				w.WriteHeader(http.StatusFound)
			},
			wantError: "webhook request failed: Post: request error",
		},
		{
			name: "retries exhausted",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusServiceUnavailable)
			},
			wantError: "webhook request failed: retries exhausted",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(tt.handler)
			defer server.Close()
			webhookURL, err := url.Parse(server.URL)
			require.NoError(t, err)
			webhookURL.User = url.UserPassword(secrets[0], secrets[1])
			webhookURL.RawQuery = "token=" + secrets[2]

			timeout := 5 * time.Second
			if tt.timeout > 0 {
				timeout = tt.timeout
			}
			plugin, err := NewPlugin(Config{URL: webhookURL.String(), Timeout: timeout, RetryAttempts: 1}, zaptest.NewLogger(t))
			require.NoError(t, err)
			recorder := &auditRecorder{}
			plugin.auditor = recorder

			authReq := &types.Request{Account: "test-account", PluginName: "webhook-alias", Payload: "test-token"}
			_, err = plugin.Authenticate(context.Background(), authReq)
			require.Error(t, err)
			assert.Equal(t, tt.wantError, err.Error())

			require.Len(t, recorder.events, 1)
			event := recorder.events[0]
			assert.Equal(t, "deny", event.Result)
			assert.Equal(t, err.Error(), event.Data.ErrorMessage)
			recorded, marshalErr := json.Marshal(event)
			require.NoError(t, marshalErr)
			for _, secret := range secrets {
				assert.NotContains(t, err.Error(), secret, "error must not contain URL credentials")
				assert.NotContains(t, string(recorded), secret, "audit event must not contain URL credentials")
			}
		})
	}
}

// TestLogSafeValueUnrecognizedError checks that an error the categories don't
// cover is logged without its text, and without claiming the retries ran out.
func TestLogSafeValueUnrecognizedError(t *testing.T) {
	err := errors.New("POST http://user:secret@example.com/?token=secret failed")
	assert.Equal(t, "request failed", (&leveledLoggerAdapter{}).logSafeValue("error", err))
}

// TestLogSafeValueRequest checks that the retry log's request value is built from
// the redacted webhook URL, whatever the configured URL or the logged text holds.
func TestLogSafeValueRequest(t *testing.T) {
	configured := "http://user:secret@example.com/auth?token=secret value&x=1"
	adapter := &leveledLoggerAdapter{logURL: redactedURL(configured)}
	for _, request := range []string{
		"POST " + configured + " (status: 503)",
		"POST " + configured,
	} {
		assert.Equal(t, "POST http://example.com/auth", adapter.logSafeValue("request", request))
	}
}

// TestWebhookPluginServiceLogsOmitURLCredentials checks that the service log lines
// written by the plugin and the retryable client keep only the scheme, host and path
// of the configured webhook URL.
func TestWebhookPluginServiceLogsOmitURLCredentials(t *testing.T) {
	secrets := []string{"audit-user", "audit-password", "audit-query-secret", "redirect-secret"}
	tests := []struct {
		name     string
		handler  http.HandlerFunc
		wantLogs []string
	}{
		{
			name: "success",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				json.NewEncoder(w).Encode(createSuccessfulResponse())
			},
		},
		{
			name: "error response",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusUnauthorized)
			},
			wantLogs: []string{"Authentication denied"},
		},
		{
			name: "retried error response",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusServiceUnavailable)
			},
			wantLogs: []string{"retrying request"},
		},
		{
			name: "transport failure",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				conn, _, err := w.(http.Hijacker).Hijack()
				if err == nil {
					conn.Close()
				}
			},
			wantLogs: []string{`"error":"Post: connection failed"`},
		},
		{
			name: "malformed redirect location",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Location", "http://[::1%zz?token="+secrets[3])
				w.WriteHeader(http.StatusFound)
			},
			wantLogs: []string{`"error":"Post: request error"`},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(tt.handler)
			defer server.Close()
			webhookURL, err := url.Parse(server.URL)
			require.NoError(t, err)
			webhookURL.User = url.UserPassword(secrets[0], secrets[1])
			webhookURL.RawQuery = "token=" + secrets[2]
			webhookURL.Fragment = secrets[2]

			var out bytes.Buffer
			encoder := zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig())
			logger := zap.New(zapcore.NewCore(encoder, zapcore.Lock(zapcore.AddSync(&out)), zapcore.DebugLevel))
			plugin, err := NewPlugin(Config{URL: webhookURL.String(), Timeout: 5 * time.Second, RetryAttempts: 1}, logger)
			require.NoError(t, err)
			plugin.auditor = audit.NewNoopAuditor()

			authReq := &types.Request{Account: "test-account", PluginName: "webhook-alias", Payload: "test-token"}
			_, _ = plugin.Authenticate(context.Background(), authReq)

			logs := out.String()
			assert.Contains(t, logs, `"url":"`+server.URL+`"`)
			for _, want := range tt.wantLogs {
				assert.Contains(t, logs, want)
			}
			for _, secret := range secrets {
				assert.NotContains(t, logs, secret, "service logs must not contain URL credentials")
			}
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestWebhookPluginRetryLogOmitsQueryWithSpace checks that a retried request is logged
// as the method and the redacted URL even when the configured query holds a space.
func TestWebhookPluginRetryLogOmitsQueryWithSpace(t *testing.T) {
	var out bytes.Buffer
	encoder := zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig())
	logger := zap.New(zapcore.NewCore(encoder, zapcore.Lock(zapcore.AddSync(&out)), zapcore.DebugLevel))
	plugin, err := NewPlugin(Config{URL: "http://example.com/auth?token=secret-part one secret-part two", Timeout: 5 * time.Second, RetryAttempts: 1}, logger)
	require.NoError(t, err)
	plugin.auditor = audit.NewNoopAuditor()
	plugin.retryClient.HTTPClient.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: http.NoBody, Request: r}, nil
	})

	_, _ = plugin.Authenticate(context.Background(), &types.Request{Account: "test-account", PluginName: "webhook-alias", Payload: "test-token"})

	logs := out.String()
	assert.Contains(t, logs, `"msg":"retrying request"`)
	assert.Contains(t, logs, `"request":"POST http://example.com/auth"`)
	assert.NotContains(t, logs, "secret-part")
}
