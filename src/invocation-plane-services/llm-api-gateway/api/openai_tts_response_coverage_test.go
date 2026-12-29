package api

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/models"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/provider"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/requestctx"
)

type ttsResponseBranchProvider struct {
	provider.InferenceProvider
	response *provider.ProxyResponse
}

func (p *ttsResponseBranchProvider) Proxy(
	context.Context,
	*requestctx.RequestContext,
	*provider.ProxyRequest,
) (*provider.ProxyResponse, error) {
	return p.response, nil
}

func TestOpenAIProxyTextToSpeechResponseBranches(t *testing.T) {
	const requestBody = `{"model":"fn-chat/orpheus","input":"hello","voice":"autumn","response_format":"wav"}`
	wavContentType := models.ContentTypeMap[models.AudioFormatWav]

	tests := []struct {
		name       string
		response   *provider.ProxyResponse
		wantStatus int
		wantType   string
		wantBody   string
	}{
		{
			name:       "nil response returns bad gateway",
			wantStatus: http.StatusBadGateway,
		},
		{
			name: "nil header on success infers wav",
			response: &provider.ProxyResponse{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader("wav-body")),
			},
			wantStatus: http.StatusOK,
			wantType:   wavContentType,
			wantBody:   "wav-body",
		},
		{
			name: "text plain success is rewritten to wav",
			response: &provider.ProxyResponse{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/plain; charset=utf-8"}},
				Body:       io.NopCloser(strings.NewReader("wav-body")),
			},
			wantStatus: http.StatusOK,
			wantType:   wavContentType,
			wantBody:   "wav-body",
		},
		{
			name: "text plain error response remains unchanged",
			response: &provider.ProxyResponse{
				StatusCode: http.StatusInternalServerError,
				Header:     http.Header{"Content-Type": []string{"text/plain"}},
				Body:       io.NopCloser(strings.NewReader("upstream error")),
			},
			wantStatus: http.StatusInternalServerError,
			wantType:   "text/plain",
			wantBody:   `{"message":"upstream error"}`,
		},
		{
			name: "existing audio type remains unchanged",
			response: &provider.ProxyResponse{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{wavContentType}},
				Body:       io.NopCloser(strings.NewReader("wav-body")),
			},
			wantStatus: http.StatusOK,
			wantType:   wavContentType,
			wantBody:   "wav-body",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy := &ttsResponseBranchProvider{response: tt.response}
			handlers := NewHandlers(config.Default(), proxy, nil).AsOpenAIProxyHandlers()
			rec := openAIEndpointCoverageInvoke(
				t,
				"/v1/audio/speech",
				handlers.TextToSpeech,
				[]byte(requestBody),
				"application/json",
				true,
				openAIEndpointCoverageAuthResponse(),
			)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tt.wantStatus, rec.Body.String())
			}
			if tt.wantType != "" {
				if got := rec.Header().Get("Content-Type"); got != tt.wantType {
					t.Fatalf("Content-Type = %q, want %q", got, tt.wantType)
				}
			}
			if tt.wantBody != "" {
				got := strings.TrimSpace(rec.Body.String())
				if got != tt.wantBody {
					t.Fatalf("body = %q, want %q", got, tt.wantBody)
				}
			}
		})
	}
}
