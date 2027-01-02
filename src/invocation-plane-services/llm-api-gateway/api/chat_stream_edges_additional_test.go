package api

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/internal/ptr"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/models"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/provider"
)

func TestStreamChatCompletionOverrideReceivesWrappedStream(t *testing.T) {
	c, _ := newRateLimitGatewayContext()
	events := make(chan provider.StreamEvent)
	close(events)
	request := &provider.NormalizedRequest{}
	providerStub := &feedStreamProvider{
		stubStreamProvider: &stubStreamProvider{},
		events:             events,
	}
	h := NewHandlers(nil, providerStub, nil)

	called := false
	err := h.AsOpenAIChatHandlers().streamChatCompletionWithSender(
		c,
		request,
		"test-model",
		func(gotCtx *GatewayContext, stream <-chan provider.StreamEvent, gotRequest *provider.NormalizedRequest) error {
			called = true
			if gotCtx != c {
				t.Errorf("override context = %p, want %p", gotCtx, c)
			}
			if gotRequest != request {
				t.Errorf("override request = %p, want %p", gotRequest, request)
			}
			if stream == nil {
				t.Error("override received nil wrapped stream")
			}
			return nil
		},
	)
	if err != nil {
		t.Fatalf("streamChatCompletionWithSender() error = %v, want nil", err)
	}
	if !called {
		t.Fatal("override sender was not called")
	}
}

func TestStreamChatCompletionNilUpstreamWritesDone(t *testing.T) {
	c, rec := newRateLimitGatewayContext()
	providerStub := &feedStreamProvider{stubStreamProvider: &stubStreamProvider{}}
	h := NewHandlers(nil, providerStub, nil)

	err := h.AsOpenAIChatHandlers().streamChatCompletionWithSender(
		c,
		&provider.NormalizedRequest{},
		"test-model",
		nil,
	)
	if err != nil {
		t.Fatalf("streamChatCompletionWithSender() error = %v, want nil", err)
	}
	if !strings.Contains(rec.Body.String(), "data: [DONE]") {
		t.Fatalf("response body = %q, want data: [DONE]", rec.Body.String())
	}
}

func TestChatStreamNilHelperInputs(t *testing.T) {
	if chunkHasContent(nil) {
		t.Fatal("chunkHasContent(nil) = true, want false")
	}
	if got := (*OpenAIChatHandlers)(nil).streamHeartbeatInterval(); got <= 0 {
		t.Fatalf("nil handler heartbeat interval = %s, want positive default", got)
	}
}

func TestStreamChatCompletionSkipsNilChunk(t *testing.T) {
	c, rec := newRateLimitGatewayContext()
	events := make(chan provider.StreamEvent, 1)
	events <- provider.StreamEvent{}
	close(events)
	h := NewHandlers(nil, &feedStreamProvider{
		stubStreamProvider: &stubStreamProvider{},
		events:             events,
	}, nil)

	err := h.AsOpenAIChatHandlers().streamChatCompletionWithSender(
		c,
		&provider.NormalizedRequest{},
		"test-model",
		nil,
	)
	if err != nil {
		t.Fatalf("streamChatCompletionWithSender() error = %v, want nil", err)
	}
	if strings.Contains(rec.Body.String(), "data: {") {
		t.Fatalf("nil chunk was relayed: %q", rec.Body.String())
	}
}

func TestStreamChatCompletionReturnsMalformedRawChunkError(t *testing.T) {
	c, _ := newRateLimitGatewayContext()
	events := make(chan provider.StreamEvent, 1)
	events <- provider.StreamEvent{Chunk: &models.ChatCompletionChunk{}, Raw: []byte("{")}
	close(events)
	h := NewHandlers(nil, &feedStreamProvider{
		stubStreamProvider: &stubStreamProvider{},
		events:             events,
	}, nil)

	err := h.AsOpenAIChatHandlers().streamChatCompletionWithSender(
		c,
		&provider.NormalizedRequest{},
		"test-model",
		nil,
	)
	if err == nil || !strings.Contains(err.Error(), "decode chat chunk") {
		t.Fatalf("streamChatCompletionWithSender() error = %v, want malformed raw chunk error", err)
	}
}

type chatStreamFailingWriter struct {
	header  http.Header
	writes  int
	failAt  int
	failure error
}

func (w *chatStreamFailingWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (*chatStreamFailingWriter) WriteHeader(int) {}

func (w *chatStreamFailingWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.writes == w.failAt {
		return 0, w.failure
	}
	return len(p), nil
}

func (*chatStreamFailingWriter) Flush() {}

func TestStreamChatCompletionReturnsChunkWriteErrors(t *testing.T) {
	for _, failAt := range []int{2, 3} {
		t.Run(string(rune('0'+failAt)), func(t *testing.T) {
			c, _ := newRateLimitGatewayContext()
			failure := errors.New("client write failed")
			writer := &chatStreamFailingWriter{failAt: failAt, failure: failure}
			c.Response().Writer = writer
			events := make(chan provider.StreamEvent, 1)
			events <- provider.StreamEvent{Chunk: &models.ChatCompletionChunk{
				Choices: []models.ChatCompletionChunkChoice{{
					Delta: models.ChatCompletionChunkDelta{Content: ptr.To("hello")},
				}},
			}}
			close(events)
			h := NewHandlers(nil, &feedStreamProvider{
				stubStreamProvider: &stubStreamProvider{},
				events:             events,
			}, nil)

			err := h.AsOpenAIChatHandlers().streamChatCompletionWithSender(
				c,
				&provider.NormalizedRequest{},
				"test-model",
				nil,
			)
			if !errors.Is(err, failure) {
				t.Fatalf("streamChatCompletionWithSender() error = %v, want %v", err, failure)
			}
		})
	}
}
