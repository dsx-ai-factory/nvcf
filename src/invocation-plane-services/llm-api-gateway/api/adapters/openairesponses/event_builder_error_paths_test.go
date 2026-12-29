package openairesponses

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestEventBuilderPropagatesWrappedSSEWriterErrors(t *testing.T) {
	response := &Response{}
	var item OutputItem
	var part OutputContent
	code := "error-code"
	param := "error-param"
	originalErr := errors.New("original error")

	type testCase struct {
		name   string
		prefix string
		call   func(*EventBuilder) error
	}

	tests := []testCase{
		{
			name:   "SendResponseCreated",
			prefix: "failed to send response.created event",
			call: func(eb *EventBuilder) error {
				return eb.SendResponseCreated(response)
			},
		},
		{
			name:   "SendResponseInProgress",
			prefix: "failed to send response.in_progress event",
			call: func(eb *EventBuilder) error {
				return eb.SendResponseInProgress(response)
			},
		},
		{
			name:   "SendResponseCompleted",
			prefix: "failed to send response.completed event",
			call: func(eb *EventBuilder) error {
				return eb.SendResponseCompleted(response)
			},
		},
		{
			name:   "SendResponseFailed",
			prefix: "failed to send response.failed event",
			call: func(eb *EventBuilder) error {
				return eb.SendResponseFailed(response)
			},
		},
		{
			name:   "SendOutputItemAdded",
			prefix: "failed to send output_item.added event",
			call: func(eb *EventBuilder) error {
				return eb.SendOutputItemAdded(1, item)
			},
		},
		{
			name:   "SendOutputItemDone",
			prefix: "failed to send output_item.done event",
			call: func(eb *EventBuilder) error {
				return eb.SendOutputItemDone(1, item)
			},
		},
		{
			name:   "SendContentPartAdded",
			prefix: "failed to send content_part.added event",
			call: func(eb *EventBuilder) error {
				return eb.SendContentPartAdded("item", 1, 2, part)
			},
		},
		{
			name:   "SendContentPartDone",
			prefix: "failed to send content_part.done event",
			call: func(eb *EventBuilder) error {
				return eb.SendContentPartDone("item", 1, 2, part)
			},
		},
		{
			name:   "SendOutputTextDelta",
			prefix: "failed to send output_text.delta event (item=item, output=1, content=2)",
			call: func(eb *EventBuilder) error {
				return eb.SendOutputTextDelta("item", 1, 2, "delta")
			},
		},
		{
			name:   "SendOutputTextDone",
			prefix: "failed to send output_text.done event (item=item, output=1, content=2)",
			call: func(eb *EventBuilder) error {
				return eb.SendOutputTextDone("item", 1, 2, "text")
			},
		},
		{
			name:   "SendReasoningSummaryPartAdded",
			prefix: "failed to send reasoning_summary_part.added event (item=item, output=1, summary=3)",
			call: func(eb *EventBuilder) error {
				return eb.SendReasoningSummaryPartAdded("item", 1, 3)
			},
		},
		{
			name:   "SendReasoningSummaryTextDelta",
			prefix: "failed to send reasoning_summary_text.delta event (item=item, output=1, summary=3, delta_len=5)",
			call: func(eb *EventBuilder) error {
				return eb.SendReasoningSummaryTextDelta("item", 1, 3, "delta")
			},
		},
		{
			name:   "SendReasoningSummaryTextDone",
			prefix: "failed to send reasoning_summary_text.done event (item=item, output=1, summary=3, text_len=4)",
			call: func(eb *EventBuilder) error {
				return eb.SendReasoningSummaryTextDone("item", 1, 3, "text")
			},
		},
		{
			name:   "SendReasoningSummaryPartDone",
			prefix: "failed to send reasoning_summary_part.done event (item=item, output=1, summary=3, text_len=4)",
			call: func(eb *EventBuilder) error {
				return eb.SendReasoningSummaryPartDone("item", 1, 3, "text")
			},
		},
		{
			name:   "SendReasoningTextDelta",
			prefix: "failed to send reasoning_text.delta event (item=item, output=1, content=2, delta_len=5)",
			call: func(eb *EventBuilder) error {
				return eb.SendReasoningTextDelta("item", 1, 2, "delta")
			},
		},
		{
			name:   "SendReasoningTextDone",
			prefix: "failed to send reasoning_text.done event (item=item, output=1, content=2, text_len=4)",
			call: func(eb *EventBuilder) error {
				return eb.SendReasoningTextDone("item", 1, 2, "text")
			},
		},
		{
			name:   "SendFunctionCallArgumentsDelta",
			prefix: "failed to send function_call_arguments.delta event",
			call: func(eb *EventBuilder) error {
				return eb.SendFunctionCallArgumentsDelta("call", 1, "delta")
			},
		},
		{
			name:   "SendFunctionCallArgumentsDone",
			prefix: "failed to send function_call_arguments.done event",
			call: func(eb *EventBuilder) error {
				return eb.SendFunctionCallArgumentsDone("call", 1, "args")
			},
		},
		{
			name:   "SendError",
			prefix: "failed to send error event",
			call: func(eb *EventBuilder) error {
				return eb.SendError(&code, "message", &param)
			},
		},
		{
			name:   "SendMCPListToolsInProgress",
			prefix: "failed to send mcp_list_tools.in_progress event",
			call: func(eb *EventBuilder) error {
				return eb.SendMCPListToolsInProgress("item", 1)
			},
		},
		{
			name:   "SendMCPListToolsCompleted",
			prefix: "failed to send mcp_list_tools.completed event",
			call: func(eb *EventBuilder) error {
				return eb.SendMCPListToolsCompleted("item", 1)
			},
		},
		{
			name:   "SendMCPCallInProgress",
			prefix: "failed to send mcp_call.in_progress event",
			call: func(eb *EventBuilder) error {
				return eb.SendMCPCallInProgress("item", 1)
			},
		},
		{
			name:   "SendMCPCallCompleted",
			prefix: "failed to send mcp_call.completed event",
			call: func(eb *EventBuilder) error {
				return eb.SendMCPCallCompleted("item", 1)
			},
		},
		{
			name:   "SendMCPCallFailed",
			prefix: "failed to send mcp_call.failed event",
			call: func(eb *EventBuilder) error {
				return eb.SendMCPCallFailed("item", 1)
			},
		},
		{
			name:   "SendMCPCallArgumentsDelta",
			prefix: "failed to send mcp_call_arguments.delta event",
			call: func(eb *EventBuilder) error {
				return eb.SendMCPCallArgumentsDelta("item", 1, "delta")
			},
		},
		{
			name:   "SendMCPCallArgumentsDone",
			prefix: "failed to send mcp_call_arguments.done event",
			call: func(eb *EventBuilder) error {
				return eb.SendMCPCallArgumentsDone("item", 1, "args")
			},
		},
		{
			name:   "SendErrorFromError",
			prefix: "failed to send error event",
			call: func(eb *EventBuilder) error {
				return eb.SendErrorFromError(originalErr)
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			recorder := httptest.NewRecorder()
			writer, err := NewSSEWriter(ctx, recorder)
			if err != nil {
				t.Fatalf("NewSSEWriter() error = %v", err)
			}
			defer func() {
				if result := recorder.Result(); result != nil && result.Body != nil {
					_ = result.Body.Close()
				}
			}()

			cancel()

			err = test.call(NewEventBuilder(writer))
			if err == nil {
				t.Fatal("expected an SSE writer error")
			}
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("error = %v, want errors.Is(_, context.Canceled)", err)
			}

			wantPrefix := test.prefix + ": "
			if !strings.HasPrefix(err.Error(), wantPrefix) {
				t.Fatalf(
					"error = %q, want prefix %q",
					err.Error(),
					wantPrefix,
				)
			}
		})
	}
}
