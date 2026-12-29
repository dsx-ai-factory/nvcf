package openairesponses

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
)

type eventBuilderSuccessSSEEvent struct {
	eventType string
	data      string
}

func parseEventBuilderSuccessSSE(raw string) []eventBuilderSuccessSSEEvent {
	raw = strings.ReplaceAll(raw, "\r\n", "\n")
	blocks := strings.Split(raw, "\n\n")

	events := make([]eventBuilderSuccessSSEEvent, 0, len(blocks))
	for _, block := range blocks {
		block = strings.Trim(block, "\n")
		if block == "" {
			continue
		}

		var eventType string
		var dataLines []string

		for _, line := range strings.Split(block, "\n") {
			line = strings.TrimSuffix(line, "\r")
			switch {
			case strings.HasPrefix(line, "event:"):
				eventType = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			case strings.HasPrefix(line, "data:"):
				data := strings.TrimPrefix(line, "data:")
				data = strings.TrimPrefix(data, " ")
				dataLines = append(dataLines, data)
			}
		}

		if len(dataLines) == 0 {
			continue
		}

		events = append(events, eventBuilderSuccessSSEEvent{
			eventType: eventType,
			data:      strings.Join(dataLines, "\n"),
		})
	}

	return events
}

func eventBuilderSuccessContainsString(value interface{}, want string) bool {
	switch v := value.(type) {
	case string:
		return strings.Contains(v, want)
	case []interface{}:
		for _, item := range v {
			if eventBuilderSuccessContainsString(item, want) {
				return true
			}
		}
	case map[string]interface{}:
		for _, item := range v {
			if eventBuilderSuccessContainsString(item, want) {
				return true
			}
		}
	}
	return false
}

func eventBuilderSuccessNormalizeType(eventType string) string {
	return strings.TrimPrefix(eventType, "response.")
}

type eventBuilderSuccessCase struct {
	name      string
	wantType  string
	wantKey   string
	wantValue string
	call      func(*EventBuilder) error
}

func TestEventBuilderSuccessDelegationThroughSSEWriter(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	recorder := httptest.NewRecorder()
	sseWriter, err := NewSSEWriter(ctx, recorder)
	if err != nil {
		t.Fatalf("NewSSEWriter() error = %v", err)
	}
	defer func() {
		if response := recorder.Result(); response != nil && response.Body != nil {
			_ = response.Body.Close()
		}
	}()

	if contentType := recorder.Header().Get("Content-Type"); !strings.Contains(contentType, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", contentType)
	}

	builder := NewEventBuilder(sseWriter)

	response := &Response{}
	var item OutputItem
	var contentPart OutputContent

	errorCode := "event-builder-success-code"
	errorParam := "event-builder-success-param"

	tests := []eventBuilderSuccessCase{
		{
			name:     "SendResponseCreated",
			wantType: "response.created",
			wantKey:  "response",
			call: func(eb *EventBuilder) error {
				return eb.SendResponseCreated(response)
			},
		},
		{
			name:     "SendResponseInProgress",
			wantType: "response.in_progress",
			wantKey:  "response",
			call: func(eb *EventBuilder) error {
				return eb.SendResponseInProgress(response)
			},
		},
		{
			name:     "SendResponseCompleted",
			wantType: "response.completed",
			wantKey:  "response",
			call: func(eb *EventBuilder) error {
				return eb.SendResponseCompleted(response)
			},
		},
		{
			name:     "SendResponseFailed",
			wantType: "response.failed",
			wantKey:  "response",
			call: func(eb *EventBuilder) error {
				return eb.SendResponseFailed(response)
			},
		},
		{
			name:     "SendOutputItemAdded",
			wantType: "response.output_item.added",
			wantKey:  "output_index",
			call: func(eb *EventBuilder) error {
				return eb.SendOutputItemAdded(1, item)
			},
		},
		{
			name:     "SendOutputItemDone",
			wantType: "response.output_item.done",
			wantKey:  "output_index",
			call: func(eb *EventBuilder) error {
				return eb.SendOutputItemDone(2, item)
			},
		},
		{
			name:      "SendContentPartAdded",
			wantType:  "response.content_part.added",
			wantValue: "content-part-added-item",
			call: func(eb *EventBuilder) error {
				return eb.SendContentPartAdded("content-part-added-item", 1, 0, contentPart)
			},
		},
		{
			name:      "SendContentPartDone",
			wantType:  "response.content_part.done",
			wantValue: "content-part-done-item",
			call: func(eb *EventBuilder) error {
				return eb.SendContentPartDone("content-part-done-item", 1, 1, contentPart)
			},
		},
		{
			name:      "SendOutputTextDelta",
			wantType:  "response.output_text.delta",
			wantValue: "output-text-delta-value",
			call: func(eb *EventBuilder) error {
				return eb.SendOutputTextDelta("output-text-delta-item", 1, 0, "output-text-delta-value")
			},
		},
		{
			name:      "SendOutputTextDone",
			wantType:  "response.output_text.done",
			wantValue: "output-text-done-value",
			call: func(eb *EventBuilder) error {
				return eb.SendOutputTextDone("output-text-done-item", 1, 0, "output-text-done-value")
			},
		},
		{
			name:      "SendReasoningSummaryPartAdded",
			wantType:  "response.reasoning_summary_part.added",
			wantValue: "reasoning-summary-part-added-item",
			call: func(eb *EventBuilder) error {
				return eb.SendReasoningSummaryPartAdded("reasoning-summary-part-added-item", 2, 0)
			},
		},
		{
			name:      "SendReasoningSummaryTextDelta",
			wantType:  "response.reasoning_summary_text.delta",
			wantValue: "reasoning-summary-text-delta-value",
			call: func(eb *EventBuilder) error {
				return eb.SendReasoningSummaryTextDelta(
					"reasoning-summary-text-delta-item",
					2,
					1,
					"reasoning-summary-text-delta-value",
				)
			},
		},
		{
			name:      "SendReasoningSummaryTextDone",
			wantType:  "response.reasoning_summary_text.done",
			wantValue: "reasoning-summary-text-done-value",
			call: func(eb *EventBuilder) error {
				return eb.SendReasoningSummaryTextDone(
					"reasoning-summary-text-done-item",
					2,
					1,
					"reasoning-summary-text-done-value",
				)
			},
		},
		{
			name:      "SendReasoningSummaryPartDone",
			wantType:  "response.reasoning_summary_part.done",
			wantValue: "reasoning-summary-part-done-value",
			call: func(eb *EventBuilder) error {
				return eb.SendReasoningSummaryPartDone(
					"reasoning-summary-part-done-item",
					2,
					1,
					"reasoning-summary-part-done-value",
				)
			},
		},
		{
			name:      "SendReasoningTextDelta",
			wantType:  "response.reasoning_text.delta",
			wantValue: "reasoning-text-delta-value",
			call: func(eb *EventBuilder) error {
				return eb.SendReasoningTextDelta(
					"reasoning-text-delta-item",
					3,
					0,
					"reasoning-text-delta-value",
				)
			},
		},
		{
			name:      "SendReasoningTextDone",
			wantType:  "response.reasoning_text.done",
			wantValue: "reasoning-text-done-value",
			call: func(eb *EventBuilder) error {
				return eb.SendReasoningTextDone(
					"reasoning-text-done-item",
					3,
					0,
					"reasoning-text-done-value",
				)
			},
		},
		{
			name:      "SendFunctionCallArgumentsDelta",
			wantType:  "response.function_call_arguments.delta",
			wantValue: "function-call-arguments-delta-value",
			call: func(eb *EventBuilder) error {
				return eb.SendFunctionCallArgumentsDelta(
					"function-call-delta-id",
					4,
					"function-call-arguments-delta-value",
				)
			},
		},
		{
			name:      "SendFunctionCallArgumentsDone",
			wantType:  "response.function_call_arguments.done",
			wantValue: "function-call-arguments-done-value",
			call: func(eb *EventBuilder) error {
				return eb.SendFunctionCallArgumentsDone(
					"function-call-done-id",
					4,
					"function-call-arguments-done-value",
				)
			},
		},
		{
			name:      "SendError",
			wantType:  "error",
			wantValue: "event-builder-error-message",
			call: func(eb *EventBuilder) error {
				return eb.SendError(
					&errorCode,
					"event-builder-error-message",
					&errorParam,
				)
			},
		},
		{
			name:      "SendMCPListToolsInProgress",
			wantType:  "response.mcp_list_tools.in_progress",
			wantValue: "mcp-list-tools-in-progress-item",
			call: func(eb *EventBuilder) error {
				return eb.SendMCPListToolsInProgress("mcp-list-tools-in-progress-item", 5)
			},
		},
		{
			name:      "SendMCPListToolsCompleted",
			wantType:  "response.mcp_list_tools.completed",
			wantValue: "mcp-list-tools-completed-item",
			call: func(eb *EventBuilder) error {
				return eb.SendMCPListToolsCompleted("mcp-list-tools-completed-item", 5)
			},
		},
		{
			name:      "SendMCPCallInProgress",
			wantType:  "response.mcp_call.in_progress",
			wantValue: "mcp-call-in-progress-item",
			call: func(eb *EventBuilder) error {
				return eb.SendMCPCallInProgress("mcp-call-in-progress-item", 6)
			},
		},
		{
			name:      "SendMCPCallCompleted",
			wantType:  "response.mcp_call.completed",
			wantValue: "mcp-call-completed-item",
			call: func(eb *EventBuilder) error {
				return eb.SendMCPCallCompleted("mcp-call-completed-item", 6)
			},
		},
		{
			name:      "SendMCPCallFailed",
			wantType:  "response.mcp_call.failed",
			wantValue: "mcp-call-failed-item",
			call: func(eb *EventBuilder) error {
				return eb.SendMCPCallFailed("mcp-call-failed-item", 6)
			},
		},
		{
			name:      "SendMCPCallArgumentsDelta",
			wantType:  "response.mcp_call_arguments.delta",
			wantValue: "mcp-call-arguments-delta-value",
			call: func(eb *EventBuilder) error {
				return eb.SendMCPCallArgumentsDelta(
					"mcp-call-arguments-delta-item",
					7,
					"mcp-call-arguments-delta-value",
				)
			},
		},
		{
			name:      "SendMCPCallArgumentsDone",
			wantType:  "response.mcp_call_arguments.done",
			wantValue: "mcp-call-arguments-done-value",
			call: func(eb *EventBuilder) error {
				return eb.SendMCPCallArgumentsDone(
					"mcp-call-arguments-done-item",
					7,
					"mcp-call-arguments-done-value",
				)
			},
		},
		{
			name:      "SendErrorFromError",
			wantType:  "error",
			wantValue: "event-builder-error-from-error-message",
			call: func(eb *EventBuilder) error {
				return eb.SendErrorFromError(errors.New("event-builder-error-from-error-message"))
			},
		},
	}

	for _, tt := range tests {
		if err := tt.call(builder); err != nil {
			t.Fatalf("%s: error = %v", tt.name, err)
		}
	}

	if !recorder.Flushed {
		t.Fatal("SSE response was not flushed")
	}

	events := parseEventBuilderSuccessSSE(recorder.Body.String())
	if len(events) != len(tests) {
		t.Fatalf("SSE event count = %d, want %d", len(events), len(tests))
	}

	for i, tt := range tests {
		event := events[i]

		var payload map[string]interface{}
		if err := json.Unmarshal([]byte(event.data), &payload); err != nil {
			t.Fatalf("%s: data is not valid JSON: %v; data=%q", tt.name, err, event.data)
		}

		dataType, _ := payload["type"].(string)
		if event.eventType != "" &&
			dataType != "" &&
			eventBuilderSuccessNormalizeType(event.eventType) != eventBuilderSuccessNormalizeType(dataType) {
			t.Fatalf(
				"%s: SSE event type = %q, data type = %q",
				tt.name,
				event.eventType,
				dataType,
			)
		}

		effectiveType := dataType
		if effectiveType == "" {
			effectiveType = event.eventType
		}
		if effectiveType == "" {
			t.Fatalf("%s: event has no SSE event type or data type", tt.name)
		}
		if got, want := eventBuilderSuccessNormalizeType(effectiveType), eventBuilderSuccessNormalizeType(tt.wantType); got != want {
			t.Fatalf("%s: event type = %q, want %q", tt.name, effectiveType, tt.wantType)
		}

		if tt.wantKey != "" {
			if _, ok := payload[tt.wantKey]; !ok {
				t.Fatalf("%s: payload key %q is missing; payload=%v", tt.name, tt.wantKey, payload)
			}
		}

		if tt.wantValue != "" && !eventBuilderSuccessContainsString(payload, tt.wantValue) {
			t.Fatalf("%s: payload does not contain %q; payload=%v", tt.name, tt.wantValue, payload)
		}
	}
}
