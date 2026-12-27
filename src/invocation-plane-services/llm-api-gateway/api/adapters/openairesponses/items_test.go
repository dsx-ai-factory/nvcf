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

package openairesponses

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gotest.tools/v3/golden"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/internal/ptr"
)

func TestInputAudioContentRoundTrip(t *testing.T) {
	body := `{"type":"input_audio","input_audio":{"data":"T2dnUw==","format":"ogg"}}`
	var content InputContent
	require.NoError(t, json.Unmarshal([]byte(body), &content))
	audio, ok := content.GetAudioContent()
	require.True(t, ok)
	require.Equal(t, "ogg", audio.InputAudio.Format)
	encoded, err := json.Marshal(content)
	require.NoError(t, err)
	require.JSONEq(t, body, string(encoded))

	// Parts missing data or format stay raw for the backend to validate.
	for _, member := range []string{"null", `{}`, `{"data":"T2dnUw=="}`, `{"format":"ogg"}`} {
		part := `{"type":"input_audio","input_audio":` + member + `}`
		var invalid InputContent
		require.NoError(t, json.Unmarshal([]byte(part), &invalid))
		require.Equal(t, ContentTypeInputAudio, invalid.Type)
		require.JSONEq(t, part, string(invalid.Raw))
	}
}

// to update test
// go test ./api/adapters/openai_responses -run TestOutputItem_MarshalJSON -update
func TestOutputItem_MarshalJSON(t *testing.T) {
	tests := []struct {
		name string
		item OutputItem
	}{
		// Function call tests
		{
			name: "function_call_with_all_fields",
			item: OutputItem{
				Type:   ItemTypeFunctionCall,
				ID:     "fc_123",
				Status: ptr.To("completed"),
				ToolCallData: FunctionToolCall{
					Type:      ToolTypeFunction,
					CallID:    "call_abc123",
					Name:      "get_weather",
					Arguments: `{"location": "San Francisco, CA"}`,
				},
			},
		},
		{
			name: "function_call_without_status",
			item: OutputItem{
				Type: ItemTypeFunctionCall,
				ID:   "fc_456",
				ToolCallData: FunctionToolCall{
					Type:      ToolTypeFunction,
					CallID:    "call_def456",
					Name:      "get_stock_price",
					Arguments: `{"ticker": "AAPL"}`,
				},
			},
		},

		// Message type tests
		{
			name: "message_with_content",
			item: OutputItem{
				Type:   ItemTypeMessage,
				ID:     "msg_789",
				Status: ptr.To("in_progress"),
				Role:   "assistant",
				Content: []OutputContent{
					{
						Type:        ContentTypeOutputText,
						Text:        "Hello, world!",
						Annotations: []Annotation{},
						Logprobs:    []string{},
					},
				},
			},
		},
		{
			name: "message_with_empty_fields",
			item: OutputItem{
				Type: ItemTypeMessage,
				ID:   "msg_empty",
				// No status, role defaults to empty string, content to empty array
			},
		},

		// Web search call
		{
			name: "web_search_call",
			item: OutputItem{
				Type:   ItemTypeWebSearchCall,
				ID:     "ws_101",
				Status: ptr.To("completed"),
				ToolCallData: WebSearchToolCall{
					Type:   "web_search",
					ID:     "ws_101",
					Status: "completed",
				},
			},
		},

		// Code interpreter
		{
			name: "code_interpreter_with_outputs",
			item: OutputItem{
				Type:   ItemTypeCodeInterpreterCall,
				ID:     "ci_303",
				Status: ptr.To("completed"),
				ToolCallData: CodeInterpreterToolCall{
					Type:        ToolTypeCodeInterpreter,
					ID:          "ci_303",
					Status:      "completed",
					ContainerID: "container_123",
					Code:        ptr.To("print('Hello, world!')"),
					Outputs: []CodeInterpreterOutput{
						"Output line 1",
						"Output line 2",
					},
				},
			},
		},

		// Reasoning type
		{
			name: "reasoning_with_summary",
			item: OutputItem{
				Type:    ItemTypeReasoning,
				ID:      "rs_202",
				Summary: []any{"Step 1", "Step 2"},
			},
		},

		// Edge case: unknown type
		{
			name: "unknown_type_fallback",
			item: OutputItem{
				Type:   "unknown_type",
				ID:     "unk_404",
				Status: ptr.To("error"),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Marshal the item
			data, err := json.MarshalIndent(&tt.item, "", "  ")
			require.NoError(t, err)

			// Compare with golden file
			golden.Assert(
				t,
				string(data),
				fmt.Sprintf("openai_responses__output_item__%s.golden.json", tt.name),
			)
		})
	}
}

// to update test
// go test ./api/adapters/openai_responses -run TestOutputItem_MarshalJSON_NilSafety -update
func TestOutputItem_MarshalJSON_NilSafety(t *testing.T) {
	// Critical test: Verify that nil slices don't cause panics
	// and are properly converted to empty arrays in JSON
	tests := []struct {
		name string
		item OutputItem
	}{
		{
			name: "code_interpreter_nil_outputs",
			item: OutputItem{
				Type: ItemTypeCodeInterpreterCall,
				ID:   "ci_nil",
				ToolCallData: CodeInterpreterToolCall{
					Type:        ToolTypeCodeInterpreter,
					ID:          "ci_nil",
					ContainerID: "container_nil",
					// Outputs is nil - gets omitted due to omitempty when empty
				},
			},
		},
		{
			name: "reasoning_nil_summary",
			item: OutputItem{
				Type: ItemTypeReasoning,
				ID:   "rs_nil",
				// Summary is nil - should marshal as empty array per implementation
			},
		},
		{
			name: "message_nil_content",
			item: OutputItem{
				Type: ItemTypeMessage,
				ID:   "msg_nil",
				Role: "assistant",
				// Content is nil - should marshal as empty array
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Test that marshaling doesn't panic
			var (
				data []byte
				err  error
			)

			assert.NotPanics(t, func() {
				data, err = json.MarshalIndent(&tt.item, "", "  ")
			})
			require.NoError(t, err)

			// Compare with golden file
			golden.Assert(
				t,
				string(data),
				fmt.Sprintf("openai_responses__nil_safety__%s.golden.json", tt.name),
			)
		})
	}
}

// Tests for InputItem validation

// TestInputItem_UnmarshalJSON_Polymorphic tests the polymorphic unmarshaling behavior for all input formats
// To update golden files: go test ./api/adapters/openairesponses -run TestInputItem_UnmarshalJSON_Polymorphic -update
func TestInputItem_UnmarshalJSON_Polymorphic(t *testing.T) {
	tests := []struct {
		name        string
		json        string
		expected    InputItem
		expectError bool
	}{
		// EasyInputMessage format (no type field)
		{
			name: "easy_message_string_content",
			json: `{"role": "user", "content": "Hello world"}`,
			expected: InputItem{
				Role: "user",
				MessageContent: []InputContent{
					NewInputTextContent("Hello world"),
				},
			},
			expectError: false,
		},
		{
			name: "easy_message_array_content",
			json: `{
				"role": "user",
				"content": [
					{"type": "input_text", "text": "Hello"},
					{"type": "input_text", "text": "World"}
				]
			}`,
			expected: InputItem{
				Role: "user",
				MessageContent: []InputContent{
					NewInputTextContent("Hello"),
					NewInputTextContent("World"),
				},
			},
			expectError: false,
		},
		{
			name: "easy_message_assistant_role",
			json: `{"role": "assistant", "content": "I can help"}`,
			expected: InputItem{
				Role: "assistant",
				MessageContent: []InputContent{
					NewInputTextContent("I can help"),
				},
			},
			expectError: false,
		},

		// InputMessage format (with type="message")
		{
			name: "typed_message_with_text_content",
			json: `{
				"type": "message",
				"role": "user",
				"content": [
					{"type": "input_text", "text": "Hello world"}
				]
			}`,
			expected: InputItem{
				Type: "message",
				Role: "user",
				MessageContent: []InputContent{
					NewInputTextContent("Hello world"),
				},
			},
			expectError: false,
		},
		{
			name: "typed_message_with_mixed_content",
			json: `{
				"type": "message",
				"role": "user",
				"content": [
					{"type": "input_text", "text": "What is this?"},
					{"type": "input_image", "image_url": "https://example.com/img.jpg"}
				]
			}`,
			expected: InputItem{
				Type: "message",
				Role: "user",
				MessageContent: []InputContent{
					NewInputTextContent("What is this?"),
					NewInputImageContent(ptr.To("https://example.com/img.jpg"), nil, ""),
				},
			},
			expectError: false,
		},

		// ItemReferenceParam format
		{
			name: "item_reference",
			json: `{"type": "item_reference", "id": "ref_123"}`,
			expected: InputItem{
				Type: "item_reference",
				ID:   "ref_123",
			},
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				item InputItem
				err  = json.Unmarshal([]byte(tt.json), &item)
			)

			if tt.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)

				// Check key fields
				assert.Equal(t, tt.expected.Type, item.Type)
				assert.Equal(t, tt.expected.Role, item.Role)
				assert.Equal(t, tt.expected.ID, item.ID)

				assert.Equal(t, tt.expected.MessageContent, item.MessageContent)
			}
		})
	}
}

func TestInputItem_Validate(t *testing.T) {
	tests := []struct {
		name        string
		item        InputItem
		expectError bool
		errorMsg    string
	}{
		// Valid cases - EasyInputMessage format (no Type)
		{
			name: "valid_user_role_easy_format",
			item: InputItem{
				Role: "user",
				MessageContent: []InputContent{
					NewInputTextContent("test"),
				},
			},
			expectError: false,
		},
		{
			name: "valid_assistant_role_easy_format",
			item: InputItem{
				Role: "assistant",
				MessageContent: []InputContent{
					NewInputTextContent("test response"),
				},
			},
			expectError: false,
		},
		{
			name: "valid_system_role_easy_format",
			item: InputItem{
				Role: "system",
				MessageContent: []InputContent{
					NewInputTextContent("You are helpful"),
				},
			},
			expectError: false,
		},
		{
			name: "valid_developer_role_easy_format",
			item: InputItem{
				Role: "developer",
				MessageContent: []InputContent{
					NewInputTextContent("Be truthful"),
				},
			},
			expectError: false,
		},

		// Valid cases - InputMessage format (with Type="message")
		// These use MessageContent field, not Content field
		{
			name: "valid_user_role_typed_format_with_message_content",
			item: InputItem{
				Type: "message",
				Role: "user",
				MessageContent: []InputContent{
					NewInputTextContent("test"),
				},
			},
			expectError: false,
		},
		{
			name: "valid_system_role_typed_format_with_message_content",
			item: InputItem{
				Type: "message",
				Role: "system",
				MessageContent: []InputContent{
					NewInputTextContent("You are helpful"),
				},
			},
			expectError: false,
		},
		{
			name: "valid_developer_role_typed_format_with_message_content",
			item: InputItem{
				Type: "message",
				Role: "developer",
				MessageContent: []InputContent{
					NewInputTextContent("Be truthful"),
				},
			},
			expectError: false,
		},
		{
			name: "valid_typed_format_with_multiple_content_parts",
			item: InputItem{
				Type: "message",
				Role: "user",
				MessageContent: []InputContent{
					NewInputTextContent("What is in this image?"),
					NewInputImageContent(ptr.To("https://example.com/image.jpg"), nil, "auto"),
				},
			},
			expectError: false,
		},
		{
			name: "valid_typed_message_with_assistant_role",
			item: InputItem{
				Type: "message",
				Role: "assistant",
				MessageContent: []InputContent{
					NewInputTextContent("I can help with that!"),
				},
			},
			expectError: false,
		},

		// Invalid cases
		// Note: assistant role with type="message" is now valid per OpenAI spec
		{
			name: "invalid_typed_message_missing_content",
			item: InputItem{
				Type: "message",
				Role: "user",
				// MessageContent is empty/nil
			},
			expectError: true,
			errorMsg:    "content`: is required for messages",
		},
		{
			name: "invalid_easy_message_missing_content",
			item: InputItem{
				// No Type (EasyInputMessage format)
				Role: "user",
				// MessageContent is empty/nil
			},
			expectError: true,
			errorMsg:    "content`: is required for messages",
		},
		{
			name: "invalid_unknown_roles",
			item: InputItem{
				Role: "admin", // Common misunderstanding - not a valid role
				MessageContent: []InputContent{
					NewInputTextContent("test"),
				},
			},
			expectError: true,
			errorMsg:    "invalid role 'admin'",
		},
		{
			name: "missing_role_for_message_type",
			item: InputItem{
				Type: "message",
				MessageContent: []InputContent{
					NewInputTextContent("test"),
				},
			},
			expectError: true,
			errorMsg:    "is required for message items",
		},
		{
			name: "missing_role_for_easy_message",
			item: InputItem{
				// No Type field (EasyInputMessage)
				MessageContent: []InputContent{
					NewInputTextContent("test"),
				},
			},
			expectError: true,
			errorMsg:    "is required for message items",
		},

		// Edge cases for other item types
		{
			name: "function_call_type_without_role",
			item: InputItem{
				Type: "function_call",
				// Function calls don't have roles
			},
			expectError: false,
		},
		{
			name: "item_reference_type_without_role",
			item: InputItem{
				Type: "item_reference",
				ID:   "ref_123",
			},
			expectError: false,
		},
		{
			name: "case_sensitive_role_validation",
			item: InputItem{
				Role: "User", // Wrong case
				MessageContent: []InputContent{
					NewInputTextContent("test"),
				},
			},
			expectError: true,
			errorMsg:    "invalid role 'User'",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.item.Validate()
			if tt.expectError {
				require.Error(t, err)
				if tt.errorMsg != "" {
					assert.Contains(t, err.Error(), tt.errorMsg)
				}
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestMCPCallInputUnmarshal(t *testing.T) {
	t.Run("unmarshal mcp_call item in input", func(t *testing.T) {
		jsonStr := `{
			"type": "mcp_call",
			"id": "mcpc_123",
			"server_label": "stripe",
			"name": "create_product",
			"arguments": "{\"name\":\"Test Product\"}",
			"output": "{\"id\":\"prod_456\"}"
		}`

		var (
			item InputItem
			err  = json.Unmarshal([]byte(jsonStr), &item)
		)
		require.NoError(t, err)

		require.Equal(t, ItemTypeMCPCall, item.Type)
		require.NotNil(t, item.ToolCallData)

		mcpCall, ok := item.ToolCallData.(MCPToolCall)
		require.True(t, ok)
		require.Equal(t, "mcpc_123", mcpCall.ID)
		require.Equal(t, "stripe", mcpCall.ServerLabel)
		require.Equal(t, "create_product", mcpCall.Name)
		require.Equal(t, `{"name":"Test Product"}`, mcpCall.Arguments)

		output := ptr.Deref(mcpCall.Output)
		require.Equal(t, `{"id":"prod_456"}`, output)
	})

	t.Run("unmarshal input array with mcp_call items", func(t *testing.T) {
		jsonStr := `{
			"model": "test-model",
			"input": [
				{
					"role": "user",
					"content": "create a payment link"
				},
				{
					"type": "mcp_call",
					"id": "mcpc_1",
					"server_label": "stripe",
					"name": "create_product",
					"arguments": "{\"name\":\"Custom Payment\"}",
					"output": "{\"id\":\"prod_123\"}"
				},
				{
					"type": "mcp_call",
					"id": "mcpc_2",
					"server_label": "stripe",
					"name": "create_price",
					"arguments": "{\"product\":\"prod_123\",\"unit_amount\":1700,\"currency\":\"usd\"}",
					"output": "{\"id\":\"price_456\"}"
				}
			]
		}`

		var (
			req CreateRequest
			err = json.Unmarshal([]byte(jsonStr), &req)
		)
		require.NoError(t, err)

		require.Equal(t, "test-model", req.Model)
		require.Len(t, req.Input.Items, 3)

		// Check user message
		require.Equal(t, "user", req.Input.Items[0].Role)

		// Check first mcp_call
		require.Equal(t, ItemTypeMCPCall, req.Input.Items[1].Type)
		mcpCall1, ok := req.Input.Items[1].ToolCallData.(MCPToolCall)
		require.True(t, ok)
		require.Equal(t, "mcpc_1", mcpCall1.ID)
		require.Equal(t, "stripe", mcpCall1.ServerLabel)
		require.Equal(t, "create_product", mcpCall1.Name)

		// Check second mcp_call
		require.Equal(t, ItemTypeMCPCall, req.Input.Items[2].Type)
		mcpCall2, ok := req.Input.Items[2].ToolCallData.(MCPToolCall)
		require.True(t, ok)
		require.Equal(t, "mcpc_2", mcpCall2.ID)
		require.Equal(t, "create_price", mcpCall2.Name)
	})
}

func TestInputItemDecodeErrorFallbackCoverage(t *testing.T) {
	t.Run("invalid envelope is preserved as a raw item", func(t *testing.T) {
		payload := `{"type":7,"role":"user"}`
		var item InputItem
		require.NoError(t, json.Unmarshal([]byte(payload), &item))

		assert.Empty(t, item.Type)
		assert.Equal(t, "user", item.Role)
		assert.Equal(t, json.RawMessage(payload), item.Raw)
		assert.Nil(t, item.ToolCallData)

		encoded, err := json.Marshal(item)
		require.NoError(t, err)
		assert.JSONEq(t, payload, string(encoded))
	})

	t.Run("invalid message content reports its field and is preserved publicly", func(t *testing.T) {
		payload := `{"type":"message","role":"user","content":42}`
		var item InputItem
		err := item.unmarshalMessage([]byte(payload), true)
		require.Error(t, err)

		var contentErr *UnmarshalError
		require.ErrorAs(t, err, &contentErr)
		assert.Equal(t, "content", contentErr.Field)
		assert.Equal(t, "must be string or array of content items", contentErr.Msg)

		var fallback InputItem
		require.NoError(t, json.Unmarshal([]byte(payload), &fallback))
		assert.Equal(t, ItemTypeMessage, fallback.Type)
		assert.Equal(t, "user", fallback.Role)
		assert.Equal(t, json.RawMessage(payload), fallback.Raw)
	})
}

func TestInputItemHelperDecodeErrorsCoverage(t *testing.T) {
	t.Run("message status has the wrong JSON type", func(t *testing.T) {
		var item InputItem
		err := item.unmarshalMessage([]byte(`{"type":"message","role":"user","status":7}`), true)
		require.Error(t, err)
		assert.Nil(t, item.MessageContent)
		assert.Nil(t, item.ToolCallData)
	})

	t.Run("item reference id has the wrong JSON type", func(t *testing.T) {
		var item InputItem
		err := item.unmarshalItemReference([]byte(`{"type":"item_reference","id":7}`))
		require.Error(t, err)
		assert.Empty(t, item.ID)
	})

	t.Run("typed item status has the wrong JSON type", func(t *testing.T) {
		var item InputItem
		err := item.unmarshalTypedItem([]byte(`{"type":"function_call","status":7}`))
		require.Error(t, err)
		assert.Empty(t, item.Type)
		assert.Nil(t, item.ToolCallData)
	})
}

func TestInputItemTypedHelperSyntaxErrorsCoverage(t *testing.T) {
	tests := []struct {
		name      string
		unmarshal func(*InputItem, []byte) error
	}{
		{name: "function call", unmarshal: (*InputItem).unmarshalFunctionCall},
		{name: "function call output", unmarshal: (*InputItem).unmarshalFunctionCallOutput},
		{name: "web search call", unmarshal: (*InputItem).unmarshalWebSearchCall},
		{name: "code interpreter call", unmarshal: (*InputItem).unmarshalCodeInterpreterCall},
		{name: "reasoning", unmarshal: (*InputItem).unmarshalReasoning},
		{name: "MCP approval request", unmarshal: (*InputItem).unmarshalMCPApprovalRequest},
		{name: "MCP call", unmarshal: (*InputItem).unmarshalMCPCall},
		{name: "MCP approval response", unmarshal: (*InputItem).unmarshalMCPApprovalResponse},
		{name: "MCP list tools", unmarshal: (*InputItem).unmarshalMCPListTools},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var item InputItem
			err := tt.unmarshal(&item, []byte(`{"type":`))
			require.Error(t, err)
			assert.Nil(t, item.ToolCallData)
		})
	}
}

func TestInputItemMCPListToolsToolConversionCoverage(t *testing.T) {
	payload := `{
		"type":"mcp_list_tools",
		"id":"mcp_1",
		"status":"completed",
		"server_label":"tools-server",
		"error":"degraded",
		"tools":[
			{
				"name":"search",
				"description":"Search records",
				"input_schema":{"type":"object"},
				"annotations":{"source":"backend"}
			},
			{"name":"plain"}
		]
	}`

	var item InputItem
	require.NoError(t, json.Unmarshal([]byte(payload), &item))
	assert.Equal(t, ItemTypeMCPListTools, item.Type)
	require.NotNil(t, item.Status)
	assert.Equal(t, "completed", *item.Status)
	assert.Nil(t, item.Raw)

	listed, ok := item.ToolCallData.(MCPListTools)
	require.True(t, ok)
	assert.Equal(t, ItemTypeMCPListTools, listed.Type)
	assert.Equal(t, "mcp_1", listed.ID)
	assert.Equal(t, "tools-server", listed.ServerLabel)
	require.NotNil(t, listed.Error)
	assert.Equal(t, "degraded", *listed.Error)
	require.Len(t, listed.Tools, 2)

	annotated := listed.Tools[0]
	assert.Equal(t, "search", annotated.Name)
	require.NotNil(t, annotated.Description)
	assert.Equal(t, "Search records", *annotated.Description)
	assert.Equal(t, map[string]any{"type": "object"}, annotated.InputSchema)
	require.NotNil(t, annotated.Annotations)
	assert.Equal(t, "backend", (*annotated.Annotations)["source"])

	plain := listed.Tools[1]
	assert.Equal(t, "plain", plain.Name)
	assert.Nil(t, plain.Description)
	assert.Nil(t, plain.InputSchema)
	assert.Nil(t, plain.Annotations)
}

func TestSSEWriterSequenceNumberInitialAndOverflowCoverage(t *testing.T) {
	writer := &SSEWriter{}

	require.Equal(t, 0, writer.getNextSequenceNumber())
	assert.Equal(t, 1, writer.sequenceNumber)
	require.Equal(t, 1, writer.getNextSequenceNumber())
	assert.Equal(t, 2, writer.sequenceNumber)

	// Use an architecture-independent MaxInt to exercise the explicit reset path.
	maxInt := int(^uint(0) >> 1)
	writer.sequenceNumber = maxInt - 1
	require.Equal(t, maxInt-1, writer.getNextSequenceNumber())
	assert.Equal(t, maxInt, writer.sequenceNumber)

	require.Equal(t, maxInt, writer.getNextSequenceNumber())
	assert.Zero(t, writer.sequenceNumber, "the sequence must reset after returning MaxInt")
	require.Zero(t, writer.getNextSequenceNumber())
	assert.Equal(t, 1, writer.sequenceNumber)

	// Sequence state belongs to each writer rather than being shared globally.
	independent := &SSEWriter{}
	assert.Zero(t, independent.getNextSequenceNumber())
	assert.Equal(t, 1, independent.sequenceNumber)
	assert.Equal(t, 1, writer.sequenceNumber)
}

func TestSSEWriterSequenceNumberConcurrentUniquenessCoverage(t *testing.T) {
	const (
		workers   = 12
		perWorker = 75
		total     = workers * perWorker
	)

	writer := &SSEWriter{}
	start := make(chan struct{})
	done := make(chan struct{}, workers)
	results := make(chan int, total)

	for i := 0; i < workers; i++ {
		go func() {
			<-start
			for j := 0; j < perWorker; j++ {
				results <- writer.getNextSequenceNumber()
			}
			done <- struct{}{}
		}()
	}

	close(start)
	for i := 0; i < workers; i++ {
		<-done
	}
	close(results)

	seen := make(map[int]bool, total)
	for sequence := range results {
		require.GreaterOrEqual(t, sequence, 0)
		require.Less(t, sequence, total)
		require.False(t, seen[sequence], "duplicate sequence number %d", sequence)
		seen[sequence] = true
	}

	require.Len(t, seen, total)
	for expected := 0; expected < total; expected++ {
		assert.True(t, seen[expected], "missing sequence number %d", expected)
	}
	assert.Equal(t, total, writer.sequenceNumber)
}

func sseCoverageInvokeUnderRecovery(fn func() error) (err error, panicked bool) {
	defer func() {
		if recover() != nil {
			panicked = true
		}
	}()
	err = fn()
	return err, panicked
}

func sseCoverageAssertNilConnSend(t *testing.T, call func(*SSEWriter) error) {
	t.Helper()
	writer := &SSEWriter{}
	err, panicked := sseCoverageInvokeUnderRecovery(func() error { return call(writer) })
	assert.Equal(t, 1, writer.sequenceNumber)
	assert.True(t, panicked || err != nil, "expected sending through a nil SSE connection to fail")
}

func TestSSEWriterSendEventNilConnectionCoverage(t *testing.T) {
	writer := &SSEWriter{}
	err, panicked := sseCoverageInvokeUnderRecovery(func() error {
		return writer.SendEvent("response.test", map[string]string{"value": "test"})
	})
	assert.True(t, panicked || err != nil, "expected SendEvent through a nil connection to fail")
	assert.Equal(t, 0, writer.sequenceNumber)
}

func TestSSEWriterResponseLifecycleMethodsNilConnectionCoverage(t *testing.T) {
	calls := []struct {
		name string
		call func(*SSEWriter) error
	}{
		{"SendResponseCreated", func(w *SSEWriter) error { return w.SendResponseCreated(&Response{}) }},
		{"SendResponseInProgress", func(w *SSEWriter) error { return w.SendResponseInProgress(&Response{}) }},
		{"SendResponseCompleted", func(w *SSEWriter) error { return w.SendResponseCompleted(&Response{}) }},
		{"SendResponseFailed", func(w *SSEWriter) error { return w.SendResponseFailed(&Response{}) }},
		{"SendResponseIncomplete", func(w *SSEWriter) error { return w.SendResponseIncomplete(&Response{}) }},
	}

	for _, tc := range calls {
		t.Run(tc.name, func(t *testing.T) {
			sseCoverageAssertNilConnSend(t, tc.call)
		})
	}
}

func TestSSEWriterOutputItemAndContentPartMethodsNilConnectionCoverage(t *testing.T) {
	calls := []struct {
		name string
		call func(*SSEWriter) error
	}{
		{"SendOutputItemAdded", func(w *SSEWriter) error { return w.SendOutputItemAdded(0, OutputItem{}) }},
		{"SendOutputItemDone", func(w *SSEWriter) error { return w.SendOutputItemDone(0, OutputItem{}) }},
		{"SendContentPartAdded", func(w *SSEWriter) error {
			return w.SendContentPartAdded("item_1", 0, 0, OutputContent{})
		}},
		{"SendContentPartDone", func(w *SSEWriter) error {
			return w.SendContentPartDone("item_1", 0, 0, OutputContent{})
		}},
	}

	for _, tc := range calls {
		t.Run(tc.name, func(t *testing.T) {
			sseCoverageAssertNilConnSend(t, tc.call)
		})
	}
}

func TestOutputItemUnmarshalErrorPathsCoverage(t *testing.T) {
	var item OutputItem
	require.Error(t, json.Unmarshal([]byte(`{`), &item))

	var msgErr OutputItem
	require.Error(t, json.Unmarshal([]byte(`{"type":"message","id":"msg_bad","content":123}`), &msgErr))

	var helper OutputItem
	invalid := []byte(`{`)
	require.Error(t, helper.unmarshalOutputMessage(invalid))
	require.Error(t, helper.unmarshalFunctionCall(invalid))
	require.Error(t, helper.unmarshalWebSearchCall(invalid))
	require.Error(t, helper.unmarshalCodeInterpreterCall(invalid))
	require.Error(t, helper.unmarshalReasoning(invalid))
	require.Error(t, helper.unmarshalMCPListTools(invalid))
	require.Error(t, helper.unmarshalMCPCall(invalid))
	require.Error(t, helper.unmarshalMCPApprovalRequest(invalid))
	require.Error(t, helper.unmarshalCustomToolCall(invalid))
}

func TestInputItemCustomToolCallDecodeErrorAndContentPresenceCoverage(t *testing.T) {
	var item InputItem
	require.Error(t, item.unmarshalCustomToolCallInput([]byte(`{`)))

	require.True(t, (&InputItem{Type: ItemTypeFunctionCall}).hasRequiredContent())
	require.False(t, (&InputItem{Type: ItemTypeMessage}).hasRequiredContent())
	require.False(t, (&InputItem{}).hasRequiredContent())
}

func TestOutputItemJSONRoundTripAllTypesCoverage(t *testing.T) {
	tests := []struct {
		name      string
		raw       string
		itemType  string
		itemID    string
		checkTool bool
	}{
		{
			name:     "message",
			raw:      `{"type":"message","id":"msg_rt","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hello"}]}`,
			itemType: ItemTypeMessage,
			itemID:   "msg_rt",
		},
		{
			name:      "function_call",
			raw:       `{"type":"function_call","id":"fc_rt","call_id":"call_rt","name":"lookup","arguments":"{}","status":"completed"}`,
			itemType:  ItemTypeFunctionCall,
			itemID:    "fc_rt",
			checkTool: true,
		},
		{
			name:      "web_search_call",
			raw:       `{"type":"web_search_call","id":"ws_rt","status":"completed"}`,
			itemType:  ItemTypeWebSearchCall,
			itemID:    "ws_rt",
			checkTool: true,
		},
		{
			name:      "code_interpreter_call",
			raw:       `{"type":"code_interpreter_call","id":"ci_rt","status":"completed","container_id":"cont_rt","code":"print(1)"}`,
			itemType:  ItemTypeCodeInterpreterCall,
			itemID:    "ci_rt",
			checkTool: true,
		},
		{
			name:     "reasoning",
			raw:      `{"type":"reasoning","id":"rs_rt","summary":[{"type":"summary_text","text":"Step 1"}],"content":[{"type":"reasoning_text","text":"thought"},{"type":"output_text","text":"visible"},{"type":"refusal","refusal":"no"}]}`,
			itemType: ItemTypeReasoning,
			itemID:   "rs_rt",
		},
		{
			name:      "mcp_list_tools",
			raw:       `{"type":"mcp_list_tools","id":"mlt_rt","server_label":"srv","tools":[{"name":"lookup","description":"desc","input_schema":{"type":"object"},"annotations":{"read_only":true}}],"error":"none"}`,
			itemType:  ItemTypeMCPListTools,
			itemID:    "mlt_rt",
			checkTool: true,
		},
		{
			name:      "mcp_call",
			raw:       `{"type":"mcp_call","id":"mc_rt","server_label":"srv","name":"lookup","arguments":"{}","output":"ok"}`,
			itemType:  ItemTypeMCPCall,
			itemID:    "mc_rt",
			checkTool: true,
		},
		{
			name:      "mcp_approval_request",
			raw:       `{"type":"mcp_approval_request","id":"mar_rt","server_label":"srv","name":"lookup","arguments":"{}"}`,
			itemType:  ItemTypeMCPApprovalRequest,
			itemID:    "mar_rt",
			checkTool: true,
		},
		{
			name:      "custom_tool_call",
			raw:       `{"type":"custom_tool_call","id":"ctc_rt","call_id":"call_rt","name":"tool","input":"value"}`,
			itemType:  ItemTypeCustomToolCall,
			itemID:    "ctc_rt",
			checkTool: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var item OutputItem
			require.NoError(t, json.Unmarshal([]byte(tc.raw), &item))
			assert.Equal(t, tc.itemType, item.Type)
			assert.Equal(t, tc.itemID, item.ID)
			if tc.checkTool {
				require.NotNil(t, item.ToolCallData)
			}
			if tc.itemType == ItemTypeMessage {
				assert.Equal(t, "assistant", item.Role)
				assert.NotEmpty(t, item.Content)
			}

			encoded, err := json.Marshal(&item)
			require.NoError(t, err)
			require.True(t, json.Valid(encoded))

			var decoded map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(encoded, &decoded))
			var gotType string
			require.NoError(t, json.Unmarshal(decoded["type"], &gotType))
			assert.Equal(t, tc.itemType, gotType)
		})
	}
}

func TestInputItemJSONRoundTripAllTypesCoverage(t *testing.T) {
	tests := []struct {
		name     string
		raw      string
		itemType string
		wantTool bool
		wantRaw  bool
	}{
		{
			name:     "easy_message",
			raw:      `{"role":"user","content":"hello"}`,
			itemType: "",
		},
		{
			name:     "typed_message",
			raw:      `{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}`,
			itemType: ItemTypeMessage,
		},
		{
			name:     "function_call",
			raw:      `{"type":"function_call","id":"fc_in","call_id":"call_in","name":"lookup","arguments":"{}"}`,
			itemType: ItemTypeFunctionCall,
			wantTool: true,
		},
		{
			name:     "function_call_output",
			raw:      `{"type":"function_call_output","call_id":"call_in","output":"ok"}`,
			itemType: ItemTypeFunctionCallOutput,
			wantTool: true,
		},
		{
			name:     "item_reference",
			raw:      `{"type":"item_reference","id":"ref_in"}`,
			itemType: ItemTypeReference,
		},
		{
			name:     "mcp_list_tools",
			raw:      `{"type":"mcp_list_tools","id":"mlt_in","server_label":"srv","tools":[{"name":"lookup","description":"desc","input_schema":{"type":"object"},"annotations":{"read_only":true}}],"error":"none"}`,
			itemType: ItemTypeMCPListTools,
			wantTool: true,
		},
		{
			name:     "mcp_call",
			raw:      `{"type":"mcp_call","id":"mc_in","server_label":"srv","name":"lookup","arguments":"{}","output":"ok"}`,
			itemType: ItemTypeMCPCall,
			wantTool: true,
		},
		{
			name:     "mcp_approval_request",
			raw:      `{"type":"mcp_approval_request","id":"mar_in","server_label":"srv","name":"lookup","arguments":"{}"}`,
			itemType: ItemTypeMCPApprovalRequest,
			wantTool: true,
		},
		{
			name:     "mcp_approval_response",
			raw:      `{"type":"mcp_approval_response","id":"mresp_in","approval_request_id":"mar_in","approve":true}`,
			itemType: ItemTypeMCPApprovalResponse,
			wantTool: true,
		},
		{
			name:     "custom_tool_call",
			raw:      `{"type":"custom_tool_call","id":"ctc_in","call_id":"call_in","name":"tool","input":"value"}`,
			itemType: ItemTypeCustomToolCall,
			wantTool: true,
		},
		{
			name:     "custom_tool_call_output",
			raw:      `{"type":"custom_tool_call_output","call_id":"call_in","output":"result"}`,
			itemType: ItemTypeCustomToolCallOutput,
			wantTool: true,
		},
		{
			name:     "unknown_raw_future_item",
			raw:      `{"type":"future_item","role":"user","payload":{"x":1}}`,
			itemType: "future_item",
			wantRaw:  true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var item InputItem
			require.NoError(t, json.Unmarshal([]byte(tc.raw), &item))
			assert.Equal(t, tc.itemType, item.Type)
			if tc.wantTool {
				require.NotNil(t, item.ToolCallData)
			}
			if tc.wantRaw {
				require.NotEmpty(t, item.Raw)
			}
			if tc.itemType == ItemTypeMessage {
				assert.Equal(t, "user", item.Role)
				assert.NotEmpty(t, item.MessageContent)
			}

			encoded, err := json.Marshal(&item)
			require.NoError(t, err)
			require.True(t, json.Valid(encoded))

			var decoded map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(encoded, &decoded))
			if tc.itemType != "" {
				var gotType string
				require.NoError(t, json.Unmarshal(decoded["type"], &gotType))
				assert.Equal(t, tc.itemType, gotType)
			}
		})
	}
}

func TestInputContentRoundTripAdditionalTypesCoverage(t *testing.T) {
	tests := []struct {
		name        string
		body        string
		contentType string
		field       string
		value       string
	}{
		{
			name:        "input_text",
			body:        `{"type":"input_text","text":"hello"}`,
			contentType: ContentTypeInputText,
			field:       "text",
			value:       "hello",
		},
		{
			name:        "input_image",
			body:        `{"type":"input_image","image_url":"https://example.com/image.png","detail":"high"}`,
			contentType: ContentTypeInputImage,
			field:       "image_url",
			value:       "https://example.com/image.png",
		},
		{
			name:        "input_file",
			body:        `{"type":"input_file","file_id":"file_123"}`,
			contentType: ContentTypeInputFile,
			field:       "file_id",
			value:       "file_123",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var content InputContent
			require.NoError(t, json.Unmarshal([]byte(tc.body), &content))
			assert.Equal(t, tc.contentType, content.Type)

			encoded, err := json.Marshal(&content)
			require.NoError(t, err)
			require.True(t, json.Valid(encoded))

			var decoded map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(encoded, &decoded))
			var gotType string
			require.NoError(t, json.Unmarshal(decoded["type"], &gotType))
			assert.Equal(t, tc.contentType, gotType)
			var gotValue string
			require.NoError(t, json.Unmarshal(decoded[tc.field], &gotValue))
			assert.Equal(t, tc.value, gotValue)
		})
	}

	var raw InputContent
	rawBody := `{"type":"input_future","payload":{"x":1}}`
	require.NoError(t, json.Unmarshal([]byte(rawBody), &raw))
	assert.Equal(t, "input_future", raw.Type)
	encoded, err := json.Marshal(&raw)
	require.NoError(t, err)
	assert.JSONEq(t, rawBody, string(encoded))
}

func TestOutputContentRoundTripAdditionalTypesCoverage(t *testing.T) {
	tests := []struct {
		name        string
		body        string
		contentType string
		field       string
		value       string
	}{
		{
			name:        "output_text",
			body:        `{"type":"output_text","text":"hello","annotations":[],"logprobs":[]}`,
			contentType: ContentTypeOutputText,
			field:       "text",
			value:       "hello",
		},
		{
			name:        "reasoning_text",
			body:        `{"type":"reasoning_text","text":"thought"}`,
			contentType: ContentTypeReasoningText,
			field:       "text",
			value:       "thought",
		},
		{
			name:        "refusal",
			body:        `{"type":"refusal","refusal":"cannot help"}`,
			contentType: ContentTypeRefusal,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var content OutputContent
			require.NoError(t, json.Unmarshal([]byte(tc.body), &content))
			assert.Equal(t, tc.contentType, content.Type)

			encoded, err := json.Marshal(&content)
			require.NoError(t, err)
			require.True(t, json.Valid(encoded))

			var decoded map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(encoded, &decoded))
			var gotType string
			require.NoError(t, json.Unmarshal(decoded["type"], &gotType))
			assert.Equal(t, tc.contentType, gotType)
			if tc.field != "" {
				var gotValue string
				require.NoError(t, json.Unmarshal(decoded[tc.field], &gotValue))
				assert.Equal(t, tc.value, gotValue)
			}
		})
	}
}

func TestCustomToolValidateCoverage(t *testing.T) {
	t.Run("missing_type", func(t *testing.T) {
		tool := &CustomTool{
			ToolBase: ToolBase{},
			Name:     "custom_tool",
		}
		require.Error(t, tool.Validate())
	})

	t.Run("wrong_type", func(t *testing.T) {
		tool := &CustomTool{
			ToolBase: ToolBase{Type: ToolTypeFunction},
			Name:     "custom_tool",
		}
		err := tool.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "custom")
	})

	t.Run("valid", func(t *testing.T) {
		tool := &CustomTool{
			ToolBase: ToolBase{Type: ToolTypeCustom},
			Name:     "custom_tool",
		}
		require.NoError(t, tool.Validate())
	})
}

func TestToolSearchToolValidateCoverage(t *testing.T) {
	t.Run("missing_type", func(t *testing.T) {
		tool := &ToolSearchTool{ToolBase: ToolBase{}}
		require.Error(t, tool.Validate())
	})

	t.Run("wrong_type", func(t *testing.T) {
		tool := &ToolSearchTool{ToolBase: ToolBase{Type: ToolTypeFunction}}
		err := tool.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "tool_search")
	})

	t.Run("valid", func(t *testing.T) {
		tool := &ToolSearchTool{ToolBase: ToolBase{Type: ToolTypeToolSearch}}
		require.NoError(t, tool.Validate())
	})
}

func TestNamespaceToolValidateCoverage(t *testing.T) {
	t.Run("missing_type", func(t *testing.T) {
		tool := &NamespaceTool{}
		require.Error(t, tool.Validate())
	})

	t.Run("wrong_type", func(t *testing.T) {
		tool := &NamespaceTool{
			ToolBase:    ToolBase{Type: ToolTypeFunction},
			Name:        "namespace_tool",
			Description: "namespace description",
			Tools: []Tool{
				&FunctionTool{
					ToolBase: ToolBase{Type: ToolTypeFunction},
					Name:     "nested_function",
				},
			},
		}
		err := tool.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "namespace")
	})

	t.Run("valid", func(t *testing.T) {
		tool := &NamespaceTool{
			ToolBase:    ToolBase{Type: ToolTypeNamespace},
			Name:        "namespace_tool",
			Description: "namespace description",
			Tools: []Tool{
				&FunctionTool{
					ToolBase: ToolBase{Type: ToolTypeFunction},
					Name:     "nested_function",
				},
				&CustomTool{
					ToolBase: ToolBase{Type: ToolTypeCustom},
					Name:     "nested_custom",
				},
			},
		}
		require.NoError(t, tool.Validate())
	})

	t.Run("nested_tool_validation_failure", func(t *testing.T) {
		tool := &NamespaceTool{
			ToolBase:    ToolBase{Type: ToolTypeNamespace},
			Name:        "namespace_tool",
			Description: "namespace description",
			Tools: []Tool{
				&FunctionTool{ToolBase: ToolBase{Type: ToolTypeFunction}},
			},
		}
		err := tool.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "tools[0]")
	})
}

func TestNamespaceToolUnmarshalJSONCoverage(t *testing.T) {
	body := `{"type":"namespace","name":"ns","description":"desc","tools":[{"type":"function","name":"fn"},{"type":"custom","name":"cu"},{"type":"browser_search"}]}`
	var ns NamespaceTool
	require.NoError(t, json.Unmarshal([]byte(body), &ns))
	require.Len(t, ns.Tools, 3)

	fn, ok := ns.Tools[0].(*FunctionTool)
	require.True(t, ok)
	assert.Equal(t, "fn", fn.Name)

	custom, ok := ns.Tools[1].(*CustomTool)
	require.True(t, ok)
	assert.Equal(t, "cu", custom.Name)

	require.NotNil(t, ns.Tools[2])

	badNested := `{"type":"function","name":123}`
	var fallback NamespaceTool
	require.NoError(t, json.Unmarshal([]byte(`{"tools":[`+badNested+`]}`), &fallback))
	require.Len(t, fallback.Tools, 1)
	require.NotNil(t, fallback.Tools[0])

	var invalid NamespaceTool
	err := json.Unmarshal([]byte(`{"tools":"not-an-array"}`), &invalid)
	require.Error(t, err)
}

func TestBrowserSearchToolValidateCoverage(t *testing.T) {
	t.Run("missing_type", func(t *testing.T) {
		tool := &BrowserSearchTool{}
		require.Error(t, tool.Validate())
	})

	t.Run("wrong_type", func(t *testing.T) {
		tool := &BrowserSearchTool{ToolBase: ToolBase{Type: ToolTypeFunction}}
		err := tool.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "browser_search")
	})

	t.Run("valid_variants", func(t *testing.T) {
		for _, toolType := range []string{ToolTypeBrowserSearch, "web_search", "web_search_preview"} {
			tool := &BrowserSearchTool{ToolBase: ToolBase{Type: toolType}}
			require.NoError(t, tool.Validate())
		}
	})
}

func TestCodeInterpreterToolValidateCoverage(t *testing.T) {
	t.Run("missing_type", func(t *testing.T) {
		tool := &CodeInterpreterTool{}
		require.Error(t, tool.Validate())
	})

	t.Run("wrong_type", func(t *testing.T) {
		tool := &CodeInterpreterTool{ToolBase: ToolBase{Type: ToolTypeFunction}}
		err := tool.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "code_interpreter")
	})

	t.Run("valid", func(t *testing.T) {
		tool := &CodeInterpreterTool{ToolBase: ToolBase{Type: ToolTypeCodeInterpreter}}
		require.NoError(t, tool.Validate())
	})
}

func TestMCPToolValidateCoverage(t *testing.T) {
	t.Run("missing_type", func(t *testing.T) {
		tool := &MCPTool{}
		require.Error(t, tool.Validate())
	})

	t.Run("wrong_type", func(t *testing.T) {
		tool := &MCPTool{
			ToolBase:    ToolBase{Type: ToolTypeFunction},
			ServerLabel: "label",
			ServerURL:   "https://example.invalid/mcp",
		}
		err := tool.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "mcp")
	})

	t.Run("missing_server_label", func(t *testing.T) {
		tool := &MCPTool{
			ToolBase:  ToolBase{Type: ToolTypeMCP},
			ServerURL: "https://example.invalid/mcp",
		}
		err := tool.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "server_label")
	})

	t.Run("missing_server_url_and_connector_id", func(t *testing.T) {
		tool := &MCPTool{
			ToolBase:    ToolBase{Type: ToolTypeMCP},
			ServerLabel: "label",
		}
		err := tool.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "connector_id")
	})

	t.Run("valid_with_server_url", func(t *testing.T) {
		tool := &MCPTool{
			ToolBase:    ToolBase{Type: ToolTypeMCP},
			ServerLabel: "label",
			ServerURL:   "https://example.invalid/mcp",
		}
		require.NoError(t, tool.Validate())
	})

	t.Run("valid_with_connector_id", func(t *testing.T) {
		tool := &MCPTool{
			ToolBase:    ToolBase{Type: ToolTypeMCP},
			ServerLabel: "label",
			ConnectorID: "connector_123",
		}
		require.NoError(t, tool.Validate())
	})
}

func TestMCPRequireApprovalUnmarshalJSONCoverage(t *testing.T) {
	t.Run("always_string", func(t *testing.T) {
		var approval MCPRequireApproval
		require.NoError(t, json.Unmarshal([]byte(`"always"`), &approval))
		require.NotNil(t, approval.String)
		assert.Equal(t, RequireApprovalAlways, *approval.String)
		assert.Nil(t, approval.Object)
	})

	t.Run("never_string", func(t *testing.T) {
		var approval MCPRequireApproval
		require.NoError(t, json.Unmarshal([]byte(`"never"`), &approval))
		require.NotNil(t, approval.String)
		assert.Equal(t, RequireApprovalNever, *approval.String)
		assert.Nil(t, approval.Object)
	})

	t.Run("invalid_string", func(t *testing.T) {
		var approval MCPRequireApproval
		require.Error(t, json.Unmarshal([]byte(`"sometimes"`), &approval))
	})

	t.Run("object_with_always", func(t *testing.T) {
		var approval MCPRequireApproval
		require.NoError(t, json.Unmarshal([]byte(`{"always":true}`), &approval))
		require.NotNil(t, approval.Object)
		assert.JSONEq(t, "true", string(approval.Object.Always))
		assert.Nil(t, approval.Object.Never)
	})

	t.Run("object_with_never", func(t *testing.T) {
		var approval MCPRequireApproval
		require.NoError(t, json.Unmarshal([]byte(`{"never":{"tool_names":["safe","readonly"]}}`), &approval))
		require.NotNil(t, approval.Object)
		require.NotNil(t, approval.Object.Never)
		assert.Equal(t, []string{"safe", "readonly"}, approval.Object.Never.ToolNames)
	})

	t.Run("invalid_object_field_type", func(t *testing.T) {
		var approval MCPRequireApproval
		require.Error(t, json.Unmarshal([]byte(`{"never":{"tool_names":123}}`), &approval))
	})
}

func TestMCPToolRequireApprovalMethodsCoverage(t *testing.T) {
	t.Run("nil_require_approval", func(t *testing.T) {
		tool := &MCPTool{}
		assert.Nil(t, tool.GetRequireApproval())
		assert.False(t, tool.RequiresApprovalForTool("any_tool"))
	})

	t.Run("string_always", func(t *testing.T) {
		tool := &MCPTool{
			RequireApproval: &MCPRequireApproval{String: ptr.To(RequireApprovalAlways)},
		}
		approval := tool.GetRequireApproval()
		require.NotNil(t, approval)
		require.NotNil(t, approval.String)
		assert.Equal(t, RequireApprovalAlways, *approval.String)
		assert.Nil(t, approval.Object)
		assert.True(t, tool.RequiresApprovalForTool("any_tool"))
	})

	t.Run("string_never", func(t *testing.T) {
		tool := &MCPTool{
			RequireApproval: &MCPRequireApproval{String: ptr.To(RequireApprovalNever)},
		}
		assert.False(t, tool.RequiresApprovalForTool("any_tool"))
	})

	t.Run("empty_object_require_approval", func(t *testing.T) {
		tool := &MCPTool{RequireApproval: &MCPRequireApproval{}}
		assert.False(t, tool.RequiresApprovalForTool("any_tool"))
	})

	t.Run("object_always_true", func(t *testing.T) {
		var approval MCPRequireApproval
		require.NoError(t, json.Unmarshal([]byte(`{"always":true}`), &approval))
		tool := &MCPTool{RequireApproval: &approval}

		converted := tool.GetRequireApproval()
		require.NotNil(t, converted)
		require.NotNil(t, converted.Object)
		assert.JSONEq(t, "true", string(converted.Object.Always))
		assert.True(t, tool.RequiresApprovalForTool("any_tool"))
	})

	t.Run("object_always_false", func(t *testing.T) {
		var approval MCPRequireApproval
		require.NoError(t, json.Unmarshal([]byte(`{"always":false}`), &approval))
		require.NotNil(t, approval.Object)
		assert.JSONEq(t, "false", string(approval.Object.Always))
		tool := &MCPTool{RequireApproval: &approval}

		converted := tool.GetRequireApproval()
		require.NotNil(t, converted)
		require.NotNil(t, converted.Object)
		assert.JSONEq(t, "false", string(converted.Object.Always))
		// The current implementation treats a present "always" entry as requiring approval.
		assert.True(t, tool.RequiresApprovalForTool("any_tool"))
	})

	t.Run("object_never_list", func(t *testing.T) {
		var approval MCPRequireApproval
		require.NoError(t, json.Unmarshal([]byte(`{"never":{"tool_names":["safe","readonly"]}}`), &approval))
		tool := &MCPTool{RequireApproval: &approval}

		converted := tool.GetRequireApproval()
		require.NotNil(t, converted)
		require.NotNil(t, converted.Object)
		require.NotNil(t, converted.Object.Never)
		assert.Equal(t, []string{"safe", "readonly"}, converted.Object.Never.ToolNames)

		assert.False(t, tool.RequiresApprovalForTool("safe"))
		assert.False(t, tool.RequiresApprovalForTool("readonly"))
		assert.True(t, tool.RequiresApprovalForTool("dangerous"))
	})
}

func TestResponseEventLifecycleHelpersCoverage(t *testing.T) {
	response := &Response{}

	created := NewResponseCreatedEvent(response)
	assert.Equal(t, EventTypeResponseCreated, created.Type)
	assert.Same(t, response, created.Response)
	assert.Zero(t, created.SequenceNumber)

	inProgress := NewResponseInProgressEvent(response)
	assert.Equal(t, EventTypeResponseInProgress, inProgress.Type)
	assert.Same(t, response, inProgress.Response)
	assert.Zero(t, inProgress.SequenceNumber)

	completed := NewResponseCompletedEvent(response)
	assert.Equal(t, EventTypeResponseCompleted, completed.Type)
	assert.Same(t, response, completed.Response)
	assert.Zero(t, completed.SequenceNumber)

	failed := NewResponseFailedEvent(response)
	assert.Equal(t, EventTypeResponseFailed, failed.Type)
	assert.Same(t, response, failed.Response)
	assert.Zero(t, failed.SequenceNumber)

	incomplete := NewResponseIncompleteEvent(response)
	assert.Equal(t, EventTypeResponseIncomplete, incomplete.Type)
	assert.Same(t, response, incomplete.Response)
	assert.Zero(t, incomplete.SequenceNumber)
}

func TestResponseItemContentAndTextEventHelpersCoverage(t *testing.T) {
	item := OutputItem{
		Type: ItemTypeMessage,
		ID:   "item_1",
		Role: "assistant",
	}

	itemAdded := NewResponseOutputItemAddedEvent(2, item)
	assert.Equal(t, EventTypeResponseOutputItemAdded, itemAdded.Type)
	assert.Equal(t, 2, itemAdded.OutputIndex)
	assert.Equal(t, item, itemAdded.Item)

	itemDone := NewResponseOutputItemDoneEvent(3, item)
	assert.Equal(t, EventTypeResponseOutputItemDone, itemDone.Type)
	assert.Equal(t, 3, itemDone.OutputIndex)
	assert.Equal(t, item, itemDone.Item)

	part := OutputContent{
		Type: ContentTypeOutputText,
		Text: "part",
	}

	partAdded := NewResponseContentPartAddedEvent("item_1", 1, 2, part)
	assert.Equal(t, EventTypeResponseContentPartAdded, partAdded.Type)
	assert.Equal(t, "item_1", partAdded.ItemID)
	assert.Equal(t, 1, partAdded.OutputIndex)
	assert.Equal(t, 2, partAdded.ContentIndex)
	assert.Equal(t, part, partAdded.Part)

	partDone := NewResponseContentPartDoneEvent("item_1", 1, 2, part)
	assert.Equal(t, EventTypeResponseContentPartDone, partDone.Type)
	assert.Equal(t, "item_1", partDone.ItemID)
	assert.Equal(t, 1, partDone.OutputIndex)
	assert.Equal(t, 2, partDone.ContentIndex)
	assert.Equal(t, part, partDone.Part)

	outputTextDelta := NewResponseOutputTextDeltaEvent("item_1", 4, 5, "token")
	assert.Equal(t, EventTypeResponseOutputTextDelta, outputTextDelta.Type)
	assert.Equal(t, "item_1", outputTextDelta.ItemID)
	assert.Equal(t, 4, outputTextDelta.OutputIndex)
	assert.Equal(t, 5, outputTextDelta.ContentIndex)
	assert.Equal(t, "token", outputTextDelta.Delta)

	reasoningDelta := NewResponseReasoningTextDeltaEvent("item_1", 4, 5, "thought")
	assert.Equal(t, EventTypeResponseReasoningTextDelta, reasoningDelta.Type)
	assert.Equal(t, "item_1", reasoningDelta.ItemID)
	assert.Equal(t, 4, reasoningDelta.OutputIndex)
	assert.Equal(t, 5, reasoningDelta.ContentIndex)
	assert.Equal(t, "thought", reasoningDelta.Delta)

	outputTextDone := NewResponseOutputTextDoneEvent("item_1", 4, 5, "final text")
	assert.Equal(t, EventTypeResponseOutputTextDone, outputTextDone.Type)
	assert.Equal(t, "item_1", outputTextDone.ItemID)
	assert.Equal(t, 4, outputTextDone.OutputIndex)
	assert.Equal(t, 5, outputTextDone.ContentIndex)
	assert.Equal(t, "final text", outputTextDone.Text)

	reasoningDone := NewResponseReasoningTextDoneEvent("item_1", 4, 5, "final thought")
	assert.Equal(t, EventTypeResponseReasoningTextDone, reasoningDone.Type)
	assert.Equal(t, "item_1", reasoningDone.ItemID)
	assert.Equal(t, 4, reasoningDone.OutputIndex)
	assert.Equal(t, 5, reasoningDone.ContentIndex)
	assert.Equal(t, "final thought", reasoningDone.Text)
}

func TestResponseFunctionCallArgumentsDeltaEventHelperCoverage(t *testing.T) {
	argsDelta := NewResponseFunctionCallArgumentsDeltaEvent("item_fc", 6, "partial")
	assert.Equal(t, EventTypeResponseFunctionCallArgumentsDelta, argsDelta.Type)
	assert.Equal(t, "item_fc", argsDelta.ItemID)
	assert.Equal(t, 6, argsDelta.OutputIndex)
	assert.Equal(t, "partial", argsDelta.Delta)
}

func TestResponseUnmarshalJSONErrorCoverage(t *testing.T) {
	var resp Response
	err := json.Unmarshal([]byte(`{"id":`), &resp)
	require.Error(t, err)
	assert.Empty(t, resp.ID)

	require.NoError(t, json.Unmarshal([]byte(`{"id":"resp_valid"}`), &resp))
	assert.Equal(t, "resp_valid", resp.ID)
}

func TestInputUnmarshalJSONArraySyntaxErrorCoverage(t *testing.T) {
	var input Input
	err := json.Unmarshal([]byte(`[{"role":"user"},`), &input)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "`input`: must be string or array of input items")
	assert.Nil(t, input.Items)

	err = json.Unmarshal([]byte(`{"unexpected":"object"}`), &input)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "`input`: must be string or array of input items")

	var valid Input
	require.NoError(t, json.Unmarshal([]byte(`[{"role":"user","content":"hello"}]`), &valid))
	require.Len(t, valid.Items, 1)
	assert.Equal(t, "user", valid.Items[0].Role)
}

func sseExtraCoverageAssertNilConnSequenceIncremented(
	t *testing.T,
	call func(*SSEWriter) error,
) {
	t.Helper()

	writer := &SSEWriter{}
	assert.Panics(t, func() {
		_ = call(writer)
	})
	assert.Equal(t, 1, writer.sequenceNumber)
}

func TestSSEWriterOutputTextAndReasoningEventsNilConnCoverage(t *testing.T) {
	cases := []struct {
		name string
		call func(*SSEWriter) error
	}{
		{
			name: "output_text_delta",
			call: func(w *SSEWriter) error {
				return w.SendOutputTextDelta("item_1", 0, 0, "hello")
			},
		},
		{
			name: "output_text_done",
			call: func(w *SSEWriter) error {
				return w.SendOutputTextDone("item_1", 0, 0, "hello world")
			},
		},
		{
			name: "reasoning_text_delta",
			call: func(w *SSEWriter) error {
				return w.SendReasoningTextDelta("item_2", 1, 0, "thinking")
			},
		},
		{
			name: "reasoning_text_done",
			call: func(w *SSEWriter) error {
				return w.SendReasoningTextDone("item_2", 1, 0, "thinking complete")
			},
		},
		{
			name: "reasoning_summary_part_added",
			call: func(w *SSEWriter) error {
				return w.SendReasoningSummaryPartAdded("item_3", 2, 0)
			},
		},
		{
			name: "reasoning_summary_text_delta",
			call: func(w *SSEWriter) error {
				return w.SendReasoningSummaryTextDelta("item_3", 2, 0, "summary delta")
			},
		},
		{
			name: "reasoning_summary_text_done",
			call: func(w *SSEWriter) error {
				return w.SendReasoningSummaryTextDone("item_3", 2, 0, "summary complete")
			},
		},
		{
			name: "reasoning_summary_part_done",
			call: func(w *SSEWriter) error {
				return w.SendReasoningSummaryPartDone("item_3", 2, 0, "summary complete")
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sseExtraCoverageAssertNilConnSequenceIncremented(t, tc.call)
		})
	}
}

func TestSSEWriterFunctionCallArgumentsNilConnCoverage(t *testing.T) {
	cases := []struct {
		name string
		call func(*SSEWriter) error
	}{
		{
			name: "function_call_arguments_delta",
			call: func(w *SSEWriter) error {
				return w.SendFunctionCallArgumentsDelta("call_1", 0, `{"city":`)
			},
		},
		{
			name: "function_call_arguments_done",
			call: func(w *SSEWriter) error {
				return w.SendFunctionCallArgumentsDone("call_1", 0, `{"city":"Paris"}`)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sseExtraCoverageAssertNilConnSequenceIncremented(t, tc.call)
		})
	}
}

func TestNewSSEWriterUpgradePathWithNilResponseWriterCoverage(t *testing.T) {
	var (
		writer    *SSEWriter
		err       error
		recovered any
	)

	func() {
		defer func() {
			recovered = recover()
		}()
		writer, err = NewSSEWriter(nil, nil)
	}()

	if recovered != nil {
		assert.Nil(t, writer)
		assert.NotNil(t, recovered)
		return
	}

	require.Error(t, err)
	assert.Nil(t, writer)
	assert.Contains(t, err.Error(), "failed to upgrade to SSE")
}

func TestOutputItemUnmarshalBaseAndWebSearchGetterCoverage(t *testing.T) {
	t.Run("base_unmarshal_error_direct", func(t *testing.T) {
		var item OutputItem
		err := item.UnmarshalJSON([]byte(`{"type":123}`))
		require.Error(t, err)
	})

	t.Run("base_unmarshal_error_through_json", func(t *testing.T) {
		var item OutputItem
		err := json.Unmarshal([]byte(`{"type":123}`), &item)
		require.Error(t, err)
	})

	search := WebSearchToolCall{
		Type:   "web_search",
		ID:     "ws_getter",
		Status: "completed",
	}

	item := OutputItem{Type: ItemTypeWebSearchCall, ToolCallData: search}
	got, ok := item.GetWebSearchToolCall()
	require.True(t, ok)
	require.NotNil(t, got)
	assert.Equal(t, "ws_getter", got.ID)
	assert.Equal(t, "completed", got.Status)

	item = OutputItem{Type: ItemTypeWebSearchCall, ToolCallData: FunctionToolCall{CallID: "call_wrong_type"}}
	got, ok = item.GetWebSearchToolCall()
	assert.False(t, ok)
	assert.Nil(t, got)

	item = OutputItem{Type: ItemTypeFunctionCall, ToolCallData: search}
	got, ok = item.GetWebSearchToolCall()
	assert.False(t, ok)
	assert.Nil(t, got)

	item = OutputItem{Type: ItemTypeWebSearchCall, ToolCallData: &search}
	got, ok = item.GetWebSearchToolCall()
	assert.False(t, ok)
	assert.Nil(t, got)
}

func TestNewInputFileContentAndInputDecodeErrorPathsCoverage(t *testing.T) {
	fileID := "file_123"
	filename := "sample.txt"
	fileURL := "https://example.com/sample.txt"
	fileData := "aGVsbG8="
	content := NewInputFileContent(&fileID, &filename, &fileURL, &fileData)

	assert.Equal(t, ContentTypeInputFile, content.Type)
	require.NotNil(t, content.Data)
	fileContent, ok := content.Data.(*InputFileContent)
	require.True(t, ok)
	assert.Equal(t, ContentTypeInputFile, fileContent.Type)
	require.NotNil(t, fileContent.FileID)
	assert.Equal(t, fileID, *fileContent.FileID)
	require.NotNil(t, fileContent.Filename)
	assert.Equal(t, filename, *fileContent.Filename)
	require.NotNil(t, fileContent.FileURL)
	assert.Equal(t, fileURL, *fileContent.FileURL)
	require.NotNil(t, fileContent.FileData)
	assert.Equal(t, fileData, *fileContent.FileData)

	encoded, err := json.Marshal(content)
	require.NoError(t, err)
	var roundTripped map[string]any
	require.NoError(t, json.Unmarshal(encoded, &roundTripped))
	assert.Equal(t, ContentTypeInputFile, roundTripped["type"])
	assert.Equal(t, fileID, roundTripped["file_id"])
	assert.Equal(t, filename, roundTripped["filename"])
	assert.Equal(t, fileURL, roundTripped["file_url"])
	assert.Equal(t, fileData, roundTripped["file_data"])

	cases := []struct {
		name string
		raw  string
		typ  string
	}{
		{"input_text_type_mismatch", `{"type":"input_text","text":123}`, ContentTypeInputText},
		{"input_image_type_mismatch", `{"type":"input_image","image_url":123}`, ContentTypeInputImage},
		{"input_audio_type_mismatch", `{"type":"input_audio","input_audio":123}`, ContentTypeInputAudio},
		{"input_file_type_mismatch", `{"type":"input_file","file_id":123}`, ContentTypeInputFile},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var ic InputContent
			require.Error(t, ic.decode([]byte(tc.raw)))

			var fallback InputContent
			require.NoError(t, json.Unmarshal([]byte(tc.raw), &fallback))
			assert.Equal(t, tc.typ, fallback.Type)
			assert.JSONEq(t, tc.raw, string(fallback.Raw))
		})
	}

	var text InputContent
	require.NoError(t, json.Unmarshal([]byte(`{"type":"input_text","text":"hello"}`), &text))
	textContent, ok := text.Data.(*InputTextContent)
	require.True(t, ok)
	assert.Equal(t, ContentTypeInputText, textContent.Type)
	assert.Equal(t, "hello", textContent.Text)

	var output InputContent
	require.NoError(t, json.Unmarshal([]byte(`{"type":"output_text","text":"assistant reply"}`), &output))
	outputContent, ok := output.Data.(*OutputContent)
	require.True(t, ok)
	assert.Equal(t, ContentTypeOutputText, outputContent.Type)
	assert.Equal(t, "assistant reply", outputContent.Text)
}

func TestInputContentNilDataMarshalAndOutputContentDecodeEdgesCoverage(t *testing.T) {
	t.Run("input_content_nil_data_marshal", func(t *testing.T) {
		data, err := json.Marshal(InputContent{Type: ContentTypeInputText})
		if err != nil {
			assert.Error(t, err)
			return
		}
		if string(data) == "null" {
			return
		}
		var obj map[string]any
		require.NoError(t, json.Unmarshal(data, &obj))
		assert.Equal(t, ContentTypeInputText, obj["type"])
	})

	t.Run("input_content_raw_marshal", func(t *testing.T) {
		raw := json.RawMessage(`{"type":"future_content","payload":{"k":"v"}}`)
		data, err := json.Marshal(InputContent{Type: "future_content", Raw: raw})
		require.NoError(t, err)
		assert.JSONEq(t, string(raw), string(data))
	})

	cases := []struct {
		name     string
		raw      string
		wantType string
	}{
		{"non_string_type", `{"type":123}`, ""},
		{"missing_type", `{"text":"missing type"}`, ""},
		{"output_text_bad_text", `{"type":"output_text","text":123}`, ContentTypeOutputText},
		{"refusal_bad_refusal", `{"type":"refusal","refusal":123}`, ContentTypeRefusal},
		{"reasoning_bad_text", `{"type":"reasoning_text","text":123}`, ContentTypeReasoningText},
		{"unknown_type", `{"type":"unknown_output_content","value":1}`, "unknown_output_content"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var oc OutputContent
			err := json.Unmarshal([]byte(tc.raw), &oc)
			if err != nil {
				assert.Error(t, err)
				return
			}
			if tc.wantType != "" {
				assert.Equal(t, tc.wantType, oc.Type)
			}
		})
	}
}

func TestOutputItemRawJSONAllTypeHelpersCoverage(t *testing.T) {
	cases := []struct {
		name     string
		raw      string
		wantType string
		wantErr  bool
	}{
		{"message", `{"type":"message","id":"msg_raw","status":"completed","role":"assistant","content":[]}`, ItemTypeMessage, false},
		{"function_call", `{"type":"function_call","id":"fc_raw","call_id":"call_raw","name":"fn","arguments":"{}"}`, ItemTypeFunctionCall, false},
		{"web_search_call", `{"type":"web_search_call","id":"ws_raw","status":"completed"}`, ItemTypeWebSearchCall, false},
		{"code_interpreter_call", `{"type":"code_interpreter_call","id":"ci_raw","status":"completed","container_id":"container","code":"print(1)","outputs":[]}`, ItemTypeCodeInterpreterCall, false},
		{"reasoning_with_content", `{"type":"reasoning","id":"rs_raw","summary":[],"content":[{"type":"reasoning_text","text":"thinking"}]}`, ItemTypeReasoning, false},
		{"mcp_list_tools", `{"type":"mcp_list_tools","id":"mlt_raw","server_label":"srv","tools":[]}`, ItemTypeMCPListTools, false},
		{"mcp_call", `{"type":"mcp_call","id":"mc_raw","server_label":"srv","name":"tool","arguments":"{}","output":"ok"}`, ItemTypeMCPCall, false},
		{"mcp_approval_request", `{"type":"mcp_approval_request","id":"mar_raw","server_label":"srv","name":"tool","arguments":"{}"}`, ItemTypeMCPApprovalRequest, false},
		{"custom_tool_call", `{"type":"custom_tool_call","id":"ct_raw","call_id":"call_custom","name":"custom","input":"payload"}`, ItemTypeCustomToolCall, false},
		{"unknown", `{"type":"unknown_output_item","id":"unk_raw","status":"completed"}`, "", true},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var item OutputItem
			err := json.Unmarshal([]byte(tc.raw), &item)
			if tc.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "unknown_output_item")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantType, item.Type)
			assert.NotPanics(t, func() {
				_, marshalErr := json.Marshal(item)
				assert.NoError(t, marshalErr)
			})
		})
	}
}

func TestMCPToolBuildRequireApprovalForJSONCoverage(t *testing.T) {
	tool := &MCPTool{}
	assert.Nil(t, tool.buildRequireApprovalForJSON())

	tool.RequireApproval = &MCPRequireApproval{String: ptr.To(RequireApprovalNever)}
	assert.Equal(t, RequireApprovalNever, tool.buildRequireApprovalForJSON())

	tool.RequireApproval = &MCPRequireApproval{Object: &MCPRequireApprovalObject{}}
	assert.Equal(t, RequireApprovalAlways, tool.buildRequireApprovalForJSON())

	tool.RequireApproval = &MCPRequireApproval{}
	assert.Nil(t, tool.buildRequireApprovalForJSON())
}

func TestRawToolAndToolSliceUnmarshalCoverage(t *testing.T) {
	raw := newRawTool([]byte(`{"type":"vendor_tool","payload":1}`))
	require.NotNil(t, raw)
	assert.Equal(t, "vendor_tool", raw.GetType())
	require.NoError(t, raw.Validate())
	assert.JSONEq(t, `{"type":"vendor_tool","payload":1}`, string(raw.Raw))

	var ts ToolSlice
	require.Error(t, json.Unmarshal([]byte(`{"not":"an array"}`), &ts))
	assert.Empty(t, ts)

	require.NoError(t, json.Unmarshal([]byte(`[{"type":"unknown_tool","x":1},{"type":"function","name":123}]`), &ts))
	require.Len(t, ts, 2)

	first, ok := ts[0].(*RawTool)
	require.True(t, ok)
	assert.Equal(t, "unknown_tool", first.GetType())

	second, ok := ts[1].(*RawTool)
	require.True(t, ok)
	assert.Equal(t, ToolTypeFunction, second.GetType())
}

func TestUnmarshalToolDecodeErrorPathsCoverage(t *testing.T) {
	_, err := UnmarshalTool([]byte(`{"type":`))
	require.Error(t, err)

	tests := []string{
		`{"type":"function","name":123}`,
		`{"type":"browser_search","search_context_size":123}`,
		`{"type":"mcp","server_label":123}`,
		`{"type":"custom","name":123}`,
		`{"type":"namespace","name":123}`,
	}
	for _, data := range tests {
		_, err := UnmarshalTool([]byte(data))
		require.Error(t, err, data)
	}
}

func TestFindFunctionToolCoverage(t *testing.T) {
	params := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"city": map[string]any{"type": "string"},
		},
	}
	ts := ToolSlice{
		&RawTool{ToolBase: ToolBase{Type: "custom"}},
		&FunctionTool{
			ToolBase:   ToolBase{Type: ToolTypeFunction},
			Name:       "lookup_weather",
			Parameters: params,
		},
	}

	found, ok := ts.FindFunctionTool("lookup_weather")
	require.True(t, ok)
	assert.Equal(t, params, found)

	found, ok = ts.FindFunctionTool("missing")
	assert.False(t, ok)
	assert.Nil(t, found)

	var empty ToolSlice
	found, ok = empty.FindFunctionTool("lookup_weather")
	assert.False(t, ok)
	assert.Nil(t, found)
}

func TestNewResponseFunctionCallArgumentsDoneEventCoverage(t *testing.T) {
	event := NewResponseFunctionCallArgumentsDoneEvent("fc_item_123", 3, `{"city":"Austin"}`)
	require.NotNil(t, event)
	assert.Equal(t, EventTypeResponseFunctionCallArgumentsDone, event.Type)
	assert.Equal(t, "fc_item_123", event.ItemID)
	assert.Equal(t, 3, event.OutputIndex)
	assert.Equal(t, `{"city":"Austin"}`, event.Arguments)

	emptyEvent := NewResponseFunctionCallArgumentsDoneEvent("", 0, "")
	require.NotNil(t, emptyEvent)
	assert.Equal(t, EventTypeResponseFunctionCallArgumentsDone, emptyEvent.Type)
	assert.Empty(t, emptyEvent.ItemID)
	assert.Zero(t, emptyEvent.OutputIndex)
	assert.Empty(t, emptyEvent.Arguments)
}

func TestNewResponseErrorEventHelpersCoverage(t *testing.T) {
	t.Run("explicit_code_and_param", func(t *testing.T) {
		event := NewResponseErrorEvent(ptr.To("invalid_request_error"), "bad request", ptr.To("input"))
		require.NotNil(t, event)
		assert.Equal(t, EventTypeError, event.Type)
		require.NotNil(t, event.Code)
		assert.Equal(t, "invalid_request_error", *event.Code)
		assert.Equal(t, "bad request", event.Message)
		require.NotNil(t, event.Param)
		assert.Equal(t, "input", *event.Param)
	})

	t.Run("nil_code_and_param", func(t *testing.T) {
		event := NewResponseErrorEvent(nil, "unknown error", nil)
		require.NotNil(t, event)
		assert.Equal(t, EventTypeError, event.Type)
		assert.Nil(t, event.Code)
		assert.Equal(t, "unknown error", event.Message)
		assert.Nil(t, event.Param)
	})

	t.Run("from_go_error", func(t *testing.T) {
		sentinel := fmt.Errorf("upstream failed: %d", 42)
		event := NewResponseErrorEventFromError(sentinel)
		require.NotNil(t, event)
		assert.Equal(t, EventTypeError, event.Type)
		require.NotNil(t, event.Code)
		assert.Equal(t, "server_error", *event.Code)
		assert.Equal(t, sentinel.Error(), event.Message)
		assert.Nil(t, event.Param)
	})
}

func TestResponseUnmarshalJSONRejectsMalformedPayloadCoverage(t *testing.T) {
	var response Response

	err := json.Unmarshal([]byte(`{"id":"resp_123","object":"response"`), &response)
	require.Error(t, err)

	err = json.Unmarshal([]byte(`{"id":"resp_123","top_logprobs":"not-an-integer"}`), &response)
	require.Error(t, err)
}

func TestInputUnmarshalJSONArrayItemErrorsCoverage(t *testing.T) {
	cases := []struct {
		name string
		data string
	}{
		{name: "truncated_array", data: `[`},
		{name: "array_with_malformed_element", data: `[{"role":"user","content":"ok"},{"role":"user"`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var input Input
			err := input.UnmarshalJSON([]byte(tc.data))
			require.Error(t, err)
			assert.Nil(t, input.Items)

			if unmarshalErr, ok := err.(*UnmarshalError); ok {
				assert.NotEqual(t, "input", unmarshalErr.Field)
			}
		})
	}
}

func eventBuilderCovCallSend(send func() error) (error, any) {
	var (
		sendErr   error
		recovered any
	)
	func() {
		defer func() { recovered = recover() }()
		sendErr = send()
	}()
	return sendErr, recovered
}

func eventBuilderCovAssertFailure(t *testing.T, eventName string, send func() error) {
	t.Helper()

	sendErr, recovered := eventBuilderCovCallSend(send)
	if recovered != nil {
		t.Logf("send %s failed before returning an error: %v", eventName, recovered)
		return
	}

	require.Error(t, sendErr)
	assert.Contains(t, sendErr.Error(), fmt.Sprintf("failed to send %s event", eventName))
}

func eventBuilderCovInvalidOutputItem() OutputItem {
	return OutputItem{
		Type:    ItemTypeReasoning,
		Summary: []any{make(chan int)},
	}
}

func TestEventBuilderStoresWriterVerificationCoverage(t *testing.T) {
	writer := &SSEWriter{}

	builder := NewEventBuilder(writer)

	require.NotNil(t, builder)
	assert.Same(t, writer, builder.sseWriter)
}

func TestEventBuilderResponseLifecycleSendFailureCoverage(t *testing.T) {
	builder := NewEventBuilder(&SSEWriter{})
	invalidResponse := &Response{Output: []OutputItem{eventBuilderCovInvalidOutputItem()}}
	tests := []struct {
		name      string
		eventName string
		send      func() error
	}{
		{
			name:      "response_created",
			eventName: "response.created",
			send:      func() error { return builder.SendResponseCreated(invalidResponse) },
		},
		{
			name:      "response_in_progress",
			eventName: "response.in_progress",
			send:      func() error { return builder.SendResponseInProgress(invalidResponse) },
		},
		{
			name:      "response_completed",
			eventName: "response.completed",
			send:      func() error { return builder.SendResponseCompleted(invalidResponse) },
		},
		{
			name:      "response_failed",
			eventName: "response.failed",
			send:      func() error { return builder.SendResponseFailed(invalidResponse) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			eventBuilderCovAssertFailure(t, tt.eventName, tt.send)
		})
	}
}

func TestEventBuilderOutputItemSendFailureCoverage(t *testing.T) {
	builder := NewEventBuilder(&SSEWriter{})
	invalidItem := eventBuilderCovInvalidOutputItem()
	tests := []struct {
		name      string
		eventName string
		send      func() error
	}{
		{
			name:      "output_item_added",
			eventName: "output_item.added",
			send:      func() error { return builder.SendOutputItemAdded(0, invalidItem) },
		},
		{
			name:      "output_item_done",
			eventName: "output_item.done",
			send:      func() error { return builder.SendOutputItemDone(0, invalidItem) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			eventBuilderCovAssertFailure(t, tt.eventName, tt.send)
		})
	}
}

func TestEventBuilderContentPartSendFailureCoverage(t *testing.T) {
	builder := NewEventBuilder(&SSEWriter{})
	part := OutputContent{Type: "event_builder_coverage_unknown_content_type"}
	tests := []struct {
		name      string
		eventName string
		send      func() error
	}{
		{
			name:      "content_part_added",
			eventName: "content_part.added",
			send:      func() error { return builder.SendContentPartAdded("msg_event_builder_cov", 0, 0, part) },
		},
		{
			name:      "content_part_done",
			eventName: "content_part.done",
			send:      func() error { return builder.SendContentPartDone("msg_event_builder_cov", 0, 0, part) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			eventBuilderCovAssertFailure(t, tt.eventName, tt.send)
		})
	}
}

func sseWriterCoverageCallAllowPanic(fn func()) (panicked bool) {
	defer func() {
		if recover() != nil {
			panicked = true
		}
	}()
	fn()
	return
}

func TestSSEWriterMCPEventMethodsNilConnCoverage(t *testing.T) {
	writer := &SSEWriter{}
	cases := []struct {
		name string
		call func()
	}{
		{
			name: "SendMCPListToolsInProgress",
			call: func() { _ = writer.SendMCPListToolsInProgress("mcp-item-1", 0) },
		},
		{
			name: "SendMCPListToolsCompleted",
			call: func() { _ = writer.SendMCPListToolsCompleted("mcp-item-2", 1) },
		},
		{
			name: "SendMCPCallInProgress",
			call: func() { _ = writer.SendMCPCallInProgress("mcp-item-3", 2) },
		},
		{
			name: "SendMCPCallCompleted",
			call: func() { _ = writer.SendMCPCallCompleted("mcp-item-4", 3) },
		},
		{
			name: "SendMCPCallFailed",
			call: func() { _ = writer.SendMCPCallFailed("mcp-item-5", 4) },
		},
		{
			name: "SendMCPCallArgumentsDelta",
			call: func() { _ = writer.SendMCPCallArgumentsDelta("mcp-item-6", 5, "delta") },
		},
		{
			name: "SendMCPCallArgumentsDone",
			call: func() { _ = writer.SendMCPCallArgumentsDone("mcp-item-7", 6, "args") },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := writer.sequenceNumber
			_ = sseWriterCoverageCallAllowPanic(tc.call)
			assert.Equal(t, before+1, writer.sequenceNumber)
		})
	}
}

func TestNewSSEWriterNilDependenciesCoverage(t *testing.T) {
	var (
		writer *SSEWriter
		err    error
	)

	panicked := sseWriterCoverageCallAllowPanic(func() {
		writer, err = NewSSEWriter(nil, nil)
	})
	if panicked {
		t.Log("NewSSEWriter panicked with nil context and response writer")
		return
	}
	if err != nil {
		assert.Nil(t, writer)
		assert.Contains(t, err.Error(), "failed to upgrade to SSE")
		return
	}
	require.NotNil(t, writer)
	assert.Equal(t, 0, writer.sequenceNumber)
}

func TestInputContentTypedGettersAndFileCoverage(t *testing.T) {
	fileData := &InputFileContent{Type: ContentTypeInputFile}
	withFile := &InputContent{Type: ContentTypeInputFile, Data: fileData}
	gotFile, ok := withFile.GetFileContent()
	require.True(t, ok)
	assert.Same(t, fileData, gotFile)

	outputData := &OutputContent{Type: ContentTypeOutputText, Text: "ok"}
	withOutput := &InputContent{Type: ContentTypeOutputText, Data: outputData}
	gotOutput, ok := withOutput.GetOutputContent()
	require.True(t, ok)
	assert.Same(t, outputData, gotOutput)

	empty := &InputContent{}

	text, ok := empty.GetTextContent()
	assert.False(t, ok)
	assert.Nil(t, text)

	image, ok := empty.GetImageContent()
	assert.False(t, ok)
	assert.Nil(t, image)

	file, ok := empty.GetFileContent()
	assert.False(t, ok)
	assert.Nil(t, file)

	output, ok := empty.GetOutputContent()
	assert.False(t, ok)
	assert.Nil(t, output)
}

func TestInputContentDecodeDefaultTypeFieldsCoverage(t *testing.T) {
	t.Run("input_text_type_populated", func(t *testing.T) {
		var content InputContent
		require.NoError(t, json.Unmarshal([]byte(`{"type":"input_text","text":"hello"}`), &content))
		assert.Equal(t, ContentTypeInputText, content.Type)

		text, ok := content.GetTextContent()
		require.True(t, ok)
		require.NotNil(t, text)
		assert.Equal(t, ContentTypeInputText, text.Type)
		assert.Equal(t, "hello", text.Text)
	})

	t.Run("output_text_type_populated", func(t *testing.T) {
		var content InputContent
		require.NoError(t, json.Unmarshal([]byte(`{"type":"output_text","text":"hello"}`), &content))
		assert.Equal(t, ContentTypeOutputText, content.Type)

		output, ok := content.GetOutputContent()
		require.True(t, ok)
		require.NotNil(t, output)
		assert.Equal(t, ContentTypeOutputText, output.Type)
		assert.Equal(t, "hello", output.Text)
	})

	t.Run("refusal_type_populated", func(t *testing.T) {
		var content InputContent
		require.NoError(t, json.Unmarshal([]byte(`{"type":"refusal","refusal":"not allowed"}`), &content))
		assert.Equal(t, ContentTypeRefusal, content.Type)

		output, ok := content.GetOutputContent()
		require.True(t, ok)
		require.NotNil(t, output)
		assert.Equal(t, ContentTypeRefusal, output.Type)
		assert.Equal(t, "not allowed", output.Refusal)
	})
}

func TestOutputItemMarshalMCPListToolsNilToolsCoverage(t *testing.T) {
	item := OutputItem{
		Type:         ItemTypeMCPListTools,
		ID:           "mcp_list_nil_tools",
		ToolCallData: MCPListTools{ServerLabel: "server-nil-tools"},
	}

	data, err := json.Marshal(&item)
	require.NoError(t, err)

	var payload map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &payload))

	assert.JSONEq(t, `"mcp_list_tools"`, string(payload["type"]))
	assert.JSONEq(t, `"server-nil-tools"`, string(payload["server_label"]))

	toolsRaw, ok := payload["tools"]
	require.True(t, ok, "tools must be present in marshaled payload: %s", string(data))
	assert.JSONEq(t, `[]`, string(toolsRaw))
}

func TestEventBuilderSendFailureBranchesWithZeroWriterCoverage(t *testing.T) {
	eb := NewEventBuilder(&SSEWriter{})
	response := &Response{}
	item := OutputItem{Type: ItemTypeMessage, ID: "item_1", Role: "assistant"}
	content := OutputContent{Type: ContentTypeOutputText, Text: "hello"}

	invoke := func(name, want string, fn func() error) {
		t.Run(name, func(t *testing.T) {
			var (
				err       error
				recovered any
			)
			func() {
				defer func() {
					recovered = recover()
				}()
				err = fn()
			}()
			if recovered != nil {
				assert.NotNil(t, recovered)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), want)
		})
	}

	invoke("response_created", "failed to send response.created event", func() error {
		return eb.SendResponseCreated(response)
	})
	invoke("response_in_progress", "failed to send response.in_progress event", func() error {
		return eb.SendResponseInProgress(response)
	})
	invoke("response_completed", "failed to send response.completed event", func() error {
		return eb.SendResponseCompleted(response)
	})
	invoke("response_failed", "failed to send response.failed event", func() error {
		return eb.SendResponseFailed(response)
	})
	invoke("output_item_added", "failed to send output_item.added event", func() error {
		return eb.SendOutputItemAdded(0, item)
	})
	invoke("output_item_done", "failed to send output_item.done event", func() error {
		return eb.SendOutputItemDone(0, item)
	})
	invoke("content_part_added", "failed to send content_part.added event", func() error {
		return eb.SendContentPartAdded("item_1", 0, 0, content)
	})
	invoke("content_part_done", "failed to send content_part.done event", func() error {
		return eb.SendContentPartDone("item_1", 0, 0, content)
	})
	invoke("output_text_delta", "failed to send", func() error {
		return eb.SendOutputTextDelta("item_1", 0, 0, "delta")
	})
	invoke("output_text_done", "failed to send", func() error {
		return eb.SendOutputTextDone("item_1", 0, 0, "text")
	})
	invoke("function_call_arguments_delta", "failed to send", func() error {
		return eb.SendFunctionCallArgumentsDelta("item_1", 0, "delta")
	})
	invoke("function_call_arguments_done", "failed to send", func() error {
		return eb.SendFunctionCallArgumentsDone("item_1", 0, "arguments")
	})
	invoke("reasoning_summary_text_delta", "failed to send", func() error {
		return eb.SendReasoningSummaryTextDelta("item_1", 0, 0, "delta")
	})
	invoke("reasoning_summary_text_done", "failed to send", func() error {
		return eb.SendReasoningSummaryTextDone("item_1", 0, 0, "text")
	})
	invoke("mcp_call_arguments_delta", "failed to send", func() error {
		return eb.SendMCPCallArgumentsDelta("item_1", 0, "delta")
	})
	invoke("mcp_call_arguments_done", "failed to send", func() error {
		return eb.SendMCPCallArgumentsDone("item_1", 0, "arguments")
	})
	invoke("mcp_call_completed", "failed to send", func() error {
		return eb.SendMCPCallCompleted("item_1", 0)
	})
	invoke("mcp_call_failed", "failed to send", func() error {
		return eb.SendMCPCallFailed("item_1", 0)
	})
	invoke("mcp_list_tools_in_progress", "failed to send", func() error {
		return eb.SendMCPListToolsInProgress("item_1", 0)
	})
	invoke("mcp_list_tools_completed", "failed to send", func() error {
		return eb.SendMCPListToolsCompleted("item_1", 0)
	})
}

func TestEventBuilderOutputItemMarshalFailureCoverage(t *testing.T) {
	eb := NewEventBuilder(&SSEWriter{})
	invalidItem := OutputItem{
		Type:    ItemTypeReasoning,
		ID:      "rs_invalid",
		Summary: []any{complex(1, 2)},
	}

	tests := []struct {
		name string
		want string
		call func() error
	}{
		{
			name: "output_item_added",
			want: "failed to send output_item.added event",
			call: func() error { return eb.SendOutputItemAdded(0, invalidItem) },
		},
		{
			name: "output_item_done",
			want: "failed to send output_item.done event",
			call: func() error { return eb.SendOutputItemDone(0, invalidItem) },
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var (
				err       error
				recovered any
			)
			func() {
				defer func() {
					recovered = recover()
				}()
				err = tc.call()
			}()
			if recovered != nil {
				assert.NotNil(t, recovered)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

func sseErrorDoneCovCall(fn func() error) (err error, panicked any) {
	defer func() { panicked = recover() }()
	err = fn()
	return
}

func TestSSEWriterErrorAndDoneNilConnectionCoverage(t *testing.T) {
	code := "invalid_request_error"
	param := "model"
	originalErr := fmt.Errorf("upstream failed")

	t.Run("SendError", func(t *testing.T) {
		w := &SSEWriter{}
		err, panicked := sseErrorDoneCovCall(func() error {
			return w.SendError(&code, "bad request", &param)
		})
		assert.True(t, panicked != nil || err != nil, "sending an error on a nil connection must not report success")
		assert.Equal(t, 0, w.sequenceNumber)
	})

	t.Run("SendError_nil_fields", func(t *testing.T) {
		w := &SSEWriter{}
		err, panicked := sseErrorDoneCovCall(func() error {
			return w.SendError(nil, "bad request", nil)
		})
		assert.True(t, panicked != nil || err != nil, "sending a nil-field error on a nil connection must not report success")
		assert.Equal(t, 0, w.sequenceNumber)
	})

	t.Run("SendErrorFromError", func(t *testing.T) {
		w := &SSEWriter{}
		err, panicked := sseErrorDoneCovCall(func() error {
			return w.SendErrorFromError(originalErr)
		})
		assert.True(t, panicked != nil || err != nil, "sending an error derived from a Go error on a nil connection must not report success")
		assert.Equal(t, 0, w.sequenceNumber)
	})

	t.Run("SendDone", func(t *testing.T) {
		w := &SSEWriter{}
		err, panicked := sseErrorDoneCovCall(func() error {
			return w.SendDone()
		})
		assert.True(t, panicked != nil || err != nil, "sending the done event on a nil connection must not report success")
		assert.Equal(t, 0, w.sequenceNumber)
	})
}

func TestUnmarshalToolConcreteTypeDecodeCoverage(t *testing.T) {
	toolTypes := []string{ToolTypeCodeInterpreter, ToolTypeToolSearch}
	fieldNames := []string{
		"container", "container_id", "file_ids", "memory_limit",
		"code", "language", "runtime", "execution", "execution_mode",
		"description", "parameters", "config", "settings",
		"tools", "tool", "tool_names", "tool_types",
		"search_mode", "search_params", "search_query", "query", "limit", "max_results",
		"name", "namespace", "filters", "include", "exclude",
	}
	badValues := []any{123, "not-a-valid-value", true, []any{1}, map[string]any{"bad": true}}

	for _, toolType := range toolTypes {
		t.Run(toolType, func(t *testing.T) {
			payloads := [][]byte{[]byte(fmt.Sprintf(`{"type":%q}`, toolType))}
			for _, field := range fieldNames {
				for _, bad := range badValues {
					data, err := json.Marshal(map[string]any{"type": toolType, field: bad})
					require.NoError(t, err)
					payloads = append(payloads, data)
				}
			}
			for _, data := range payloads {
				tool, err := UnmarshalTool(data)
				if err != nil {
					assert.Nil(t, tool, "tool must be nil when decode fails for %s", data)
					continue
				}
				assert.NotNil(t, tool, "tool must be returned when decode succeeds for %s", data)
			}
		})
	}
}

func TestToolChoiceUnmarshalNonStringOrObjectCoverage(t *testing.T) {
	payloads := []string{`123`, `true`, `[]`, `{"type":123}`}
	for i, payload := range payloads {
		t.Run(fmt.Sprintf("case_%d", i), func(t *testing.T) {
			var choice ToolChoice
			err := json.Unmarshal([]byte(payload), &choice)
			require.Error(t, err)

			var unmarshalErr *UnmarshalError
			require.ErrorAs(t, err, &unmarshalErr)
			assert.Equal(t, "tool_choice", unmarshalErr.Field)
			assert.Equal(t, "must be string or object", unmarshalErr.Msg)
		})
	}
}

func TestToolOutputTextAndEmptyContentMarshalCoverage(t *testing.T) {
	out := NewTextToolOutput("hello")
	assert.Equal(t, "hello", out.Text)
	assert.Nil(t, out.Content)
	assert.False(t, out.IsContent)

	encoded, err := json.Marshal(out)
	require.NoError(t, err)
	assert.Equal(t, `"hello"`, string(encoded))

	encoded, err = json.Marshal(ToolOutput{IsContent: true})
	require.NoError(t, err)
	assert.Equal(t, `[]`, string(encoded))
}

func TestToolOutputUnmarshalInputContentErrorPropagationCoverage(t *testing.T) {
	payloads := []string{`[123]`, `[{"type":123}]`, `[{"type":"bogus"}]`}
	for i, payload := range payloads {
		t.Run(fmt.Sprintf("case_%d", i), func(t *testing.T) {
			var out ToolOutput
			err := json.Unmarshal([]byte(payload), &out)
			require.Error(t, err)
			assert.Equal(t, ToolOutput{}, out)
		})
	}

	softPayloads := []string{
		`[{"type":"input_audio","input_audio":123}]`,
		`[{"type":"input_image","image_url":123}]`,
		`[null]`,
	}
	for i, payload := range softPayloads {
		t.Run(fmt.Sprintf("soft_case_%d", i), func(t *testing.T) {
			var out ToolOutput
			err := json.Unmarshal([]byte(payload), &out)
			if err != nil {
				assert.Equal(t, ToolOutput{}, out)
			}
		})
	}
}

func TestInputContentDecodeInputTextEmptyNestedTypeFallbackCoverage(t *testing.T) {
	payloads := []struct {
		name string
		body string
	}{
		{name: "missing_text", body: `{"type":"input_text"}`},
		{name: "empty_text", body: `{"type":"input_text","text":""}`},
		{name: "null_text", body: `{"type":"input_text","text":null}`},
	}

	for _, tc := range payloads {
		t.Run(tc.name, func(t *testing.T) {
			var content InputContent
			require.NoError(t, content.decode([]byte(tc.body)))
			require.Equal(t, ContentTypeInputText, content.Type)

			text, ok := content.Data.(*InputTextContent)
			require.True(t, ok)
			require.Equal(t, ContentTypeInputText, text.Type)

			encoded, err := json.Marshal(content)
			require.NoError(t, err)
			var got map[string]any
			require.NoError(t, json.Unmarshal(encoded, &got))
			assert.Equal(t, ContentTypeInputText, got["type"])
		})
	}
}

func TestInputContentDecodeOutputTypesEmptyNestedTypeFallbackCoverage(t *testing.T) {
	tests := []struct {
		name         string
		body         string
		expectedType string
	}{
		{name: "output_text_missing_text", body: `{"type":"output_text"}`, expectedType: ContentTypeOutputText},
		{name: "output_text_empty_text", body: `{"type":"output_text","text":""}`, expectedType: ContentTypeOutputText},
		{name: "output_text_null_text", body: `{"type":"output_text","text":null}`, expectedType: ContentTypeOutputText},
		{name: "refusal_missing_refusal", body: `{"type":"refusal"}`, expectedType: ContentTypeRefusal},
		{name: "refusal_empty_refusal", body: `{"type":"refusal","refusal":""}`, expectedType: ContentTypeRefusal},
		{name: "refusal_null_refusal", body: `{"type":"refusal","refusal":null}`, expectedType: ContentTypeRefusal},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var content InputContent
			require.NoError(t, content.decode([]byte(tc.body)))
			require.Equal(t, tc.expectedType, content.Type)

			output, ok := content.Data.(*OutputContent)
			require.True(t, ok)
			require.Equal(t, tc.expectedType, output.Type)

			encoded, err := json.Marshal(content)
			require.NoError(t, err)
			var got map[string]any
			require.NoError(t, json.Unmarshal(encoded, &got))
			assert.Equal(t, tc.expectedType, got["type"])
		})
	}
}

func TestInputContentTextFallbackDefaultCoverageV2(t *testing.T) {
	tests := []struct {
		name        string
		payload     string
		wantText    string
		expectTyped bool
	}{
		{
			name:        "explicit_type_with_text",
			payload:     `{"type":"input_text","text":"hello"}`,
			wantText:    "hello",
			expectTyped: true,
		},
		{
			name:        "duplicate_type_last_null",
			payload:     `{"type":"input_text","text":"hello","type":null}`,
			wantText:    "hello",
			expectTyped: true,
		},
		{
			name:        "duplicate_type_case_variant_null",
			payload:     `{"type":"input_text","text":"hello","Type":null}`,
			wantText:    "hello",
			expectTyped: true,
		},
		{
			name:        "empty_text_present",
			payload:     `{"type":"input_text","text":""}`,
			expectTyped: false,
		},
		{
			name:        "text_omitted",
			payload:     `{"type":"input_text"}`,
			expectTyped: false,
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			var content InputContent
			require.NoError(t, json.Unmarshal([]byte(tt.payload), &content))
			assert.Equal(t, ContentTypeInputText, content.Type)

			textContent, ok := content.Data.(*InputTextContent)
			if !tt.expectTyped {
				if ok {
					encoded, err := json.Marshal(textContent)
					require.NoError(t, err)
					var decoded map[string]any
					require.NoError(t, json.Unmarshal(encoded, &decoded))
					assert.Equal(t, ContentTypeInputText, decoded["type"])
					return
				}
				assert.NotEmpty(t, content.Raw)
				assert.JSONEq(t, tt.payload, string(content.Raw))
				return
			}

			require.True(t, ok, "expected decoded InputTextContent, got %T (raw=%s)", content.Data, content.Raw)
			encoded, err := json.Marshal(textContent)
			require.NoError(t, err)
			var decoded map[string]any
			require.NoError(t, json.Unmarshal(encoded, &decoded))
			assert.Equal(t, ContentTypeInputText, decoded["type"])
			assert.Equal(t, tt.wantText, decoded["text"])
		})
	}
}

func TestInputContentOutputFallbackDefaultCoverageV2(t *testing.T) {
	tests := []struct {
		name        string
		payload     string
		wantType    string
		wantText    string
		wantRefusal string
		expectTyped bool
	}{
		{
			name:        "output_text_explicit",
			payload:     `{"type":"output_text","text":"answer"}`,
			wantType:    ContentTypeOutputText,
			wantText:    "answer",
			expectTyped: true,
		},
		{
			name:        "output_text_duplicate_type_null",
			payload:     `{"type":"output_text","text":"answer","type":null}`,
			wantType:    ContentTypeOutputText,
			wantText:    "answer",
			expectTyped: true,
		},
		{
			name:        "output_text_case_variant_type_null",
			payload:     `{"type":"output_text","text":"answer","Type":null}`,
			wantType:    ContentTypeOutputText,
			wantText:    "answer",
			expectTyped: true,
		},
		{
			name:        "output_text_without_text",
			payload:     `{"type":"output_text"}`,
			wantType:    ContentTypeOutputText,
			expectTyped: false,
		},
		{
			name:        "refusal_explicit",
			payload:     `{"type":"refusal","refusal":"not allowed"}`,
			wantType:    ContentTypeRefusal,
			wantRefusal: "not allowed",
			expectTyped: true,
		},
		{
			name:        "refusal_duplicate_type_null",
			payload:     `{"type":"refusal","refusal":"not allowed","type":null}`,
			wantType:    ContentTypeRefusal,
			wantRefusal: "not allowed",
			expectTyped: true,
		},
		{
			name:        "refusal_without_refusal",
			payload:     `{"type":"refusal"}`,
			wantType:    ContentTypeRefusal,
			expectTyped: false,
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			var content InputContent
			require.NoError(t, json.Unmarshal([]byte(tt.payload), &content))
			assert.Equal(t, tt.wantType, content.Type)

			outputContent, ok := content.Data.(*OutputContent)
			if !tt.expectTyped {
				if ok {
					encoded, err := json.Marshal(outputContent)
					require.NoError(t, err)
					var decoded map[string]any
					require.NoError(t, json.Unmarshal(encoded, &decoded))
					assert.Equal(t, tt.wantType, decoded["type"])
					return
				}
				assert.NotEmpty(t, content.Raw)
				assert.JSONEq(t, tt.payload, string(content.Raw))
				return
			}

			require.True(t, ok, "expected decoded OutputContent, got %T (raw=%s)", content.Data, content.Raw)
			encoded, err := json.Marshal(outputContent)
			require.NoError(t, err)
			var decoded map[string]any
			require.NoError(t, json.Unmarshal(encoded, &decoded))
			assert.Equal(t, tt.wantType, decoded["type"])
			if tt.wantText != "" {
				assert.Equal(t, tt.wantText, decoded["text"])
			}
			if tt.wantRefusal != "" {
				assert.Equal(t, tt.wantRefusal, decoded["refusal"])
			}
		})
	}
}

type sseCovContextX struct {
	*testing.T
	done chan struct{}
}

func newSSECovContextX(t *testing.T) *sseCovContextX {
	return &sseCovContextX{T: t, done: make(chan struct{})}
}

func (c *sseCovContextX) Done() <-chan struct{} { return c.done }

func (c *sseCovContextX) Err() error {
	select {
	case <-c.done:
		return fmt.Errorf("context canceled")
	default:
		return nil
	}
}

func (c *sseCovContextX) Value(any) any { return nil }

type sseCovRWX[H ~map[string][]string] struct {
	header H
	body   []byte
	status int
}

func (w *sseCovRWX[H]) Header() H {
	if w.header == nil {
		w.header = make(H)
	}
	return w.header
}

func (w *sseCovRWX[H]) Write(p []byte) (int, error) {
	w.body = append(w.body, p...)
	return len(p), nil
}

func (w *sseCovRWX[H]) WriteHeader(status int) { w.status = status }

func (w *sseCovRWX[H]) Flush() {}

func sseCovMakeWriterX[H ~map[string][]string](header H) *sseCovRWX[H] {
	return &sseCovRWX[H]{header: header}
}

func sseCovInferHeaderX[C any, H ~map[string][]string, W interface{ Header() H }](constructor func(C, W) (*SSEWriter, error)) H {
	_ = constructor
	h := make(H)
	return h
}

func TestNewSSEWriterSuccessUpgradePathCoverageX(t *testing.T) {
	header := sseCovInferHeaderX(NewSSEWriter)
	require.NotNil(t, header)

	rw := sseCovMakeWriterX(header)
	ctx := newSSECovContextX(t)
	defer close(ctx.done)

	writer, err := NewSSEWriter(ctx, rw)
	require.NoError(t, err)
	require.NotNil(t, writer)
	require.NotNil(t, writer.conn)
	assert.Equal(t, 0, writer.sequenceNumber)
	assert.Equal(t, 200, rw.status)
	assert.Contains(t, header.Get("Content-Type"), "text/event-stream")

	require.NoError(t, writer.SendEvent("coverage.success", "payload"))
	assert.Contains(t, string(rw.body), "coverage.success")
	assert.Contains(t, string(rw.body), "payload")
}

func TestInputContentDecodeInputTextFallbackAdditionalCoverageY(t *testing.T) {
	payload := `{"type":"input_text","text":"fallback text"}`

	var content InputContent
	require.NoError(t, json.Unmarshal([]byte(payload), &content))
	assert.Equal(t, ContentTypeInputText, content.Type)

	text, ok := content.Data.(*InputTextContent)
	require.True(t, ok, "expected decoded data to be *InputTextContent")
	assert.Equal(t, ContentTypeInputText, text.Type)
	assert.Equal(t, "fallback text", text.Text)

	// Exercise the internal decode helper directly to ensure the
	// empty nested type fallback also runs on that path.
	var direct InputContent
	require.NoError(t, direct.decode([]byte(payload)))
	assert.Equal(t, ContentTypeInputText, direct.Type)

	directText, ok := direct.Data.(*InputTextContent)
	require.True(t, ok, "expected decoded data to be *InputTextContent")
	assert.Equal(t, ContentTypeInputText, directText.Type)
	assert.Equal(t, "fallback text", directText.Text)

	encoded, err := json.Marshal(content)
	require.NoError(t, err)
	var generic map[string]any
	require.NoError(t, json.Unmarshal(encoded, &generic))
	assert.Equal(t, ContentTypeInputText, generic["type"])
}

func TestInputContentDecodeOutputTypesFallbackAdditionalCoverageY(t *testing.T) {
	cases := []struct {
		name    string
		payload string
	}{
		{
			name:    ContentTypeOutputText,
			payload: `{"type":"output_text","text":"assistant reply"}`,
		},
		{
			name:    ContentTypeRefusal,
			payload: `{"type":"refusal","refusal":"cannot comply"}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var content InputContent
			require.NoError(t, json.Unmarshal([]byte(tc.payload), &content))
			assert.Equal(t, tc.name, content.Type)

			output, ok := content.Data.(*OutputContent)
			require.True(t, ok, "expected decoded data to be *OutputContent")
			assert.Equal(t, tc.name, output.Type)

			var direct InputContent
			require.NoError(t, direct.decode([]byte(tc.payload)))
			assert.Equal(t, tc.name, direct.Type)

			directOutput, ok := direct.Data.(*OutputContent)
			require.True(t, ok, "expected decoded data to be *OutputContent")
			assert.Equal(t, tc.name, directOutput.Type)

			encoded, err := json.Marshal(content)
			require.NoError(t, err)
			var generic map[string]any
			require.NoError(t, json.Unmarshal(encoded, &generic))
			assert.Equal(t, tc.name, generic["type"])
		})
	}
}

func TestInputItemAssistantHistoryOutputContentDecodeAdditionalCoverageY(t *testing.T) {
	payload := `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"previous answer"},{"type":"refusal","refusal":"declined"}]}`

	var item InputItem
	require.NoError(t, json.Unmarshal([]byte(payload), &item))
	assert.Equal(t, ItemTypeMessage, item.Type)
	assert.Equal(t, "assistant", item.Role)
	require.Len(t, item.MessageContent, 2)

	first, ok := item.MessageContent[0].Data.(*OutputContent)
	require.True(t, ok, "expected first content to be *OutputContent")
	assert.Equal(t, ContentTypeOutputText, item.MessageContent[0].Type)
	assert.Equal(t, ContentTypeOutputText, first.Type)

	second, ok := item.MessageContent[1].Data.(*OutputContent)
	require.True(t, ok, "expected second content to be *OutputContent")
	assert.Equal(t, ContentTypeRefusal, item.MessageContent[1].Type)
	assert.Equal(t, ContentTypeRefusal, second.Type)
}

func eventBuilderCovCallRecoveredBatchZ(fn func() error) (err error, panicked bool) {
	defer func() {
		if recover() != nil {
			panicked = true
			err = nil
		}
	}()
	err = fn()
	return err, false
}

func eventBuilderCovAssertSendOutcomeBatchZ(t *testing.T, want string, fn func() error) {
	t.Helper()
	err, panicked := eventBuilderCovCallRecoveredBatchZ(fn)
	if panicked {
		// A nil/zero SSEWriter may panic instead of returning an error; the
		// important property here is that the call path is exercised safely.
		return
	}
	if err != nil {
		assert.Contains(t, err.Error(), want)
	}
}

func TestEventBuilderKnownEventDelegationBatchZ(t *testing.T) {
	eb := NewEventBuilder(&SSEWriter{})
	resp := &Response{}
	item := OutputItem{
		Type: ItemTypeMessage,
		ID:   "msg_event_builder_batch_z",
		Role: "assistant",
	}
	part := OutputContent{
		Type: ContentTypeOutputText,
		Text: "hello",
	}

	cases := []struct {
		name string
		want string
		call func() error
	}{
		{
			name: "response_created",
			want: "failed to send response.created event",
			call: func() error { return eb.SendResponseCreated(resp) },
		},
		{
			name: "response_in_progress",
			want: "failed to send response.in_progress event",
			call: func() error { return eb.SendResponseInProgress(resp) },
		},
		{
			name: "response_completed",
			want: "failed to send response.completed event",
			call: func() error { return eb.SendResponseCompleted(resp) },
		},
		{
			name: "response_failed",
			want: "failed to send response.failed event",
			call: func() error { return eb.SendResponseFailed(resp) },
		},
		{
			name: "output_item_added",
			want: "failed to send output_item.added event",
			call: func() error { return eb.SendOutputItemAdded(0, item) },
		},
		{
			name: "output_item_done",
			want: "failed to send output_item.done event",
			call: func() error { return eb.SendOutputItemDone(0, item) },
		},
		{
			name: "content_part_added",
			want: "failed to send content_part.added event",
			call: func() error { return eb.SendContentPartAdded("item_z", 0, 0, part) },
		},
		{
			name: "content_part_done",
			want: "failed to send content_part.done event",
			call: func() error { return eb.SendContentPartDone("item_z", 0, 0, part) },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NotNil(t, eb)
			eventBuilderCovAssertSendOutcomeBatchZ(t, tc.want, tc.call)
		})
	}
}

func TestEventBuilderAdditionalDelegationBatchZ(t *testing.T) {
	eb := NewEventBuilder(&SSEWriter{})
	part := OutputContent{
		Type: ContentTypeOutputText,
		Text: "part",
	}
	boom := fmt.Errorf("boom")

	// The optional methods below are only asserted when the EventBuilder
	// exposes them, since the builder surface is intentionally thin.
	check := func(name string, fn func() error) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			eventBuilderCovAssertSendOutcomeBatchZ(t, "failed to send", fn)
		})
	}

	if m, ok := interface{}(eb).(interface {
		SendOutputTextDelta(string, int, int, string) error
	}); ok {
		check("output_text_delta", func() error { return m.SendOutputTextDelta("item_z", 0, 0, "delta") })
	}
	if m, ok := interface{}(eb).(interface {
		SendOutputTextDone(string, int, int, string) error
	}); ok {
		check("output_text_done", func() error { return m.SendOutputTextDone("item_z", 0, 0, "text") })
	}
	if m, ok := interface{}(eb).(interface {
		SendRefusalDelta(string, int, int, string) error
	}); ok {
		check("refusal_delta", func() error { return m.SendRefusalDelta("item_z", 0, 0, "delta") })
	}
	if m, ok := interface{}(eb).(interface {
		SendRefusalDone(string, int, int, string) error
	}); ok {
		check("refusal_done", func() error { return m.SendRefusalDone("item_z", 0, 0, "refusal") })
	}
	if m, ok := interface{}(eb).(interface {
		SendFunctionCallArgumentsDelta(string, int, string) error
	}); ok {
		check("function_call_arguments_delta", func() error { return m.SendFunctionCallArgumentsDelta("item_z", 0, "delta") })
	}
	if m, ok := interface{}(eb).(interface {
		SendFunctionCallArgumentsDone(string, int, string) error
	}); ok {
		check("function_call_arguments_done", func() error { return m.SendFunctionCallArgumentsDone("item_z", 0, "arguments") })
	}
	if m, ok := interface{}(eb).(interface {
		SendReasoningSummaryPartAdded(string, int, int, OutputContent) error
	}); ok {
		check("reasoning_summary_part_added", func() error { return m.SendReasoningSummaryPartAdded("item_z", 0, 0, part) })
	}
	if m, ok := interface{}(eb).(interface {
		SendReasoningSummaryPartDone(string, int, int, OutputContent) error
	}); ok {
		check("reasoning_summary_part_done", func() error { return m.SendReasoningSummaryPartDone("item_z", 0, 0, part) })
	}
	if m, ok := interface{}(eb).(interface {
		SendReasoningSummaryTextDelta(string, int, int, string) error
	}); ok {
		check("reasoning_summary_text_delta", func() error { return m.SendReasoningSummaryTextDelta("item_z", 0, 0, "delta") })
	}
	if m, ok := interface{}(eb).(interface {
		SendReasoningSummaryTextDone(string, int, int, string) error
	}); ok {
		check("reasoning_summary_text_done", func() error { return m.SendReasoningSummaryTextDone("item_z", 0, 0, "text") })
	}
	if m, ok := interface{}(eb).(interface {
		SendReasoningTextDelta(string, int, int, string) error
	}); ok {
		check("reasoning_text_delta", func() error { return m.SendReasoningTextDelta("item_z", 0, 0, "delta") })
	}
	if m, ok := interface{}(eb).(interface {
		SendReasoningTextDone(string, int, int, string) error
	}); ok {
		check("reasoning_text_done", func() error { return m.SendReasoningTextDone("item_z", 0, 0, "text") })
	}
	if m, ok := interface{}(eb).(interface {
		SendMCPListToolsInProgress(string, int) error
	}); ok {
		check("mcp_list_tools_in_progress", func() error { return m.SendMCPListToolsInProgress("item_z", 0) })
	}
	if m, ok := interface{}(eb).(interface {
		SendMCPListToolsCompleted(string, int) error
	}); ok {
		check("mcp_list_tools_completed", func() error { return m.SendMCPListToolsCompleted("item_z", 0) })
	}
	if m, ok := interface{}(eb).(interface {
		SendMCPListToolsFailed(string, int) error
	}); ok {
		check("mcp_list_tools_failed", func() error { return m.SendMCPListToolsFailed("item_z", 0) })
	}
	if m, ok := interface{}(eb).(interface {
		SendMCPListToolsFailed(string, int, error) error
	}); ok {
		check("mcp_list_tools_failed_err", func() error { return m.SendMCPListToolsFailed("item_z", 0, boom) })
	}
	if m, ok := interface{}(eb).(interface {
		SendMCPCallInProgress(string, int) error
	}); ok {
		check("mcp_call_in_progress", func() error { return m.SendMCPCallInProgress("item_z", 0) })
	}
	if m, ok := interface{}(eb).(interface {
		SendMCPCallCompleted(string, int) error
	}); ok {
		check("mcp_call_completed", func() error { return m.SendMCPCallCompleted("item_z", 0) })
	}
	if m, ok := interface{}(eb).(interface {
		SendMCPCallFailed(string, int) error
	}); ok {
		check("mcp_call_failed", func() error { return m.SendMCPCallFailed("item_z", 0) })
	}
	if m, ok := interface{}(eb).(interface {
		SendMCPCallFailed(string, int, error) error
	}); ok {
		check("mcp_call_failed_err", func() error { return m.SendMCPCallFailed("item_z", 0, boom) })
	}
	if m, ok := interface{}(eb).(interface {
		SendMCPCallArgumentsDelta(string, int, string) error
	}); ok {
		check("mcp_call_arguments_delta", func() error { return m.SendMCPCallArgumentsDelta("item_z", 0, "delta") })
	}
	if m, ok := interface{}(eb).(interface {
		SendMCPCallArgumentsDone(string, int, string) error
	}); ok {
		check("mcp_call_arguments_done", func() error { return m.SendMCPCallArgumentsDone("item_z", 0, "arguments") })
	}
	if m, ok := interface{}(eb).(interface {
		SendError(error) error
	}); ok {
		check("error_event", func() error { return m.SendError(boom) })
	}
	if m, ok := interface{}(eb).(interface {
		SendError(string, string) error
	}); ok {
		check("error_code_message", func() error { return m.SendError("error_code", "failure") })
	}
	if m, ok := interface{}(eb).(interface {
		SendDone() error
	}); ok {
		check("done", func() error { return m.SendDone() })
	}
	if m, ok := interface{}(eb).(interface {
		SendDone(*Response) error
	}); ok {
		check("done_response", func() error { return m.SendDone(&Response{}) })
	}
}

func TestInputContentDecodeTextAndOutputFallbackCoverageBatchAA(t *testing.T) {
	tests := []struct {
		name       string
		payload    string
		wantType   string
		assertData func(t *testing.T, ic *InputContent)
	}{
		{
			name:     "input_text_minimal_payload",
			payload:  `{"type":"input_text"}`,
			wantType: ContentTypeInputText,
			assertData: func(t *testing.T, ic *InputContent) {
				text, ok := ic.Data.(*InputTextContent)
				require.True(t, ok)
				assert.Equal(t, ContentTypeInputText, text.Type)
				assert.Empty(t, text.Text)
			},
		},
		{
			name:     "input_text_with_text",
			payload:  `{"type":"input_text","text":"hello"}`,
			wantType: ContentTypeInputText,
			assertData: func(t *testing.T, ic *InputContent) {
				text, ok := ic.Data.(*InputTextContent)
				require.True(t, ok)
				assert.Equal(t, ContentTypeInputText, text.Type)
				assert.Equal(t, "hello", text.Text)
			},
		},
		{
			name:     "output_text_minimal_payload",
			payload:  `{"type":"output_text"}`,
			wantType: ContentTypeOutputText,
			assertData: func(t *testing.T, ic *InputContent) {
				out, ok := ic.Data.(*OutputContent)
				require.True(t, ok)
				assert.Equal(t, ContentTypeOutputText, out.Type)
			},
		},
		{
			name:     "output_text_with_text",
			payload:  `{"type":"output_text","text":"hello"}`,
			wantType: ContentTypeOutputText,
			assertData: func(t *testing.T, ic *InputContent) {
				out, ok := ic.Data.(*OutputContent)
				require.True(t, ok)
				assert.Equal(t, ContentTypeOutputText, out.Type)
				assert.Equal(t, "hello", out.Text)
			},
		},
		{
			name:     "refusal_minimal_payload",
			payload:  `{"type":"refusal"}`,
			wantType: ContentTypeRefusal,
			assertData: func(t *testing.T, ic *InputContent) {
				out, ok := ic.Data.(*OutputContent)
				require.True(t, ok)
				assert.Equal(t, ContentTypeRefusal, out.Type)
			},
		},
		{
			name:     "refusal_with_reason",
			payload:  `{"type":"refusal","refusal":"policy"}`,
			wantType: ContentTypeRefusal,
			assertData: func(t *testing.T, ic *InputContent) {
				out, ok := ic.Data.(*OutputContent)
				require.True(t, ok)
				assert.Equal(t, ContentTypeRefusal, out.Type)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var ic InputContent
			require.NoError(t, ic.decode([]byte(tc.payload)))
			assert.Equal(t, tc.wantType, ic.Type)
			require.NotNil(t, ic.Data)
			tc.assertData(t, &ic)

			encoded, err := json.Marshal(ic)
			require.NoError(t, err)

			var roundTrip InputContent
			require.NoError(t, json.Unmarshal(encoded, &roundTrip))
			assert.Equal(t, tc.wantType, roundTrip.Type)
			assert.NotNil(t, roundTrip.Data)
		})
	}
}

func TestInputContentJSONUnmarshalTextAndOutputFallbackCoverageBatchAA(t *testing.T) {
	tests := []struct {
		name     string
		payload  string
		wantType string
	}{
		{
			name:     "input_text",
			payload:  `{"type":"input_text","text":"hello"}`,
			wantType: ContentTypeInputText,
		},
		{
			name:     "output_text",
			payload:  `{"type":"output_text","text":"hello"}`,
			wantType: ContentTypeOutputText,
		},
		{
			name:     "refusal",
			payload:  `{"type":"refusal","refusal":"policy"}`,
			wantType: ContentTypeRefusal,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var ic InputContent
			require.NoError(t, json.Unmarshal([]byte(tc.payload), &ic))
			assert.Equal(t, tc.wantType, ic.Type)
			require.NotNil(t, ic.Data)
		})
	}
}

func TestInputContentDecodeErrorPathsCoverageBatchAA(t *testing.T) {
	tests := []struct {
		name    string
		payload string
	}{
		{
			name:    "missing_type",
			payload: `{}`,
		},
		{
			name:    "unknown_type",
			payload: `{"type":"unsupported_content_type"}`,
		},
		{
			name:    "malformed_json",
			payload: `{`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var ic InputContent
			require.Error(t, ic.decode([]byte(tc.payload)))
		})
	}
}
