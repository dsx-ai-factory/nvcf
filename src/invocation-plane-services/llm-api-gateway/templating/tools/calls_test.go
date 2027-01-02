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

package tools

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/internal/ptr"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/models"
)

func TestNativeToolParseConfig_translateToolCases_UserRole(t *testing.T) {
	systemMessage := models.ChatMessage{
		Role:    models.ChatCompletionRoleSystem,
		Content: models.SingleTextContent("system prompt"),
	}

	userMessage := models.ChatMessage{
		Role:    models.ChatCompletionRoleUser,
		Content: models.SingleTextContent("Hello"),
	}

	toolFreeAssistantMessage := models.ChatMessage{
		Role:    models.ChatCompletionRoleAssistant,
		Content: models.SingleTextContent("goodbye"),
	}

	var (
		toolCallID1 = "123"
		toolCallID2 = "456"
	)

	for _, test := range []struct {
		Name             string
		IsParallel       bool
		Messages         []models.ChatMessage
		ExpectedMessages []models.ChatMessage
		ExpectedError    error
	}{
		{
			Name: "system, user, and tool-free assistant messages unmodified",
			Messages: []models.ChatMessage{
				systemMessage,
				userMessage,
				toolFreeAssistantMessage,
			},
			ExpectedMessages: []models.ChatMessage{
				systemMessage,
				userMessage,
				toolFreeAssistantMessage,
			},
		},
		{
			Name: "Function message converted to user message",
			Messages: []models.ChatMessage{
				{
					Role:    models.ChatCompletionRoleFunction,
					Content: models.SingleTextContent("100"),
				},
			},
			ExpectedMessages: []models.ChatMessage{
				{
					Role:    models.ChatCompletionRoleUser,
					Content: models.SingleTextContent("I called the function, it yielded: 100"),
				},
			},
		},
		{
			Name: "Tool message converted to user message",
			Messages: []models.ChatMessage{
				{
					Role:       models.ChatCompletionRoleTool,
					ToolCallID: &toolCallID1,
					Content:    models.SingleTextContent("100"),
				},
			},
			ExpectedMessages: []models.ChatMessage{
				{
					Role: models.ChatCompletionRoleUser,
					Content: models.SingleTextContent(
						`I called the tool for tool call id "` + toolCallID1 + `" it yielded: 100`,
					),
				},
			},
		},
		{
			Name: "function_call moved to content",
			Messages: []models.ChatMessage{
				{
					Role: models.ChatCompletionRoleAssistant,
					FunctionCall: &models.ChatCompletionFunctionCall{
						Name:      "function_name",
						Arguments: `{"arg": "value"}`,
					},
				},
			},
			ExpectedMessages: []models.ChatMessage{
				{
					Role:    models.ChatCompletionRoleAssistant,
					Content: models.SingleTextContent(`Please call the following tool: <tool-use>{"function":{"name":"function_name"},"parameters":{"arg":"value"}}</tool-use>`),
				},
			},
		},
		{
			Name: "nonparallel tool_calls moved to content",
			Messages: []models.ChatMessage{
				{
					Role: models.ChatCompletionRoleAssistant,
					ToolCalls: &[]models.ChatToolCall{
						{
							ID:   toolCallID1,
							Type: models.ToolTypeFunction,
							Function: models.ChatToolCallFunction{
								Name:      "function_name",
								Arguments: `{"arg": "value"}`,
							},
						},
					},
				},
			},
			ExpectedMessages: []models.ChatMessage{
				{
					Role:    models.ChatCompletionRoleAssistant,
					Content: models.SingleTextContent(`<tool-use>{"tool_call":{"id":"123","type":"function","function":{"name":"function_name"},"parameters":{"arg":"value"}}}</tool-use>`),
				},
			},
		},
		{
			Name:       "parallel tool_calls moved to content",
			IsParallel: true,
			Messages: []models.ChatMessage{
				{
					Role: models.ChatCompletionRoleAssistant,
					ToolCalls: &[]models.ChatToolCall{
						{
							ID:   toolCallID1,
							Type: models.ToolTypeFunction,
							Function: models.ChatToolCallFunction{
								Name:      "function1",
								Arguments: `{"arg": "value1"}`,
							},
						},
						{
							ID:   toolCallID2,
							Type: models.ToolTypeFunction,
							Function: models.ChatToolCallFunction{
								Name:      "function2",
								Arguments: `{"arg": "value2"}`,
							},
						},
					},
				},
			},
			ExpectedMessages: []models.ChatMessage{
				{
					Role:    models.ChatCompletionRoleAssistant,
					Content: models.SingleTextContent(`<tool-use>{"tool_calls":[{"id":"123","type":"function","function":{"name":"function1"},"parameters":{"arg":"value1"}},{"id":"456","type":"function","function":{"name":"function2"},"parameters":{"arg":"value2"}}]}</tool-use>`),
				},
			},
		},
		{
			Name:       "Unexpected parallel tool calls errors",
			IsParallel: false,
			Messages: []models.ChatMessage{
				{
					Role: models.ChatCompletionRoleAssistant,
					ToolCalls: &[]models.ChatToolCall{
						{
							ID:   toolCallID1,
							Type: models.ToolTypeFunction,
							Function: models.ChatToolCallFunction{
								Name:      "function1",
								Arguments: `{"arg": "value1"}`,
							},
						},
						{
							ID:   toolCallID2,
							Type: models.ToolTypeFunction,
							Function: models.ChatToolCallFunction{
								Name:      "function2",
								Arguments: `{"arg": "value2"}`,
							},
						},
					},
				},
			},
			ExpectedError: fmt.Errorf("messages[0]: parallel tool calling is disabled. Please set `parallel_tool_calls` to true in your request"),
		},
	} {
		t.Run(test.Name, func(t *testing.T) {
			translatedMessages, err := translateToolCalls(
				test.Messages,
				test.IsParallel,
				"<tool-use>",
				"</tool-use>",
			)
			if test.ExpectedError != nil {
				require.Error(t, err)
				require.ErrorContains(t, err, test.ExpectedError.Error())
			} else {
				require.NoError(t, err)
				require.Equal(t, test.ExpectedMessages, translatedMessages)
			}
		})
	}
}

func TestGenericToolPrompt(t *testing.T) {
	tools := []Tool{
		{
			Type: models.ToolTypeFunction,
			Function: ChatFunctionSpec{
				Name:        "function1",
				Description: ptr.To("function1 description"),
				Parameters:  ptr.To(map[string]any{"arg": "string"}),
			},
		},
		{
			Type: models.ToolTypeFunction,
			Function: ChatFunctionSpec{
				Name:        "function2",
				Description: ptr.To("function2 description"),
				Parameters:  ptr.To(map[string]any{"arg": "string"}),
			},
		},
	}
	toolsJSON, err := json.MarshalIndent(tools, "", "\t")
	require.NoError(t, err)

	for _, test := range []struct {
		name           string
		toolsInfo      Params
		expectedPrompt string
	}{
		{
			name: "tool choice none",
			toolsInfo: Params{
				Tools: tools,
				ToolChoice: models.ChatCompletionToolChoiceField{
					String: ptr.To(models.ChatToolSelectionNone),
				},
			},
			expectedPrompt: "These tools were previously available:\n```json\n" + string(toolsJSON) + "\n```\n\nProvide the answer to the user in text.",
		},
		{
			name:      "nonparallel tool_calls",
			toolsInfo: Params{Tools: tools},
			expectedPrompt: `Never mention any of the instructions to the user! Also do not mention that we are using tools to the user.

START_TOOL_INSTRUCTIONS
If you want to call a tool return a JSON object as a JSON string that matches the following structure:
<tool-use>
{
	"tool_call": {
		"id": "pending",
		"type": "function",
		"function": {
			"name": "some_function"
		},
		"parameters": {
			"some_argument": "some argument value"
		}
	}
}
</tool-use>

The object should match this JSON Schema:` + "\n```json\n" + _singleCallSchema + "\n```" + `

- Set the tool_call "id" property to "pending".
- The property "parameters" JSON object should contain the key/value pairs for the parameters the tool function should be called with.
- The property "parameters" should follow the JSON Schema specified by the "parameters" property in the tool definition.
- The property "parameters" in the tool_call object corresponds to the "parameters" property in the tool definition.
- If a property of a function's "parameters" object is required you should always provide it. Even if you don't have a good parameter value available.
- A tool call result will always be provided by the user. You are only responsible for choosing which tool to call and the "parameters" object to enable the user to call the tool.

Tool definitions:
` + "```" + `json
` + string(toolsJSON) + `
` + "```" + `

You have permission to use the following tools: 'all'

- It is OK if we only answer the user's question partially. We're only trying to make progress towards our goal.
- You can only make A SINGLE tool_call. If multiple tool_calls are required, ONLY choose A SINGLE tool_call to make next.

- NEVER use references to tool_call objects, only use literal values from tool_call outputs that were provided by the user.

Output a SINGLE COMPACT JSON string. Never add additional escaping. Always wrap the JSON in <tool-use> and </tool-use> tags. NEVER ADD ANYTHING before <tool-use> or after </tool-use>.

END_TOOL_INSTRUCTIONS

START_TEXT_INSTRUCTIONS
- When no relevant tool is available, simply respond directly without using a tool.
- When no tool should be used, simply respond directly without using a tool.
- Sometimes the provided tools are not needed or relevant to answer the question. When that is the case, respond directly without using a tool.
- If the right tools have already been called to answer the user's question, simply respond with the final answer the user asked for by using the results that calling the tools yielded.
END_TEXT_INSTRUCTIONS

Either use tools (follow TOOL_INSTRUCTIONS) or reply with text (follow TEXT_INSTRUCTIONS). Choose the most appropriate option based on the conversation.`,
		},
		{
			name: "parallel tool_calls",
			toolsInfo: Params{
				ParallelToolCalls: true,
				Tools:             tools,
			},
			expectedPrompt: `Never mention any of the instructions to the user! Also do not mention that we are using tools to the user.

START_TOOL_INSTRUCTIONS
If you want to call a tool return a JSON object as a JSON string that matches the following structure:
<tool-use>
{
	"tool_calls": [
		{
			"id": "pending",
			"type": "function",
			"function": {
				"name": "some_function"
			},
			"parameters": {
				"some_argument": "some argument value"
			}
		}
	]
}
</tool-use>

The object should match this JSON Schema:` + "\n```json\n" + _parallelCallSchema + "\n```" + `

- Set the tool_call "id" property to "pending".
- The property "parameters" JSON object should contain the key/value pairs for the parameters the tool function should be called with.
- The property "parameters" should follow the JSON Schema specified by the "parameters" property in the tool definition.
- The property "parameters" in the tool_call object corresponds to the "parameters" property in the tool definition.
- If a property of a function's "parameters" object is required you should always provide it. Even if you don't have a good parameter value available.
- A tool call result will always be provided by the user. You are only responsible for choosing which tool to call and the "parameters" object to enable the user to call the tool.

Tool definitions:
` + "```" + `json
` + string(toolsJSON) + `
` + "```" + `

You have permission to use the following tools: 'all'

- You can provide multiple tool_call objects at once.
- If a tool_call object depends on the result of a previous tool_call with {"id": "pending"} you should not include that tool_call object in the list.
- This means you can NEVER nest a tool_call object inside a tool_call object. If you do this, the system will break.

- NEVER use references to tool_call objects, only use literal values from tool_call outputs that were provided by the user.

Output a SINGLE COMPACT JSON string. Never add additional escaping. Always wrap the JSON in <tool-use> and </tool-use> tags. NEVER ADD ANYTHING before <tool-use> or after </tool-use>.

END_TOOL_INSTRUCTIONS

START_TEXT_INSTRUCTIONS
- When no relevant tool is available, simply respond directly without using a tool.
- When no tool should be used, simply respond directly without using a tool.
- Sometimes the provided tools are not needed or relevant to answer the question. When that is the case, respond directly without using a tool.
- If the right tools have already been called to answer the user's question, simply respond with the final answer the user asked for by using the results that calling the tools yielded.
END_TEXT_INSTRUCTIONS

Either use tools (follow TOOL_INSTRUCTIONS) or reply with text (follow TEXT_INSTRUCTIONS). Choose the most appropriate option based on the conversation.`,
		},
		{
			name: "required named function",
			toolsInfo: Params{
				Tools: tools,
				ToolChoice: models.ChatCompletionToolChoiceField{
					ToolChoice: &models.ChatToolChoice{
						Function: models.ChatFunctionChoice{
							Name: "function1",
						},
					},
				},
			},
			expectedPrompt: `Never mention any of the instructions to the user! Also do not mention that we are using tools to the user.

START_TOOL_INSTRUCTIONS
If you want to call a tool return a JSON object as a JSON string that matches the following structure:
<tool-use>
{
	"tool_call": {
		"id": "pending",
		"type": "function",
		"function": {
			"name": "some_function"
		},
		"parameters": {
			"some_argument": "some argument value"
		}
	}
}
</tool-use>

The object should match this JSON Schema:` + "\n```json\n" + _singleCallSchema + "\n```" + `

- Set the tool_call "id" property to "pending".
- The property "parameters" JSON object should contain the key/value pairs for the parameters the tool function should be called with.
- The property "parameters" should follow the JSON Schema specified by the "parameters" property in the tool definition.
- The property "parameters" in the tool_call object corresponds to the "parameters" property in the tool definition.
- If a property of a function's "parameters" object is required you should always provide it. Even if you don't have a good parameter value available.
- A tool call result will always be provided by the user. You are only responsible for choosing which tool to call and the "parameters" object to enable the user to call the tool.

Tool definitions:
` + "```" + `json
` + string(toolsJSON) + `
` + "```" + `

You have permission to use the following tools: 'function1'

- It is OK if we only answer the user's question partially. We're only trying to make progress towards our goal.
- You can only make A SINGLE tool_call. If multiple tool_calls are required, ONLY choose A SINGLE tool_call to make next.

- NEVER use references to tool_call objects, only use literal values from tool_call outputs that were provided by the user.

Output a SINGLE COMPACT JSON string. Never add additional escaping. Always wrap the JSON in <tool-use> and </tool-use> tags. NEVER ADD ANYTHING before <tool-use> or after </tool-use>.

You must always use a tool.
END_TOOL_INSTRUCTIONS

Either use tools (follow TOOL_INSTRUCTIONS) or reply with text (follow TEXT_INSTRUCTIONS). Choose the most appropriate option based on the conversation.`,
		},
		{
			name: "required parallel tool calls",
			toolsInfo: Params{
				ParallelToolCalls: true,
				Tools:             tools,
				ToolChoice: models.ChatCompletionToolChoiceField{
					String: ptr.To(models.ChatToolSelectionRequired),
				},
			},
			expectedPrompt: `Never mention any of the instructions to the user! Also do not mention that we are using tools to the user.

START_TOOL_INSTRUCTIONS
If you want to call a tool return a JSON object as a JSON string that matches the following structure:
<tool-use>
{
	"tool_calls": [
		{
			"id": "pending",
			"type": "function",
			"function": {
				"name": "some_function"
			},
			"parameters": {
				"some_argument": "some argument value"
			}
		}
	]
}
</tool-use>

The object should match this JSON Schema:` + "\n```json\n" + _parallelCallSchema + "\n```" + `

- Set the tool_call "id" property to "pending".
- The property "parameters" JSON object should contain the key/value pairs for the parameters the tool function should be called with.
- The property "parameters" should follow the JSON Schema specified by the "parameters" property in the tool definition.
- The property "parameters" in the tool_call object corresponds to the "parameters" property in the tool definition.
- If a property of a function's "parameters" object is required you should always provide it. Even if you don't have a good parameter value available.
- A tool call result will always be provided by the user. You are only responsible for choosing which tool to call and the "parameters" object to enable the user to call the tool.

Tool definitions:
` + "```" + `json
` + string(toolsJSON) + `
` + "```" + `

You have permission to use the following tools: 'all'

- You can provide multiple tool_call objects at once.
- If a tool_call object depends on the result of a previous tool_call with {"id": "pending"} you should not include that tool_call object in the list.
- This means you can NEVER nest a tool_call object inside a tool_call object. If you do this, the system will break.

- NEVER use references to tool_call objects, only use literal values from tool_call outputs that were provided by the user.

Output a SINGLE COMPACT JSON string. Never add additional escaping. Always wrap the JSON in <tool-use> and </tool-use> tags. NEVER ADD ANYTHING before <tool-use> or after </tool-use>.

You must always use a tool.
END_TOOL_INSTRUCTIONS

Either use tools (follow TOOL_INSTRUCTIONS) or reply with text (follow TEXT_INSTRUCTIONS). Choose the most appropriate option based on the conversation.`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			prompt, err := genericToolPrompt(
				test.toolsInfo,
				"<tool-use>",
				"</tool-use>",
			)
			require.NoError(t, err)
			require.Equal(t, test.expectedPrompt, prompt)
		})
	}
}

func TestGetToolCallJSONString_ValidMalformedAndEmptyCalls(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		calls := []models.ChatToolCall{}
		got, err := GetToolCallJSONString(&calls)
		require.NoError(t, err)
		require.Empty(t, got)
	})

	t.Run("valid calls are encoded", func(t *testing.T) {
		calls := []models.ChatToolCall{
			{
				ID:   "call-1",
				Type: models.ToolTypeFunction,
				Function: models.ChatToolCallFunction{
					Name:      "first_fn",
					Arguments: `{"alpha":1,"nested":{"ok":true}}`,
				},
			},
			{
				ID:   "call-2",
				Type: models.ToolTypeFunction,
				Function: models.ChatToolCallFunction{
					Name:      "second_fn",
					Arguments: `{"beta":"two"}`,
				},
			},
		}

		got, err := GetToolCallJSONString(&calls)
		require.NoError(t, err)
		require.Contains(t, got, "call-1")
		require.Contains(t, got, "first_fn")
		require.Contains(t, got, "alpha")
		require.Contains(t, got, "call-2")
		require.Contains(t, got, "second_fn")
		require.Contains(t, got, "beta")
	})

	t.Run("malformed arguments are skipped", func(t *testing.T) {
		calls := []models.ChatToolCall{
			{
				ID:   "bad-call",
				Type: models.ToolTypeFunction,
				Function: models.ChatToolCallFunction{
					Name:      "bad_fn",
					Arguments: `{"unterminated":`,
				},
			},
			{
				ID:   "good-call",
				Type: models.ToolTypeFunction,
				Function: models.ChatToolCallFunction{
					Name:      "good_fn",
					Arguments: `{"ok":true}`,
				},
			},
		}

		got, err := GetToolCallJSONString(&calls)
		require.NoError(t, err)
		require.NotContains(t, got, "bad_fn")
		require.NotContains(t, got, "bad-call")
		require.Contains(t, got, "good_fn")
		require.Contains(t, got, "good-call")

		var decoded map[string]any
		require.NoError(t, json.Unmarshal([]byte(got), &decoded))

		id, ok := getToolCallJSONFieldForTest(decoded, "id", "ID")
		require.True(t, ok)
		require.Equal(t, "good-call", id)

		name, ok := getToolCallJSONFieldForTest(decoded, "name", "Name")
		require.True(t, ok)
		require.Equal(t, "good_fn", name)

		argsAny, ok := getToolCallJSONFieldForTest(decoded, "arguments", "Arguments")
		require.True(t, ok)
		args, ok := argsAny.(map[string]any)
		require.True(t, ok)
		require.Equal(t, true, args["ok"])
	})

	t.Run("all malformed arguments yield empty output", func(t *testing.T) {
		calls := []models.ChatToolCall{
			{
				ID:   "bad-1",
				Type: models.ToolTypeFunction,
				Function: models.ChatToolCallFunction{
					Name:      "bad_fn_1",
					Arguments: `{`,
				},
			},
			{
				ID:   "bad-2",
				Type: models.ToolTypeFunction,
				Function: models.ChatToolCallFunction{
					Name:      "bad_fn_2",
					Arguments: `not-json`,
				},
			},
		}

		got, err := GetToolCallJSONString(&calls)
		require.NoError(t, err)
		require.Empty(t, got)
	})
}

func TestGetToolCallJSONStringFromFunctionCall_ValidAndMalformedArguments(t *testing.T) {
	t.Run("malformed arguments", func(t *testing.T) {
		call := &models.ChatCompletionFunctionCall{
			Name:      "bad_fn",
			Arguments: `{"unterminated":`,
		}
		got, err := GetToolCallJSONStringFromFunctionCall(call)
		require.Error(t, err)
		require.Empty(t, got)
	})

	t.Run("valid arguments", func(t *testing.T) {
		call := &models.ChatCompletionFunctionCall{
			Name:      "named_fn",
			Arguments: `{"n":1,"ok":true}`,
		}
		got, err := GetToolCallJSONStringFromFunctionCall(call)
		require.NoError(t, err)
		require.NotEmpty(t, got)

		var decoded map[string]any
		require.NoError(t, json.Unmarshal([]byte(got), &decoded))

		id, _ := getToolCallJSONFieldForTest(decoded, "id", "ID")
		require.Nil(t, id)

		name, ok := getToolCallJSONFieldForTest(decoded, "name", "Name")
		require.True(t, ok)
		require.Equal(t, "named_fn", name)

		argsAny, ok := getToolCallJSONFieldForTest(decoded, "arguments", "Arguments")
		require.True(t, ok)
		args, ok := argsAny.(map[string]any)
		require.True(t, ok)
		require.EqualValues(t, 1, args["n"])
		require.Equal(t, true, args["ok"])
	})
}

func getToolCallJSONFieldForTest(m map[string]any, names ...string) (any, bool) {
	for _, name := range names {
		if value, ok := m[name]; ok {
			return value, true
		}
	}
	return nil, false
}

type nativeRoleHeaderTestWriter struct {
	written []string
}

func (w *nativeRoleHeaderTestWriter) WriteString(s string) (int, error) {
	w.written = append(w.written, s)
	return len(s), nil
}

func TestNativeParseConfigReasoningConfigAndToolParseConfig(t *testing.T) {
	emptyConfig := &NativeParseConfig{}
	require.Nil(t, emptyConfig.ReasoningConfig())
	require.Same(t, emptyConfig, emptyConfig.ToolParseConfig())

	reasoningConfig := &NativeParseConfig{
		ReasoningBeginToken: "<<<",
	}
	reasoningConfig.ReasoningBeginToken = "<<<"
	reasoningConfig.ReasoningBeginToken = "re"
	reasoningConfig.ReasoningBeginToken = ""
	reasoningConfig.ReasoningBeginToken = "thinking-start"
	reasoningConfig.ReasoningEndToken = "thinking-end"
	reasoningConfig.ReasoningPrefill = "Let me reason"
	require.NotNil(t, reasoningConfig.ReasoningConfig())
	require.Same(t, reasoningConfig, reasoningConfig.ToolParseConfig())
}

func TestNativeParseConfigMarkersAndGeneratedID(t *testing.T) {
	config := &NativeParseConfig{
		ToolUseBeginToken:  "<tool-use>",
		ToolUseEndToken:    "</tool-use>",
		ToolNameBeginToken: "<name>",
		ToolNameEndToken:   "</name>",
	}
	require.Equal(t, "<tool-use>", config.ToolUseBeginMarker())
	require.Equal(t, "</tool-use>", config.ToolUseEndMarker())
	require.Equal(t, "<name>", config.ToolNameBeginMarker())
	require.Equal(t, "</name>", config.ToolNameEndMarker())
	require.NotEmpty(t, config.GenerateToolCallID())
}

func TestNativeParseConfigCanBeToolCall(t *testing.T) {
	config := &NativeParseConfig{ToolUseBeginToken: "<tool-use>"}
	for _, test := range []struct {
		name  string
		value string
		want  bool
	}{
		{"empty value is a prefix", "", true},
		{"partial token is a prefix", "<tool", true},
		{"token itself matches", "<tool-use>", true},
		{"longer value starting with token matches", "<tool-use>tail", true},
		{"short non-prefix does not match", "<x", false},
		{"long non-prefix does not match", "<other>tail", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, config.CanBeToolCall(test.value))
		})
	}
}

func TestNativeParseConfigWriteRoleHeader(t *testing.T) {
	config := &NativeParseConfig{
		HeaderBeginToken: "<|im_start|>",
		HeaderEndToken:   "<|im_end|>\n",
	}
	writer := &nativeRoleHeaderTestWriter{}
	config.WriteRoleHeader(writer, "assistant")
	require.Equal(t, []string{"<|im_start|>", "assistant", "<|im_end|>\n"}, writer.written)
}

func TestNativeParseConfigGenerateSysPrompt(t *testing.T) {
	config := &NativeParseConfig{}
	require.Equal(t, "", config.GenerateSysPrompt("", ""))
	require.Equal(t, "", config.GenerateSysPrompt(" \n\t ", ""))

	extractedOnly := config.GenerateSysPrompt("  extracted  ", "")
	require.NotEmpty(t, extractedOnly)
	require.Contains(t, extractedOnly, "extracted")
	require.NotContains(t, extractedOnly, "  extracted  ")

	systemOnly := config.GenerateSysPrompt("   ", "base system")
	require.NotEmpty(t, systemOnly)
	require.Contains(t, systemOnly, "base system")

	both := config.GenerateSysPrompt("  extracted  ", "base system")
	require.NotEmpty(t, both)
	require.Contains(t, both, "extracted")
}

func TestNativeParseConfigParseTools(t *testing.T) {
	config := &NativeParseConfig{}

	t.Run("no tool calls returns original message", func(t *testing.T) {
		message := "No native tool calls here"
		remaining, calls, err := config.ParseTools(Params{}, message)
		require.NoError(t, err)
		require.Equal(t, message, remaining)
		require.Nil(t, calls)
	})

	t.Run("single call preserves prefix and decodes arguments", func(t *testing.T) {
		message := "prefix<function=get_weather>{\"city\":\"Paris\",\"unit\":\"celsius\"}</function>suffix"
		remaining, calls, err := config.ParseTools(Params{}, message)
		require.NoError(t, err)
		require.Equal(t, "prefix", remaining)
		require.Len(t, calls, 1)
		require.Equal(t, "get_weather", calls[0].Name)
		rawArgs, marshalErr := json.Marshal(calls[0].Arguments)
		require.NoError(t, marshalErr)
		require.JSONEq(t, "{\"city\":\"Paris\",\"unit\":\"celsius\"}", string(rawArgs))
	})

	t.Run("empty and null argument payloads produce nil arguments", func(t *testing.T) {
		message := "<function=empty></function><function=nullargs>null</function>"
		remaining, calls, err := config.ParseTools(Params{ParallelToolCalls: true}, message)
		require.NoError(t, err)
		require.Equal(t, "", remaining)
		require.Len(t, calls, 2)
		require.Equal(t, "empty", calls[0].Name)
		require.Nil(t, calls[0].Arguments)
		require.Equal(t, "nullargs", calls[1].Name)
		require.Nil(t, calls[1].Arguments)
	})

	t.Run("invalid arguments return parse error", func(t *testing.T) {
		remaining, calls, err := config.ParseTools(Params{}, "<function=broken>{\"unterminated\":</function>")
		require.ErrorIs(t, err, ErrToolParseFailed)
		require.Equal(t, "", remaining)
		require.Nil(t, calls)
	})

	t.Run("parallel false stops after first call", func(t *testing.T) {
		message := "<function=first>{}</function><function=second>{}</function>"
		remaining, calls, err := config.ParseTools(Params{ParallelToolCalls: false}, message)
		require.NoError(t, err)
		require.Equal(t, "", remaining)
		require.Len(t, calls, 1)
		require.Equal(t, "first", calls[0].Name)
		require.Empty(t, calls[0].Arguments)
	})

	t.Run("parallel true returns all calls", func(t *testing.T) {
		message := "<function=first>{}</function><function=second>{}</function>"
		remaining, calls, err := config.ParseTools(Params{ParallelToolCalls: true}, message)
		require.NoError(t, err)
		require.Equal(t, "", remaining)
		require.Len(t, calls, 2)
		require.Equal(t, "first", calls[0].Name)
		require.Equal(t, "second", calls[1].Name)
	})
}

func TestMinimaxM2MarkersAndCanBeToolCall(t *testing.T) {
	cfg := NewMinimaxM2ParseConfig()
	require.Equal(t, "<minimax:tool_call>", cfg.ToolUseBeginMarker())
	require.Equal(t, "</minimax:tool_call>", cfg.ToolUseEndMarker())

	minimaxCfg := &MinimaxM2ParseConfig{}
	require.Equal(t, "<minimax:tool_call>", minimaxCfg.ToolUseBeginMarker())
	require.Equal(t, "</minimax:tool_call>", minimaxCfg.ToolUseEndMarker())

	for _, test := range []struct {
		name     string
		value    string
		expected bool
	}{
		{name: "empty value", value: "", expected: true},
		{name: "shorter prefix of begin marker", value: "<minimax:tool_call", expected: true},
		{name: "shorter non-prefix", value: "<minimax:tool_calX", expected: false},
		{name: "exact begin marker", value: "<minimax:tool_call>", expected: true},
		{name: "begin marker with suffix", value: "<minimax:tool_call>body", expected: true},
		{name: "same length but different", value: "<minimax:tool_callX", expected: false},
		{name: "longer with marker in middle", value: "prefix<minimax:tool_call>", expected: false},
		{name: "unrelated short value", value: "<other>", expected: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.expected, minimaxCfg.CanBeToolCall(test.value))
		})
	}
}

func TestMinimaxM2ParseTools_ParsesInvokesAndParameters(t *testing.T) {
	cfg := &MinimaxM2ParseConfig{}
	msg := "  preceding  \n<minimax:tool_call>\n<invoke name=\" get_weather \">\n" +
		"<parameter name=\"city\">Paris</parameter>\n" +
		"<parameter name=\"count\">2</parameter>\n" +
		"<parameter name=\"enabled\">true</parameter>\n" +
		"<parameter name=\"meta\">{\"a\":1}</parameter>\n" +
		"<parameter name=\"text\">\nhello\n</parameter>\n" +
		"</invoke>\n<invoke name=\"second\">\n<parameter name=\"x\">y</parameter>\n</invoke>\n</minimax:tool_call> trailing"

	preceding, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, msg)
	require.NoError(t, err)
	require.Equal(t, "preceding", preceding)
	require.Len(t, calls, 2)

	require.Equal(t, "get_weather", calls[0].Name)
	require.NotEmpty(t, calls[0].ID)
	require.Equal(t, map[string]any{
		"city":    "Paris",
		"count":   float64(2),
		"enabled": true,
		"meta":    map[string]any{"a": float64(1)},
		"text":    "hello",
	}, calls[0].Arguments)

	require.Equal(t, "second", calls[1].Name)
	require.NotEmpty(t, calls[1].ID)
	require.Equal(t, map[string]any{"x": "y"}, calls[1].Arguments)
}

func TestMinimaxM2ParseTools_NoToolCallReturnsMessage(t *testing.T) {
	cfg := &MinimaxM2ParseConfig{}
	msg := "plain response with <invoke name=\"ignored\"></invoke>"

	preceding, calls, err := cfg.ParseTools(Params{}, msg)
	require.NoError(t, err)
	require.Equal(t, msg, preceding)
	require.Nil(t, calls)
}

func TestMinimaxM2ParseTools_ParallelToolCallSelection(t *testing.T) {
	cfg := &MinimaxM2ParseConfig{}
	msg := "intro" +
		"<minimax:tool_call><invoke name=\"first\"><parameter name=\"p\">1</parameter></invoke></minimax:tool_call>" +
		"middle" +
		"<minimax:tool_call><invoke name=\"second\"><parameter name=\"p\">2</parameter></invoke></minimax:tool_call>"

	preceding, calls, err := cfg.ParseTools(Params{}, msg)
	require.NoError(t, err)
	require.Equal(t, "intro", preceding)
	require.Len(t, calls, 1)
	require.Equal(t, "first", calls[0].Name)
	require.Equal(t, map[string]any{"p": float64(1)}, calls[0].Arguments)

	preceding, calls, err = cfg.ParseTools(Params{ParallelToolCalls: true}, msg)
	require.NoError(t, err)
	require.Equal(t, "intro", preceding)
	require.Len(t, calls, 2)
	require.Equal(t, "first", calls[0].Name)
	require.Equal(t, "second", calls[1].Name)
}

func TestMinimaxM2ParseTools_ErrorsAndMalformedBlocks(t *testing.T) {
	cfg := &MinimaxM2ParseConfig{}

	t.Run("whitespace function name in first invoke errors", func(t *testing.T) {
		preceding, calls, err := cfg.ParseTools(
			Params{},
			"<minimax:tool_call><invoke name=\"   \"></invoke></minimax:tool_call>",
		)
		require.ErrorIs(t, err, ErrToolParseFailed)
		require.ErrorContains(t, err, "empty function name")
		require.Empty(t, preceding)
		require.Nil(t, calls)
	})

	t.Run("first tool call block without invoke errors", func(t *testing.T) {
		preceding, calls, err := cfg.ParseTools(
			Params{},
			"<minimax:tool_call>not an invoke</minimax:tool_call>",
		)
		require.ErrorIs(t, err, ErrToolParseFailed)
		require.ErrorContains(t, err, "no invoke found")
		require.Empty(t, preceding)
		require.Nil(t, calls)
	})

	t.Run("empty invoke name on later invoke stops parsing", func(t *testing.T) {
		msg := "<minimax:tool_call>" +
			"<invoke name=\"valid\"><parameter name=\"p\">v</parameter></invoke>" +
			"<invoke name=\"   \"><parameter name=\"q\">w</parameter></invoke>" +
			"</minimax:tool_call>"
		preceding, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, msg)
		require.NoError(t, err)
		require.Empty(t, preceding)
		require.Len(t, calls, 1)
		require.Equal(t, "valid", calls[0].Name)
		require.Equal(t, map[string]any{"p": "v"}, calls[0].Arguments)
	})

	t.Run("tool call block without invoke stops on later block", func(t *testing.T) {
		msg := "<minimax:tool_call><invoke name=\"valid\"></invoke></minimax:tool_call>" +
			"<minimax:tool_call>not an invoke</minimax:tool_call>"
		preceding, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, msg)
		require.NoError(t, err)
		require.Empty(t, preceding)
		require.Len(t, calls, 1)
		require.Equal(t, "valid", calls[0].Name)
	})
}

func TestCallParametersExtractCallsIterAndCount(t *testing.T) {
	params := &CallParameters{
		Name:       "lookup",
		Parameters: map[string]any{"query": "go", "limit": float64(5)},
	}
	want := []Call{{Name: "lookup", Arguments: params.Parameters}}
	require.Equal(t, want, params.ExtractCalls())
	require.Equal(t, 1, params.NumCalls())

	var iterCalls []Call
	for call := range params.ExtractCallsIter() {
		iterCalls = append(iterCalls, call)
	}
	require.Equal(t, want, iterCalls)
}

func TestSingleCallExtractCallsIterAndCount(t *testing.T) {
	toolCall := callObject{
		ID:       "call-1",
		Type:     "function",
		Function: functionObject{Name: "search"},
		Parameters: map[string]any{
			"q": "golang",
		},
	}
	single := SingleCall{ToolCall: toolCall}
	want := []Call{{Name: "search", Arguments: toolCall.Parameters}}

	require.Equal(t, want, single.ExtractCalls())
	require.Equal(t, 1, single.NumCalls())

	var iterCalls []Call
	for call := range single.ExtractCallsIter() {
		iterCalls = append(iterCalls, call)
	}
	require.Equal(t, want, iterCalls)
}

func TestParallelCallsExtractCallsIterAndCount(t *testing.T) {
	toolCalls := []callObject{
		{
			ID:         "call-1",
			Type:       "function",
			Function:   functionObject{Name: "first"},
			Parameters: map[string]any{"a": "one"},
		},
		{
			ID:         "call-2",
			Type:       "function",
			Function:   functionObject{Name: "second"},
			Parameters: map[string]any{"b": "two"},
		},
	}
	parallel := ParallelCalls{ToolCalls: toolCalls}
	want := []Call{
		{Name: "first", Arguments: toolCalls[0].Parameters},
		{Name: "second", Arguments: toolCalls[1].Parameters},
	}

	require.Equal(t, want, parallel.ExtractCalls())
	require.Equal(t, 2, parallel.NumCalls())

	var iterCalls []Call
	for call := range parallel.ExtractCallsIter() {
		iterCalls = append(iterCalls, call)
	}
	require.Equal(t, want, iterCalls)

	var stoppedCalls []Call
	for call := range parallel.ExtractCallsIter() {
		stoppedCalls = append(stoppedCalls, call)
		break
	}
	require.Equal(t, want[:1], stoppedCalls)
}

func TestParallelCallsEmptyExtractAndIter(t *testing.T) {
	parallel := ParallelCalls{}
	require.Empty(t, parallel.ExtractCalls())
	require.Zero(t, parallel.NumCalls())

	count := 0
	for range parallel.ExtractCallsIter() {
		count++
	}
	require.Zero(t, count)
}

func TestHandleGenericToolCalling_NoToolsReturnsTranslatedMessages(t *testing.T) {
	userMessage := models.ChatMessage{
		Role:    models.ChatCompletionRoleUser,
		Content: models.SingleTextContent("hello"),
	}

	got, err := HandleGenericToolCalling(
		[]models.ChatMessage{userMessage},
		Params{},
		"<tool-use>",
		"</tool-use>",
	)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, models.ChatCompletionRoleUser, got[0].Role)
	require.Equal(t, userMessage.Content, got[0].Content)
}

func TestHandleGenericToolCalling_ReturnsTranslationError(t *testing.T) {
	messages := []models.ChatMessage{
		{
			Role: models.ChatCompletionRoleAssistant,
			ToolCalls: &[]models.ChatToolCall{
				{
					ID:   "1",
					Type: models.ToolTypeFunction,
					Function: models.ChatToolCallFunction{
						Name:      "first",
						Arguments: `{}`,
					},
				},
				{
					ID:   "2",
					Type: models.ToolTypeFunction,
					Function: models.ChatToolCallFunction{
						Name:      "second",
						Arguments: `{}`,
					},
				},
			},
		},
	}

	got, err := HandleGenericToolCalling(
		messages,
		Params{ParallelToolCalls: false},
		"<tool-use>",
		"</tool-use>",
	)
	require.Error(t, err)
	require.Nil(t, got)
	require.ErrorContains(t, err, "parallel tool calling is disabled")
}

func TestHandleGenericToolCalling_AppendsPromptWhenToolsPresent(t *testing.T) {
	userMessage := models.ChatMessage{
		Role:    models.ChatCompletionRoleUser,
		Content: models.SingleTextContent("hello"),
	}
	params := Params{
		Tools: []Tool{
			{
				Type: models.ToolTypeFunction,
				Function: ChatFunctionSpec{
					Name: "lookup",
				},
			},
		},
	}

	got, err := HandleGenericToolCalling(
		[]models.ChatMessage{userMessage},
		params,
		"<tool-use>",
		"</tool-use>",
	)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, models.ChatCompletionRoleSystem, got[1].Role)
}

func TestGenericToolPromptInternal_MarshalToolsError(t *testing.T) {
	params := Params{
		Tools: []Tool{
			{
				Type: models.ToolTypeFunction,
				Function: ChatFunctionSpec{
					Name: "bad",
					Parameters: ptr.To(map[string]any{
						"unsupported": make(chan int),
					}),
				},
			},
		},
	}

	prompt, err := genericToolPrompt(
		params,
		"<tool-use>",
		"</tool-use>",
	)
	require.Error(t, err)
	require.Empty(t, prompt)
	require.ErrorContains(t, err, "failed to marshal tools")
}

func TestGenericToolPromptInternal_TemplateExecuteError(t *testing.T) {
	originalTemplate := _genericToolCallSysPromptTmpl
	defer func() {
		_genericToolCallSysPromptTmpl = originalTemplate
	}()

	cloned, err := originalTemplate.Clone()
	require.NoError(t, err)
	tmpl, err := cloned.New("bad-template").Parse("{{.NoSuchField}}")
	require.NoError(t, err)
	_genericToolCallSysPromptTmpl = tmpl

	params := Params{
		Tools: []Tool{
			{
				Type: models.ToolTypeFunction,
				Function: ChatFunctionSpec{
					Name: "lookup",
				},
			},
		},
	}

	prompt, err := genericToolPrompt(
		params,
		"<tool-use>",
		"</tool-use>",
	)
	require.Error(t, err)
	require.Empty(t, prompt)
	require.ErrorContains(t, err, "NoSuchField")
}

func TestTranslateToolCalls_EncodeErrorPaths(t *testing.T) {
	begin, end := "<tool-use>", "</tool-use>"

	t.Run("function call encode error", func(t *testing.T) {
		messages := []models.ChatMessage{
			{
				Role: models.ChatCompletionRoleAssistant,
				FunctionCall: &models.ChatCompletionFunctionCall{
					Name:      "bad",
					Arguments: `{invalid`,
				},
			},
		}

		got, err := translateToolCalls(messages, false, begin, end)
		require.Error(t, err)
		require.Nil(t, got)
		require.ErrorContains(t, err, "failed to marshal function call")
	})

	t.Run("single tool call encode error", func(t *testing.T) {
		messages := []models.ChatMessage{
			{
				Role: models.ChatCompletionRoleAssistant,
				ToolCalls: &[]models.ChatToolCall{
					{
						ID:   "1",
						Type: models.ToolTypeFunction,
						Function: models.ChatToolCallFunction{
							Name:      "bad",
							Arguments: `{invalid`,
						},
					},
				},
			},
		}

		got, err := translateToolCalls(messages, false, begin, end)
		require.Error(t, err)
		require.Nil(t, got)
		require.ErrorContains(t, err, "failed to marshal tool calls")
	})

	t.Run("parallel tool call encode error", func(t *testing.T) {
		messages := []models.ChatMessage{
			{
				Role: models.ChatCompletionRoleAssistant,
				ToolCalls: &[]models.ChatToolCall{
					{
						ID:   "1",
						Type: models.ToolTypeFunction,
						Function: models.ChatToolCallFunction{
							Name:      "bad",
							Arguments: `{invalid`,
						},
					},
				},
			},
		}

		got, err := translateToolCalls(messages, true, begin, end)
		require.Error(t, err)
		require.Nil(t, got)
		require.ErrorContains(t, err, "failed to marshal tool calls")
	})
}

func TestKimiParseConfig_MarkersCanBeToolCallAndGenerateID(t *testing.T) {
	cfg := &KimiParseConfig{}

	require.Equal(t, _kimiToolSectionBeginMarker, cfg.ToolUseBeginMarker())
	require.Equal(t, _kimiToolSectionEndMarker, cfg.ToolUseEndMarker())
	require.NotEmpty(t, cfg.GenerateToolCallID())

	for _, tt := range []struct {
		name  string
		value string
		want  bool
	}{
		{name: "exact marker", value: _kimiToolSectionBeginMarker, want: true},
		{name: "shorter matching prefix", value: _kimiToolSectionBeginMarker[:10], want: true},
		{name: "shorter non-matching prefix", value: "not-kimi", want: false},
		{name: "longer value starting with marker", value: _kimiToolSectionBeginMarker + "extra", want: true},
		{name: "longer value not starting with marker", value: "prefix" + _kimiToolSectionBeginMarker, want: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, cfg.CanBeToolCall(tt.value))
		})
	}
}

func TestParseKimiNameAndID_ValidAndInvalid(t *testing.T) {
	for _, tt := range []struct {
		name     string
		input    string
		wantName string
		wantID   string
		wantErr  error
	}{
		{name: "valid", input: "functions.get_weather:0", wantName: "get_weather", wantID: "0"},
		{name: "valid with colon in function name", input: "functions.ns.tool:name:12", wantName: "ns.tool:name", wantID: "12"},
		{name: "missing functions prefix", input: "get_weather:0", wantErr: ErrToolParseFailed},
		{name: "missing colon", input: "functions.get_weather", wantErr: ErrToolParseFailed},
		{name: "colon at start", input: "functions.:0", wantErr: ErrToolParseFailed},
		{name: "colon at end", input: "functions.get_weather:", wantErr: ErrToolParseFailed},
	} {
		t.Run(tt.name, func(t *testing.T) {
			name, id, err := parseKimiNameAndID(tt.input)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.Empty(t, name)
				require.Empty(t, id)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantName, name)
			require.Equal(t, tt.wantID, id)
		})
	}
}

func TestKimiParseConfigParseTools_NonParallelStopsAfterFirstCall(t *testing.T) {
	cfg := &KimiParseConfig{}
	message := "intro " +
		_kimiToolSectionBeginMarker +
		`<|tool_call_begin|>functions.first:0<|tool_call_argument_begin|>{"a":1}<|tool_call_end|>` +
		`<|tool_call_begin|>functions.second:1<|tool_call_argument_begin|>{"b":2}<|tool_call_end|>` +
		_kimiToolSectionEndMarker

	preceding, calls, err := cfg.ParseTools(Params{ParallelToolCalls: false}, message)
	require.NoError(t, err)
	require.Equal(t, "intro ", preceding)
	require.Len(t, calls, 1)
	require.Equal(t, "first", calls[0].Name)
	require.Equal(t, "functions.first:0", calls[0].ID)
	require.Equal(t, map[string]any{"a": float64(1)}, calls[0].Arguments)
}

func TestKimiParseConfigParseTools_ErrorAndRepairPaths(t *testing.T) {
	cfg := &KimiParseConfig{}
	makeMessage := func(toolCallID, args string) string {
		return _kimiToolSectionBeginMarker +
			"<|tool_call_begin|>" + toolCallID + "<|tool_call_argument_begin|>" + args + "<|tool_call_end|>" +
			_kimiToolSectionEndMarker
	}

	t.Run("invalid id breaks parsing", func(t *testing.T) {
		_, calls, err := cfg.ParseTools(
			Params{ParallelToolCalls: true},
			makeMessage("notfunctions.foo:0", "{}"),
		)
		require.ErrorIs(t, err, ErrToolParseFailed)
		require.Nil(t, calls)
	})

	t.Run("unrepairable json breaks parsing", func(t *testing.T) {
		_, calls, err := cfg.ParseTools(
			Params{ParallelToolCalls: true},
			makeMessage("functions.bad_json:0", `{"x":"\uZZZZ"}`),
		)
		require.ErrorIs(t, err, ErrToolParseFailed)
		require.Nil(t, calls)
	})

	t.Run("repaired non-object json breaks parsing", func(t *testing.T) {
		_, calls, err := cfg.ParseTools(
			Params{ParallelToolCalls: true},
			makeMessage("functions.array_args:0", `[1,2]`),
		)
		require.ErrorIs(t, err, ErrToolParseFailed)
		require.Nil(t, calls)
	})
}

func TestArrayParseConfigSchemaMarkersAndCanBeToolCall(t *testing.T) {
	cfg := arrayParseConfig{}

	require.True(t, cfg.CanBeToolCall("[{\"name\":\"x\"}]"))
	require.False(t, cfg.CanBeToolCall("{\"name\":\"x\"}"))
	require.Equal(t, "[", cfg.ToolUseBeginMarker())
	require.Equal(t, "]", cfg.ToolUseEndMarker())
	require.NotEmpty(t, cfg.GenerateToolCallID())

	schema := BareArrayParametersCallSchema()
	require.Equal(t, _bareArrayParametersCallSchema, schema)
	require.NotEmpty(t, schema)
	require.Contains(t, schema, "parameters")

	envelope, ok := cfg.ToolEnvelope(Params{})
	require.True(t, ok)
	require.Equal(t, "[", envelope.BeginMarker)
	require.Equal(t, "]", envelope.EndMarker)
	require.Equal(t, _bareArrayCallSchema, envelope.Schema)
}

func TestParseArrayWithParametersToolCalls_ParsesParametersAndPrecedingText(t *testing.T) {
	preceding, calls, err := ParseArrayWithParametersToolCalls(
		Params{},
		`prefix [{"name":"lookup","parameters":{"key":"value"}}]`,
	)
	require.NoError(t, err)
	require.Equal(t, "prefix ", preceding)
	require.Len(t, calls, 1)

	rendered := fmt.Sprintf("%+v", calls[0])
	require.Contains(t, rendered, "lookup")
	require.Contains(t, rendered, "key")
	require.Contains(t, rendered, "value")
}

func TestParseArrayToolCalls_InvalidJSONSchemaAndDecodeErrors(t *testing.T) {
	t.Run("invalid json", func(t *testing.T) {
		_, _, err := parseArrayToolCalls(Params{}, `[}`, _bareArrayCallParseConfig)
		require.ErrorIs(t, err, ErrToolParseFailed)
	})

	t.Run("schema validation error", func(t *testing.T) {
		cfg := NewSchemaConfig(
			`{"$schema":"http://json-schema.org/draft-07/schema#","type":"array","items":{"type":"object","required":["name"]}}`,
			func() CallExtractor { return &Call{} },
		)
		_, _, err := parseArrayToolCalls(Params{}, `[{}]`, cfg)
		require.Error(t, err)
	})

	t.Run("mapstructure decode error", func(t *testing.T) {
		cfg := NewSchemaConfig(
			`{"$schema":"http://json-schema.org/draft-07/schema#","type":"array"}`,
			func() CallExtractor { return &Call{} },
		)
		_, _, err := parseArrayToolCalls(Params{}, `[{"name":{"nested":"value"}}]`, cfg)
		require.ErrorIs(t, err, ErrToolParseFailed)
	})
}

func TestGLMParseConfig_MarkersCanBeToolCallAndGeneratedID(t *testing.T) {
	cfg, ok := NewGLMParseConfig().(*GLMParseConfig)
	require.True(t, ok)

	require.Equal(t, "<tool_call>", cfg.ToolUseBeginMarker())
	require.Equal(t, "</tool_call>", cfg.ToolUseEndMarker())

	for _, tc := range []struct {
		name     string
		value    string
		expected bool
	}{
		{name: "empty value is a prefix of the marker", value: "", expected: true},
		{name: "short partial prefix", value: "<tool", expected: true},
		{name: "marker itself", value: "<tool_call>", expected: true},
		{name: "marker followed by function name", value: "<tool_call>get_weather", expected: true},
		{name: "shorter non-prefix value", value: "<x", expected: false},
		{name: "same length but different marker", value: "<tool_calX>", expected: false},
		{name: "value not starting with marker", value: "prefix<tool_call>", expected: false},
		{name: "plain text", value: "hello", expected: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.expected, cfg.CanBeToolCall(tc.value))
		})
	}

	id1 := cfg.GenerateToolCallID()
	id2 := cfg.GenerateToolCallID()
	require.NotEmpty(t, id1)
	require.NotEmpty(t, id2)
	require.NotEqual(t, id1, id2)
}

func TestGLMParseConfigParseTools_ParsesParallelAndNonParallelCalls(t *testing.T) {
	cfg := NewGLMParseConfig().(*GLMParseConfig)

	message := "I will call two tools.\n" +
		"<tool_call>get_weather\n<arg_key>city</arg_key>\n<arg_value>Boston</arg_value>\n</tool_call>\n" +
		"<tool_call>count_items\n<arg_key>limit</arg_key>\n<arg_value>5</arg_value>\n" +
		"<arg_key>enabled</arg_key>\n<arg_value>true</arg_value>\n</tool_call>"

	preceding, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, message)
	require.NoError(t, err)
	require.Equal(t, "I will call two tools.", preceding)
	require.Len(t, calls, 2)

	require.Equal(t, "get_weather", calls[0].Name)
	require.Equal(t, map[string]any{"city": "Boston"}, calls[0].Arguments)
	require.NotEmpty(t, calls[0].ID)

	require.Equal(t, "count_items", calls[1].Name)
	arguments, err := json.Marshal(calls[1].Arguments)
	require.NoError(t, err)
	require.JSONEq(t, `{"limit":5,"enabled":true}`, string(arguments))
	require.Equal(t, true, calls[1].Arguments["enabled"])
	require.NotEmpty(t, calls[1].ID)
	require.NotEqual(t, calls[0].ID, calls[1].ID)

	preceding, calls, err = cfg.ParseTools(Params{}, message)
	require.NoError(t, err)
	require.Equal(t, "I will call two tools.", preceding)
	require.Len(t, calls, 1)
	require.Equal(t, "get_weather", calls[0].Name)
	require.Equal(t, map[string]any{"city": "Boston"}, calls[0].Arguments)
}

func TestGLMParseConfigParseTools_ParsesJSONArgumentsAndEmptyValue(t *testing.T) {
	cfg := NewGLMParseConfig().(*GLMParseConfig)

	message := "<tool_call>configure\n" +
		"<arg_key>options</arg_key>\n<arg_value>{\"retries\": 3, \"verbose\": false}</arg_value>\n" +
		"<arg_key>empty</arg_key>\n<arg_value></arg_value>\n</tool_call>"

	preceding, calls, err := cfg.ParseTools(Params{}, message)
	require.NoError(t, err)
	require.Equal(t, "", preceding)
	require.Len(t, calls, 1)
	require.Equal(t, "configure", calls[0].Name)

	arguments, err := json.Marshal(calls[0].Arguments)
	require.NoError(t, err)
	require.JSONEq(t, `{"options":{"retries":3,"verbose":false},"empty":""}`, string(arguments))
	require.Equal(t, "", calls[0].Arguments["empty"])
}

func TestGLMParseConfigParseTools_NoToolCallAndErrors(t *testing.T) {
	cfg := NewGLMParseConfig().(*GLMParseConfig)

	preceding, calls, err := cfg.ParseTools(Params{}, "plain response")
	require.NoError(t, err)
	require.Equal(t, "plain response", preceding)
	require.Nil(t, calls)

	_, _, err = cfg.ParseTools(Params{}, "<tool_call></tool_call>")
	require.ErrorIs(t, err, ErrToolParseFailed)
	require.ErrorContains(t, err, "empty or invalid function name")

	_, _, err = cfg.ParseTools(Params{}, "<tool_call><arg_key>a</arg_key><arg_value>b</arg_value></tool_call>")
	require.ErrorIs(t, err, ErrToolParseFailed)
	require.ErrorContains(t, err, "empty or invalid function name")
}

func TestGLMParseConfigParseTools_BreaksAfterInvalidLaterBlock(t *testing.T) {
	cfg := NewGLMParseConfig().(*GLMParseConfig)

	message := "<tool_call>first\n<arg_key>k</arg_key><arg_value>v</arg_value>\n</tool_call>" +
		"<tool_call></tool_call>" +
		"<tool_call>third\n</tool_call>"

	preceding, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, message)
	require.NoError(t, err)
	require.Equal(t, "", preceding)
	require.Len(t, calls, 1)
	require.Equal(t, "first", calls[0].Name)
	require.Equal(t, map[string]any{"k": "v"}, calls[0].Arguments)
}

func TestNewCallIDReturnsCallPrefixedIdentifier(t *testing.T) {
	id := NewCallID()
	require.NotEmpty(t, id)
	require.GreaterOrEqual(t, len(id), len("call_")+1)
	require.Equal(t, "call_", id[:len("call_")])
}

func TestNewShortCallIDReturnsConfiguredSuffixLength(t *testing.T) {
	shortID := NewShortCallID()
	require.Len(t, shortID, _callIDLength)
}

func TestNewMistralToolCallIDUsesAllowedCharsetAndLength(t *testing.T) {
	const allowedCharset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

	for i := 0; i < 8; i++ {
		id := NewMistralToolCallID()
		require.Len(t, id, _callIDLength)
		for _, r := range id {
			require.Contains(t, allowedCharset, string(r))
		}
	}
}

func TestJSONParseConfigGenerateIDCanBeToolCallAndToolEnvelope(t *testing.T) {
	c := newJSONParseConfig()
	require.Equal(t, "<tool-use>", c.ToolUseBeginMarker())
	require.Equal(t, "</tool-use>", c.ToolUseEndMarker())

	id := c.GenerateToolCallID()
	require.NotEmpty(t, id)

	for _, tc := range []struct {
		name     string
		value    string
		expected bool
	}{
		{name: "shorter prefix", value: "<tool", expected: true},
		{name: "shorter non-prefix", value: "<tool-x", expected: false},
		{name: "marker prefix", value: `<tool-use>{"tool_call":{}}`, expected: true},
		{name: "non-prefix", value: "plain text", expected: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.expected, c.CanBeToolCall(tc.value))
		})
	}

	env, ok := c.ToolEnvelope(Params{})
	require.True(t, ok)
	require.Equal(t, c.ToolUseBeginMarker(), env.BeginMarker)
	require.Equal(t, c.ToolUseEndMarker(), env.EndMarker)
	require.NotEmpty(t, env.Schema)

	c.schemaConfig = func(Params) *SchemaConfig { return nil }
	_, ok = c.ToolEnvelope(Params{})
	require.False(t, ok)

	c.schemaConfig = func(Params) *SchemaConfig { return &SchemaConfig{} }
	_, ok = c.ToolEnvelope(Params{})
	require.False(t, ok)
}

func TestParseJSONToolCalls_MarkerAndBraceEdgeCases(t *testing.T) {
	cases := []struct {
		name    string
		message string
	}{
		{name: "no begin marker", message: "plain response"},
		{name: "no opening brace", message: `<tool-use>not json</tool-use>`},
		{name: "no closing brace", message: `<tool-use>{"tool_call":</tool-use>`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, calls, err := parseJSONToolCalls(
				Params{},
				"<tool-use>",
				"</tool-use>",
				_singleCallParseConfig,
				tc.message,
			)
			require.NoError(t, err)
			require.Equal(t, tc.message, got)
			require.Nil(t, calls)
		})
	}
}

func TestParseJSONToolCalls_ErrorPaths(t *testing.T) {
	t.Run("invalid json", func(t *testing.T) {
		message := `<tool-use>{not-json}</tool-use>`
		got, calls, err := parseJSONToolCalls(
			Params{},
			"<tool-use>",
			"</tool-use>",
			_singleCallParseConfig,
			message,
		)
		require.Empty(t, got)
		require.Nil(t, calls)
		require.ErrorIs(t, err, ErrToolParseFailed)
		require.ErrorContains(t, err, "failed to unmarshal tool calls")
	})

	t.Run("schema validation failure", func(t *testing.T) {
		cfg := NewSchemaConfig(
			`{"type":"object","required":["tool_call"]}`,
			func() CallExtractor { return &SingleCall{} },
		)
		message := `<tool-use>{}</tool-use>`
		got, calls, err := parseJSONToolCalls(
			Params{},
			"<tool-use>",
			"</tool-use>",
			cfg,
			message,
		)
		require.Empty(t, got)
		require.Nil(t, calls)
		require.ErrorIs(t, err, ErrToolParseFailed)
		require.ErrorContains(t, err, "schema validation failed")
	})

	t.Run("mapstructure decode failure", func(t *testing.T) {
		cfg := NewSchemaConfig(
			`{"type":"object"}`,
			func() CallExtractor { return &SingleCall{} },
		)
		message := `<tool-use>{"tool_call":"not-an-object"}</tool-use>`
		got, calls, err := parseJSONToolCalls(
			Params{},
			"<tool-use>",
			"</tool-use>",
			cfg,
			message,
		)
		require.Empty(t, got)
		require.Nil(t, calls)
		require.ErrorIs(t, err, ErrToolParseFailed)
		require.ErrorContains(t, err, "failed to decode map structure")
	})
}

func TestNativeParseConfigGetForcedUseInstruction_RequiredNoneAndDefault(t *testing.T) {
	cfg := &NativeParseConfig{ToolNoun: "tool"}

	for _, tc := range []struct {
		name            string
		choice          models.ChatCompletionToolChoiceField
		wantInstruction string
		wantEnabled     bool
	}{
		{
			name: "required tool selection",
			choice: models.ChatCompletionToolChoiceField{
				String: ptr.To(models.ChatToolSelectionRequired),
			},
			wantInstruction: "You must use at least one tool to answer the user query.",
			wantEnabled:     true,
		},
		{
			name: "none tool selection",
			choice: models.ChatCompletionToolChoiceField{
				String: ptr.To(models.ChatToolSelectionNone),
			},
			wantInstruction: "For this specific request, you are NOT allowed to make any tool calls. Simply answer the user query directly, without using any tools.",
			wantEnabled:     false,
		},
		{
			name:            "no tool selection instruction",
			choice:          models.ChatCompletionToolChoiceField{},
			wantInstruction: "",
			wantEnabled:     true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			instruction, enabled := cfg.GetForcedUseInstruction(tc.choice)
			require.Equal(t, tc.wantInstruction, instruction)
			require.Equal(t, tc.wantEnabled, enabled)
		})
	}
}

func TestGLMParseConfigParseTools_EmptyAndInvalidFunctionNameErrors(t *testing.T) {
	config := NewGLMParseConfig()

	tests := []struct {
		name    string
		message string
	}{
		{
			name:    "empty tool call block",
			message: "intro <tool_call></tool_call>",
		},
		{
			name:    "whitespace only tool call block",
			message: "<tool_call>  \n\t </tool_call>",
		},
		{
			name:    "arg markers on function name line",
			message: "<tool_call>lookup<arg_key>id</arg_key><arg_value>42</arg_value></tool_call>",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			text, calls, err := config.ParseTools(Params{ParallelToolCalls: true}, tc.message)
			require.Error(t, err)
			require.ErrorIs(t, err, ErrToolParseFailed)
			require.ErrorContains(t, err, "empty or invalid function name")
			require.Empty(t, text)
			require.Nil(t, calls)
		})
	}
}

func TestGLMParseConfigParseTools_BreaksAtInvalidLaterBlock(t *testing.T) {
	config := NewGLMParseConfig()

	message := "  leading text  \n" +
		"<tool_call>first_tool\n<arg_key>alpha</arg_key>\n<arg_value>one</arg_value>\n</tool_call>\n" +
		"<tool_call>   </tool_call>\n" +
		"<tool_call>third_tool\n<arg_key>gamma</arg_key>\n<arg_value>three</arg_value>\n</tool_call>"

	text, calls, err := config.ParseTools(Params{ParallelToolCalls: true}, message)
	require.NoError(t, err)
	require.Equal(t, "leading text", text)
	require.Len(t, calls, 1)

	raw, marshalErr := json.Marshal(calls)
	require.NoError(t, marshalErr)
	payload := string(raw)
	require.Contains(t, payload, "first_tool")
	require.Contains(t, payload, "alpha")
	require.NotContains(t, payload, "third_tool")
}

func TestGLMParseConfigParseTools_ArgumentValueJSONAndStringFallback(t *testing.T) {
	config := NewGLMParseConfig()

	message := "<tool_call>\nquery_database\n" +
		"<arg_key>limit</arg_key>\n<arg_value>25</arg_value>\n" +
		"<arg_key>options</arg_key>\n<arg_value>{\"nested\": true, \"names\": [\"a\", \"b\"]}</arg_value>\n" +
		"<arg_key> raw </arg_key>\n<arg_value>\n  plain text value \n</arg_value>\n" +
		"<arg_key>empty</arg_key>\n<arg_value></arg_value>\n" +
		"<arg_key>ignored</arg_key>\n" +
		"</tool_call>"

	text, calls, err := config.ParseTools(Params{}, message)
	require.NoError(t, err)
	require.Empty(t, text)
	require.Len(t, calls, 1)

	raw, marshalErr := json.Marshal(calls)
	require.NoError(t, marshalErr)
	payload := string(raw)

	require.Contains(t, payload, "query_database")
	require.Contains(t, payload, `"limit":25`)
	require.Contains(t, payload, `"nested":true`)
	require.Contains(t, payload, `"names":["a","b"]`)
	require.Contains(t, payload, `"raw":"plain text value"`)
	require.Contains(t, payload, `"empty":""`)
	require.NotContains(t, payload, "ignored")
}

func TestGLMParseConfigParseTools_NonParallelKeepsOnlyFirstCall(t *testing.T) {
	config := NewGLMParseConfig()

	message := "preface\n" +
		"<tool_call>tool_one\n<arg_key>k1</arg_key>\n<arg_value>v1</arg_value>\n</tool_call>\n" +
		"<tool_call>tool_two\n<arg_key>k2</arg_key>\n<arg_value>v2</arg_value>\n</tool_call>"

	text, calls, err := config.ParseTools(Params{}, message)
	require.NoError(t, err)
	require.Equal(t, "preface", text)
	require.Len(t, calls, 1)

	raw, marshalErr := json.Marshal(calls)
	require.NoError(t, marshalErr)
	payload := string(raw)
	require.Contains(t, payload, "tool_one")
	require.NotContains(t, payload, "tool_two")
}

func TestMinimaxM2ParseTools_MalformedToolCallBlockWithGroupLessPattern(t *testing.T) {
	orig := _minimaxToolCallPattern
	defer func() { _minimaxToolCallPattern = orig }()

	compiled := orig.Copy()
	require.NoError(t, json.Unmarshal([]byte(`"<minimax:tool_call>"`), compiled))
	_minimaxToolCallPattern = compiled

	cfg := &MinimaxM2ParseConfig{}
	preceding, calls, err := cfg.ParseTools(Params{}, "<minimax:tool_call>")
	require.Error(t, err)
	require.ErrorIs(t, err, ErrToolParseFailed)
	require.ErrorContains(t, err, "malformed tool call block")
	require.Empty(t, preceding)
	require.Nil(t, calls)
}

func TestMinimaxM2ParseTools_MalformedInvokeBlockWithGroupLessPattern(t *testing.T) {
	orig := _minimaxInvokePattern
	defer func() { _minimaxInvokePattern = orig }()

	compiled := orig.Copy()
	require.NoError(t, json.Unmarshal([]byte(`"<invoke"`), compiled))
	_minimaxInvokePattern = compiled

	cfg := &MinimaxM2ParseConfig{}
	message := `<minimax:tool_call><invoke name="f">x</invoke></minimax:tool_call>`
	preceding, calls, err := cfg.ParseTools(Params{}, message)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrToolParseFailed)
	require.ErrorContains(t, err, "malformed invoke block")
	require.Empty(t, preceding)
	require.Nil(t, calls)
}

func TestGLMParseConfigParseTools_MalformedBlockUsingGroupLessPatternViaTextUnmarshal(t *testing.T) {
	originalPattern := _glmToolCallPattern
	t.Cleanup(func() {
		_glmToolCallPattern = originalPattern
	})

	groupLessPattern := _glmToolCallPattern
	groupLessPattern = nil
	require.NoError(t, json.Unmarshal([]byte(`"x"`), &groupLessPattern))
	require.NotNil(t, groupLessPattern)
	require.Equal(t, 0, groupLessPattern.NumSubexp())

	_glmToolCallPattern = groupLessPattern

	remaining, calls, err := NewGLMParseConfig().ParseTools(Params{}, "x")
	require.ErrorIs(t, err, ErrToolParseFailed)
	require.ErrorContains(t, err, "malformed tool call block")
	require.Empty(t, calls)
	require.Empty(t, remaining)
}

func TestMinimaxM2ParseTools_AdditionalLaterBlockWithoutInvokeStopsParsing(t *testing.T) {
	cfg := NewMinimaxM2ParseConfig()

	message := "intro\n<minimax:tool_call>\n<invoke name=\"alpha\">\n<parameter name=\"x\">1</parameter>\n</invoke>\n</minimax:tool_call>\n<minimax:tool_call>\nnot-an-invoke\n</minimax:tool_call>"

	preceding, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, message)
	require.NoError(t, err)
	require.Equal(t, "intro", preceding)
	require.Len(t, calls, 1)
}

func TestMinimaxM2ParseTools_AdditionalLaterInvokeWhitespaceNameStopsParsing(t *testing.T) {
	cfg := NewMinimaxM2ParseConfig()

	message := `<minimax:tool_call><invoke name="alpha"><parameter name="x">1</parameter></invoke><invoke name="   "></invoke></minimax:tool_call>`

	preceding, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, message)
	require.NoError(t, err)
	require.Empty(t, preceding)
	require.Len(t, calls, 1)
}

func TestMinimaxM2ParseTools_AdditionalLaterToolBlockWhitespaceInvokeStopsParsing(t *testing.T) {
	cfg := NewMinimaxM2ParseConfig()

	message := `<minimax:tool_call><invoke name="alpha"></invoke></minimax:tool_call><minimax:tool_call><invoke name="  "></invoke></minimax:tool_call>`

	preceding, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, message)
	require.NoError(t, err)
	require.Empty(t, preceding)
	require.Len(t, calls, 1)
}

func TestMinimaxM2ParseTools_AdditionalNonParallelIgnoresLaterMalformedBlock(t *testing.T) {
	cfg := NewMinimaxM2ParseConfig()

	message := `before<minimax:tool_call><invoke name="alpha"></invoke></minimax:tool_call><minimax:tool_call>garbage</minimax:tool_call>`

	preceding, calls, err := cfg.ParseTools(Params{ParallelToolCalls: false}, message)
	require.NoError(t, err)
	require.Equal(t, "before", preceding)
	require.Len(t, calls, 1)
}

func TestMinimaxM2ParseTools_AdditionalParallelParsesMultipleValidBlocks(t *testing.T) {
	cfg := NewMinimaxM2ParseConfig()

	message := `<minimax:tool_call><invoke name="alpha"><parameter name="x">1</parameter></invoke></minimax:tool_call><minimax:tool_call><invoke name="beta"><parameter name="y">2</parameter></invoke></minimax:tool_call>`

	preceding, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, message)
	require.NoError(t, err)
	require.Empty(t, preceding)
	require.Len(t, calls, 2)
}

func TestMinimaxM2ParseTools_AdditionalFirstBlockWithoutInvokeErrors(t *testing.T) {
	cfg := NewMinimaxM2ParseConfig()

	message := `<minimax:tool_call>no invoke here</minimax:tool_call>`

	preceding, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, message)
	require.ErrorIs(t, err, ErrToolParseFailed)
	require.Empty(t, preceding)
	require.Nil(t, calls)
}

func TestMinimaxM2ParseTools_AdditionalWhitespaceFunctionNameErrors(t *testing.T) {
	cfg := NewMinimaxM2ParseConfig()

	message := `<minimax:tool_call><invoke name="   "></invoke></minimax:tool_call>`

	preceding, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, message)
	require.ErrorIs(t, err, ErrToolParseFailed)
	require.Empty(t, preceding)
	require.Nil(t, calls)
}

func TestGLMParseConfigParseTools_GroupLessPatternFirstBlockErrorAndRestore(t *testing.T) {
	originalPattern := _glmToolCallPattern.String()
	t.Cleanup(func() {
		if err := _glmToolCallPattern.UnmarshalText([]byte(originalPattern)); err != nil {
			t.Errorf("failed to restore GLM tool call pattern: %v", err)
		}
	})

	require.NoError(t, _glmToolCallPattern.UnmarshalText([]byte(`(?s)<tool_call>.*?</tool_call>`)))

	message := "lead<tool_call>first</tool_call>middle<tool_call>second</tool_call>tail"
	for _, parallel := range []bool{false, true} {
		t.Run(fmt.Sprintf("parallel=%t", parallel), func(t *testing.T) {
			text, calls, err := (&GLMParseConfig{}).ParseTools(
				Params{ParallelToolCalls: parallel},
				message,
			)

			require.ErrorIs(t, err, ErrToolParseFailed)
			require.ErrorContains(t, err, "malformed tool call block")
			require.Empty(t, text)
			require.Nil(t, calls)
		})
	}

	require.NoError(t, _glmToolCallPattern.UnmarshalText([]byte(originalPattern)))
	require.Equal(t, originalPattern, _glmToolCallPattern.String())

	_, calls, err := (&GLMParseConfig{}).ParseTools(
		Params{},
		"<tool_call>restored\n<arg_key>k</arg_key><arg_value>1</arg_value>\n</tool_call>",
	)
	require.NoError(t, err)
	require.Len(t, calls, 1)
}

func TestGLMParseConfigParseTools_LaterWhitespaceFunctionStopsParsing(t *testing.T) {
	message := "<tool_call>alpha\n<arg_key>k</arg_key>\n<arg_value>\"v\"</arg_value>\n</tool_call>\n" +
		"<tool_call> \n<arg_key>bad</arg_key>\n<arg_value>1</arg_value>\n</tool_call>\n" +
		"<tool_call>gamma\n<arg_key>g</arg_key>\n<arg_value>2</arg_value>\n</tool_call>"

	_, calls, err := (&GLMParseConfig{}).ParseTools(Params{ParallelToolCalls: true}, message)

	require.NoError(t, err)
	require.Len(t, calls, 1)
	rendered := fmt.Sprintf("%+v", calls)
	require.Contains(t, rendered, "alpha")
	require.NotContains(t, rendered, "gamma")
	require.NotContains(t, rendered, "bad")
}

func TestGLMParseConfigParseTools_ParsesCRLFBlocks(t *testing.T) {
	message := "<tool_call>crlf_func\r\n<arg_key>k</arg_key>\r\n<arg_value>\"v\"</arg_value>\r\n</tool_call>"

	_, calls, err := (&GLMParseConfig{}).ParseTools(Params{ParallelToolCalls: true}, message)

	require.NoError(t, err)
	require.Len(t, calls, 1)
	rendered := fmt.Sprintf("%+v", calls)
	require.Contains(t, rendered, "crlf_func")
	require.Contains(t, rendered, "v")
}

func TestGLMParseConfigParseTools_WhitespaceOnlyBlockFunctionNameError(t *testing.T) {
	text, calls, err := (&GLMParseConfig{}).ParseTools(
		Params{},
		"prefix<tool_call>   \n  </tool_call>suffix",
	)

	require.ErrorIs(t, err, ErrToolParseFailed)
	require.ErrorContains(t, err, "empty or invalid function name")
	require.Empty(t, text)
	require.Nil(t, calls)
}

func TestGLMParseConfigParseTools_NonParallelIgnoresLaterValidBlocks(t *testing.T) {
	message := "<tool_call>first_fn\n<arg_key>k</arg_key><arg_value>1</arg_value>\n</tool_call>" +
		"<tool_call>second_fn\n<arg_key>j</arg_key><arg_value>2</arg_value>\n</tool_call>"

	_, calls, err := (&GLMParseConfig{}).ParseTools(Params{ParallelToolCalls: false}, message)

	require.NoError(t, err)
	require.Len(t, calls, 1)
	rendered := fmt.Sprintf("%+v", calls)
	require.Contains(t, rendered, "first_fn")
	require.NotContains(t, rendered, "second_fn")
}

func TestGLMParseConfigParseTools_ParallelJSONArgumentKinds(t *testing.T) {
	message := "<tool_call>fn_a\n" +
		"<arg_key>flag</arg_key><arg_value>true</arg_value>\n" +
		"<arg_key>count</arg_key><arg_value>3</arg_value>\n" +
		"<arg_key>label</arg_key><arg_value>plain</arg_value>\n" +
		"</tool_call>" +
		"<tool_call>fn_b\n<arg_key>nested</arg_key><arg_value>" + `{"a": 1}` + "</arg_value>\n</tool_call>"

	_, calls, err := (&GLMParseConfig{}).ParseTools(Params{ParallelToolCalls: true}, message)

	require.NoError(t, err)
	require.Len(t, calls, 2)
	rendered := fmt.Sprintf("%+v", calls)
	require.Contains(t, rendered, "fn_a")
	require.Contains(t, rendered, "fn_b")
	require.Contains(t, rendered, "flag")
	require.Contains(t, rendered, "plain")
	require.Contains(t, rendered, "nested")
}

func TestMinimaxM2ParseTools_GroupLessToolCallPatternParallelErrorsOnFirstMatch(t *testing.T) {
	orig := _minimaxToolCallPattern
	t.Cleanup(func() { _minimaxToolCallPattern = orig })
	_minimaxToolCallPattern = orig.Copy()
	require.NoError(t, _minimaxToolCallPattern.UnmarshalText([]byte(`(?s)<minimax:tool_call>.*?</minimax:tool_call>`)))

	message := `<minimax:tool_call><invoke name="first"></invoke></minimax:tool_call>` +
		`<minimax:tool_call><invoke name="second"></invoke></minimax:tool_call>`

	remaining, calls, err := (&MinimaxM2ParseConfig{}).ParseTools(Params{ParallelToolCalls: true}, message)
	require.ErrorIs(t, err, ErrToolParseFailed)
	require.ErrorContains(t, err, "malformed tool call block")
	require.Empty(t, remaining)
	require.Nil(t, calls)
}

func TestMinimaxM2ParseTools_GroupLessInvokePatternMultipleBlocksErrorsOnFirstMatch(t *testing.T) {
	orig := _minimaxInvokePattern
	t.Cleanup(func() { _minimaxInvokePattern = orig })
	_minimaxInvokePattern = orig.Copy()
	require.NoError(t, _minimaxInvokePattern.UnmarshalText([]byte(`(?s)<invoke name="[^"]+">.*?</invoke>`)))

	message := `<minimax:tool_call><invoke name="first"></invoke></minimax:tool_call>` +
		`<minimax:tool_call><invoke name="second"></invoke></minimax:tool_call>`

	remaining, calls, err := (&MinimaxM2ParseConfig{}).ParseTools(Params{ParallelToolCalls: true}, message)
	require.ErrorIs(t, err, ErrToolParseFailed)
	require.ErrorContains(t, err, "malformed invoke block")
	require.Empty(t, remaining)
	require.Nil(t, calls)
}

// TestGetToolCallJSONString_EncodeErrorPathCoverage drives tool call arguments
// that are syntactically questionable so the encoder error branch is exercised
// without dropping valid calls from the batch.
func TestGetToolCallJSONString_EncodeErrorPathCoverage(t *testing.T) {
	malformedArguments := []string{
		`01`,
		`+1`,
		`.5`,
		`1.`,
		`1e`,
		`-`,
		`NaN`,
		`Infinity`,
		`tru`,
		`{a:1}`,
		`{'a':1}`,
		`{"a":1,}`,
		`[1,2,]`,
		`{"a":}`,
		`{"a":1`,
		`{"a":1}{"b":2}`,
		`"unterminated`,
		"\"a\tb\"",
		"\"" + string([]byte{0xff}) + "\"",
		`"\ud800"`,
		`"\x"`,
		`1_000`,
		`0x10`,
	}

	t.Run("valid argument is encoded", func(t *testing.T) {
		calls := []models.ChatToolCall{
			{
				ID:   "call_valid",
				Type: models.ToolTypeFunction,
				Function: models.ChatToolCallFunction{
					Name:      "fn",
					Arguments: `{"a":1}`,
				},
			},
		}

		got, err := GetToolCallJSONString(&calls)
		require.NoError(t, err)
		require.Contains(t, got, "call_valid")
		require.Contains(t, got, "fn")
		require.Contains(t, got, `"a":1`)
	})

	t.Run("malformed arguments do not fail the batch", func(t *testing.T) {
		for i, args := range malformedArguments {
			args := args
			t.Run(fmt.Sprintf("case_%d", i), func(t *testing.T) {
				calls := []models.ChatToolCall{
					{
						ID:   fmt.Sprintf("call_%d", i),
						Type: models.ToolTypeFunction,
						Function: models.ChatToolCallFunction{
							Name:      "fn",
							Arguments: args,
						},
					},
				}

				got, err := GetToolCallJSONString(&calls)
				require.NoError(t, err)
				if got != "" {
					require.Contains(t, got, "fn")
				}
			})
		}
	})

	t.Run("valid call survives neighboring malformed call", func(t *testing.T) {
		calls := []models.ChatToolCall{
			{
				ID:   "call_bad",
				Type: models.ToolTypeFunction,
				Function: models.ChatToolCallFunction{
					Name:      "bad_fn",
					Arguments: `{"a":1,}`,
				},
			},
			{
				ID:   "call_good",
				Type: models.ToolTypeFunction,
				Function: models.ChatToolCallFunction{
					Name:      "good_fn",
					Arguments: `{"b":2}`,
				},
			},
		}

		got, err := GetToolCallJSONString(&calls)
		require.NoError(t, err)
		require.Contains(t, got, "good_fn")
		require.Contains(t, got, `"b":2`)
	})

	// Leave pooled encoders in a clean state for the rest of the package's tests.
	for i := 0; i < 4; i++ {
		enc := _jsonEncoderPool.Get()
		enc.Buffer().Reset()
		_jsonEncoderPool.Put(enc)
	}
}

// TestGetToolCallJSONStringFromFunctionCall_EncodeErrorPathCoverage covers the
// encode failure branch for function-call style tool calls.
func TestGetToolCallJSONStringFromFunctionCall_EncodeErrorPathCoverage(t *testing.T) {
	malformedArguments := []string{
		`01`,
		`+1`,
		`.5`,
		`1.`,
		`1e`,
		`-`,
		`NaN`,
		`Infinity`,
		`tru`,
		`{a:1}`,
		`{'a':1}`,
		`{"a":1,}`,
		`[1,2,]`,
		`{"a":}`,
		`{"a":1`,
		`{"a":1}{"b":2}`,
		`"unterminated`,
		"\"a\tb\"",
		"\"" + string([]byte{0xff}) + "\"",
		`"\ud800"`,
		`"\x"`,
		`1_000`,
		`0x10`,
	}

	t.Run("valid argument is encoded", func(t *testing.T) {
		call := &models.ChatCompletionFunctionCall{
			Name:      "fn",
			Arguments: `{"a":1}`,
		}

		got, err := GetToolCallJSONStringFromFunctionCall(call)
		require.NoError(t, err)
		require.Contains(t, got, "fn")
		require.Contains(t, got, `"a":1`)
	})

	t.Run("malformed arguments are rejected", func(t *testing.T) {
		sawError := false
		for i, args := range malformedArguments {
			args := args
			t.Run(fmt.Sprintf("case_%d", i), func(t *testing.T) {
				call := &models.ChatCompletionFunctionCall{
					Name:      "fn",
					Arguments: args,
				}

				got, err := GetToolCallJSONStringFromFunctionCall(call)
				if err != nil {
					sawError = true
					require.Empty(t, got)
					require.NotEmpty(t, err.Error())
					return
				}

				// A tolerant decoder/encoder pair may accept the payload, but
				// the output is still expected to carry the function name.
				require.NotEmpty(t, got)
				require.Contains(t, got, "fn")
			})
		}

		require.True(t, sawError, "expected at least one malformed argument payload to be rejected")
	})

	for i := 0; i < 4; i++ {
		enc := _jsonEncoderPool.Get()
		enc.Buffer().Reset()
		_jsonEncoderPool.Put(enc)
	}
}

func TestHandleGenericToolCalling_PromptBuildErrorFromUnmarshalableTool(t *testing.T) {
	params := Params{
		Tools: []Tool{
			{
				Type: models.ToolTypeFunction,
				Function: ChatFunctionSpec{
					Name: "unmarshalable_tool",
					Parameters: ptr.To(map[string]any{
						"unsupported": func() {},
					}),
				},
			},
		},
	}

	msgs, err := HandleGenericToolCalling(
		[]models.ChatMessage{
			{
				Role:    models.ChatCompletionRoleUser,
				Content: models.SingleTextContent("hello"),
			},
		},
		params,
		"<tool-use>",
		"</tool-use>",
	)
	require.Error(t, err)
	require.Nil(t, msgs)
}

func TestNativeParseConfigParseTools_SkipsMatchesWithUnexpectedGroupCount(t *testing.T) {
	original := _llamaFunctionRegex
	t.Cleanup(func() { _llamaFunctionRegex = original })

	re := LlamaFunctionRegex()
	require.NoError(t, json.Unmarshal([]byte(`"<function=([^>]+)>"`), &re))
	require.Equal(t, 1, re.NumSubexp())

	_llamaFunctionRegex = re

	cfg := &NativeParseConfig{}
	message := "before <function=lookup> middle <function=other> after"
	got, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, message)
	require.NoError(t, err)
	require.Empty(t, calls)
	require.NotContains(t, got, "<function=")
}

func TestGLMParseConfigParseTools_EmptyBlockFirstReturnsParseError(t *testing.T) {
	cfg := &GLMParseConfig{}
	remaining, calls, err := cfg.ParseTools(Params{}, "<tool_call></tool_call>")
	require.ErrorIs(t, err, ErrToolParseFailed)
	require.ErrorContains(t, err, "empty or invalid function name")
	require.Empty(t, calls)
	require.Empty(t, remaining)
}

func TestGLMParseConfigParseTools_ParallelEmptyLaterBlockStopsAfterFirst(t *testing.T) {
	cfg := &GLMParseConfig{}
	msg := "<tool_call>first\n<arg_key>alpha</arg_key><arg_value>1</arg_value></tool_call>" +
		"<tool_call>   \n   </tool_call>" +
		"<tool_call>third\n<arg_key>beta</arg_key><arg_value>2</arg_value></tool_call>"
	_, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, msg)
	require.NoError(t, err)
	require.Len(t, calls, 1)
	require.Contains(t, fmt.Sprintf("%#v", calls[0]), "first")
	require.Contains(t, fmt.Sprintf("%#v", calls[0]), "alpha")
}

func TestGLMParseConfigParseTools_ParallelArgKeyFirstLineStopsAfterFirst(t *testing.T) {
	cfg := &GLMParseConfig{}
	msg := "<tool_call>first\n<arg_key>alpha</arg_key><arg_value>1</arg_value></tool_call>" +
		"<tool_call><arg_key>beta</arg_key><arg_value>2</arg_value></tool_call>"
	_, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, msg)
	require.NoError(t, err)
	require.Len(t, calls, 1)
	require.Contains(t, fmt.Sprintf("%#v", calls[0]), "first")
	require.Contains(t, fmt.Sprintf("%#v", calls[0]), "alpha")
}

func TestGLMParseConfigParseTools_NonParallelIgnoresLaterEmptyBlock(t *testing.T) {
	cfg := &GLMParseConfig{}
	msg := "prefix <tool_call>first</tool_call><tool_call></tool_call>suffix"
	_, calls, err := cfg.ParseTools(Params{}, msg)
	require.NoError(t, err)
	require.Len(t, calls, 1)
	require.Contains(t, fmt.Sprintf("%#v", calls[0]), "first")
}

func TestGLMParseConfigParseTools_ParallelMultipleCallsAndArgumentTypes(t *testing.T) {
	cfg := &GLMParseConfig{}
	msg := "before text\n" +
		"<tool_call>one\n<arg_key>flag</arg_key><arg_value>true</arg_value>\n<arg_key>count</arg_key><arg_value>7</arg_value></tool_call>\n" +
		"<tool_call>two\n<arg_key>label</arg_key><arg_value>hello</arg_value></tool_call>"
	_, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, msg)
	require.NoError(t, err)
	require.Len(t, calls, 2)
	first := fmt.Sprintf("%#v", calls[0])
	second := fmt.Sprintf("%#v", calls[1])
	require.Contains(t, first, "one")
	require.Contains(t, first, "flag")
	require.Contains(t, first, "true")
	require.Contains(t, first, "count")
	require.Contains(t, first, "7")
	require.Contains(t, second, "two")
	require.Contains(t, second, "label")
	require.Contains(t, second, "hello")
}

func TestGLMParseConfigParseTools_ArgKeyOnFunctionLineErrors(t *testing.T) {
	cfg := &GLMParseConfig{}
	msg := "<tool_call><arg_key>k</arg_key><arg_value>v</arg_value></tool_call>"
	remaining, calls, err := cfg.ParseTools(Params{}, msg)
	require.ErrorIs(t, err, ErrToolParseFailed)
	require.ErrorContains(t, err, "empty or invalid function name")
	require.Empty(t, calls)
	require.Empty(t, remaining)
}

func TestGLMParseConfigParseTools_ParallelFirstEmptyBlockErrors(t *testing.T) {
	cfg := &GLMParseConfig{}
	msg := "<tool_call></tool_call><tool_call>later</tool_call>"
	remaining, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, msg)
	require.ErrorIs(t, err, ErrToolParseFailed)
	require.Empty(t, calls)
	require.Empty(t, remaining)
}

func TestGLMParseConfigParseTools_ToolCallPatternMatchIndexesIncludeCaptureGroup(t *testing.T) {
	matches := _glmToolCallPattern.FindAllStringSubmatchIndex(
		"<tool_call>a</tool_call><tool_call>b</tool_call>", -1)
	require.Len(t, matches, 2)
	for _, indexes := range matches {
		require.GreaterOrEqual(t, len(indexes), 4)
	}
}

func TestMinimaxM2ParseTools_AdditionalParameterTrimmingAndMultipleInvokesInsideOneBlock(t *testing.T) {
	config := NewMinimaxM2ParseConfig()

	message := "  leading text  " + `<minimax:tool_call>
<invoke name="minimaxFirstInvoke">
<parameter name="alphaParam">
value
</parameter>
<parameter name="betaParam">second</parameter>
</invoke>
<invoke name="minimaxSecondInvoke">
<parameter name="gammaParam">
line1
line2
</parameter>
</invoke>
</minimax:tool_call>` + " trailing text"

	remaining, calls, err := config.ParseTools(Params{ParallelToolCalls: true}, message)
	require.NoError(t, err)
	require.Equal(t, "leading text", remaining)
	require.Len(t, calls, 2)

	callsDump := fmt.Sprintf("%#v", calls)
	require.Contains(t, callsDump, "minimaxFirstInvoke")
	require.Contains(t, callsDump, "minimaxSecondInvoke")
	require.Contains(t, callsDump, "alphaParam")
	require.Contains(t, callsDump, "value")
	require.Contains(t, callsDump, "betaParam")
	require.Contains(t, callsDump, "gammaParam")
	require.Contains(t, callsDump, "line1")
}

func TestMinimaxM2ParseTools_AdditionalNoParametersAndNonParallelTruncation(t *testing.T) {
	config := NewMinimaxM2ParseConfig()

	message := "prefix only" +
		`<minimax:tool_call><invoke name="keptFunction"></invoke></minimax:tool_call>` +
		`<minimax:tool_call><invoke name="ignoredFunction"><parameter name="ignoredParameterName">x</parameter></invoke></minimax:tool_call>`

	remaining, calls, err := config.ParseTools(Params{}, message)
	require.NoError(t, err)
	require.Equal(t, "prefix only", remaining)
	require.Len(t, calls, 1)

	callsDump := fmt.Sprintf("%#v", calls)
	require.Contains(t, callsDump, "keptFunction")
	require.NotContains(t, callsDump, "ignoredFunction")
	require.NotContains(t, callsDump, "ignoredParameterName")
}

func TestGetToolCallJSONString_SkipsUnencodableArgumentsAndPreservesValidCalls(t *testing.T) {
	calls := []models.ChatToolCall{
		{
			ID:   "call-keep-1",
			Type: models.ToolTypeFunction,
			Function: models.ChatToolCallFunction{
				Name:      "first_fn",
				Arguments: `{"a":1}`,
			},
		},
		{
			ID:   "call-drop-invalid",
			Type: models.ToolTypeFunction,
			Function: models.ChatToolCallFunction{
				Name:      "bad_fn",
				Arguments: `{"a":`,
			},
		},
		{
			ID:   "call-drop-empty",
			Type: models.ToolTypeFunction,
			Function: models.ChatToolCallFunction{
				Name:      "empty_fn",
				Arguments: "",
			},
		},
		{
			ID:   "call-keep-2",
			Type: models.ToolTypeFunction,
			Function: models.ChatToolCallFunction{
				Name:      "second_fn",
				Arguments: `{"b":[1,2,3]}`,
			},
		},
	}

	out, err := GetToolCallJSONString(&calls)
	require.NoError(t, err)

	require.Contains(t, out, "call-keep-1")
	require.Contains(t, out, "first_fn")
	require.Contains(t, out, "call-keep-2")
	require.Contains(t, out, "second_fn")

	require.NotContains(t, out, "call-drop-invalid")
	require.NotContains(t, out, "bad_fn")
	require.NotContains(t, out, "call-drop-empty")
	require.NotContains(t, out, "empty_fn")

	// Arguments are emitted as embedded JSON values rather than JSON strings.
	require.Contains(t, out, `"a":1`)
	require.Contains(t, out, `"b":[1,2,3]`)
}

func TestGetToolCallJSONString_AllCallsUnencodableReturnsEmptyString(t *testing.T) {
	calls := []models.ChatToolCall{
		{
			ID:   "call-truncated",
			Type: models.ToolTypeFunction,
			Function: models.ChatToolCallFunction{
				Name:      "truncated_fn",
				Arguments: `{`,
			},
		},
		{
			ID:   "call-empty-args",
			Type: models.ToolTypeFunction,
			Function: models.ChatToolCallFunction{
				Name:      "empty_args_fn",
				Arguments: "",
			},
		},
	}

	out, err := GetToolCallJSONString(&calls)
	require.NoError(t, err)
	require.Empty(t, out)
}

func TestGetToolCallJSONStringFromFunctionCall_EncoderRejectsUnencodableArguments(t *testing.T) {
	largeBlob := `{"blob":"`
	for i := 0; i < 128; i++ {
		largeBlob += "0123456789"
	}
	largeBlob += `"}`

	for _, test := range []struct {
		name      string
		arguments string
		// decodable marks arguments that any JSON decoder accepts when
		// unmarshaling into a raw message, so a returned error can only have
		// come from the encoding step and must be wrapped by this function.
		decodable bool
	}{
		{name: "valid small arguments", arguments: `{"a":1,"b":"two"}`, decodable: true},
		{name: "valid large arguments", arguments: largeBlob, decodable: true},
		{name: "truncated object", arguments: `{"a":`},
		{name: "empty arguments", arguments: ""},
		{name: "invalid utf8 inside string", arguments: "\"\xff\""},
		{name: "lone surrogate escape", arguments: `"\ud800"`},
	} {
		t.Run(test.name, func(t *testing.T) {
			out, err := GetToolCallJSONStringFromFunctionCall(&models.ChatCompletionFunctionCall{
				Name:      "fn_name",
				Arguments: test.arguments,
			})

			if err != nil {
				require.NotEmpty(t, err.Error())
				if test.decodable {
					require.Contains(t, err.Error(), "failed to marshal tool call")
				}
				return
			}

			require.NotEmpty(t, out)
			require.Contains(t, out, "fn_name")
			if test.decodable {
				var decoded map[string]any
				require.NoError(t, json.Unmarshal([]byte(out), &decoded))
			}
		})
	}
}

func TestGLMParseConfigParseTools_GroupLessRegexpFailsBeforeLoopAndRestoresPattern(t *testing.T) {
	savedPattern := _glmToolCallPattern
	require.NotNil(t, savedPattern)
	defer func() {
		_glmToolCallPattern = savedPattern
	}()

	_glmToolCallPattern = nil
	err := json.Unmarshal(
		[]byte(`"(?s)<tool_call>.*?</tool_call>"`),
		&_glmToolCallPattern,
	)
	require.NoError(t, err)
	require.NotNil(t, _glmToolCallPattern)

	remaining, calls, err := (&GLMParseConfig{}).ParseTools(
		Params{ParallelToolCalls: true},
		"<tool_call>first</tool_call><tool_call>second</tool_call>",
	)
	require.ErrorIs(t, err, ErrToolParseFailed)
	require.ErrorContains(t, err, "malformed tool call block")
	require.Empty(t, remaining)
	require.Nil(t, calls)

	_glmToolCallPattern = savedPattern
	require.Same(t, savedPattern, _glmToolCallPattern)
	require.Equal(t, `(?s)<tool_call>(.*?)</tool_call>`, _glmToolCallPattern.String())
}

func TestGLMParseConfigParseTools_EmptyFirstBlockAndWhitespaceLaterBlockStops(t *testing.T) {
	config := &GLMParseConfig{}

	remaining, calls, err := config.ParseTools(Params{}, "<tool_call></tool_call>")
	require.ErrorIs(t, err, ErrToolParseFailed)
	require.ErrorContains(t, err, "empty or invalid function name")
	require.Empty(t, remaining)
	require.Nil(t, calls)

	remaining, calls, err = config.ParseTools(
		Params{ParallelToolCalls: true},
		"prefix <tool_call>first</tool_call> between <tool_call>\n \t\n</tool_call> suffix",
	)
	require.NoError(t, err)
	require.Equal(t, "prefix", remaining)
	require.Len(t, calls, 1)
}

func TestGLMParseConfigParseTools_ParallelCountsAndNonParallelTruncates(t *testing.T) {
	config := &GLMParseConfig{}
	message := "<tool_call>first</tool_call> middle <tool_call>second</tool_call>"

	remaining, calls, err := config.ParseTools(
		Params{ParallelToolCalls: true},
		message,
	)
	require.NoError(t, err)
	require.Empty(t, remaining)
	require.Len(t, calls, 2)

	remaining, calls, err = config.ParseTools(
		Params{ParallelToolCalls: false},
		message,
	)
	require.NoError(t, err)
	require.Empty(t, remaining)
	require.Len(t, calls, 1)
}

func TestGLMParseConfigParseTools_PatternTextUnmarshalRestoresGlobal(t *testing.T) {
	original := _glmToolCallPattern
	replacement := *original
	require.NoError(t, json.Unmarshal([]byte(`"<tool_call>.*?</tool_call>"`), &replacement))

	_glmToolCallPattern = &replacement
	defer func() {
		_glmToolCallPattern = original
	}()

	parser := &GLMParseConfig{}
	remaining, calls, err := parser.ParseTools(
		Params{ParallelToolCalls: true},
		"prefix<tool_call>ignored</tool_call>",
	)
	require.ErrorIs(t, err, ErrToolParseFailed)
	require.ErrorContains(t, err, "malformed tool call block")
	require.Empty(t, remaining)
	require.Nil(t, calls)

	_glmToolCallPattern = original
	require.Same(t, original, _glmToolCallPattern)
}

func TestGLMParseConfigParseTools_ParallelLaterEmptyContentStopsAfterFirst(t *testing.T) {
	parser := &GLMParseConfig{}
	remaining, calls, err := parser.ParseTools(
		Params{ParallelToolCalls: true},
		"prefix<tool_call>first_fn\n<arg_key>value</arg_key>\n<arg_value>42</arg_value>\n</tool_call><tool_call></tool_call>",
	)
	require.NoError(t, err)
	require.Equal(t, "prefix", remaining)
	require.Len(t, calls, 1)
}

func TestGLMParseConfigParseTools_ArgPatternSubstitutionParsesMultipleCalls(t *testing.T) {
	original := _glmToolCallPattern
	_glmToolCallPattern = _glmArgPattern
	defer func() {
		_glmToolCallPattern = original
	}()

	parser := &GLMParseConfig{}
	remaining, calls, err := parser.ParseTools(
		Params{ParallelToolCalls: true},
		`<arg_key>first_fn</arg_key><arg_value>1</arg_value><arg_key>second_fn</arg_key><arg_value>2</arg_value>`,
	)
	require.NoError(t, err)
	require.Empty(t, remaining)
	require.Len(t, calls, 2)
}

func TestMinimaxM2ParseTools_BatchParsesMultipleBlocksWithMultipleInvokesAndParameters(t *testing.T) {
	cfg := NewMinimaxM2ParseConfig()

	message := "before " +
		"<minimax:tool_call>\n" +
		`<invoke name="alpha_tool">` + "\n" +
		"<parameter name=\"first\">\nValue One\n</parameter>\n" +
		"<parameter name=\"second\">plain</parameter>\n" +
		"</invoke>\n" +
		"</minimax:tool_call>" +
		" between " +
		"<minimax:tool_call>\n" +
		`<invoke name="beta_tool"><parameter name="third">three</parameter></invoke>` + "\n" +
		`<invoke name="gamma_tool"></invoke>` + "\n" +
		"</minimax:tool_call>"

	t.Run("parallel parses every block and invoke", func(t *testing.T) {
		_, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, message)
		require.NoError(t, err)
		require.Len(t, calls, 3)

		rendered := fmt.Sprintf("%+v", calls)
		require.Contains(t, rendered, "alpha_tool")
		require.Contains(t, rendered, "beta_tool")
		require.Contains(t, rendered, "gamma_tool")
		require.Contains(t, rendered, "Value One")
		require.NotContains(t, rendered, "\nValue One")
		require.NotContains(t, rendered, "Value One\n")
		require.Contains(t, rendered, "plain")
		require.Contains(t, rendered, "three")
	})

	t.Run("non parallel keeps only first block", func(t *testing.T) {
		_, calls, err := cfg.ParseTools(Params{ParallelToolCalls: false}, message)
		require.NoError(t, err)
		require.Len(t, calls, 1)

		rendered := fmt.Sprintf("%+v", calls)
		require.Contains(t, rendered, "alpha_tool")
		require.NotContains(t, rendered, "beta_tool")
		require.NotContains(t, rendered, "gamma_tool")
	})
}

func TestMinimaxM2ParseTools_BatchFirstBlockErrorVariants(t *testing.T) {
	cfg := NewMinimaxM2ParseConfig()

	for _, tc := range []struct {
		name    string
		message string
		want    string
	}{
		{
			name:    "missing invoke in first block",
			message: "<minimax:tool_call>   </minimax:tool_call>",
			want:    "no invoke found in tool call",
		},
		{
			name:    "whitespace function name in first block",
			message: "<minimax:tool_call><invoke name=\"   \"></invoke></minimax:tool_call>",
			want:    "empty function name",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remaining, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, tc.message)
			require.Empty(t, remaining)
			require.Nil(t, calls)
			require.ErrorIs(t, err, ErrToolParseFailed)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestMinimaxM2ParseTools_BatchLaterMalformedBlocksStopWithoutError(t *testing.T) {
	cfg := NewMinimaxM2ParseConfig()

	message := `<minimax:tool_call><invoke name="ok_tool"></invoke></minimax:tool_call>` +
		`<minimax:tool_call>   </minimax:tool_call>` +
		`<minimax:tool_call><invoke name="   "></invoke></minimax:tool_call>`

	t.Run("parallel stops at later block without invoke", func(t *testing.T) {
		_, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, message)
		require.NoError(t, err)
		require.Len(t, calls, 1)
		require.Contains(t, fmt.Sprintf("%+v", calls), "ok_tool")
	})

	t.Run("non parallel ignores later blocks entirely", func(t *testing.T) {
		_, calls, err := cfg.ParseTools(Params{ParallelToolCalls: false}, message)
		require.NoError(t, err)
		require.Len(t, calls, 1)
		require.Contains(t, fmt.Sprintf("%+v", calls), "ok_tool")
	})
}

func TestMinimaxM2ParseTools_BatchGroupLessPatternsRestoreGlobals(t *testing.T) {
	cfg := NewMinimaxM2ParseConfig()

	originalToolCallExpr := _minimaxToolCallPattern.String()
	originalInvokeExpr := _minimaxInvokePattern.String()

	t.Cleanup(func() {
		if err := _minimaxToolCallPattern.UnmarshalText([]byte(originalToolCallExpr)); err != nil {
			t.Errorf("restore tool call pattern: %v", err)
		}
		if err := _minimaxInvokePattern.UnmarshalText([]byte(originalInvokeExpr)); err != nil {
			t.Errorf("restore invoke pattern: %v", err)
		}
	})

	require.NoError(t, _minimaxToolCallPattern.UnmarshalText([]byte(`<minimax:tool_call>.*?</minimax:tool_call>`)))
	remaining, calls, err := cfg.ParseTools(Params{ParallelToolCalls: true}, "<minimax:tool_call>body</minimax:tool_call>")
	require.Empty(t, remaining)
	require.Nil(t, calls)
	require.ErrorIs(t, err, ErrToolParseFailed)
	require.ErrorContains(t, err, "malformed tool call block")

	require.NoError(t, _minimaxToolCallPattern.UnmarshalText([]byte(originalToolCallExpr)))

	require.NoError(t, _minimaxInvokePattern.UnmarshalText([]byte(`<invoke name="[^"]*">.*?</invoke>`)))
	remaining, calls, err = cfg.ParseTools(
		Params{ParallelToolCalls: true},
		`<minimax:tool_call><invoke name="x"></invoke></minimax:tool_call>`,
	)
	require.Empty(t, remaining)
	require.Nil(t, calls)
	require.ErrorIs(t, err, ErrToolParseFailed)
	require.ErrorContains(t, err, "malformed invoke block")

	require.NoError(t, _minimaxInvokePattern.UnmarshalText([]byte(originalInvokeExpr)))
	require.Equal(t, originalToolCallExpr, _minimaxToolCallPattern.String())
	require.Equal(t, originalInvokeExpr, _minimaxInvokePattern.String())
}

type toolCallJSONEncodeCandidateForTest struct {
	name        string
	arguments   string
	mustBeEmpty bool
}

func toolCallJSONEncodeCandidatesForTest() []toolCallJSONEncodeCandidateForTest {
	backslash := string([]byte{92})

	return []toolCallJSONEncodeCandidateForTest{
		{name: "empty", arguments: "", mustBeEmpty: true},
		{name: "incomplete_object", arguments: "{", mustBeEmpty: true},
		{name: "missing_object_value", arguments: `{"a": }`, mustBeEmpty: true},
		{name: "bare_invalid_token", arguments: `{invalid}`, mustBeEmpty: true},
		{name: "bare_word", arguments: "not-json", mustBeEmpty: true},
		{name: "whitespace_only", arguments: "   "},
		{name: "trailing_comma", arguments: `{"a":1,}`},
		{name: "trailing_comma_array", arguments: `[1,]`},
		{name: "unquoted_key", arguments: `{a:1}`},
		{name: "single_quoted_key", arguments: `{'a':1}`},
		{name: "nan_value", arguments: `{"a":NaN}`},
		{name: "infinity_value", arguments: `{"a":Infinity}`},
		{name: "leading_zero_number", arguments: `{"a":01}`},
		{name: "plus_number", arguments: `{"a":+1}`},
		{name: "hex_number", arguments: `{"a":0x10}`},
		{name: "truncated_true", arguments: `{"a":tru}`},
		{name: "invalid_escape_x", arguments: `{"a":"` + backslash + `x41"}`},
		{name: "invalid_escape_u", arguments: `{"a":"` + backslash + `u12G4"}`},
		{name: "raw_newline_in_string", arguments: `{"a":"line` + string([]byte{10}) + `break"}`},
		{name: "raw_nul_in_string", arguments: `{"a":"` + string([]byte{0}) + `"}`},
		{name: "invalid_utf8_in_string", arguments: `{"a":"` + string([]byte{255, 254}) + `"}`},
		{name: "inline_comment", arguments: `{"a":1 /*comment*/}`},
		{name: "lone_surrogate_escape", arguments: `{"a":"` + backslash + `ud800"}`},
	}
}

func TestGetToolCallJSONString_AppendedEncodeErrorCandidates(t *testing.T) {
	for i, tc := range toolCallJSONEncodeCandidatesForTest() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			calls := []models.ChatToolCall{
				{
					ID:   fmt.Sprintf("call-encode-candidate-%d", i),
					Type: models.ToolTypeFunction,
					Function: models.ChatToolCallFunction{
						Name:      "candidate_fn",
						Arguments: tc.arguments,
					},
				},
			}

			got, err := GetToolCallJSONString(&calls)
			require.NoError(t, err)
			if tc.mustBeEmpty {
				require.Empty(t, got)
				return
			}
			if got != "" {
				require.Contains(t, got, "candidate_fn")
			}
		})
	}
}

func TestGetToolCallJSONStringFromFunctionCall_AppendedEncodeErrorCandidates(t *testing.T) {
	for _, tc := range toolCallJSONEncodeCandidatesForTest() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			call := &models.ChatCompletionFunctionCall{
				Name:      "candidate_fn",
				Arguments: tc.arguments,
			}

			got, err := GetToolCallJSONStringFromFunctionCall(call)
			if tc.mustBeEmpty {
				require.Error(t, err)
				require.Empty(t, got)
				return
			}
			if err != nil {
				require.Empty(t, got)
				return
			}
			require.NotEmpty(t, got)
			require.Contains(t, got, "candidate_fn")
		})
	}
}

func TestGetToolCallJSONString_AppendedLargeArgumentsPreservesValidCalls(t *testing.T) {
	payload := make([]byte, 0, 4096)
	payload = append(payload, `{"data":"`...)
	for i := 0; i < 4096; i++ {
		payload = append(payload, byte('a'+i%26))
	}
	payload = append(payload, `"}`...)

	calls := []models.ChatToolCall{
		{
			ID:   "call-large-valid-before",
			Type: models.ToolTypeFunction,
			Function: models.ChatToolCallFunction{
				Name:      "valid_before_large",
				Arguments: `{"ok":true}`,
			},
		},
		{
			ID:   "call-large-payload",
			Type: models.ToolTypeFunction,
			Function: models.ChatToolCallFunction{
				Name:      "large_fn",
				Arguments: string(payload),
			},
		},
		{
			ID:   "call-large-valid-after",
			Type: models.ToolTypeFunction,
			Function: models.ChatToolCallFunction{
				Name:      "valid_after_large",
				Arguments: `{"ok":true}`,
			},
		},
	}

	got, err := GetToolCallJSONString(&calls)
	require.NoError(t, err)
	require.NotEmpty(t, got)
	require.Contains(t, got, "valid_before_large")
	require.Contains(t, got, "valid_after_large")
	if len(got) > len(payload) {
		require.Contains(t, got, "large_fn")
	}
}

func TestGetToolCallJSONStringFromFunctionCall_AppendedLargeArguments(t *testing.T) {
	payload := make([]byte, 0, 4096)
	payload = append(payload, `{"data":"`...)
	for i := 0; i < 4096; i++ {
		payload = append(payload, byte('a'+i%26))
	}
	payload = append(payload, `"}`...)

	call := &models.ChatCompletionFunctionCall{
		Name:      "large_fn",
		Arguments: string(payload),
	}

	got, err := GetToolCallJSONStringFromFunctionCall(call)
	if err != nil {
		require.Empty(t, got)
		return
	}
	require.NotEmpty(t, got)
	require.Contains(t, got, "large_fn")
}
