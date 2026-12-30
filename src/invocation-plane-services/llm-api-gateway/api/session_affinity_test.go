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
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	echo "github.com/labstack/echo/v4"

	openairesponses "github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/api/adapters/openairesponses"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/models"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/ratelimit"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/requestctx"
)

func rateLimitResultForInternalTest(limit, requested int64) *ratelimit.RateLimitResult {
	return &ratelimit.RateLimitResult{
		CurrentValue: limit,
		Requested:    requested,
		RateLimit: ratelimit.RateLimit{
			Limit:  limit,
			Period: time.Minute,
		},
	}
}

func TestTighterOversizedTieBreaking(t *testing.T) {
	t.Parallel()

	result := rateLimitResultForInternalTest(100, 150)
	previous := rateLimitResultForInternalTest(100, 160)
	cases := []struct {
		name    string
		dim     ratelimit.LimitDimension
		prevDim ratelimit.LimitDimension
		result  *ratelimit.RateLimitResult
		prev    *ratelimit.RateLimitResult
		want    bool
	}{
		{name: "first oversized candidate", dim: "tokens_minute", result: result, want: true},
		{name: "smaller limit", dim: "tokens_minute", prevDim: "tokens_hour", result: rateLimitResultForInternalTest(50, 80), prev: previous, want: true},
		{name: "larger limit", dim: "tokens_minute", prevDim: "tokens_hour", result: rateLimitResultForInternalTest(200, 220), prev: previous, want: false},
		{name: "equal limit lexical winner", dim: "tokens_day", prevDim: "tokens_hour", result: result, prev: previous, want: true},
		{name: "equal limit lexical loser", dim: "tokens_hour", prevDim: "tokens_day", result: result, prev: previous, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tighterOversized(tc.dim, tc.result, tc.prevDim, tc.prev); got != tc.want {
				t.Fatalf("tighterOversized() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestMergeRateLimitContextsKeepsFirstOnlyGroupsAndRecalculates(t *testing.T) {
	t.Parallel()

	firstMinute := rateLimitResultForInternalTest(100, 10)
	firstDay := rateLimitResultForInternalTest(700, 10)
	firstOnlyGroup := rateLimitResultForInternalTest(500, 310)
	secondMinute := rateLimitResultForInternalTest(300, 280)
	secondHour := rateLimitResultForInternalTest(1000, 10)
	first := &RateLimitContext{Results: rateLimitResults{
		{ratelimit.TokensPerMinute: firstMinute, ratelimit.TokensPerDay: firstDay},
		{ratelimit.TokensPerMinute: firstOnlyGroup},
	}}
	second := &RateLimitContext{Results: rateLimitResults{
		{ratelimit.TokensPerMinute: secondMinute, ratelimit.TokensPerHour: secondHour},
	}}
	first.calculateStats()

	merged := mergeRateLimitContexts(first, second)
	if merged == nil || merged == first || merged == second {
		t.Fatalf("mergeRateLimitContexts() = %p, want a distinct non-nil context", merged)
	}
	if len(merged.Results) != 2 || merged.Results[0][ratelimit.TokensPerMinute] != secondMinute ||
		merged.Results[0][ratelimit.TokensPerDay] != firstDay ||
		merged.Results[0][ratelimit.TokensPerHour] != secondHour ||
		merged.Results[1][ratelimit.TokensPerMinute] != firstOnlyGroup {
		t.Fatalf("merged results = %#v, want overlaid first group and preserved second first-only group", merged.Results)
	}
	if merged.Stats.RemainingTokens == nil || *merged.Stats.RemainingTokens != 20 {
		t.Fatalf("merged remaining tokens = %v, want 20", merged.Stats.RemainingTokens)
	}
	if first.Results[0][ratelimit.TokensPerMinute] != firstMinute || first.Results[0][ratelimit.TokensPerHour] != nil ||
		second.Results[0][ratelimit.TokensPerMinute] != secondMinute {
		t.Fatal("mergeRateLimitContexts() mutated an input result map")
	}
}

func TestMergeRateLimitContextsNilInputsAreIdentity(t *testing.T) {
	t.Parallel()

	first, second := &RateLimitContext{}, &RateLimitContext{}
	if got := mergeRateLimitContexts(nil, second); got != second {
		t.Fatalf("mergeRateLimitContexts(nil, second) = %p, want %p", got, second)
	}
	if got := mergeRateLimitContexts(first, nil); got != first {
		t.Fatalf("mergeRateLimitContexts(first, nil) = %p, want %p", got, first)
	}
	if got := mergeRateLimitContexts(nil, nil); got != nil {
		t.Fatalf("mergeRateLimitContexts(nil, nil) = %p, want nil", got)
	}
}

func TestApplyResponsesSessionAffinityRejectsMalformedRawInputItem(t *testing.T) {
	t.Parallel()

	ctx := newSessionAffinityTestContext()
	request := &openairesponses.CreateRequest{
		Input: openairesponses.Input{
			Items: []openairesponses.InputItem{{Raw: json.RawMessage("{")}},
		},
	}

	err := applyResponsesSessionAffinity(ctx, request)
	if err == nil {
		t.Fatal("applyResponsesSessionAffinity returned nil error")
	}
	httpErr, ok := err.(*echo.HTTPError)
	if !ok || httpErr.Code != http.StatusBadRequest {
		t.Fatalf("error = %#v, want *echo.HTTPError with status %d", err, http.StatusBadRequest)
	}
	if got := fmt.Sprint(httpErr.Message); !strings.HasPrefix(got, "marshal response input for session affinity:") {
		t.Fatalf("message = %q, want response input marshal diagnostic", got)
	}
}

func TestApplyChatSessionAffinityRejectsMalformedRawMessage(t *testing.T) {
	t.Parallel()

	ctx := newSessionAffinityTestContext()
	messages := []models.ChatMessage{{Raw: json.RawMessage("{")}}
	request := &models.ChatCompletionRequest{Messages: &messages}

	err := applyChatSessionAffinity(ctx, request)
	if err == nil {
		t.Fatal("applyChatSessionAffinity returned nil error")
	}
	httpErr, ok := err.(*echo.HTTPError)
	if !ok || httpErr.Code != http.StatusBadRequest {
		t.Fatalf("error = %#v, want *echo.HTTPError with status %d", err, http.StatusBadRequest)
	}
	if got := fmt.Sprint(httpErr.Message); !strings.HasPrefix(got, "marshal chat messages for session affinity:") {
		t.Fatalf("message = %q, want chat messages marshal diagnostic", got)
	}
}

func TestApplyResponsesSessionAffinityPrefersConversationOverHeader(t *testing.T) {
	t.Parallel()

	ctx := newSessionAffinityTestContext()
	ctx.Request().Header.Set(HeaderMultiTurnSessionID, "header-session")
	conversationID := "conversation-session"
	request := &openairesponses.CreateRequest{
		Conversation: &openairesponses.Conversation{ID: &conversationID},
	}

	if err := applyResponsesSessionAffinity(ctx, request); err != nil {
		t.Fatalf("applyResponsesSessionAffinity: %v", err)
	}

	reqCtx := ctx.RequestContext()
	if reqCtx.SessionID != conversationID {
		t.Fatalf("SessionID = %q, want %q", reqCtx.SessionID, conversationID)
	}
	if reqCtx.SessionSource != sessionAffinitySourceConv {
		t.Fatalf("SessionSource = %q, want %q", reqCtx.SessionSource, sessionAffinitySourceConv)
	}
	if !strings.HasPrefix(reqCtx.CacheAffinityKey, "mt:v1:session:") {
		t.Fatalf("CacheAffinityKey = %q, want session source", reqCtx.CacheAffinityKey)
	}
	if strings.Contains(reqCtx.CacheAffinityKey, conversationID) {
		t.Fatalf("CacheAffinityKey leaks raw conversation ID: %q", reqCtx.CacheAffinityKey)
	}
}

func TestApplyResponsesSessionAffinityPrefersPromptCacheKeyOverConversation(t *testing.T) {
	t.Parallel()

	ctx := newSessionAffinityTestContext()
	ctx.Request().Header.Set(HeaderMultiTurnSessionID, "header-session")
	promptCacheKey := "prompt-cache-session"
	conversationID := "conversation-session"
	request := &openairesponses.CreateRequest{
		PromptCacheKey: &promptCacheKey,
		Conversation:   &openairesponses.Conversation{ID: &conversationID},
	}

	if err := applyResponsesSessionAffinity(ctx, request); err != nil {
		t.Fatalf("applyResponsesSessionAffinity: %v", err)
	}

	reqCtx := ctx.RequestContext()
	if reqCtx.SessionID != promptCacheKey {
		t.Fatalf("SessionID = %q, want %q", reqCtx.SessionID, promptCacheKey)
	}
	if reqCtx.SessionSource != sessionAffinitySourcePrompt {
		t.Fatalf("SessionSource = %q, want %q", reqCtx.SessionSource, sessionAffinitySourcePrompt)
	}
	if !strings.HasPrefix(reqCtx.CacheAffinityKey, "mt:v1:session:") {
		t.Fatalf("CacheAffinityKey = %q, want session source", reqCtx.CacheAffinityKey)
	}
	if strings.Contains(reqCtx.CacheAffinityKey, promptCacheKey) ||
		strings.Contains(reqCtx.CacheAffinityKey, conversationID) ||
		strings.Contains(reqCtx.CacheAffinityKey, "header-session") {
		t.Fatalf("CacheAffinityKey leaks raw session value: %q", reqCtx.CacheAffinityKey)
	}
}

func TestApplyResponsesSessionAffinityWhitespaceOnlyPromptCacheKeyFallsBackToConversation(t *testing.T) {
	t.Parallel()

	ctx := newSessionAffinityTestContext()
	ctx.Request().Header.Set(HeaderMultiTurnSessionID, "header-session")
	promptCacheKey := "   "
	conversationID := "conversation-session"
	request := &openairesponses.CreateRequest{
		PromptCacheKey: &promptCacheKey,
		Conversation:   &openairesponses.Conversation{ID: &conversationID},
	}

	if err := applyResponsesSessionAffinity(ctx, request); err != nil {
		t.Fatalf("applyResponsesSessionAffinity: %v", err)
	}

	reqCtx := ctx.RequestContext()
	if reqCtx.SessionSource != sessionAffinitySourceConv || reqCtx.SessionID != conversationID {
		t.Fatalf("session = %q from %q, want %q from %q",
			reqCtx.SessionID, reqCtx.SessionSource, conversationID, sessionAffinitySourceConv)
	}
}

func TestApplyResponsesSessionAffinityPassesThroughPromptCacheKeyIssuedByGateway(t *testing.T) {
	t.Parallel()

	ctx := newSessionAffinityTestContext()
	promptCacheKey := "mt:v1:payload:" + strings.Repeat("a", 64)
	request := &openairesponses.CreateRequest{
		PromptCacheKey: &promptCacheKey,
	}

	if err := applyResponsesSessionAffinity(ctx, request); err != nil {
		t.Fatalf("applyResponsesSessionAffinity: %v", err)
	}

	reqCtx := ctx.RequestContext()
	if reqCtx.SessionID != promptCacheKey {
		t.Fatalf("SessionID = %q, want %q", reqCtx.SessionID, promptCacheKey)
	}
	if reqCtx.CacheAffinityKey != promptCacheKey {
		t.Fatalf("CacheAffinityKey = %q, want %q", reqCtx.CacheAffinityKey, promptCacheKey)
	}
}

func TestApplyResponsesSessionAffinityReusesReturnedBodyIDFromHeader(t *testing.T) {
	t.Parallel()

	first := newSessionAffinityTestContext()
	promptCacheKey := "body-session"
	firstRequest := &openairesponses.CreateRequest{
		PromptCacheKey: &promptCacheKey,
	}

	if err := applyResponsesSessionAffinity(first, firstRequest); err != nil {
		t.Fatalf("first applyResponsesSessionAffinity: %v", err)
	}
	firstReqCtx := first.RequestContext()

	second := newSessionAffinityTestContext()
	second.Request().Header.Set(HeaderMultiTurnSessionID, firstReqCtx.SessionID)
	secondRequest := &openairesponses.CreateRequest{}

	if err := applyResponsesSessionAffinity(second, secondRequest); err != nil {
		t.Fatalf("second applyResponsesSessionAffinity: %v", err)
	}
	secondReqCtx := second.RequestContext()

	if secondReqCtx.SessionID != firstReqCtx.SessionID {
		t.Fatalf("second SessionID = %q, want %q", secondReqCtx.SessionID, firstReqCtx.SessionID)
	}
	if secondReqCtx.SessionSource != sessionAffinitySourceHeader {
		t.Fatalf("second SessionSource = %q, want %q", secondReqCtx.SessionSource, sessionAffinitySourceHeader)
	}
	if secondReqCtx.CacheAffinityKey != firstReqCtx.CacheAffinityKey {
		t.Fatalf("second CacheAffinityKey = %q, want %q", secondReqCtx.CacheAffinityKey, firstReqCtx.CacheAffinityKey)
	}
}

func TestApplyChatSessionAffinityReusesGeneratedPayloadIDFromHeader(t *testing.T) {
	t.Parallel()

	first := newSessionAffinityTestContext()
	firstRequest := &models.ChatCompletionRequest{
		Messages: &[]models.ChatMessage{
			{
				Role:    models.ChatCompletionRoleUser,
				Content: models.SingleTextContent("hello"),
			},
		},
	}

	if err := applyChatSessionAffinity(first, firstRequest); err != nil {
		t.Fatalf("first applyChatSessionAffinity: %v", err)
	}
	firstReqCtx := first.RequestContext()
	if !strings.HasPrefix(firstReqCtx.SessionID, "mt:v1:payload:") {
		t.Fatalf("first SessionID = %q, want generated payload ID", firstReqCtx.SessionID)
	}

	second := newSessionAffinityTestContext()
	second.Request().Header.Set(HeaderMultiTurnSessionID, firstReqCtx.SessionID)
	secondRequest := &models.ChatCompletionRequest{
		Messages: &[]models.ChatMessage{
			{
				Role:    models.ChatCompletionRoleUser,
				Content: models.SingleTextContent("different follow-up"),
			},
		},
	}

	if err := applyChatSessionAffinity(second, secondRequest); err != nil {
		t.Fatalf("second applyChatSessionAffinity: %v", err)
	}
	secondReqCtx := second.RequestContext()

	if secondReqCtx.SessionID != firstReqCtx.SessionID {
		t.Fatalf("second SessionID = %q, want %q", secondReqCtx.SessionID, firstReqCtx.SessionID)
	}
	if secondReqCtx.SessionSource != sessionAffinitySourceHeader {
		t.Fatalf("second SessionSource = %q, want %q", secondReqCtx.SessionSource, sessionAffinitySourceHeader)
	}
	if secondReqCtx.CacheAffinityKey != firstReqCtx.CacheAffinityKey {
		t.Fatalf("second CacheAffinityKey = %q, want %q", secondReqCtx.CacheAffinityKey, firstReqCtx.CacheAffinityKey)
	}
}

func TestApplyChatSessionAffinityPrefersPromptCacheKeyOverHeader(t *testing.T) {
	t.Parallel()

	ctx := newSessionAffinityTestContext()
	ctx.Request().Header.Set(HeaderMultiTurnSessionID, "header-session")
	promptCacheKey := "prompt-cache-session"
	request := &models.ChatCompletionRequest{
		PromptCacheKey: &promptCacheKey,
	}

	if err := applyChatSessionAffinity(ctx, request); err != nil {
		t.Fatalf("applyChatSessionAffinity: %v", err)
	}

	reqCtx := ctx.RequestContext()
	if reqCtx.SessionID != promptCacheKey {
		t.Fatalf("SessionID = %q, want %q", reqCtx.SessionID, promptCacheKey)
	}
	if reqCtx.SessionSource != sessionAffinitySourcePrompt {
		t.Fatalf("SessionSource = %q, want %q", reqCtx.SessionSource, sessionAffinitySourcePrompt)
	}
	if !strings.HasPrefix(reqCtx.CacheAffinityKey, "mt:v1:session:") {
		t.Fatalf("CacheAffinityKey = %q, want session source", reqCtx.CacheAffinityKey)
	}
	if strings.Contains(reqCtx.CacheAffinityKey, promptCacheKey) ||
		strings.Contains(reqCtx.CacheAffinityKey, "header-session") {
		t.Fatalf("CacheAffinityKey leaks raw session value: %q", reqCtx.CacheAffinityKey)
	}

	second := newSessionAffinityTestContext()
	secondRequest := &models.ChatCompletionRequest{PromptCacheKey: &promptCacheKey}
	if err := applyChatSessionAffinity(second, secondRequest); err != nil {
		t.Fatalf("second applyChatSessionAffinity: %v", err)
	}
	if second.RequestContext().CacheAffinityKey != reqCtx.CacheAffinityKey {
		t.Fatalf("second CacheAffinityKey = %q, want %q", second.RequestContext().CacheAffinityKey, reqCtx.CacheAffinityKey)
	}
}

func TestApplyChatSessionAffinityPassesThroughPromptCacheKeyIssuedByGateway(t *testing.T) {
	t.Parallel()

	ctx := newSessionAffinityTestContext()
	promptCacheKey := "mt:v1:payload:" + strings.Repeat("a", 64)
	request := &models.ChatCompletionRequest{
		PromptCacheKey: &promptCacheKey,
	}

	if err := applyChatSessionAffinity(ctx, request); err != nil {
		t.Fatalf("applyChatSessionAffinity: %v", err)
	}

	reqCtx := ctx.RequestContext()
	if reqCtx.SessionID != promptCacheKey {
		t.Fatalf("SessionID = %q, want %q", reqCtx.SessionID, promptCacheKey)
	}
	if reqCtx.CacheAffinityKey != promptCacheKey {
		t.Fatalf("CacheAffinityKey = %q, want %q", reqCtx.CacheAffinityKey, promptCacheKey)
	}
}

func TestApplyChatSessionAffinityEmptyPromptCacheKeyFallsBackToHeader(t *testing.T) {
	t.Parallel()

	ctx := newSessionAffinityTestContext()
	ctx.Request().Header.Set(HeaderMultiTurnSessionID, "header-session")
	promptCacheKey := ""
	request := &models.ChatCompletionRequest{
		PromptCacheKey: &promptCacheKey,
	}

	if err := applyChatSessionAffinity(ctx, request); err != nil {
		t.Fatalf("applyChatSessionAffinity: %v", err)
	}

	reqCtx := ctx.RequestContext()
	if reqCtx.SessionID != "header-session" {
		t.Fatalf("SessionID = %q, want header-session", reqCtx.SessionID)
	}
	if reqCtx.SessionSource != sessionAffinitySourceHeader {
		t.Fatalf("SessionSource = %q, want %q", reqCtx.SessionSource, sessionAffinitySourceHeader)
	}
}

func TestApplyChatSessionAffinityRejectsInvalidPromptCacheKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		promptCacheKey string
		wantMessage    string
	}{
		{
			name:           "oversized",
			promptCacheKey: strings.Repeat("a", sessionIDMaxLen+1),
			wantMessage:    "must be at most 256 bytes",
		},
		{
			name:           "control character",
			promptCacheKey: "prompt\ncache",
			wantMessage:    "must not contain control characters",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctx := newSessionAffinityTestContext()
			request := &models.ChatCompletionRequest{
				PromptCacheKey: &test.promptCacheKey,
			}

			err := applyChatSessionAffinity(ctx, request)
			if err == nil {
				t.Fatal("applyChatSessionAffinity returned nil error")
			}
			httpErr, ok := err.(*echo.HTTPError)
			if !ok {
				t.Fatalf("error = %T, want *echo.HTTPError", err)
			}
			if httpErr.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d", httpErr.Code, http.StatusBadRequest)
			}
			if !strings.Contains(fmt.Sprint(httpErr.Message), test.wantMessage) {
				t.Fatalf("message = %q, want substring %q", httpErr.Message, test.wantMessage)
			}
		})
	}
}

func TestApplyChatSessionAffinityRejectsInvalidHeaderBeforePromptCacheKey(t *testing.T) {
	t.Parallel()

	ctx := newSessionAffinityTestContext()
	ctx.Request().Header.Set(HeaderMultiTurnSessionID, "bad\nsession")
	promptCacheKey := "valid-prompt-cache-session"
	request := &models.ChatCompletionRequest{
		PromptCacheKey: &promptCacheKey,
	}

	err := applyChatSessionAffinity(ctx, request)
	if err == nil {
		t.Fatal("applyChatSessionAffinity returned nil error")
	}
	httpErr, ok := err.(*echo.HTTPError)
	if !ok {
		t.Fatalf("error = %T, want *echo.HTTPError", err)
	}
	if httpErr.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", httpErr.Code, http.StatusBadRequest)
	}
	if !strings.Contains(fmt.Sprint(httpErr.Message), HeaderMultiTurnSessionID+" is invalid") {
		t.Fatalf("message = %q, want invalid header error", httpErr.Message)
	}
}

func TestApplyChatSessionAffinityDoesNotOverwriteExistingResponsesAffinity(t *testing.T) {
	t.Parallel()

	ctx := newSessionAffinityTestContext()
	ctx.RequestContext().SessionID = "prompt-cache-session"
	ctx.RequestContext().SessionSource = sessionAffinitySourcePrompt
	ctx.RequestContext().CacheAffinityKey = "mt:v1:prompt_cache_key:existing"

	request := &models.ChatCompletionRequest{
		Messages: &[]models.ChatMessage{
			{
				Role:    models.ChatCompletionRoleUser,
				Content: models.SingleTextContent("hello"),
			},
		},
	}
	if err := applyChatSessionAffinity(ctx, request); err != nil {
		t.Fatalf("applyChatSessionAffinity: %v", err)
	}

	reqCtx := ctx.RequestContext()
	if reqCtx.SessionID != "prompt-cache-session" {
		t.Fatalf("SessionID = %q, want prompt-cache-session", reqCtx.SessionID)
	}
	if reqCtx.CacheAffinityKey != "mt:v1:prompt_cache_key:existing" {
		t.Fatalf("CacheAffinityKey = %q, want existing value", reqCtx.CacheAffinityKey)
	}
}

func newSessionAffinityTestContext() *GatewayContext {
	e := echo.New()
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	rec := httptest.NewRecorder()
	ctx := NewGatewayContext(e.NewContext(req, rec))
	ctx.store.Set(contextKeyRequestContext, &requestctx.RequestContext{
		RequestID:  "req-session-test",
		RoutingKey: "fn-test",
	})
	return ctx
}

// replayAffinity runs one request through an endpoint's session affinity.
// bodyKey is the body session field and header is x-multi-turn-session-id;
// an empty string leaves that input out.
type replayAffinity func(t *testing.T, bodyKey, header, text string) *requestctx.RequestContext

func chatReplayAffinity(t *testing.T, bodyKey, header, text string) *requestctx.RequestContext {
	t.Helper()
	ctx := newSessionAffinityTestContext()
	if header != "" {
		ctx.Request().Header.Set(HeaderMultiTurnSessionID, header)
	}
	request := &models.ChatCompletionRequest{
		Messages: &[]models.ChatMessage{{Role: models.ChatCompletionRoleUser, Content: models.SingleTextContent(text)}},
	}
	if bodyKey != "" {
		request.PromptCacheKey = &bodyKey
	}
	if err := applyChatSessionAffinity(ctx, request); err != nil {
		t.Fatalf("applyChatSessionAffinity: %v", err)
	}
	return ctx.RequestContext()
}

func responsesReplayAffinity(isConversationID bool) replayAffinity {
	return func(t *testing.T, bodyKey, header, text string) *requestctx.RequestContext {
		t.Helper()
		ctx := newSessionAffinityTestContext()
		if header != "" {
			ctx.Request().Header.Set(HeaderMultiTurnSessionID, header)
		}
		item := openairesponses.InputItem{Raw: []byte(`{"role":"user","content":"` + text + `"}`)}
		input := openairesponses.Input{Items: []openairesponses.InputItem{item}}
		request := &openairesponses.CreateRequest{Input: input}
		if bodyKey != "" && isConversationID {
			request.Conversation = &openairesponses.Conversation{ID: &bodyKey}
		} else if bodyKey != "" {
			request.PromptCacheKey = &bodyKey
		}
		if err := applyResponsesSessionAffinity(ctx, request); err != nil {
			t.Fatalf("applyResponsesSessionAffinity: %v", err)
		}
		return ctx.RequestContext()
	}
}

var bodySessionEndpoints = []struct {
	name  string
	apply replayAffinity
}{
	{"chat prompt_cache_key", chatReplayAffinity},
	{"responses prompt_cache_key", responsesReplayAffinity(false)},
	{"responses conversation.id", responsesReplayAffinity(true)},
}

func TestSessionAffinityReplayKeepsAffinityKey(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name               string
		firstKey           string // body session field on turn 1; "" lets the gateway return a payload ID
		isReplayedAsHeader bool   // false: replayed as the body session field
	}{
		{"plain key replayed as header", "body-session", true},
		{"internal space replayed as header", "body session", true},
		{"generated ID replayed as header", "", true},
		{"derived-shaped key replayed as header", "mt:v1:payload:" + strings.Repeat("a", 64), true},
		{"outer-space key replayed as header", " body-session ", true},
		{"outer tab key replayed as header", "\tbody-session\t", true},
		{"generated ID replayed as body key", "", false},
	}
	for _, endpoint := range bodySessionEndpoints {
		for _, tc := range cases {
			t.Run(endpoint.name+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				first := endpoint.apply(t, tc.firstKey, "", "turn one")
				// HTTP drops outer whitespace from the returned header.
				returned := strings.TrimSpace(first.SessionID)
				var second *requestctx.RequestContext
				if tc.isReplayedAsHeader {
					second = endpoint.apply(t, "", returned, "turn two")
				} else {
					second = endpoint.apply(t, returned, "", "turn two")
				}
				if second.CacheAffinityKey != first.CacheAffinityKey {
					t.Fatalf("affinity key changed on replay: first %q (%s), replay %q (%s)",
						first.CacheAffinityKey, first.SessionSource, second.CacheAffinityKey, second.SessionSource)
				}
			})
		}
	}
}

func TestSessionAffinityPassesThroughOnlyKeysIssuedByGateway(t *testing.T) {
	t.Parallel()

	digest := strings.Repeat("a", 64)
	cases := []struct {
		name            string
		value           string
		isPassedThrough bool
	}{
		{"issued payload ID", "mt:v1:payload:" + digest, true},
		{"issued session hash", "mt:v1:session:" + digest, true},
		{"other label", "mt:v1:prefix:" + digest, false},
		{"empty label", "mt:v1::" + digest, false},
		{"upper-case hex", "mt:v1:payload:" + strings.Repeat("A", 64), false},
		{"non-ASCII label", "mt:v1:caf\xc3\xa9:" + digest, false},
		{"short digest", "mt:v1:payload:" + digest[:63], false},
	}
	for _, tc := range cases {
		want := affinityKey(sessionAffinitySourceSession, []byte(tc.value))
		if tc.isPassedThrough {
			want = tc.value
		}
		t.Run(tc.name+"/header", func(t *testing.T) {
			t.Parallel()
			if got := chatReplayAffinity(t, "", tc.value, "turn").CacheAffinityKey; got != want {
				t.Fatalf("CacheAffinityKey = %q, want %q", got, want)
			}
		})
		t.Run(tc.name+"/body", func(t *testing.T) {
			t.Parallel()
			if got := chatReplayAffinity(t, tc.value, "", "turn").CacheAffinityKey; got != want {
				t.Fatalf("CacheAffinityKey = %q, want %q", got, want)
			}
		})
	}
}

func TestSessionAffinityWhitespaceOnlyBodyValueFallsBackToHeader(t *testing.T) {
	t.Parallel()

	for _, endpoint := range bodySessionEndpoints {
		t.Run(endpoint.name, func(t *testing.T) {
			t.Parallel()
			reqCtx := endpoint.apply(t, "   ", "header-session", "turn")
			if reqCtx.SessionSource != sessionAffinitySourceHeader || reqCtx.SessionID != "header-session" {
				t.Fatalf("session = %q from %q, want header-session from header",
					reqCtx.SessionID, reqCtx.SessionSource)
			}
		})
	}
}

func TestApplyChatSessionAffinityTrimsPromptCacheKey(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name           string
		promptCacheKey string
	}{
		{"outer spaces", " body-session "},
		{"outer tab and newline", "\tbody-session\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := newSessionAffinityTestContext()
			promptCacheKey := tc.promptCacheKey
			request := &models.ChatCompletionRequest{PromptCacheKey: &promptCacheKey}

			if err := applyChatSessionAffinity(ctx, request); err != nil {
				t.Fatalf("applyChatSessionAffinity: %v", err)
			}

			reqCtx := ctx.RequestContext()
			if reqCtx.SessionSource != sessionAffinitySourcePrompt || reqCtx.SessionID != "body-session" {
				t.Fatalf("session = %q from %q, want body-session from prompt_cache_key",
					reqCtx.SessionID, reqCtx.SessionSource)
			}
			want := affinityKey(sessionAffinitySourceSession, []byte("body-session"))
			if reqCtx.CacheAffinityKey != want {
				t.Fatalf("CacheAffinityKey = %q, want %q", reqCtx.CacheAffinityKey, want)
			}
			// The upstream request body keeps the raw value.
			if *request.PromptCacheKey != tc.promptCacheKey {
				t.Fatalf("PromptCacheKey = %q, want raw %q", *request.PromptCacheKey, tc.promptCacheKey)
			}
		})
	}
}
