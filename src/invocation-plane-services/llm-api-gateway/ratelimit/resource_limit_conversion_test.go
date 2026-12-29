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

package ratelimit

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func conversionResourceLimit(subjectKey, subjectRepr string, level LimitLevel) ResourceLimit {
	return ResourceLimit{
		SubjectKey:            subjectKey,
		SubjectRepr:           subjectRepr,
		Level:                 level,
		RequestsPerMinute:     1,
		RequestsPerDay:        2,
		TokensPerSecond:       3,
		TokensPerMinute:       4,
		TokensPerHour:         5,
		TokensPerDay:          6,
		TokensPerWeek:         7,
		TokensPerMonth:        8,
		InputTokensPerSecond:  9,
		InputTokensPerMinute:  10,
		InputTokensPerHour:    11,
		InputTokensPerDay:     12,
		InputTokensPerWeek:    13,
		InputTokensPerMonth:   14,
		OutputTokensPerSecond: 15,
		OutputTokensPerMinute: 16,
		OutputTokensPerHour:   17,
		OutputTokensPerDay:    18,
		OutputTokensPerWeek:   19,
		OutputTokensPerMonth:  20,
	}
}

func conversionOrgLimit(subjectKey, subjectRepr, orgID, functionID string) OrgLimit {
	return OrgLimit{
		SubjectKey:            subjectKey,
		SubjectRepr:           subjectRepr,
		OrgID:                 orgID,
		FunctionID:            functionID,
		RequestsPerMinute:     1,
		RequestsPerDay:        2,
		TokensPerSecond:       3,
		TokensPerMinute:       4,
		TokensPerHour:         5,
		TokensPerDay:          6,
		TokensPerWeek:         7,
		TokensPerMonth:        8,
		InputTokensPerSecond:  9,
		InputTokensPerMinute:  10,
		InputTokensPerHour:    11,
		InputTokensPerDay:     12,
		InputTokensPerWeek:    13,
		InputTokensPerMonth:   14,
		OutputTokensPerSecond: 15,
		OutputTokensPerMinute: 16,
		OutputTokensPerHour:   17,
		OutputTokensPerDay:    18,
		OutputTokensPerWeek:   19,
		OutputTokensPerMonth:  20,
	}
}

func conversionProjectLimit(subjectKey, subjectRepr, orgID, projectID, functionID string) ProjectLimit {
	return ProjectLimit{
		SubjectKey:            subjectKey,
		SubjectRepr:           subjectRepr,
		OrgID:                 orgID,
		ProjectID:             projectID,
		FunctionID:            functionID,
		RequestsPerMinute:     1,
		RequestsPerDay:        2,
		TokensPerSecond:       3,
		TokensPerMinute:       4,
		TokensPerHour:         5,
		TokensPerDay:          6,
		TokensPerWeek:         7,
		TokensPerMonth:        8,
		InputTokensPerSecond:  9,
		InputTokensPerMinute:  10,
		InputTokensPerHour:    11,
		InputTokensPerDay:     12,
		InputTokensPerWeek:    13,
		InputTokensPerMonth:   14,
		OutputTokensPerSecond: 15,
		OutputTokensPerMinute: 16,
		OutputTokensPerHour:   17,
		OutputTokensPerDay:    18,
		OutputTokensPerWeek:   19,
		OutputTokensPerMonth:  20,
	}
}

func conversionAPIKeyLimit(subjectKey, subjectRepr, apiKeyID, endpoint, functionID string) APIKeyLimit {
	return APIKeyLimit{
		SubjectKey:            subjectKey,
		SubjectRepr:           subjectRepr,
		APIKeyID:              apiKeyID,
		Endpoint:              endpoint,
		FunctionID:            functionID,
		RequestsPerMinute:     1,
		RequestsPerDay:        2,
		TokensPerSecond:       3,
		TokensPerMinute:       4,
		TokensPerHour:         5,
		TokensPerDay:          6,
		TokensPerWeek:         7,
		TokensPerMonth:        8,
		InputTokensPerSecond:  9,
		InputTokensPerMinute:  10,
		InputTokensPerHour:    11,
		InputTokensPerDay:     12,
		InputTokensPerWeek:    13,
		InputTokensPerMonth:   14,
		OutputTokensPerSecond: 15,
		OutputTokensPerMinute: 16,
		OutputTokensPerHour:   17,
		OutputTokensPerDay:    18,
		OutputTokensPerWeek:   19,
		OutputTokensPerMonth:  20,
	}
}

func TestResourceLimitConversionBranchesAndFieldCopies(t *testing.T) {
	t.Run("org explicit subject", func(t *testing.T) {
		src := conversionOrgLimit("custom-org-key", "custom org repr", "ignored-org", "ignored-fn")
		want := conversionResourceLimit("custom-org-key", "custom org repr", LevelOrg)
		if got := ResourceLimitFromOrgLimit(src); got != want {
			t.Fatalf("ResourceLimitFromOrgLimit() = %#v, want %#v", got, want)
		}
	})

	t.Run("org derived subject", func(t *testing.T) {
		src := conversionOrgLimit("", "", "org-123", "fn-9")
		want := conversionResourceLimit(
			"org_limit:org-123:function:fn-9",
			"org `org-123` function `fn-9`",
			LevelOrg,
		)
		if got := ResourceLimitFromOrgLimit(src); got != want {
			t.Fatalf("ResourceLimitFromOrgLimit() = %#v, want %#v", got, want)
		}
	})

	t.Run("project explicit subject", func(t *testing.T) {
		src := conversionProjectLimit(
			"custom-project-key",
			"custom project repr",
			"ignored-org",
			"ignored-project",
			"ignored-fn",
		)
		want := conversionResourceLimit("custom-project-key", "custom project repr", LevelProject)
		if got := ResourceLimitFromProjectLimit(src); got != want {
			t.Fatalf("ResourceLimitFromProjectLimit() = %#v, want %#v", got, want)
		}
	})

	t.Run("project derived subject with org", func(t *testing.T) {
		src := conversionProjectLimit("", "", "org-123", "project-7", "fn-9")
		want := conversionResourceLimit(
			"project_limit:org-123:project-7:function:fn-9",
			"org `org-123` project `project-7` function `fn-9`",
			LevelProject,
		)
		if got := ResourceLimitFromProjectLimit(src); got != want {
			t.Fatalf("ResourceLimitFromProjectLimit() = %#v, want %#v", got, want)
		}
	})

	t.Run("project derived subject without org", func(t *testing.T) {
		src := conversionProjectLimit("", "", "", "project-7", "fn-9")
		want := conversionResourceLimit(
			"project_limit:project-7:function:fn-9",
			"project `project-7` function `fn-9`",
			LevelProject,
		)
		if got := ResourceLimitFromProjectLimit(src); got != want {
			t.Fatalf("ResourceLimitFromProjectLimit() = %#v, want %#v", got, want)
		}
	})

	t.Run("api key explicit subject", func(t *testing.T) {
		src := conversionAPIKeyLimit(
			"custom-api-key-key",
			"custom api key repr",
			"ignored-key",
			"ignored-endpoint",
			"ignored-fn",
		)
		want := conversionResourceLimit("custom-api-key-key", "custom api key repr", LevelAPIKey)
		if got := ResourceLimitFromAPIKeyLimit(src); got != want {
			t.Fatalf("ResourceLimitFromAPIKeyLimit() = %#v, want %#v", got, want)
		}
	})

	t.Run("api key derived subject", func(t *testing.T) {
		src := conversionAPIKeyLimit("", "", "key-1", "chat.completions", "fn-9")
		want := conversionResourceLimit(
			"api_key_limit:key-1:endpoint:chat.completions:function:fn-9",
			"api key `key-1` endpoint `chat.completions` function `fn-9`",
			LevelAPIKey,
		)
		if got := ResourceLimitFromAPIKeyLimit(src); got != want {
			t.Fatalf("ResourceLimitFromAPIKeyLimit() = %#v, want %#v", got, want)
		}
	})
}

type resetRecordingLimiter struct {
	keys []string
	err  error
}

func (l *resetRecordingLimiter) CheckLimit(
	context.Context,
	string,
	RateLimit,
	int64,
	bool,
	string,
	bool,
) (*RateLimitResult, error) {
	return nil, nil
}

func (l *resetRecordingLimiter) Reset(_ context.Context, keys ...string) error {
	l.keys = append(l.keys[:0], keys...)
	return l.err
}

func TestResetAllLimitsResetsEveryDimension(t *testing.T) {
	limit := ResourceLimit{SubjectKey: "subject-1"}
	limiter := &resetRecordingLimiter{}

	if err := ResetAllLimits(limiter, limit); err != nil {
		t.Fatalf("ResetAllLimits() error = %v", err)
	}

	want := make([]string, len(allLimitDimensions))
	for i, dimension := range allLimitDimensions {
		want[i] = "subject-1:" + string(dimension)
	}
	if !reflect.DeepEqual(limiter.keys, want) {
		t.Fatalf("Reset keys = %#v, want %#v", limiter.keys, want)
	}

	resetErr := errors.New("reset failed")
	failing := &resetRecordingLimiter{err: resetErr}
	if err := ResetAllLimits(failing, limit); !errors.Is(err, resetErr) {
		t.Fatalf("ResetAllLimits() error = %v, want %v", err, resetErr)
	}
}
