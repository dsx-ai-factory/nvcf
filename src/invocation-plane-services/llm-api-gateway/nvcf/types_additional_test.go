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

package nvcf

import "testing"

func TestInvocationAuthResponseCloneNilReceiverAdditional(t *testing.T) {
	var response *InvocationAuthResponse
	cloned := response.clone()
	if cloned != nil {
		t.Fatalf("(*InvocationAuthResponse)(nil).clone() = %#v, want nil", cloned)
	}
}

func TestInvocationAuthResponseCloneNilAndEmptyMutableFieldsAdditional(t *testing.T) {
	t.Run("nil mutable fields remain nil", func(t *testing.T) {
		original := &InvocationAuthResponse{
			RoutingKey:                  "route",
			ClientAuthID:                "client",
			ProjectID:                   "project",
			AuthContext:                 nil,
			RateLimitKey:                "rate",
			ModelSpecs:                  nil,
			Priority:                    nil,
			AccountInputTokenRateLimit:  "input-limit",
			AccountOutputTokenRateLimit: "output-limit",
		}

		cloned := original.clone()
		if cloned == nil {
			t.Fatal("clone() returned nil")
		}
		if cloned.AuthContext != nil {
			t.Errorf("clone().AuthContext = %#v, want nil", cloned.AuthContext)
		}
		if cloned.ModelSpecs != nil {
			t.Errorf("clone().ModelSpecs = %#v, want nil", cloned.ModelSpecs)
		}
		if cloned.Priority != nil {
			t.Errorf("clone().Priority = %#v, want nil", cloned.Priority)
		}
		if cloned.RoutingKey != original.RoutingKey ||
			cloned.ClientAuthID != original.ClientAuthID ||
			cloned.ProjectID != original.ProjectID ||
			cloned.RateLimitKey != original.RateLimitKey ||
			cloned.AccountInputTokenRateLimit != original.AccountInputTokenRateLimit ||
			cloned.AccountOutputTokenRateLimit != original.AccountOutputTokenRateLimit {
			t.Errorf("clone() scalar fields differ: got %#v, want %#v", cloned, original)
		}
	})

	t.Run("empty non-nil maps and slices remain isolated", func(t *testing.T) {
		original := &InvocationAuthResponse{
			AuthContext: map[string]string{},
			ModelSpecs: map[string]ModelSpec{
				"empty-uris": {URIs: []string{}},
				"nil-uris":   {URIs: nil},
			},
		}

		cloned := original.clone()
		if cloned == nil {
			t.Fatal("clone() returned nil")
		}
		if cloned.AuthContext == nil || len(cloned.AuthContext) != 0 {
			t.Errorf("clone().AuthContext = %#v, want non-nil empty map", cloned.AuthContext)
		}
		if cloned.ModelSpecs == nil || len(cloned.ModelSpecs) != 2 {
			t.Fatalf("clone().ModelSpecs = %#v, want non-nil map with 2 entries", cloned.ModelSpecs)
		}

		emptyURIs := cloned.ModelSpecs["empty-uris"].URIs
		if emptyURIs == nil || len(emptyURIs) != 0 {
			t.Errorf("empty-uris.URIs = %#v, want non-nil empty slice", emptyURIs)
		}

		nilURIs := cloned.ModelSpecs["nil-uris"].URIs
		if nilURIs != nil {
			t.Errorf("nil-uris.URIs = %#v, want nil slice", nilURIs)
		}

		cloned.AuthContext["added"] = "value"
		if len(original.AuthContext) != 0 {
			t.Errorf("mutating clone AuthContext changed original: %#v", original.AuthContext)
		}

		cloned.ModelSpecs["added"] = ModelSpec{URIs: []string{"uri"}}
		if _, ok := original.ModelSpecs["added"]; ok {
			t.Errorf("mutating clone ModelSpecs changed original: %#v", original.ModelSpecs)
		}

		emptyModelSpecsOriginal := &InvocationAuthResponse{
			ModelSpecs: map[string]ModelSpec{},
		}
		emptyModelSpecsClone := emptyModelSpecsOriginal.clone()
		if emptyModelSpecsClone.ModelSpecs == nil || len(emptyModelSpecsClone.ModelSpecs) != 0 {
			t.Errorf("clone().ModelSpecs = %#v, want non-nil empty map", emptyModelSpecsClone.ModelSpecs)
		}
		emptyModelSpecsClone.ModelSpecs["added"] = ModelSpec{}
		if len(emptyModelSpecsOriginal.ModelSpecs) != 0 {
			t.Errorf("mutating clone empty ModelSpecs changed original: %#v", emptyModelSpecsOriginal.ModelSpecs)
		}
	})
}

func TestInvocationAuthResponseCloneIsolatesMutableFieldsAdditional(t *testing.T) {
	priority := uint32(7)
	original := &InvocationAuthResponse{
		RoutingKey:   "route",
		ClientAuthID: "client",
		ProjectID:    "project",
		AuthContext: map[string]string{
			"ncaId": "orig",
			"scope": "read",
		},
		RateLimitKey: "rate",
		ModelSpecs: map[string]ModelSpec{
			"model-a": {
				URIs:           []string{"uri-a", "uri-b"},
				TokenRateLimit: "100",
				RoutingMethod:  "round_robin",
			},
			"model-b": {
				URIs: nil,
			},
		},
		Priority:                    &priority,
		AccountInputTokenRateLimit:  "input-limit",
		AccountOutputTokenRateLimit: "output-limit",
	}

	cloned := original.clone()
	if cloned == nil {
		t.Fatal("clone() returned nil")
	}
	if cloned == original {
		t.Fatal("clone() returned the original pointer")
	}

	if cloned.RoutingKey != original.RoutingKey ||
		cloned.ClientAuthID != original.ClientAuthID ||
		cloned.ProjectID != original.ProjectID ||
		cloned.RateLimitKey != original.RateLimitKey ||
		cloned.AccountInputTokenRateLimit != original.AccountInputTokenRateLimit ||
		cloned.AccountOutputTokenRateLimit != original.AccountOutputTokenRateLimit {
		t.Errorf("clone() scalar fields differ: got %#v, want %#v", cloned, original)
	}

	if cloned.AuthContext == nil {
		t.Fatal("clone().AuthContext = nil, want non-nil map")
	}
	cloned.AuthContext["ncaId"] = "changed"
	cloned.AuthContext["added"] = "added"
	delete(cloned.AuthContext, "scope")
	if got := original.AuthContext["ncaId"]; got != "orig" {
		t.Errorf("original AuthContext[ncaId] = %q, want %q", got, "orig")
	}
	if got := original.AuthContext["scope"]; got != "read" {
		t.Errorf("original AuthContext[scope] = %q, want %q", got, "read")
	}
	if _, ok := original.AuthContext["added"]; ok {
		t.Errorf("original AuthContext contains clone-added key: %#v", original.AuthContext)
	}

	if cloned.ModelSpecs == nil {
		t.Fatal("clone().ModelSpecs = nil, want non-nil map")
	}
	spec, ok := cloned.ModelSpecs["model-a"]
	if !ok {
		t.Fatal("clone().ModelSpecs is missing model-a")
	}
	if len(spec.URIs) != 2 {
		t.Fatalf("clone model-a URIs = %#v, want length 2", spec.URIs)
	}
	spec.URIs[0] = "uri-changed"
	spec.TokenRateLimit = "200"
	spec.RoutingMethod = "changed"
	cloned.ModelSpecs["model-a"] = spec
	cloned.ModelSpecs["model-c"] = ModelSpec{URIs: []string{"uri-c"}}
	delete(cloned.ModelSpecs, "model-b")

	originalSpec := original.ModelSpecs["model-a"]
	if len(originalSpec.URIs) != 2 ||
		originalSpec.URIs[0] != "uri-a" ||
		originalSpec.URIs[1] != "uri-b" {
		t.Errorf("mutating clone model-a URIs changed original: %#v", originalSpec.URIs)
	}
	if originalSpec.TokenRateLimit != "100" {
		t.Errorf("original model-a TokenRateLimit = %q, want %q", originalSpec.TokenRateLimit, "100")
	}
	if originalSpec.RoutingMethod != "round_robin" {
		t.Errorf("original model-a RoutingMethod = %q, want %q", originalSpec.RoutingMethod, "round_robin")
	}
	if _, ok := original.ModelSpecs["model-c"]; ok {
		t.Errorf("original ModelSpecs contains clone-added model-c: %#v", original.ModelSpecs)
	}
	if _, ok := original.ModelSpecs["model-b"]; !ok {
		t.Errorf("original ModelSpecs lost model-b after clone deletion: %#v", original.ModelSpecs)
	}

	if cloned.Priority == nil {
		t.Fatal("clone().Priority = nil, want non-nil")
	}
	if cloned.Priority == original.Priority {
		t.Error("clone().Priority aliases original Priority pointer")
	}
	if *cloned.Priority != 7 {
		t.Errorf("clone().Priority value = %d, want 7", *cloned.Priority)
	}
	*cloned.Priority = 99
	if *original.Priority != 7 {
		t.Errorf("mutating clone Priority changed original: got %d, want 7", *original.Priority)
	}
}

func TestDeriveRateLimitKeyAdditional(t *testing.T) {
	tests := []struct {
		name        string
		authContext map[string]string
		want        string
	}{
		{
			name:        "nil map",
			authContext: nil,
			want:        "",
		},
		{
			name:        "empty map",
			authContext: map[string]string{},
			want:        "",
		},
		{
			name: "missing key",
			authContext: map[string]string{
				"ncaID":     "wrong-case",
				"projectId": "project",
			},
			want: "",
		},
		{
			name: "present empty value",
			authContext: map[string]string{
				"ncaId": "",
			},
			want: "",
		},
		{
			name: "present value",
			authContext: map[string]string{
				"ncaId": "nca-123",
			},
			want: "nca-123",
		},
		{
			name: "present value ignores unrelated keys",
			authContext: map[string]string{
				"ncaId": "nca-123",
				"other": "value",
			},
			want: "nca-123",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := deriveRateLimitKey(tc.authContext); got != tc.want {
				t.Errorf("deriveRateLimitKey(%#v) = %q, want %q", tc.authContext, got, tc.want)
			}
		})
	}
}

func TestDeriveProjectIDAdditional(t *testing.T) {
	tests := []struct {
		name        string
		authContext map[string]string
		want        string
	}{
		{
			name:        "nil map",
			authContext: nil,
			want:        "",
		},
		{
			name:        "empty map",
			authContext: map[string]string{},
			want:        "",
		},
		{
			name: "empty values",
			authContext: map[string]string{
				"projectId":  "",
				"projectID":  "",
				"project_id": "",
			},
			want: "",
		},
		{
			name: "unrelated keys only",
			authContext: map[string]string{
				"project":   "p",
				"ProjectID": "p",
			},
			want: "",
		},
		{
			name: "projectId takes precedence",
			authContext: map[string]string{
				"projectId":  "camel",
				"projectID":  "upper",
				"project_id": "snake",
			},
			want: "camel",
		},
		{
			name: "projectID fallback when projectId empty",
			authContext: map[string]string{
				"projectId":  "",
				"projectID":  "upper",
				"project_id": "snake",
			},
			want: "upper",
		},
		{
			name: "projectID fallback when projectId absent",
			authContext: map[string]string{
				"projectID":  "upper",
				"project_id": "snake",
			},
			want: "upper",
		},
		{
			name: "project_id fallback when earlier keys empty",
			authContext: map[string]string{
				"projectId":  "",
				"projectID":  "",
				"project_id": "snake",
			},
			want: "snake",
		},
		{
			name: "project_id fallback when earlier keys absent",
			authContext: map[string]string{
				"project_id": "snake",
			},
			want: "snake",
		},
		{
			name: "only projectId present",
			authContext: map[string]string{
				"projectId": "camel",
			},
			want: "camel",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := deriveProjectID(tc.authContext); got != tc.want {
				t.Errorf("deriveProjectID(%#v) = %q, want %q", tc.authContext, got, tc.want)
			}
		})
	}
}
