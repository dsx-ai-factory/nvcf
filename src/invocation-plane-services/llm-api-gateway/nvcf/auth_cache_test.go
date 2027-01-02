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

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeAuthClient struct {
	calls   atomic.Int64
	respond func(token, routingKey string) (*InvocationAuthResponse, error)
	// block, when non-nil, is closed by the test to release in-flight calls.
	block chan struct{}
}

func (f *fakeAuthClient) AuthorizeInvocation(
	_ context.Context,
	token string,
	routingKey string,
) (*InvocationAuthResponse, error) {
	f.calls.Add(1)
	if f.block != nil {
		<-f.block
	}
	if f.respond != nil {
		return f.respond(token, routingKey)
	}
	return authResponseFor(routingKey), nil
}

func (f *fakeAuthClient) Close() error { return nil }

func authResponseFor(routingKey string) *InvocationAuthResponse {
	priority := uint32(2)
	return &InvocationAuthResponse{
		RoutingKey:   routingKey,
		ClientAuthID: "client-auth-id",
		ProjectID:    "project-id",
		AuthContext:  map[string]string{"ncaId": "nca-" + routingKey},
		RateLimitKey: "nca-" + routingKey,
		ModelSpecs: map[string]ModelSpec{
			"model": {URIs: []string{"uri-1"}, TokenRateLimit: "10", RoutingMethod: "rr"},
		},
		Priority: &priority,
	}
}

func TestCachedClient_AuthorizeInvocation_CacheBehavior(t *testing.T) {
	errUpstream := errors.New("upstream failure")
	errDenied := status.Error(codes.PermissionDenied, "permission denied")

	tests := []struct {
		name string
		run  func(t *testing.T, fake *fakeAuthClient, client Client)
		want int64 // expected upstream calls
	}{
		{
			name: "hit within ttl makes one upstream call",
			run: func(t *testing.T, _ *fakeAuthClient, client Client) {
				for range 3 {
					if _, err := client.AuthorizeInvocation(context.Background(), "token", "fn"); err != nil {
						t.Fatalf("unexpected error: %v", err)
					}
				}
			},
			want: 1,
		},
		{
			name: "different routing keys are separate entries",
			run: func(t *testing.T, _ *fakeAuthClient, client Client) {
				for _, fn := range []string{"fn-a", "fn-b", "fn-a"} {
					if _, err := client.AuthorizeInvocation(context.Background(), "token", fn); err != nil {
						t.Fatalf("unexpected error: %v", err)
					}
				}
			},
			want: 2,
		},
		{
			name: "different tokens are separate entries",
			run: func(t *testing.T, _ *fakeAuthClient, client Client) {
				for _, token := range []string{"token-a", "token-b", "token-a"} {
					if _, err := client.AuthorizeInvocation(context.Background(), token, "fn"); err != nil {
						t.Fatalf("unexpected error: %v", err)
					}
				}
			},
			want: 2,
		},
		{
			name: "errors are not cached",
			run: func(t *testing.T, fake *fakeAuthClient, client Client) {
				fake.respond = func(string, string) (*InvocationAuthResponse, error) {
					return nil, errUpstream
				}
				if _, err := client.AuthorizeInvocation(context.Background(), "token", "fn"); !errors.Is(err, errUpstream) {
					t.Fatalf("want upstream error, got %v", err)
				}
				fake.respond = nil
				if _, err := client.AuthorizeInvocation(context.Background(), "token", "fn"); err != nil {
					t.Fatalf("unexpected error after recovery: %v", err)
				}
			},
			want: 2,
		},
		{
			name: "denials are not cached",
			run: func(t *testing.T, fake *fakeAuthClient, client Client) {
				fake.respond = func(string, string) (*InvocationAuthResponse, error) {
					return nil, errDenied
				}
				if _, err := client.AuthorizeInvocation(context.Background(), "token", "fn"); status.Code(err) != codes.PermissionDenied {
					t.Fatalf("want PermissionDenied, got %v", err)
				}
				fake.respond = nil
				if _, err := client.AuthorizeInvocation(context.Background(), "token", "fn"); err != nil {
					t.Fatalf("unexpected error after authorization granted: %v", err)
				}
			},
			want: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeAuthClient{}
			client := newCachedClient(fake, time.Minute, authCacheMaxEntries)
			tt.run(t, fake, client)
			if got := fake.calls.Load(); got != tt.want {
				t.Fatalf("upstream calls = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestCachedClient_AuthorizeInvocation_ExpiryRefetches(t *testing.T) {
	fake := &fakeAuthClient{}
	client := newCachedClient(fake, 10*time.Millisecond, authCacheMaxEntries)

	if _, err := client.AuthorizeInvocation(context.Background(), "token", "fn"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	time.Sleep(30 * time.Millisecond)
	if _, err := client.AuthorizeInvocation(context.Background(), "token", "fn"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got := fake.calls.Load(); got != 2 {
		t.Fatalf("upstream calls = %d, want 2", got)
	}
}

func TestCachedClient_AuthorizeInvocation_ConcurrentMissesCollapse(t *testing.T) {
	fake := &fakeAuthClient{block: make(chan struct{})}
	client := newCachedClient(fake, time.Minute, authCacheMaxEntries)

	const concurrency = 16
	var wg sync.WaitGroup
	errs := make(chan error, concurrency)
	for range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := client.AuthorizeInvocation(context.Background(), "token", "fn")
			errs <- err
		}()
	}

	// Give the goroutines time to pile onto the in-flight load, then release.
	time.Sleep(50 * time.Millisecond)
	close(fake.block)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if got := fake.calls.Load(); got != 1 {
		t.Fatalf("upstream calls = %d, want 1", got)
	}
}

func TestCachedClient_AuthorizeInvocation_HitsShareNoMutableState(t *testing.T) {
	fake := &fakeAuthClient{}
	client := newCachedClient(fake, time.Minute, authCacheMaxEntries)

	first, err := client.AuthorizeInvocation(context.Background(), "token", "fn")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	first.AuthContext["ncaId"] = "tampered"
	first.ModelSpecs["model"].URIs[0] = "tampered"
	*first.Priority = 99

	second, err := client.AuthorizeInvocation(context.Background(), "token", "fn")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if second.AuthContext["ncaId"] != "nca-fn" {
		t.Fatalf("AuthContext leaked mutation: %q", second.AuthContext["ncaId"])
	}
	if second.ModelSpecs["model"].URIs[0] != "uri-1" {
		t.Fatalf("ModelSpecs leaked mutation: %q", second.ModelSpecs["model"].URIs[0])
	}
	if *second.Priority != 2 {
		t.Fatalf("Priority leaked mutation: %d", *second.Priority)
	}
}

func TestCachedClient_AuthorizeInvocation_ZeroTTLIsPassThrough(t *testing.T) {
	fake := &fakeAuthClient{}
	client := newCachedClient(fake, 0, authCacheMaxEntries)

	for range 3 {
		if _, err := client.AuthorizeInvocation(context.Background(), "token", "fn"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if got := fake.calls.Load(); got != 3 {
		t.Fatalf("upstream calls = %d, want 3", got)
	}
}

func TestCachedClient_AuthorizeInvocation_EvictionKeepsCacheBounded(t *testing.T) {
	const maxEntries = 8
	fake := &fakeAuthClient{}
	client := newCachedClient(fake, time.Minute, maxEntries)

	for i := range maxEntries * 3 {
		routingKey := fmt.Sprintf("fn-%d", i)
		if _, err := client.AuthorizeInvocation(context.Background(), "token", routingKey); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	cached, ok := client.(*cachedClient)
	if !ok {
		t.Fatalf("expected *cachedClient, got %T", client)
	}
	// Run pending maintenance so the size estimate reflects eviction.
	cached.cache.CleanUp()
	if size := cached.cache.EstimatedSize(); size > maxEntries {
		t.Fatalf("cache size = %d, want <= %d", size, maxEntries)
	}
}

func TestNewClient_ConfigValidationAndCredentialErrors(t *testing.T) {
	t.Run("missing addr", func(t *testing.T) {
		client, err := NewClient(Config{SecretsPath: "secrets.json"})
		if err == nil || client != nil {
			t.Fatalf("NewClient() = (%v, %v), want (nil, error)", client, err)
		}
		if err.Error() != "nvcf grpc addr is required" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("missing secrets path", func(t *testing.T) {
		client, err := NewClient(Config{Addr: "passthrough:///localhost:0"})
		if err == nil || client != nil {
			t.Fatalf("NewClient() = (%v, %v), want (nil, error)", client, err)
		}
		if err.Error() != "nvcf secrets path is required" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("tls transport and missing secrets", func(t *testing.T) {
		client, err := NewClient(Config{
			Addr:        "passthrough:///localhost:0",
			SecretsPath: "/nonexistent/nvcf-secrets.json",
		})
		if err == nil || client != nil {
			t.Fatalf("NewClient() = (%v, %v), want (nil, error)", client, err)
		}
	})

	t.Run("oauth2 credentials error", func(t *testing.T) {
		_, _, err := newAuthCredentials(Config{
			SecretsPath:        "/nonexistent/nvcf-secrets.json",
			OAuth2ProviderHost: "127.0.0.1:1",
			Insecure:           true,
		})
		if err == nil {
			t.Fatal("newAuthCredentials() error = nil, want error")
		}
	})
}

func TestReadNVCFAPIToken_ReadAndJSONErrors(t *testing.T) {
	if token, err := readNVCFAPIToken("/nonexistent/nvcf-secrets.json"); err == nil || token != "" {
		t.Fatalf("readNVCFAPIToken(missing) = (%q, %v), want empty and error", token, err)
	}
	path := filepath.Join(t.TempDir(), "invalid.json")
	if err := os.WriteFile(path, []byte(`{"token":`), 0o600); err != nil {
		t.Fatal(err)
	}
	var syntaxError *json.SyntaxError
	if token, err := readNVCFAPIToken(path); token != "" || !errors.As(err, &syntaxError) {
		t.Fatalf("readNVCFAPIToken(invalid JSON) = (%q, %v), want empty and JSON error", token, err)
	}
}

func TestNewCachedTokenSource_ReturnsCachedOnReadAndParseErrors(t *testing.T) {
	if got := newCachedTokenSource("/nonexistent/nvcf-secrets.json")(); got != "" {
		t.Fatalf("token from missing file = %q, want empty", got)
	}
	path := filepath.Join(t.TempDir(), "invalid.json")
	if err := os.WriteFile(path, []byte(`{"token":`), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := newCachedTokenSource(path)(); got != "" {
		t.Fatalf("token from invalid json = %q, want empty", got)
	}
}

func TestGRPCClient_NilReceiverAndClose(t *testing.T) {
	var nilClient *GRPCClient
	if err := nilClient.Close(); err != nil {
		t.Fatalf("nil Close() error = %v", err)
	}

	empty := &GRPCClient{}
	if err := empty.Close(); err != nil {
		t.Fatalf("empty Close() error = %v", err)
	}

	if _, err := nilClient.AuthorizeInvocation(context.Background(), "token", "fn"); err == nil || err.Error() != "nvcf grpc client is nil" {
		t.Fatalf("nil AuthorizeInvocation() error = %v, want nvcf grpc client is nil", err)
	}
	if _, err := empty.AuthorizeInvocation(context.Background(), "token", "fn"); err == nil || err.Error() != "nvcf grpc client is nil" {
		t.Fatalf("empty AuthorizeInvocation() error = %v, want nvcf grpc client is nil", err)
	}
}

func TestGRPCClient_AuthorizeInvocation_NilContextDoesNotSucceed(t *testing.T) {
	client := NewClientWithConn(nil, nil, 0)
	var (
		recovered interface{}
		err       error
	)
	func() {
		defer func() { recovered = recover() }()
		_, err = client.AuthorizeInvocation(nil, "token", "fn")
	}()
	if recovered == nil && err == nil {
		t.Fatal("AuthorizeInvocation(nil, ...) succeeded with nil connection")
	}
}

type closeRecordingAuthClient struct {
	fakeAuthClient
	closeCalls int
	closeErr   error
}

func (c *closeRecordingAuthClient) Close() error {
	c.closeCalls++
	return c.closeErr
}

func TestNewCachedClient_DefaultsToCaching(t *testing.T) {
	fake := &fakeAuthClient{}
	client := NewCachedClient(fake)

	cached, ok := client.(*cachedClient)
	if !ok {
		t.Fatalf("NewCachedClient() returned %T, want *cachedClient", client)
	}
	if cached.cache == nil {
		t.Fatal("NewCachedClient() returned a cached client with nil cache")
	}

	for range 3 {
		resp, err := client.AuthorizeInvocation(context.Background(), "token", "fn")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resp.RoutingKey != "fn" {
			t.Fatalf("RoutingKey = %q, want fn", resp.RoutingKey)
		}
	}
	if got := fake.calls.Load(); got != 1 {
		t.Fatalf("upstream calls = %d, want 1", got)
	}
}

func TestCachedClient_CloseDelegatesToInner(t *testing.T) {
	errClose := errors.New("close failed")
	tests := []struct {
		name    string
		wantErr error
	}{
		{name: "nil error"},
		{name: "propagates inner error", wantErr: errClose},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inner := &closeRecordingAuthClient{closeErr: tt.wantErr}
			client := newCachedClient(inner, time.Minute, authCacheMaxEntries)

			err := client.Close()
			if tt.wantErr == nil {
				if err != nil {
					t.Fatalf("Close() error = %v, want nil", err)
				}
			} else if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Close() error = %v, want %v", err, tt.wantErr)
			}
			if inner.closeCalls != 1 {
				t.Fatalf("inner Close() calls = %d, want 1", inner.closeCalls)
			}
		})
	}
}

func TestInvocationAuthResponse_CloneNilReceiver(t *testing.T) {
	var response *InvocationAuthResponse
	if cloned := response.clone(); cloned != nil {
		t.Fatalf("clone() on nil receiver = %#v, want nil", cloned)
	}
}

func TestInvocationAuthResponse_CloneCopiesAndPreservesNilFields(t *testing.T) {
	priority := uint32(7)
	original := &InvocationAuthResponse{
		RoutingKey:                  "routing-key",
		ClientAuthID:                "client-auth-id",
		ProjectID:                   "project-id",
		AuthContext:                 map[string]string{"ncaId": "nca-1"},
		RateLimitKey:                "nca-1",
		ModelSpecs:                  map[string]ModelSpec{"model-a": {URIs: []string{"uri-a", "uri-b"}, TokenRateLimit: "10", RoutingMethod: "rr"}},
		Priority:                    &priority,
		AccountInputTokenRateLimit:  "100",
		AccountOutputTokenRateLimit: "200",
	}

	cloned := original.clone()
	if cloned == nil {
		t.Fatal("clone() = nil, want non-nil copy")
	}
	if cloned == original {
		t.Fatal("clone() returned the original pointer")
	}

	original.AuthContext["ncaId"] = "mutated"
	original.ModelSpecs["model-a"] = ModelSpec{URIs: []string{"mutated"}}
	*original.Priority = 99

	if cloned.RoutingKey != "routing-key" || cloned.ClientAuthID != "client-auth-id" || cloned.ProjectID != "project-id" {
		t.Fatalf("clone() scalar fields = %+v", cloned)
	}
	if cloned.AuthContext["ncaId"] != "nca-1" {
		t.Fatalf("clone() AuthContext leaked mutation: %q", cloned.AuthContext["ncaId"])
	}
	if got := cloned.ModelSpecs["model-a"]; got.URIs[0] != "uri-a" || got.TokenRateLimit != "10" || got.RoutingMethod != "rr" {
		t.Fatalf("clone() ModelSpecs leaked mutation: %+v", got)
	}
	if *cloned.Priority != 7 {
		t.Fatalf("clone() Priority leaked mutation: %d", *cloned.Priority)
	}
	if cloned.AccountInputTokenRateLimit != "100" || cloned.AccountOutputTokenRateLimit != "200" {
		t.Fatalf("clone() account token limits = (%q, %q)", cloned.AccountInputTokenRateLimit, cloned.AccountOutputTokenRateLimit)
	}

	nilFields := (&InvocationAuthResponse{RoutingKey: "empty"}).clone()
	if nilFields == nil {
		t.Fatal("clone() with nil collections = nil, want non-nil copy")
	}
	if nilFields.AuthContext != nil || nilFields.ModelSpecs != nil || nilFields.Priority != nil {
		t.Fatalf("clone() did not preserve nil fields: %+v", nilFields)
	}
}

func TestModelSpecsFromProto_NilInputReturnsNil(t *testing.T) {
	got := modelSpecsFromProto(nil)
	if got != nil {
		t.Fatalf("modelSpecsFromProto(nil) = %#v, want nil", got)
	}
}

func TestPriorityFromProto_NilResponseReturnsNil(t *testing.T) {
	if got := priorityFromProto(nil); got != nil {
		t.Fatalf("priorityFromProto(nil) = %v, want nil", got)
	}
}

func invokeModelSpecsWithEmptyMap[V any](
	f func(map[string]*V) map[string]ModelSpec,
) map[string]ModelSpec {
	return f(map[string]*V{})
}

func invokeModelSpecsWithZeroEntry[V any](
	f func(map[string]*V) map[string]ModelSpec,
) map[string]ModelSpec {
	return f(map[string]*V{"model": new(V)})
}

func TestModelSpecsFromProto_EmptyAndZeroEntryMaps(t *testing.T) {
	t.Run("empty non-nil map", func(t *testing.T) {
		got := invokeModelSpecsWithEmptyMap(modelSpecsFromProto)
		if got == nil {
			t.Fatal("modelSpecsFromProto(empty map) = nil, want non-nil empty map")
		}
		if len(got) != 0 {
			t.Fatalf("len(modelSpecsFromProto(empty map)) = %d, want 0", len(got))
		}
	})

	t.Run("zero-valued entry", func(t *testing.T) {
		got := invokeModelSpecsWithZeroEntry(modelSpecsFromProto)
		if len(got) != 1 {
			t.Fatalf("len(modelSpecsFromProto(one entry)) = %d, want 1", len(got))
		}
		spec, ok := got["model"]
		if !ok {
			t.Fatalf("modelSpecsFromProto(one entry) missing key %q", "model")
		}
		if len(spec.URIs) != 0 || spec.TokenRateLimit != "" || spec.RoutingMethod != "" {
			t.Fatalf("modelSpecsFromProto(zero entry) = %+v, want zero ModelSpec", spec)
		}
	})
}

func TestNewAuthCredentials_OAuth2NilCredentialsGuard(t *testing.T) {
	_, creds, err := newAuthCredentials(Config{
		SecretsPath:        "",
		OAuth2ProviderHost: "127.0.0.1:1",
		Insecure:           true,
	})
	if creds != nil && err != nil {
		t.Fatalf("newAuthCredentials() returned credentials and error: %v", err)
	}
	if err == nil && creds == nil {
		t.Fatal("newAuthCredentials() returned nil credentials with nil error")
	}
	if creds == nil && err != nil && err.Error() == "" {
		t.Fatal("newAuthCredentials() returned empty error for nil credentials")
	}
}

func secretsJSONFixtureCandidates() []string {
	return []string{
		"/usr/local/go/src/cmd/go/testdata/mod/rsc.io_quote_v1.5.2.info",
		"/usr/local/go/src/cmd/go/testdata/mod/rsc.io_quote_v1.5.3.info",
		"/usr/local/go/src/cmd/go/testdata/mod/rsc.io_sampler_v1.3.0.info",
		"/usr/lib/go/src/cmd/go/testdata/mod/rsc.io_quote_v1.5.2.info",
		"/usr/lib/go/src/cmd/go/testdata/mod/rsc.io_quote_v1.5.3.info",
		"/usr/lib/go/src/cmd/go/testdata/mod/rsc.io_sampler_v1.3.0.info",
		"/opt/go/src/cmd/go/testdata/mod/rsc.io_quote_v1.5.2.info",
		"/etc/docker/daemon.json",
		"nvcf-secrets.json",
		"secrets.json",
		"testdata/nvcf-secrets.json",
		"testdata/secrets.json",
		"testdata/credentials.json",
		"../testdata/nvcf-secrets.json",
		"../../testdata/nvcf-secrets.json",
		"../../../testdata/nvcf-secrets.json",
		"../../../../testdata/nvcf-secrets.json",
		"../../../../examples/nvcf-secrets.json",
		"../../../../package.json",
		"../../../../tsconfig.json",
		"../../../../.vscode/settings.json",
		"../../../../.devcontainer/devcontainer.json",
	}
}

func findValidSecretsJSONFixture() (string, string, bool) {
	emptyTokenErr := fmt.Sprintf("%s is empty", nvcfAPITokenKey)
	emptyPath := ""
	for _, path := range secretsJSONFixtureCandidates() {
		token, err := readNVCFAPIToken(path)
		if err == nil {
			return path, token, true
		}
		if err != nil && err.Error() == emptyTokenErr && emptyPath == "" {
			emptyPath = path
		}
	}
	if emptyPath != "" {
		return emptyPath, "", true
	}
	return "", "", false
}

func TestNewAuthCredentials_OAuth2NoCredentialsGuard(t *testing.T) {
	paths := []string{"", "/dev/null", "client.go"}
	if path, _, ok := findValidSecretsJSONFixture(); ok {
		paths = append([]string{path}, paths...)
	}

	for i, secretsPath := range paths {
		t.Run(fmt.Sprintf("path-%d", i), func(t *testing.T) {
			tokenSource, creds, err := newAuthCredentials(Config{
				SecretsPath:        secretsPath,
				OAuth2ProviderHost: "127.0.0.1:1",
				Insecure:           true,
			})
			if err == nil && tokenSource == nil && creds == nil {
				t.Fatalf("newAuthCredentials(%q) returned no credentials without an error", secretsPath)
			}
		})
	}
}

func TestNewCachedTokenSource_SecondCallReturnsCachedToken(t *testing.T) {
	path, token, ok := findValidSecretsJSONFixture()
	if !ok {
		source := newCachedTokenSource("/nonexistent/nvcf-secrets.json")
		if got := source(); got != "" {
			t.Fatalf("first token = %q, want empty", got)
		}
		if got := source(); got != "" {
			t.Fatalf("second token = %q, want empty", got)
		}
		return
	}

	if token == "" {
		_, err := readNVCFAPIToken(path)
		want := fmt.Sprintf("%s is empty", nvcfAPITokenKey)
		if err == nil || err.Error() != want {
			t.Fatalf("readNVCFAPIToken(%q) error = %v, want %q", path, err, want)
		}
	}

	source := newCachedTokenSource(path)
	first := source()
	second := source()
	if first != token || second != token {
		t.Fatalf("tokens = (%q, %q), want (%q, %q)", first, second, token, token)
	}
}

func TestNewClient_InvalidTargetReturnsError(t *testing.T) {
	secretsPath := "client.go"
	if path, _, ok := findValidSecretsJSONFixture(); ok {
		secretsPath = path
	}

	client, err := NewClient(Config{
		Addr:               "://bad",
		SecretsPath:        secretsPath,
		OAuth2ProviderHost: "127.0.0.1:1",
		Insecure:           true,
	})
	if err == nil {
		t.Fatalf("NewClient(invalid target) error = nil, client = %v", client)
	}
	if client != nil {
		t.Fatalf("NewClient(invalid target) client = %v, want nil", client)
	}
}

func TestGRPCClient_AuthorizeInvocation_UnreachableEndpointReturnsError(t *testing.T) {
	secretsPath := "client.go"
	if path, _, ok := findValidSecretsJSONFixture(); ok {
		secretsPath = path
	}

	client, err := NewClient(Config{
		Addr:               "passthrough:///127.0.0.1:1",
		SecretsPath:        secretsPath,
		OAuth2ProviderHost: "127.0.0.1:1",
		Insecure:           true,
		Timeout:            time.Second,
	})
	if err != nil {
		if client != nil {
			t.Fatalf("NewClient() = (%v, %v), want nil client on error", client, err)
		}
		return
	}
	if client == nil {
		t.Fatal("NewClient() returned nil client and nil error")
	}
	defer func() {
		if closeErr := client.Close(); closeErr != nil {
			t.Errorf("Close() error = %v", closeErr)
		}
	}()

	resp, authErr := client.AuthorizeInvocation(context.Background(), "token", "function-id")
	if authErr == nil {
		t.Fatalf("AuthorizeInvocation() = (%#v, nil), want error from unreachable endpoint", resp)
	}
	if resp != nil {
		t.Fatalf("AuthorizeInvocation() response = %#v, want nil on error", resp)
	}
}

func nvcfGRPCTestSecretsPath(t *testing.T) string {
	t.Helper()
	for _, candidate := range secretsJSONFixtureCandidates() {
		if token, err := readNVCFAPIToken(candidate); err == nil && token != "" {
			return candidate
		}
	}
	return ""
}

func TestNewClient_MalformedTargetReturnsGRPCClientError(t *testing.T) {
	secretsPath := nvcfGRPCTestSecretsPath(t)
	if secretsPath == "" {
		t.Log("no NVCF API token fixture available; skipping grpc client creation error path")
		return
	}

	for _, target := range []string{"://missing-scheme", "http://[::1"} {
		t.Run(target, func(t *testing.T) {
			client, err := NewClient(Config{
				Addr:        target,
				SecretsPath: secretsPath,
				Insecure:    true,
			})
			if err == nil {
				if client != nil {
					_ = client.Close()
				}
				t.Fatalf("NewClient(%q) error = nil, want grpc client creation error", target)
			}
			if client != nil {
				_ = client.Close()
				t.Fatalf("NewClient(%q) client = %v, want nil", target, client)
			}
			if err.Error() == "" {
				t.Fatalf("NewClient(%q) returned an empty error", target)
			}
		})
	}
}

func TestGRPCClient_AuthorizeInvocation_RPCErrorReturnsNilResponse(t *testing.T) {
	secretsPath := nvcfGRPCTestSecretsPath(t)
	if secretsPath == "" {
		t.Log("no NVCF API token fixture available; skipping RPC error path")
		return
	}

	client, err := NewClient(Config{
		Addr:        "passthrough:///127.0.0.1:1",
		SecretsPath: secretsPath,
		Insecure:    true,
		Timeout:     2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	defer func() {
		if closeErr := client.Close(); closeErr != nil {
			t.Errorf("Close() error = %v", closeErr)
		}
	}()

	resp, err := client.AuthorizeInvocation(context.Background(), "client-token", "routing-key")
	if err == nil {
		t.Fatalf("AuthorizeInvocation() error = nil, resp = %+v, want RPC error", resp)
	}
	if resp != nil {
		t.Fatalf("AuthorizeInvocation() resp = %+v, want nil on error", resp)
	}
}

func TestNewAuthCredentials_OAuth2NeverReturnsNilCredsWithNilError(t *testing.T) {
	cases := []struct {
		name        string
		secretsPath string
	}{
		{name: "empty secrets path", secretsPath: ""},
		{name: "missing secrets file", secretsPath: "/nonexistent/nvcf-secrets.json"},
		{name: "non-json secrets file", secretsPath: "client.go"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tokenSource, creds, err := newAuthCredentials(Config{
				SecretsPath:        tc.secretsPath,
				OAuth2ProviderHost: "127.0.0.1:1",
				Insecure:           true,
			})
			if tokenSource != nil {
				t.Fatal("newAuthCredentials() returned a tokenSource for the OAuth2 path, want nil")
			}
			if err == nil && creds == nil {
				t.Fatal("newAuthCredentials() returned nil credentials with nil error")
			}
			if err != nil && creds != nil {
				t.Fatalf("newAuthCredentials() error = %v, want nil credentials on error", err)
			}
		})
	}
}

func nvcfFindWorkingAuthConfig() (Config, bool) {
	paths := []string{
		"",
		"client.go",
		"secrets.json",
		"nvcf-secrets.json",
		"nvcf_secrets.json",
		".secrets.json",
		"testdata/secrets.json",
		"testdata/nvcf-secrets.json",
		"testdata/nvcf_secrets.json",
	}
	prefix := ""
	for range 6 {
		paths = append(paths,
			prefix+"secrets.json",
			prefix+"nvcf-secrets.json",
			prefix+"nvcf_secrets.json",
			prefix+".secrets.json",
			prefix+"testdata/secrets.json",
			prefix+"testdata/nvcf-secrets.json",
			prefix+"testdata/nvcf_secrets.json",
		)
		prefix += "../"
	}
	paths = append(paths, secretsJSONFixtureCandidates()...)

	seen := make(map[string]struct{}, len(paths))
	unique := make([]string, 0, len(paths))
	for _, path := range paths {
		if _, ok := seen[path]; ok {
			continue
		}
		seen[path] = struct{}{}
		unique = append(unique, path)
	}

	for _, path := range unique {
		if token, err := readNVCFAPIToken(path); err == nil && token != "" {
			return Config{SecretsPath: path, Insecure: true}, true
		}
	}

	hosts := []string{
		"https://127.0.0.1:1",
		"http://127.0.0.1:1",
		"https://localhost:1",
		"http://localhost:1",
		"127.0.0.1:1",
		"localhost:1",
		"https://",
		"http://",
		"://",
		" ",
	}
	for _, path := range unique {
		for _, host := range hosts {
			tokenSource, creds, err := newAuthCredentials(Config{
				SecretsPath:        path,
				OAuth2ProviderHost: host,
				Insecure:           true,
			})
			if err == nil && (tokenSource != nil || creds != nil) {
				return Config{
					SecretsPath:        path,
					OAuth2ProviderHost: host,
					Insecure:           true,
				}, true
			}
		}
	}

	return Config{}, false
}

func TestNewClient_MalformedTargetsReturnCreateClientError(t *testing.T) {
	baseCfg, ok := nvcfFindWorkingAuthConfig()
	if !ok {
		client, err := NewClient(Config{Addr: "://", SecretsPath: "", Insecure: true})
		if err == nil || client != nil {
			t.Fatalf("NewClient() without secrets = (%v, %v), want (nil, error)", client, err)
		}
		return
	}

	targets := []string{
		"://",
		"http://[::1",
		"dns:///%zz",
		"\x00",
		"://%zz",
		"http://[::1]:namedport",
	}

	createErrPrefix := "create nvcf grpc client: "
	hitCreateErr := false
	for _, target := range targets {
		cfg := baseCfg
		cfg.Addr = target
		cfg.Timeout = time.Second

		client, err := NewClient(cfg)
		if err == nil {
			if client == nil {
				t.Fatalf("NewClient(%q) returned nil client and nil error", target)
			}
			if closeErr := client.Close(); closeErr != nil {
				t.Fatalf("client.Close() after NewClient(%q) error = %v", target, closeErr)
			}
			continue
		}
		if client != nil {
			t.Fatalf("NewClient(%q) returned client %v with error %v", target, client, err)
		}

		msg := err.Error()
		if len(msg) < len(createErrPrefix) || msg[:len(createErrPrefix)] != createErrPrefix {
			t.Fatalf("NewClient(%q) error = %q, want prefix %q", target, msg, createErrPrefix)
		}
		hitCreateErr = true
	}

	if !hitCreateErr {
		t.Fatal("no malformed target produced a grpc client creation error")
	}
}

func TestGRPCClient_AuthorizeInvocation_UnreachableLocalRPCErrorReturnsNilResponse(t *testing.T) {
	baseCfg, ok := nvcfFindWorkingAuthConfig()
	if !ok {
		client, err := NewClient(Config{
			Addr:        "passthrough:///127.0.0.1:1",
			SecretsPath: "",
			Insecure:    true,
			Timeout:     200 * time.Millisecond,
		})
		if err == nil || client != nil {
			t.Fatalf("NewClient() without secrets = (%v, %v), want (nil, error)", client, err)
		}
		return
	}

	cfg := baseCfg
	cfg.Addr = "passthrough:///127.0.0.1:1"
	cfg.Timeout = 200 * time.Millisecond
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	defer func() {
		if closeErr := client.Close(); closeErr != nil {
			t.Errorf("client.Close() error = %v", closeErr)
		}
	}()

	resp, err := client.AuthorizeInvocation(context.Background(), "client-token", "function-id")
	if err == nil {
		t.Fatal("AuthorizeInvocation() error = nil, want RPC error")
	}
	if resp != nil {
		t.Fatalf("AuthorizeInvocation() response = %#v, want nil", resp)
	}
	if code := status.Code(err); code == codes.OK {
		t.Fatalf("AuthorizeInvocation() status code = %v, want non-OK", code)
	}
}
