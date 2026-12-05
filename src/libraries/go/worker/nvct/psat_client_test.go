/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

package nvct

import (
	"context"
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/grpc"

	pb "github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/proto/nvct"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/test/testutils"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/token"
)

// fakePSAT builds an unsigned projected ServiceAccount token shape with an exp claim.
func fakePSAT(exp int64) string {
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT"}`))
	claims := base64.RawURLEncoding.EncodeToString([]byte(
		`{"sub":"system:serviceaccount:inst-1:nvcf-worker","aud":["nvcf-icms:cl-1"],"exp":` +
			strconv.FormatInt(exp, 10) + `}`))
	return header + "." + claims + ".fakesig"
}

// useTempMountRoot points token.MountedTokenRoot at a fresh temporary directory for the test
// and returns it, so mounted-token overrides pass the root check.
func useTempMountRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	old := token.MountedTokenRoot
	token.MountedTokenRoot = root + "/"
	t.Cleanup(func() { token.MountedTokenRoot = old })
	return root
}

// mountPSAT writes a JWT under a temporary allowed root and points the env var at it.
func mountPSAT(t *testing.T) string {
	t.Helper()
	root := useTempMountRoot(t)
	jwt := fakePSAT(time.Now().Add(15 * time.Minute).Unix())
	path := filepath.Join(root, "token")
	if err := os.WriteFile(path, []byte(jwt), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(token.MountedTokenPathEnvKey, path)
	return jwt
}

func bootstrapJWT(t *testing.T) string {
	t.Helper()
	s, err := testutils.GenerateJWT(time.Now().Unix())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestCreateClient_NoMountedJWT_UsesBootstrap(t *testing.T) {
	t.Setenv(token.MountedTokenPathEnvKey, filepath.Join(useTempMountRoot(t), "absent"))
	bootstrap := bootstrapJWT(t)

	c, err := CreateClient(nvctFQDN, bootstrap, instanceId, taskId, instanceType, DefaultNvctClientTimeout, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if c.delegatedToken {
		t.Error("delegatedToken should be false without a mounted JWT")
	}
	tok, err := c.NvctTokenProvider.Token()
	if err != nil {
		t.Fatal(err)
	}
	if tok.AccessToken != bootstrap {
		t.Errorf("expected bootstrap token, got %q", tok.AccessToken)
	}
}

func TestCreateClient_MountedJWT_RequiresHTTPS(t *testing.T) {
	mountPSAT(t)
	_, err := CreateClient(nvctFQDN, bootstrapJWT(t), instanceId, taskId, instanceType, DefaultNvctClientTimeout, t.TempDir())
	if err == nil || !strings.Contains(err.Error(), "requires TLS") {
		t.Fatalf("expected TLS requirement error for http endpoint, got %v", err)
	}
}

func TestCreateClient_MountedJWT_Preferred(t *testing.T) {
	jwt := mountPSAT(t)
	c, err := CreateClient("https://localhost:9091", bootstrapJWT(t), instanceId, taskId, instanceType, DefaultNvctClientTimeout, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if !c.delegatedToken {
		t.Error("delegatedToken should be true with a mounted JWT")
	}
	tok, err := c.NvctTokenProvider.Token()
	if err != nil {
		t.Fatal(err)
	}
	if tok.AccessToken != jwt {
		t.Errorf("expected mounted JWT, got %q", tok.AccessToken)
	}
}

func TestCreateClient_MountedJWT_UnreadableIsAnError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read mode 0000 files")
	}
	mountPSAT(t)
	if err := os.Chmod(os.Getenv(token.MountedTokenPathEnvKey), 0000); err != nil {
		t.Fatal(err)
	}
	_, err := CreateClient("https://localhost:9091", bootstrapJWT(t), instanceId, taskId, instanceType, DefaultNvctClientTimeout, t.TempDir())
	if err == nil {
		t.Fatal("expected an error for an unreadable mounted JWT")
	}
}

func TestStartWorkerTokenRefresher_DelegatedTokenIsNoop(t *testing.T) {
	jwt := mountPSAT(t)
	c, err := CreateClient("https://localhost:9091", bootstrapJWT(t), instanceId, taskId, instanceType, DefaultNvctClientTimeout, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var refreshCalls atomic.Int32
	c.Client = countingRefreshClient{calls: &refreshCalls}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c.StartWorkerTokenRefresher(ctx, false)
	// The refresher asks for a token as soon as it starts, so a missing guard shows up here.
	time.Sleep(500 * time.Millisecond)
	if n := refreshCalls.Load(); n != 0 {
		t.Errorf("refresher called NVCT RefreshToken %d times on the delegated path", n)
	}

	tok, err := c.NvctTokenProvider.Token()
	if err != nil {
		t.Fatal(err)
	}
	if tok.AccessToken != jwt {
		t.Errorf("refresher must not replace the mounted JWT; got %q", tok.AccessToken)
	}
	if _, statErr := os.Stat(filepath.Join(c.sharedConfigDir, cachedNvctTokenFilename)); !os.IsNotExist(statErr) {
		t.Error("no token may be persisted on the delegated path")
	}
}

// countingRefreshClient counts RefreshToken calls and fails each one.
type countingRefreshClient struct {
	pb.WorkerClient
	calls *atomic.Int32
}

func (c countingRefreshClient) RefreshToken(context.Context, *pb.RefreshTokenRequest, ...grpc.CallOption) (*pb.RefreshTokenResponse, error) {
	c.calls.Add(1)
	return nil, errors.New("unexpected RefreshToken call")
}

// streamCredsRecorder records whether SendResultMetadata got credentials that require TLS.
type streamCredsRecorder struct {
	pb.WorkerClient
	requireTLS *[]bool
}

func (r streamCredsRecorder) SendResultMetadata(_ context.Context, opts ...grpc.CallOption) (grpc.ClientStreamingClient[pb.ResultMetadataRequest, pb.ResultMetadataResponse], error) {
	for _, opt := range opts {
		if creds, ok := opt.(grpc.PerRPCCredsCallOption); ok {
			*r.requireTLS = append(*r.requireTLS, creds.Creds.RequireTransportSecurity())
		}
	}
	return nil, errors.New("recorded")
}

func TestStreamingClient_PassesRequireTLSToTheStream(t *testing.T) {
	for _, requireTLS := range []bool{true, false} {
		var got []bool
		c := NewStreamingClient(context.Background(), streamCredsRecorder{requireTLS: &got}, nil, requireTLS)
		if _, err := c.getStreamer(context.Background()); err == nil {
			t.Fatal("expected the recorder's error")
		}
		if len(got) != 1 || got[0] != requireTLS {
			t.Errorf("requireTLS=%v: stream credentials require TLS = %v", requireTLS, got)
		}
	}
}

func TestCreateClient_MountedJWT_BadBootstrapIgnored(t *testing.T) {
	jwt := mountPSAT(t)
	for _, bootstrap := range []string{"", "not-a-jwt"} {
		c, err := CreateClient("https://localhost:9091", bootstrap, instanceId, taskId, instanceType,
			DefaultNvctClientTimeout, t.TempDir())
		if err != nil {
			t.Fatalf("bootstrap %q: expected the mounted JWT to be used, got %v", bootstrap, err)
		}
		tok, err := c.NvctTokenProvider.Token()
		if err != nil || tok.AccessToken != jwt {
			t.Errorf("bootstrap %q: expected the mounted JWT, got %v, %v", bootstrap, tok, err)
		}
	}
}

func TestCreateClient_NoMountedJWT_BadBootstrapIsAnError(t *testing.T) {
	t.Setenv(token.MountedTokenPathEnvKey, filepath.Join(useTempMountRoot(t), "absent"))
	_, err := CreateClient(nvctFQDN, "not-a-jwt", instanceId, taskId, instanceType, DefaultNvctClientTimeout, t.TempDir())
	if err == nil || !strings.Contains(err.Error(), "failed to get token expiry") {
		t.Fatalf("expected the bootstrap token error without a mounted JWT, got %v", err)
	}
}

func TestCreateClient_BootstrapWithoutIssuedAt(t *testing.T) {
	noIat, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"sub": "worker"}).SignedString([]byte("test-key"))
	if err != nil {
		t.Fatal(err)
	}

	t.Run("mounted token is used", func(t *testing.T) {
		jwtStr := mountPSAT(t)
		c, err := CreateClient("https://localhost:9091", noIat, instanceId, taskId, instanceType,
			DefaultNvctClientTimeout, t.TempDir())
		if err != nil {
			t.Fatalf("expected the mounted JWT to be used, got %v", err)
		}
		if tok, err := c.NvctTokenProvider.Token(); err != nil || tok.AccessToken != jwtStr {
			t.Errorf("expected the mounted JWT, got %v, %v", tok, err)
		}
	})

	t.Run("no mounted token is an error", func(t *testing.T) {
		t.Setenv(token.MountedTokenPathEnvKey, filepath.Join(useTempMountRoot(t), "absent"))
		_, err := CreateClient(nvctFQDN, noIat, instanceId, taskId, instanceType, DefaultNvctClientTimeout, t.TempDir())
		if err == nil || !strings.Contains(err.Error(), "issued at") {
			t.Fatalf("expected a missing issued-at error, got %v", err)
		}
	})
}
