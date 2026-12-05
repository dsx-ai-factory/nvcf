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

package nvcf

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/auth"
	pb "github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/proto/nvcf"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/token"
)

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
	require.NoError(t, err)
	old := token.MountedTokenRoot
	token.MountedTokenRoot = root + "/"
	t.Cleanup(func() { token.MountedTokenRoot = old })
	return root
}

// mountPSAT writes a fake PSAT under a temporary allowed root and points the env var at it.
func mountPSAT(t *testing.T) string {
	t.Helper()
	root := useTempMountRoot(t)
	path := filepath.Join(root, "token")
	jwt := fakePSAT(time.Now().Add(15 * time.Minute).Unix())
	require.NoError(t, os.WriteFile(path, []byte(jwt), 0600))
	t.Setenv(token.MountedTokenPathEnvKey, path)
	return jwt
}

func TestCreateClient_NoMountedJWT_UsesBootstrap(t *testing.T) {
	t.Setenv(token.MountedTokenPathEnvKey, filepath.Join(useTempMountRoot(t), "absent"))
	fqdn := startMockServer(t, &mockWorkerServer{})

	client, err := CreateClient(fqdn, nil, "bootstrap-token", nil, "nca", "inst", "fn", "fnv", t.TempDir(), DefaultNvcfClientTimeout)
	require.NoError(t, err)
	assert.False(t, client.delegatedToken)
	tok, err := client.NvcfTokenProvider.Token()
	require.NoError(t, err)
	assert.Equal(t, "bootstrap-token", tok.AccessToken)
}

func TestCreateClient_MountedJWT_RequiresHTTPS(t *testing.T) {
	mountPSAT(t)
	fqdn := startMockServer(t, &mockWorkerServer{}) // http://

	_, err := CreateClient(fqdn, nil, "bootstrap-token", nil, "nca", "inst", "fn", "fnv", t.TempDir(), DefaultNvcfClientTimeout)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "requires TLS")
}

func TestCreateClient_MountedJWT_PreferredOverBootstrapAndCache(t *testing.T) {
	jwt := mountPSAT(t)
	sharedDir := t.TempDir()
	require.NoError(t, token.CacheToken(filepath.Join(sharedDir, cachedNvcfTokenFilename),
		&oauth2.Token{AccessToken: "cached-token", Expiry: time.Now().Add(time.Hour)}))

	client, err := CreateClient("https://127.0.0.1:1", nil, "bootstrap-token", nil, "nca", "inst", "fn", "fnv", sharedDir, DefaultNvcfClientTimeout)
	require.NoError(t, err)
	assert.True(t, client.delegatedToken)
	tok, err := client.NvcfTokenProvider.Token()
	require.NoError(t, err)
	assert.Equal(t, jwt, tok.AccessToken, "mounted JWT wins over cached and bootstrap tokens")
}

func TestCreateClient_MountedJWT_UnreadableIsAnError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read mode 0000 files")
	}
	mountPSAT(t)
	require.NoError(t, os.Chmod(os.Getenv(token.MountedTokenPathEnvKey), 0000))

	_, err := CreateClient("https://127.0.0.1:1", nil, "bootstrap-token", nil, "nca", "inst", "fn", "fnv", t.TempDir(), DefaultNvcfClientTimeout)
	require.Error(t, err)
	assert.False(t, strings.Contains(err.Error(), "no mounted JWT"), "read failures must not be treated as no token mounted")
}

// delegatedConnectClient answers ConnectOnce in-process. A real plaintext gRPC connection
// would reject the per-RPC credentials because a mounted JWT requires TLS.
type delegatedConnectClient struct {
	pb.WorkerClient
}

func (delegatedConnectClient) ConnectOnce(context.Context, *pb.WorkerConnect, ...grpc.CallOption) (*pb.WorkerConnectOnceResponse, error) {
	return &pb.WorkerConnectOnceResponse{
		ConnectedRegion: "us-east-1",
		NvcfWorkerToken: "", // NVCF issues no replacement token on the delegated path
		Expiration:      timestamppb.New(time.Now().Add(15 * time.Minute)),
	}, nil
}

func TestConnect_DelegatedToken_KeepsPSATAndPersistsNothing(t *testing.T) {
	fqdn := startMockServer(t, &mockWorkerServer{})
	c := newTestClient(t, fqdn)
	c.Client = delegatedConnectClient{}
	c.delegatedToken = true
	mounted := &rotatingTokenSource{access: "psat-1"}
	c.NvcfTokenProvider.SetTokenSource(mounted)

	require.NoError(t, c.connect(context.Background()))

	// The kubelet rotates the file after connect: the provider must still follow the mounted
	// source, not a snapshot taken during connect.
	mounted.rotate("psat-2")
	after, err := c.NvcfTokenProvider.Token()
	require.NoError(t, err)
	assert.Equal(t, "psat-2", after.AccessToken, "the mounted token source must remain installed")
	_, statErr := os.Stat(filepath.Join(c.sharedConfigDir, cachedNvcfTokenFilename))
	assert.True(t, os.IsNotExist(statErr), "no token may be persisted on the delegated path")
	regions := c.ConnectedRegions.Load()
	require.NotNil(t, regions)
	assert.Equal(t, "us-east-1", regions.Primary)
}

// TestCreateClient_NatsCredentialSelection checks which credential reaches NATS: without an
// nkey the bootstrap token is the NATS login, a mounted token is never sent to NATS, and a
// mounted token with an nkey logs in with the nkey only.
func TestCreateClient_NatsCredentialSelection(t *testing.T) {
	t.Run("bootstrap token without nkey logs in with the bootstrap token", func(t *testing.T) {
		t.Setenv(token.MountedTokenPathEnvKey, filepath.Join(useTempMountRoot(t), "absent"))
		fqdn := startMockServer(t, &mockWorkerServer{})
		natsURL, logins := startEmbeddedNatsRecordingLogins(t)

		client, err := CreateClient(fqdn, &natsURL, "bootstrap-token", nil, "nca", "inst", "fn", "fnv", t.TempDir(), DefaultNvcfClientTimeout)
		require.NoError(t, err)
		defer client.Close()
		assert.False(t, client.delegatedToken)

		var login string
		select {
		case login = <-logins:
		case <-time.After(5 * time.Second):
			t.Fatal("the NATS server saw no login")
		}
		raw, err := base64.RawURLEncoding.DecodeString(login)
		require.NoError(t, err)
		assert.Contains(t, string(raw), `"payload":"bootstrap-token"`)
	})

	t.Run("mounted token without nkey is rejected before connecting", func(t *testing.T) {
		mountPSAT(t)
		natsURL, logins := startEmbeddedNatsRecordingLogins(t)

		_, err := CreateClient("https://127.0.0.1:1", &natsURL, "bootstrap-token", nil, "nca", "inst", "fn", "fnv", t.TempDir(), DefaultNvcfClientTimeout)
		require.ErrorIs(t, err, errNatsTokenModeWithMountedToken)
		// The operator must learn the requirement and the fix from the startup error alone.
		for _, want := range []string{
			"requires NATS nkey authentication",
			"no NKEY_SEED was provided",
			"nats.workerAuth: token) is not supported with delegated worker tokens",
			"set nats.workerAuth to nkey",
		} {
			assert.Contains(t, err.Error(), want)
		}
		select {
		case login := <-logins:
			t.Fatalf("NATS saw a login %q; the mounted token must not reach NATS", login)
		case <-time.After(200 * time.Millisecond):
		}
	})

	t.Run("mounted token with nkey logs in with the nkey", func(t *testing.T) {
		jwt := mountPSAT(t)
		natsURL, logins := startEmbeddedNatsRecordingNkeyLogins(t)
		seed := generateValidUserNKeySeed(t)

		client, err := CreateClient("https://127.0.0.1:1", &natsURL, "bootstrap-token", &seed, "nca", "inst", "fn", "fnv", t.TempDir(), DefaultNvcfClientTimeout)
		require.NoError(t, err)
		defer client.Close()
		assert.True(t, client.delegatedToken)

		select {
		case login := <-logins:
			assert.NotEmpty(t, login.nkey, "the login must use the nkey")
			assert.Empty(t, login.token, "an nkey login carries no token")
			assert.NotContains(t, login.token, jwt)
		case <-time.After(5 * time.Second):
			t.Fatal("the NATS server saw no login")
		}
	})
}

type natsLogin struct {
	token string
	nkey  string
}

// nkeyLoginRecorder accepts every NATS client and records the token and nkey it logged in with.
type nkeyLoginRecorder struct {
	logins chan natsLogin
}

func (r *nkeyLoginRecorder) Check(c natsserver.ClientAuthentication) bool {
	select {
	case r.logins <- natsLogin{token: c.GetOpts().Token, nkey: c.GetOpts().Nkey}:
	default:
	}
	return true
}

// startEmbeddedNatsRecordingNkeyLogins starts a NATS server that always presents a nonce, so a
// client configured with an nkey signs in with it, and records each login.
func startEmbeddedNatsRecordingNkeyLogins(t *testing.T) (string, <-chan natsLogin) {
	t.Helper()
	recorder := &nkeyLoginRecorder{logins: make(chan natsLogin, 1)}
	srv, err := natsserver.NewServer(&natsserver.Options{
		Host:                       "127.0.0.1",
		Port:                       -1,
		AlwaysEnableNonce:          true,
		CustomClientAuthentication: recorder,
	})
	require.NoError(t, err)
	t.Cleanup(srv.Shutdown)
	go srv.Start()
	if !srv.ReadyForConnections(5 * time.Second) {
		t.Fatal("embedded nats server not ready")
	}
	return srv.ClientURL(), recorder.logins
}

type failingTokenSource struct{}

func (failingTokenSource) Token() (*oauth2.Token, error) {
	return nil, errors.New("token file unreadable")
}

// stubReconnectSleep replaces the reconnect sleep for the test. onSleep runs in place of the
// sleep and receives the requested duration.
func stubReconnectSleep(t *testing.T, onSleep func(time.Duration)) *bool {
	t.Helper()
	slept := false
	old := sleepWithContext
	sleepWithContext = func(_ context.Context, d time.Duration) {
		slept = true
		onSleep(d)
	}
	t.Cleanup(func() { sleepWithContext = old })
	return &slept
}

func TestWaitForReconnect_BudgetFollowsTokenRotatedDuringSleep(t *testing.T) {
	tp := auth.NewSettableTokenSource(oauth2.StaticTokenSource(
		&oauth2.Token{AccessToken: "old", Expiry: time.Now().Add(15 * time.Minute)}))
	c := &Client{NvcfTokenProvider: tp}
	slept := stubReconnectSleep(t, func(d time.Duration) {
		assert.Less(t, d, 15*time.Minute, "sleep must end before the current token expires")
		// kubelet rotates the mounted token while the worker sleeps
		tp.SetTokenSource(oauth2.StaticTokenSource(
			&oauth2.Token{AccessToken: "new", Expiry: time.Now().Add(time.Hour)}))
	})

	budget := c.waitForReconnect(context.Background())
	assert.True(t, *slept)
	assert.Greater(t, budget, 55*time.Minute, "budget must come from the rotated token")
}

func TestWaitForReconnect_ReadFailureAfterSleepUsesFallback(t *testing.T) {
	tp := auth.NewSettableTokenSource(oauth2.StaticTokenSource(
		&oauth2.Token{AccessToken: "old", Expiry: time.Now().Add(time.Hour)}))
	c := &Client{NvcfTokenProvider: tp}
	slept := stubReconnectSleep(t, func(time.Duration) {
		tp.SetTokenSource(failingTokenSource{})
	})

	budget := c.waitForReconnect(context.Background())
	assert.True(t, *slept)
	assert.Equal(t, 5*time.Minute, budget)
}

func TestWaitForReconnect_ReadFailureUsesFallbackWithoutSleeping(t *testing.T) {
	c := &Client{NvcfTokenProvider: auth.NewSettableTokenSource(failingTokenSource{})}
	slept := stubReconnectSleep(t, func(time.Duration) {})

	budget := c.waitForReconnect(context.Background())
	assert.False(t, *slept)
	assert.Equal(t, 5*time.Minute, budget)
}

// flakyConnectClient fails the first failures ConnectOnce calls, then answers like NVCF on the
// delegated path.
type flakyConnectClient struct {
	pb.WorkerClient
	failures int
	calls    *int
}

func (f flakyConnectClient) ConnectOnce(ctx context.Context, req *pb.WorkerConnect, opts ...grpc.CallOption) (*pb.WorkerConnectOnceResponse, error) {
	*f.calls++
	if *f.calls <= f.failures {
		return nil, errors.New("nvcf unavailable")
	}
	return delegatedConnectClient{}.ConnectOnce(ctx, req, opts...)
}

func TestReconnect_SpentBudget(t *testing.T) {
	for _, tc := range []struct {
		name      string
		delegated bool
		wantErr   bool
		wantCalls int
	}{
		// The first Retry has a 1 ms budget and stops after one failed call. The delegated
		// path starts a new budget from the current token, fails once more, then connects.
		{name: "delegated token keeps retrying", delegated: true, wantErr: false, wantCalls: 3},
		{name: "legacy token ends the loop", delegated: false, wantErr: true, wantCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var pauses []time.Duration
			stubReconnectSleep(t, func(d time.Duration) { pauses = append(pauses, d) })
			c := newReconnectTestClient(t)
			calls := 0
			c.Client = flakyConnectClient{failures: 2, calls: &calls}
			c.delegatedToken = tc.delegated
			c.NvcfTokenProvider.SetTokenSource(oauth2.StaticTokenSource(
				&oauth2.Token{AccessToken: "mounted", Expiry: time.Now().Add(time.Hour)}))

			err := c.reconnect(context.Background(), time.Millisecond)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantCalls, calls)
			if tc.delegated {
				assert.Equal(t, []time.Duration{reconnectPause}, pauses, "a new budget starts after a pause")
			} else {
				assert.Empty(t, pauses)
			}
		})
	}
}

// credsCheckingConnectClient sends the per-RPC credentials like gRPC does: a credential that
// cannot be read fails the call with Unauthenticated before NVCF sees it.
type credsCheckingConnectClient struct {
	pb.WorkerClient
	calls *int
}

func (c credsCheckingConnectClient) ConnectOnce(ctx context.Context, req *pb.WorkerConnect, opts ...grpc.CallOption) (*pb.WorkerConnectOnceResponse, error) {
	*c.calls++
	for _, opt := range opts {
		if creds, ok := opt.(grpc.PerRPCCredsCallOption); ok {
			if _, err := creds.Creds.GetRequestMetadata(ctx); err != nil {
				return nil, status.Errorf(codes.Unauthenticated, "transport: per-RPC creds failed due to error: %v", err)
			}
		}
	}
	return delegatedConnectClient{}.ConnectOnce(ctx, req, opts...)
}

// flakyTokenSource fails the reads whose 1-based index is in failOn, and returns tok otherwise.
type flakyTokenSource struct {
	failOn map[int]bool
	calls  *int
	tok    *oauth2.Token
}

func (f flakyTokenSource) Token() (*oauth2.Token, error) {
	*f.calls++
	if f.failOn[*f.calls] {
		return nil, errors.New("mounted JWT is not a valid token")
	}
	return f.tok, nil
}

func TestReconnect_DelegatedUnreadableLocalTokenIsNotARejection(t *testing.T) {
	stubReconnectSleep(t, func(time.Duration) {})
	c := newReconnectTestClient(t)
	connects, reads := 0, 0
	c.Client = credsCheckingConnectClient{calls: &connects}
	c.delegatedToken = true
	// The first read fails (a partly written file); later reads succeed.
	c.NvcfTokenProvider.SetTokenSource(flakyTokenSource{failOn: map[int]bool{1: true}, calls: &reads,
		tok: &oauth2.Token{AccessToken: "mounted", Expiry: time.Now().Add(time.Hour)}})

	require.NoError(t, c.reconnect(context.Background(), time.Millisecond))
	assert.Equal(t, 1, connects, "NVCF is called only once the credential reads")
}

func TestReconnect_DelegatedSendsTheTokenItRead(t *testing.T) {
	stubReconnectSleep(t, func(time.Duration) {})
	c := newReconnectTestClient(t)
	connects, reads := 0, 0
	c.Client = credsCheckingConnectClient{calls: &connects}
	c.delegatedToken = true
	// The read before the call succeeds; any second read (by the RPC credentials) would fail.
	c.NvcfTokenProvider.SetTokenSource(flakyTokenSource{failOn: map[int]bool{2: true}, calls: &reads,
		tok: &oauth2.Token{AccessToken: "mounted", Expiry: time.Now().Add(time.Hour)}})

	require.NoError(t, c.reconnect(context.Background(), time.Millisecond))
	assert.Equal(t, 1, connects)
	assert.Equal(t, 1, reads, "the RPC must send the token read before the call")
}

func TestReconnect_DelegatedStopsWhenContextEnds(t *testing.T) {
	c := newReconnectTestClient(t)
	calls := 0
	c.Client = flakyConnectClient{failures: 1 << 30, calls: &calls}
	c.delegatedToken = true
	stubReconnectSleep(t, func(time.Duration) {})
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	err := c.reconnect(ctx, time.Millisecond)
	require.Error(t, err)
	assert.Positive(t, calls)
}

// rejectingConnectClient fails every ConnectOnce call with code.
type rejectingConnectClient struct {
	pb.WorkerClient
	code  codes.Code
	calls *int
}

func (r rejectingConnectClient) ConnectOnce(context.Context, *pb.WorkerConnect, ...grpc.CallOption) (*pb.WorkerConnectOnceResponse, error) {
	*r.calls++
	return nil, status.Error(r.code, "rejected")
}

func TestReconnect_DelegatedCredentialRejectionEndsTheLoop(t *testing.T) {
	for _, code := range []codes.Code{codes.Unauthenticated, codes.PermissionDenied} {
		t.Run(code.String(), func(t *testing.T) {
			c := newReconnectTestClient(t)
			calls := 0
			c.Client = rejectingConnectClient{code: code, calls: &calls}
			c.delegatedToken = true
			c.NvcfTokenProvider.SetTokenSource(oauth2.StaticTokenSource(
				&oauth2.Token{AccessToken: "mounted", Expiry: time.Now().Add(time.Hour)}))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			// A long budget: the rejection must end the retries at once, not when it runs out.
			err := c.reconnect(ctx, time.Hour)
			require.Error(t, err)
			assert.Equal(t, code, status.Code(errors.Unwrap(err)))
			assert.Equal(t, 1, calls, "a rejected credential must not start a new budget")
			assert.NoError(t, ctx.Err(), "the loop must end on the rejection, not on the deadline")
		})
	}
}

func TestIsCredentialRejection(t *testing.T) {
	assert.True(t, isCredentialRejection(fmt.Errorf("connect: %w", status.Error(codes.Unauthenticated, "x"))))
	assert.True(t, isCredentialRejection(status.Error(codes.PermissionDenied, "x")))
	assert.False(t, isCredentialRejection(fmt.Errorf("connect: %w", status.Error(codes.Unavailable, "x"))))
	assert.False(t, isCredentialRejection(errors.New("plain")))
}

// newReconnectTestClient builds a Client without dialing NVCF; tests set c.Client to a fake.
func newReconnectTestClient(t *testing.T) *Client {
	t.Helper()
	return &Client{
		NvcfTokenProvider: auth.NewSettableTokenSource(oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "test-token"})),
		instanceId:        "instance-1",
		functionId:        "fn-1",
		functionVersionId: "fnv-1",
		sharedConfigDir:   t.TempDir(),
		clientTimeout:     DefaultNvcfClientTimeout,
	}
}

func TestReconnect_DelegatedExpiredTokenRejectionKeepsRetrying(t *testing.T) {
	stubReconnectSleep(t, func(time.Duration) {})
	c := newReconnectTestClient(t)
	calls := 0
	c.Client = rejectingConnectClient{code: codes.Unauthenticated, calls: &calls}
	c.delegatedToken = true
	// The kubelet has not rotated the expired token yet.
	c.NvcfTokenProvider.SetTokenSource(oauth2.StaticTokenSource(
		&oauth2.Token{AccessToken: "mounted", Expiry: time.Now().Add(-time.Minute)}))
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()

	err := c.reconnect(ctx, time.Hour)
	require.Error(t, err)
	assert.Greater(t, calls, 1, "a rejected expired token must stay retryable")
	assert.Error(t, ctx.Err(), "the loop must run until the context ends")
}

// rotatingTokenSource returns its current access token; rotate changes it.
type rotatingTokenSource struct {
	mu     sync.Mutex
	access string
}

func (r *rotatingTokenSource) Token() (*oauth2.Token, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return &oauth2.Token{AccessToken: r.access, Expiry: time.Now().Add(15 * time.Minute)}, nil
}

func (r *rotatingTokenSource) rotate(access string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.access = access
}
