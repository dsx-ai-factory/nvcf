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

func TestWaitForReconnect_DelegatedHasNoDeadline(t *testing.T) {
	// The mounted token expires before NVCF comes back, but the kubelet rotates it, so the
	// reconnect must not give up at its expiry. It still gives up after a bound.
	tp := auth.NewSettableTokenSource(oauth2.StaticTokenSource(
		&oauth2.Token{AccessToken: "mounted", Expiry: time.Now().Add(time.Minute)}))
	c := &Client{NvcfTokenProvider: tp, delegatedToken: true}
	slept := stubReconnectSleep(t, func(time.Duration) {})

	budget := c.waitForReconnect(context.Background())
	assert.True(t, *slept)
	assert.Equal(t, delegatedReconnectBudget, budget)
	assert.Greater(t, budget, time.Hour, "the budget must outlast the mounted token")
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
