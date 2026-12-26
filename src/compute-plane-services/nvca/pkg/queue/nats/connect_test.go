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

package nats

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"math/big"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natstest "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/auth"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/nvca/health"
)

// The agent registers the queue client with its liveness probe through this interface.
var _ health.LivenessProbeHealthChecker = (*client)(nil)

var fastRetryPolicy = connectRetryPolicy{
	budget:       10 * time.Second,
	initialDelay: 20 * time.Millisecond,
	maxDelay:     100 * time.Millisecond,
}

func testLogEntry() *logrus.Entry {
	l := logrus.New()
	l.SetLevel(logrus.DebugLevel)
	return logrus.NewEntry(l)
}

// testCA is a throwaway certificate authority for TLS NATS servers.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pool *x509.CertPool
}

func newTestCA(t *testing.T) testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "nvca-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return testCA{cert: cert, key: key, pool: pool}
}

func (ca testCA) serverTLSConfig(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "localhost"},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	}
}

// runTLSServer starts a NATS server that sends INFO before the TLS handshake,
// the default server behavior, which nats.go v1.56.0 no longer trusts for
// server discovery.
func runTLSServer(t *testing.T, ca testCA, maxConn int) *server.Server {
	t.Helper()
	opts := natstest.DefaultTestOptions
	opts.Port = -1
	opts.TLS = true
	opts.TLSConfig = ca.serverTLSConfig(t)
	opts.TLSTimeout = 2
	if maxConn > 0 {
		opts.MaxConn = maxConn
	}
	srv := natstest.RunServer(&opts)
	t.Cleanup(srv.Shutdown)
	return srv
}

func tlsURL(srv *server.Server) string {
	return fmt.Sprintf("tls://127.0.0.1:%d", srv.Addr().(*net.TCPAddr).Port)
}

func TestConnectWithRetryRecoversFromMaxConnections(t *testing.T) {
	ca := newTestCA(t)
	srv := runTLSServer(t, ca, 1)
	url := tlsURL(srv)
	secure := nats.Secure(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: ca.pool})

	holder, err := nats.Connect(url, secure)
	require.NoError(t, err)

	// Without retry, the server's max_connections rejection fails startup.
	_, err = nats.Connect(url, secure)
	require.Error(t, err)
	require.False(t, isPermanentConnectError(err), "max_connections must be retryable: %v", err)

	go func() {
		time.Sleep(300 * time.Millisecond)
		holder.Close()
	}()

	start := time.Now()
	nc, err := connectWithRetry(context.Background(), testLogEntry(), fastRetryPolicy, url, []nats.Option{secure})
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	require.True(t, nc.IsConnected())
	require.GreaterOrEqual(t, time.Since(start), 300*time.Millisecond)
}

func TestConnectWithRetryGivesUpAfterBudget(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	url := fmt.Sprintf("nats://%s", ln.Addr().String())
	require.NoError(t, ln.Close())

	policy := connectRetryPolicy{budget: 300 * time.Millisecond, initialDelay: 20 * time.Millisecond, maxDelay: 50 * time.Millisecond}
	start := time.Now()
	_, err = connectWithRetry(context.Background(), testLogEntry(), policy, url, nil)
	require.Error(t, err)
	require.ErrorIs(t, err, nats.ErrNoServers)
	require.Contains(t, err.Error(), "gave up after")
	require.GreaterOrEqual(t, time.Since(start), policy.budget)
	require.Less(t, time.Since(start), 5*time.Second)
}

func TestConnectWithRetryStopsOnContextCancel(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	url := fmt.Sprintf("nats://%s", ln.Addr().String())
	require.NoError(t, ln.Close())

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	policy := connectRetryPolicy{budget: time.Minute, initialDelay: 20 * time.Millisecond, maxDelay: 50 * time.Millisecond}
	start := time.Now()
	_, err = connectWithRetry(ctx, testLogEntry(), policy, url, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, err, nats.ErrNoServers)
	require.Less(t, time.Since(start), 5*time.Second)
}

func TestConnectWithRetrySkipsAttemptAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	unexpectedAttempt := func(*nats.Options) error {
		t.Fatal("attempted to connect with a canceled context")
		return nil
	}
	nc, err := connectWithRetry(ctx, testLogEntry(), fastRetryPolicy, "", []nats.Option{unexpectedAttempt})
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, nc)
}

func TestConnectWithRetryClosesConnectionOnCancellation(t *testing.T) {
	srv := natstest.RunRandClientPortServer()
	t.Cleanup(srv.Shutdown)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cancelDuringConnect := func(*nats.Options) error {
		cancel()
		return nil
	}
	nc, err := connectWithRetry(ctx, testLogEntry(), fastRetryPolicy, srv.ClientURL(), []nats.Option{cancelDuringConnect})
	if nc != nil {
		t.Cleanup(nc.Close)
	}
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, nc)
	require.Eventually(t, func() bool { return srv.NumClients() == 0 }, time.Second, 10*time.Millisecond)
}

func TestConnectWithRetryFailsFastOnUntrustedCertificate(t *testing.T) {
	srv := runTLSServer(t, newTestCA(t), 0)
	otherCA := newTestCA(t)
	secure := nats.Secure(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: otherCA.pool})

	start := time.Now()
	_, err := connectWithRetry(context.Background(), testLogEntry(), fastRetryPolicy, tlsURL(srv), []nats.Option{secure})
	require.Error(t, err)
	require.True(t, isPermanentConnectError(err), "untrusted certificate must not be retried: %v", err)
	require.NotContains(t, err.Error(), "gave up after")
	require.Less(t, time.Since(start), fastRetryPolicy.budget)
}

func TestNewClientWithAuthTracesConnectFailure(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		require.NoError(t, provider.Shutdown(context.Background()))
	})

	srv := natstest.RunRandClientPortServer()
	t.Cleanup(srv.Shutdown)
	_, err := newClientWithAuth(context.Background(), tlsURL(srv), "", "test-cluster", nats.Name("test"))
	require.ErrorIs(t, err, nats.ErrSecureConnWanted)
	spans := recorder.Ended()
	require.Len(t, spans, 1)
	span := spans[0]
	require.Equal(t, "nvca.natsConnect", span.Name())
	require.Equal(t, codes.Error, span.Status().Code)
	require.Contains(t, span.Attributes(), attribute.String("nvcf.cluster.id", "test-cluster"))
	require.Contains(t, span.Attributes(), attribute.Bool("error", true))
	require.Len(t, span.Events(), 1)
	require.Contains(t, span.Events()[0].Attributes, attribute.String("exception.message", errors.Unwrap(err).Error()))
}

func TestConnectWithRetryFailsFastOnTLSMismatch(t *testing.T) {
	srv := natstest.RunRandClientPortServer()
	t.Cleanup(srv.Shutdown)
	url := fmt.Sprintf("tls://127.0.0.1:%d", srv.Addr().(*net.TCPAddr).Port)

	_, err := connectWithRetry(context.Background(), testLogEntry(), fastRetryPolicy, url, nil)
	require.Error(t, err)
	require.ErrorIs(t, err, nats.ErrSecureConnWanted)
	require.NotContains(t, err.Error(), "gave up after")
}

func TestIsPermanentConnectError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "no servers", err: nats.ErrNoServers, want: false},
		{name: "authorization violation", err: nats.ErrAuthorization, want: false},
		{name: "max connections", err: errors.New("nats: maximum connections exceeded"), want: false},
		{name: "secure wanted", err: fmt.Errorf("wrapped: %w", nats.ErrSecureConnWanted), want: true},
		{name: "secure required", err: nats.ErrSecureConnRequired, want: true},
		{name: "unknown authority", err: fmt.Errorf("%w: %w", nats.ErrTLS, x509.UnknownAuthorityError{}), want: true},
		{name: "hostname", err: fmt.Errorf("%w: %w", nats.ErrTLS, x509.HostnameError{Host: "x"}), want: true},
		{
			name: "certificate verification",
			err:  fmt.Errorf("%w: %w", nats.ErrTLS, &tls.CertificateVerificationError{Err: errors.New("bad")}),
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, isPermanentConnectError(tt.err))
		})
	}
}

func TestWithJitter(t *testing.T) {
	d := 100 * time.Millisecond
	for range 1000 {
		got := withJitter(d)
		require.GreaterOrEqual(t, got, d/2)
		require.LessOrEqual(t, got, d)
	}
	require.Equal(t, time.Duration(1), withJitter(1))
}

func TestClientReconnectsIndefinitelyAndReportsLiveness(t *testing.T) {
	seed, pubKey := newUserSeed(t)
	srv := runJetStreamServer(t, pubKey)
	t.Cleanup(srv.Shutdown)

	fetcher := staticSecretsFetcher{secrets: auth.NATSSecrets{
		APIAuth: auth.NATSAPIAuthSecrets{UserSeed: string(seed)},
	}}
	qc, err := NewClientWithURL(context.Background(), srv.ClientURL(), "cluster", fetcher)
	require.NoError(t, err)
	cl := qc.(*client)
	t.Cleanup(cl.nc.Close)

	require.Equal(t, LivenessCheckName, cl.Name())
	require.Equal(t, -1, cl.nc.Opts.MaxReconnect)
	require.True(t, cl.StatusOK())

	var disconnected atomic.Bool
	cl.nc.SetDisconnectErrHandler(func(*nats.Conn, error) { disconnected.Store(true) })
	srv.Shutdown()
	require.Eventually(t, disconnected.Load, 5*time.Second, 10*time.Millisecond)
	require.True(t, cl.StatusOK(), "a reconnecting connection is still live")

	cl.nc.Close()
	require.False(t, cl.StatusOK(), "a closed connection is not live")
}

func TestAuthFailureTracker(t *testing.T) {
	tr := &authFailureTracker{window: time.Minute, gap: 30 * time.Second}
	start := time.Now()

	n, elapsed, newly := tr.record(start)
	require.Equal(t, 1, n)
	require.Zero(t, elapsed)
	require.False(t, newly)

	for i := 1; i <= 5; i++ {
		_, _, newly = tr.record(start.Add(time.Duration(i) * 10 * time.Second))
		require.False(t, newly)
	}
	require.False(t, tr.windowExceeded(start.Add(50*time.Second)))

	n, elapsed, newly = tr.record(start.Add(time.Minute))
	require.Equal(t, 7, n)
	require.Equal(t, time.Minute, elapsed)
	require.True(t, newly)
	require.True(t, tr.windowExceeded(start.Add(time.Minute)))

	_, _, newly = tr.record(start.Add(61 * time.Second))
	require.False(t, newly, "only the first call past the window reports it")
	require.True(t, tr.windowExceeded(start.Add(61*time.Second)))

	// A transport-only outage with no new auth failures makes it stale.
	require.True(t, tr.windowExceeded(start.Add(91*time.Second)))
	require.False(t, tr.windowExceeded(start.Add(92*time.Second)))

	tr.reset()
	require.False(t, tr.windowExceeded(start.Add(61*time.Second)))
	n, elapsed, _ = tr.record(start.Add(2 * time.Minute))
	require.Equal(t, 1, n)
	require.Zero(t, elapsed)
}

func TestAuthFailureTrackerGapRestartsWindow(t *testing.T) {
	tr := &authFailureTracker{window: time.Minute, gap: 30 * time.Second}
	start := time.Now()

	// One rejection, a long transport outage with no auth failures, then
	// one more rejection: the two are not one minute of rejections.
	tr.record(start)
	n, elapsed, newly := tr.record(start.Add(90 * time.Second))
	require.Equal(t, 1, n)
	require.Zero(t, elapsed)
	require.False(t, newly)
	require.False(t, tr.windowExceeded(start.Add(90*time.Second)))

	// A gap also clears an exceeded window.
	for i := 1; i <= 7; i++ {
		tr.record(start.Add(90*time.Second + time.Duration(i)*10*time.Second))
	}
	require.True(t, tr.windowExceeded(start.Add(160*time.Second)))
	tr.record(start.Add(10 * time.Minute))
	require.False(t, tr.windowExceeded(start.Add(10*time.Minute)))
}

func TestIsAuthError(t *testing.T) {
	require.True(t, isAuthError(nats.ErrAuthorization))
	require.True(t, isAuthError(fmt.Errorf("wrapped: %w", nats.ErrAuthExpired)))
	require.True(t, isAuthError(nats.ErrAuthRevoked))
	require.True(t, isAuthError(nats.ErrAccountAuthExpired))
	require.False(t, isAuthError(nats.ErrNoServers))
	require.False(t, isAuthError(errors.New("nats: maximum connections exceeded")))
}

// runReloadableNkeyServer starts a server that accepts the given nkey users and
// returns a function that reloads it with a new user list.
func runReloadableNkeyServer(t *testing.T, users ...string) (*server.Server, func(users ...string)) {
	t.Helper()
	opts := natstest.DefaultTestOptions
	opts.Port = -1
	opts.Nkeys = nkeyUsers(users)
	srv := natstest.RunServer(&opts)
	t.Cleanup(srv.Shutdown)
	reload := func(users ...string) {
		next := opts
		next.Nkeys = nkeyUsers(users)
		require.NoError(t, srv.ReloadOptions(&next))
	}
	return srv, reload
}

func nkeyUsers(pubKeys []string) []*server.NkeyUser {
	out := make([]*server.NkeyUser, 0, len(pubKeys))
	for _, k := range pubKeys {
		out = append(out, &server.NkeyUser{Nkey: k})
	}
	return out
}

func connectWithLifecycle(t *testing.T, url string, seed []byte, authWindow time.Duration) *client {
	t.Helper()
	authOpt, err := newNkeyAuthOption(string(seed))
	require.NoError(t, err)
	tracker := &authFailureTracker{window: authWindow, gap: authFailureGap}
	opts := append([]nats.Option{authOpt}, connectionLifecycleOptions(testLogEntry(), tracker)...)
	opts = append(opts, nats.ReconnectWait(20*time.Millisecond), nats.ReconnectJitter(0, 0))
	nc, err := nats.Connect(url, opts...)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	return &client{nc: nc, auth: tracker}
}

func TestReconnectRidesOutShortAuthRejection(t *testing.T) {
	seed, pubKey := newUserSeed(t)
	ctlSeed, ctlPubKey := newUserSeed(t)
	srv, reload := runReloadableNkeyServer(t, pubKey, ctlPubKey)

	cl := connectWithLifecycle(t, srv.ClientURL(), seed, 10*time.Second)
	nc := cl.nc

	// Control: nats.go's default closes after the same auth error twice.
	ctlAuth, err := newNkeyAuthOption(string(ctlSeed))
	require.NoError(t, err)
	ctl, err := nats.Connect(srv.ClientURL(), ctlAuth, nats.MaxReconnects(-1),
		nats.ReconnectWait(20*time.Millisecond), nats.ReconnectJitter(0, 0))
	require.NoError(t, err)
	t.Cleanup(ctl.Close)

	_, otherPubKey := newUserSeed(t)
	reload(otherPubKey)
	require.Eventually(t, ctl.IsClosed, 5*time.Second, 10*time.Millisecond, "default client should give up")
	time.Sleep(500 * time.Millisecond)
	require.False(t, nc.IsClosed(), "auth failures inside the window must not close the connection")
	require.True(t, cl.StatusOK())

	reload(pubKey)
	require.Eventually(t, nc.IsConnected, 5*time.Second, 10*time.Millisecond)
	require.False(t, nc.IsClosed())
}

func TestLivenessFailsAfterPersistentAuthRejection(t *testing.T) {
	seed, pubKey := newUserSeed(t)
	srv, reload := runReloadableNkeyServer(t, pubKey)

	cl := connectWithLifecycle(t, srv.ClientURL(), seed, 300*time.Millisecond)
	require.True(t, cl.StatusOK())

	_, otherPubKey := newUserSeed(t)
	start := time.Now()
	reload(otherPubKey)
	require.Eventually(t, func() bool { return !cl.StatusOK() }, 5*time.Second, 10*time.Millisecond)
	require.GreaterOrEqual(t, time.Since(start), 300*time.Millisecond)
	require.False(t, cl.nc.IsClosed(), "the client keeps reconnecting; liveness drives the restart")

	// If the credential is accepted again before the kubelet acts, the
	// client recovers and liveness clears.
	reload(pubKey)
	require.Eventually(t, cl.nc.IsConnected, 5*time.Second, 10*time.Millisecond)
	require.True(t, cl.StatusOK())
}
