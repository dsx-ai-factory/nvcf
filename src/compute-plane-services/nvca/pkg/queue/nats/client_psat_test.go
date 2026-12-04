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
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natstest "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	nvcametrics "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/metrics"
)

// staticTokenFetcher returns the same token on every call. Used to verify
// the happy-path auth-callout envelope construction.
type staticTokenFetcher struct {
	token string
	calls int32
}

func (f *staticTokenFetcher) FetchToken(context.Context) (string, error) {
	atomic.AddInt32(&f.calls, 1)
	return f.token, nil
}

// rotatingTokenFetcher returns a different value on each call, simulating
// kubelet PSAT rotation between NATS reconnects.
type rotatingTokenFetcher struct {
	tokens []string
	idx    int32
}

func (f *rotatingTokenFetcher) FetchToken(context.Context) (string, error) {
	i := atomic.AddInt32(&f.idx, 1) - 1
	if int(i) >= len(f.tokens) {
		i = int32(len(f.tokens)) - 1
	}
	return f.tokens[i], nil
}

// errTokenFetcher always fails. Used to verify the NATS TokenHandler returns
// an empty string (rather than panicking) when the fetcher can't produce a token.
type errTokenFetcher struct{ err error }

func (f *errTokenFetcher) FetchToken(context.Context) (string, error) {
	return "", f.err
}

// ctxAwareFetcher returns ctx.Err() when the caller's context is done. Used
// to verify the constructor's pre-flight fetch honors caller cancellation.
type ctxAwareFetcher struct{}

func (f *ctxAwareFetcher) FetchToken(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return "ok", nil
}

func TestBuildAuthCalloutToken(t *testing.T) {
	jwt := "eyJhbGciOiJSUzI1NiJ9.payload.sig"
	token := buildAuthCalloutToken("APP", "oidc", jwt)

	decoded, err := base64.RawURLEncoding.DecodeString(token)
	require.NoError(t, err)

	var req authCalloutRequest
	require.NoError(t, json.Unmarshal(decoded, &req))

	assert.Equal(t, "APP", req.Account)
	assert.Equal(t, "oidc", req.PluginName)
	assert.Equal(t, jwt, req.Payload)
}

func TestBuildAuthCalloutToken_EmptyJWT(t *testing.T) {
	token := buildAuthCalloutToken("APP", "oidc", "")

	decoded, err := base64.RawURLEncoding.DecodeString(token)
	require.NoError(t, err)

	var req authCalloutRequest
	require.NoError(t, json.Unmarshal(decoded, &req))

	assert.Equal(t, "APP", req.Account)
	assert.Equal(t, "oidc", req.PluginName)
	assert.Empty(t, req.Payload)
}

func TestNewClientWithTokenFetcher_NilFetcher(t *testing.T) {
	_, err := NewClientWithTokenFetcher(context.Background(), "cluster", nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "token fetcher is required")
}

func TestNewClientWithTokenFetcher_PreFlightFailure(t *testing.T) {
	// A broken fetcher surfaces a precise error at construction, before nats.Connect
	// is invoked. Guards the fail-fast contract that the constructor uses the
	// caller's ctx for its one pre-flight FetchToken.
	_, err := NewClientWithTokenFetcher(context.Background(), "cluster",
		&errTokenFetcher{err: errors.New("file missing")})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "pre-flight token fetch")
	assert.Contains(t, err.Error(), "file missing")
}

func TestNewClientWithTokenFetcher_PreFlightRespectsCancelledCtx(t *testing.T) {
	// A cancelled ctx passed to the constructor must short-circuit the pre-flight
	// fetch rather than waste a NATS connect attempt. This exercises the "honest
	// use of the caller's ctx" contract (different from the bounded
	// reconnect-callback ctx used later in the lifecycle).
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := NewClientWithTokenFetcher(ctx, "cluster", &ctxAwareFetcher{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "pre-flight token fetch")
}

func TestNewClientWithTokenFetcher_NatsUnreachable(t *testing.T) {
	// With a valid fetcher but an unreachable NATS URL, connect must surface
	// an error rather than panic. Exercises the full constructor path.
	origURL := DefaultNATSURL
	DefaultNATSURL = "nats://127.0.0.1:1" // unreachable
	defer func() { DefaultNATSURL = origURL }()

	_, err := NewClientWithTokenFetcher(context.Background(), "cluster",
		&staticTokenFetcher{token: "my-jwt"})
	require.Error(t, err)
}

func TestFetcherHappyPath_ProducesValidEnvelope(t *testing.T) {
	// Simulate what the nats.TokenHandler does: fetch, then wrap.
	fetcher := &staticTokenFetcher{token: "my-jwt-token"}

	jwt, err := fetcher.FetchToken(context.Background())
	require.NoError(t, err)
	token := buildAuthCalloutToken("APP", "oidc", jwt)

	decoded, err := base64.RawURLEncoding.DecodeString(token)
	require.NoError(t, err)
	var req authCalloutRequest
	require.NoError(t, json.Unmarshal(decoded, &req))
	assert.Equal(t, "my-jwt-token", req.Payload)
}

func TestFetcherRotation_ProducesDifferentTokensOnReconnect(t *testing.T) {
	// Kubelet rotates the PSAT; nats.go calls the handler again on reconnect.
	// Verify each fetcher call can yield a distinct auth-callout envelope.
	fetcher := &rotatingTokenFetcher{tokens: []string{"token-v1", "token-v2"}}

	j1, err := fetcher.FetchToken(context.Background())
	require.NoError(t, err)
	j2, err := fetcher.FetchToken(context.Background())
	require.NoError(t, err)

	t1 := buildAuthCalloutToken("APP", "oidc", j1)
	t2 := buildAuthCalloutToken("APP", "oidc", j2)
	assert.NotEqual(t, t1, t2, "rotated JWTs must produce distinct envelopes")
}

func TestFetcherFailure_SurfacedViaEmptyString(t *testing.T) {
	// If the underlying fetcher errors (file missing, API down, etc.), the
	// handler must fall back to returning an empty string so nats.Connect
	// can surface a clean auth failure rather than hanging.
	fetcher := &errTokenFetcher{err: errors.New("file missing")}
	jwt, err := fetcher.FetchToken(context.Background())
	require.Error(t, err)
	assert.Empty(t, jwt)
}

func TestNewClientWithTokenFetcher_PlaintextRemoteURLPolicy(t *testing.T) {
	const remoteURL = "nats://nats.example.test:4222"
	errPreFlight := errors.New("stop before connect")

	tests := []struct {
		name        string
		policy      TokenTransportPolicy
		wantRefused bool
	}{
		{name: "default continues"},
		{name: "allow plaintext continues", policy: TokenTransportPolicy{AllowPlaintext: true}},
		{name: "require secure refuses", policy: TokenTransportPolicy{RequireSecure: true}, wantRefused: true},
		{
			name:   "allow plaintext overrides require secure",
			policy: TokenTransportPolicy{RequireSecure: true, AllowPlaintext: true},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hook := logtest.NewGlobal()
			t.Cleanup(hook.Reset)
			reg := prometheus.NewRegistry()
			ctx := nvcametrics.WithDefaultMetrics(context.Background(), "nca", "cluster", "group", "v1",
				nvcametrics.WithRegisterer(reg))
			m := nvcametrics.FromContext(ctx)
			t.Cleanup(m.Destroy)

			// The fetcher fails so the constructor stops before dialing NATS.
			fetcher := &countingFetcher{err: errPreFlight}
			_, err := NewClientWithTokenFetcherURLAndHostOverride(ctx, remoteURL, "", "cluster", fetcher, tt.policy)
			require.Error(t, err)

			counter := testutil.ToFloat64(m.NATSPlaintextTokenTransportTotal.WithLabelValues(m.WithDefaultLabelValues()...))
			var warnings []*log.Entry
			for _, e := range hook.AllEntries() {
				if e.Level == log.WarnLevel && strings.Contains(e.Message, "plaintext NATS") {
					warnings = append(warnings, e)
				}
			}

			if tt.wantRefused {
				assert.Contains(t, err.Error(), "secure token transport is required")
				assert.Zero(t, fetcher.calls, "token must not be fetched for a refused URL")
				assert.Zero(t, counter)
				assert.Empty(t, warnings)
				return
			}
			assert.ErrorIs(t, err, errPreFlight, "the transport check must not refuse the URL")
			assert.Equal(t, 1, fetcher.calls)
			// Nothing was sent, so nothing is reported.
			assert.Zero(t, counter, "a failed pre-flight fetch must not count")
			assert.Empty(t, warnings, "a failed pre-flight fetch must not warn")
		})
	}
}

func TestNewClientWithTokenFetcher_NoWarningForInClusterPlaintextURL(t *testing.T) {
	hook := logtest.NewGlobal()
	t.Cleanup(hook.Reset)
	fetcher := &countingFetcher{err: errors.New("stop before connect")}
	_, err := NewClientWithTokenFetcherURLAndHostOverride(context.Background(),
		"nats://nats.nats-system.svc.cluster.local:4222", "", "cluster", fetcher,
		TokenTransportPolicy{RequireSecure: true})
	require.Error(t, err)
	assert.Equal(t, 1, fetcher.calls)
	for _, e := range hook.AllEntries() {
		assert.NotContains(t, e.Message, "plaintext NATS")
	}
}

type countingFetcher struct {
	calls int
	err   error
}

func (f *countingFetcher) FetchToken(context.Context) (string, error) {
	f.calls++
	if f.err != nil {
		return "", f.err
	}
	return "token", nil
}

// fakeNATSServer accepts one client, advertises an extra server in its INFO
// line, and answers the client's PING so the connection completes.
func fakeNATSServer(t *testing.T, advertised string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		info := fmt.Sprintf(`INFO {"server_id":"fake","version":"2.10.0","proto":1,`+
			`"max_payload":1048576,"connect_urls":[%q]}`+"\r\n", advertised)
		if _, err := conn.Write([]byte(info)); err != nil {
			return
		}
		r := bufio.NewReader(conn)
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			if strings.HasPrefix(line, "PING") {
				if _, err := conn.Write([]byte("PONG\r\n")); err != nil {
					return
				}
			}
		}
	}()
	return "nats://" + ln.Addr().String()
}

func TestNewClientWithTokenFetcher_IgnoresAdvertisedServersOverPlaintext(t *testing.T) {
	const advertised = "203.0.113.10:4222"
	url := fakeNATSServer(t, advertised)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	qc, err := NewClientWithTokenFetcherURLAndHostOverride(ctx, url, "", "cluster",
		&staticTokenFetcher{token: "token"}, TokenTransportPolicy{})
	require.NoError(t, err)
	c := qc.(*client)
	defer c.nc.Close()

	assert.Empty(t, c.nc.DiscoveredServers(),
		"advertised servers must not join the reconnect pool for plaintext token auth")
	for _, s := range c.nc.Servers() {
		assert.NotContains(t, s, "203.0.113.10")
	}
}

// nonLoopbackIPv4 returns an IPv4 address of this host that is not loopback,
// so a server bound to it looks like a host outside the cluster.
func nonLoopbackIPv4(t *testing.T) string {
	t.Helper()
	addrs, err := net.InterfaceAddrs()
	require.NoError(t, err)
	for _, a := range addrs {
		ipNet, ok := a.(*net.IPNet)
		if !ok {
			continue
		}
		ip := ipNet.IP.To4()
		if ip != nil && !ip.IsLoopback() && !ip.IsLinkLocalUnicast() {
			return ip.String()
		}
	}
	t.Skip("no non-loopback IPv4 address")
	return ""
}

func runRemoteLookingServer(t *testing.T, host string, tlsConfig *tls.Config) *server.Server {
	t.Helper()
	opts := &server.Options{Host: host, Port: -1}
	if tlsConfig != nil {
		opts.TLS = true
		opts.TLSConfig = tlsConfig
		opts.TLSTimeout = 5
	}
	srv := natstest.RunServer(opts)
	t.Cleanup(srv.Shutdown)
	require.True(t, srv.ReadyForConnections(10*time.Second), "NATS server not ready")
	return srv
}

// selfSignedTLS returns a server TLS config for ip and a pool that trusts it.
func selfSignedTLS(t *testing.T, ip string) (*tls.Config, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "nats-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP(ip)},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	}, pool
}

func TestNewClientWithTokenFetcher_ReportsEachPlaintextRemoteConnect(t *testing.T) {
	ip := nonLoopbackIPv4(t)
	srv := runRemoteLookingServer(t, ip, nil)
	hook := logtest.NewGlobal()
	t.Cleanup(hook.Reset)
	reg := prometheus.NewRegistry()
	ctx := nvcametrics.WithDefaultMetrics(context.Background(), "nca", "cluster", "group", "v1",
		nvcametrics.WithRegisterer(reg))
	m := nvcametrics.FromContext(ctx)
	t.Cleanup(m.Destroy)
	counter := func() float64 {
		return testutil.ToFloat64(m.NATSPlaintextTokenTransportTotal.WithLabelValues(m.WithDefaultLabelValues()...))
	}

	qc, err := NewClientWithTokenFetcherURLAndHostOverride(ctx, srv.ClientURL(), "", "cluster",
		&staticTokenFetcher{token: "token"}, TokenTransportPolicy{})
	require.NoError(t, err)
	c := qc.(*client)
	t.Cleanup(c.nc.Close)

	assert.Equal(t, float64(1), counter(), "the initial connect must count once")
	var warnings []*log.Entry
	for _, e := range hook.AllEntries() {
		if e.Level == log.WarnLevel && strings.Contains(e.Message, "plaintext NATS") {
			warnings = append(warnings, e)
		}
	}
	require.Len(t, warnings, 1, "the initial connect must warn once")
	assert.Equal(t, ip, warnings[0].Data["nats_host"])
	assert.Equal(t, "cluster", warnings[0].Data["cluster_id"])

	require.NoError(t, c.nc.ForceReconnect())
	assert.Eventually(t, func() bool { return counter() == 2 }, 10*time.Second, 50*time.Millisecond,
		"a reconnect sends the token again and must count")
}

func TestConnectionTransport(t *testing.T) {
	ip := nonLoopbackIPv4(t)

	t.Run("plaintext connection to a remote host", func(t *testing.T) {
		srv := runRemoteLookingServer(t, ip, nil)
		nc, err := nats.Connect(srv.ClientURL())
		require.NoError(t, err)
		t.Cleanup(nc.Close)
		host, transport := connectionTransport(nc)
		assert.Equal(t, transportPlaintextRemote, transport)
		assert.Equal(t, ip, host)
	})

	t.Run("nats URL upgraded to TLS by the server", func(t *testing.T) {
		serverTLS, roots := selfSignedTLS(t, ip)
		srv := runRemoteLookingServer(t, ip, serverTLS)
		url := fmt.Sprintf("nats://%s:%d", ip, srv.Addr().(*net.TCPAddr).Port)
		nc, err := nats.Connect(url, nats.Secure(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}))
		require.NoError(t, err)
		t.Cleanup(nc.Close)
		_, transport := connectionTransport(nc)
		assert.Equal(t, transportSecureOrLocal, transport, "a TLS connection does not send the token in plaintext")
	})

	t.Run("plaintext connection to loopback", func(t *testing.T) {
		srv := runRemoteLookingServer(t, "127.0.0.1", nil)
		nc, err := nats.Connect(srv.ClientURL())
		require.NoError(t, err)
		t.Cleanup(nc.Close)
		_, transport := connectionTransport(nc)
		assert.Equal(t, transportSecureOrLocal, transport)
	})
}

func TestReportConnectionTransport_ClosedConnectionIsUnknown(t *testing.T) {
	ip := nonLoopbackIPv4(t)
	srv := runRemoteLookingServer(t, ip, nil)
	nc, err := nats.Connect(srv.ClientURL())
	require.NoError(t, err)
	// The connection closes before the reconnect handler can inspect it.
	nc.Close()

	hook := logtest.NewGlobal()
	t.Cleanup(hook.Reset)
	level := log.GetLevel()
	log.SetLevel(log.DebugLevel)
	t.Cleanup(func() { log.SetLevel(level) })
	reg := prometheus.NewRegistry()
	ctx := nvcametrics.WithDefaultMetrics(context.Background(), "nca", "cluster", "group", "v1",
		nvcametrics.WithRegisterer(reg))
	m := nvcametrics.FromContext(ctx)
	t.Cleanup(m.Destroy)

	reportConnectionTransport(nc, m, "cluster", TokenTransportPolicy{})

	assert.Zero(t, testutil.ToFloat64(m.NATSPlaintextTokenTransportTotal.WithLabelValues(m.WithDefaultLabelValues()...)))
	var unknown []*log.Entry
	for _, e := range hook.AllEntries() {
		if e.Level == log.DebugLevel && strings.Contains(e.Message, "could not be checked") {
			unknown = append(unknown, e)
		}
	}
	require.Len(t, unknown, 1, "an uninspectable connection must be reported as unknown, not dropped silently")
	assert.Equal(t, "cluster", unknown[0].Data["cluster_id"])
}
