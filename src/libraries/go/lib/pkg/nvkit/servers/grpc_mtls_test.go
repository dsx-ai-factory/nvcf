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
package servers

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-kit/kit/log" //nolint:staticcheck
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/nvkit/auth"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/nvkit/tracing"
)

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

type testKeyPair struct {
	tls      tls.Certificate
	certFile string
	keyFile  string
}

// testPKI uses separate server and client CAs. The server certificate is valid
// for server auth only and the client certificates for client auth only.
type testPKI struct {
	serverCAPool *x509.CertPool
	clientCAFile string
	server       testKeyPair
	client       testKeyPair
	other        testKeyPair
	// clientCAServerAuth is issued by the trusted client CA but carries
	// only the server-auth EKU.
	clientCAServerAuth testKeyPair
}

var testSerial int64 = 1

func newTestCA(t *testing.T, name string) testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	testSerial++
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(testSerial),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return testCA{cert: cert, key: key}
}

func newKeyPair(t *testing.T, ca testCA, name string, usage x509.ExtKeyUsage) testKeyPair {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	testSerial++
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(testSerial),
		Subject:      pkix.Name{CommonName: name},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{usage},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)

	dir := t.TempDir()
	certFile := filepath.Join(dir, name+".crt")
	keyFile := filepath.Join(dir, name+".key")
	require.NoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600))
	return testKeyPair{
		tls:      tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key},
		certFile: certFile,
		keyFile:  keyFile,
	}
}

func newTestPKI(t *testing.T) testPKI {
	t.Helper()
	serverCA := newTestCA(t, "server-ca")
	clientCA := newTestCA(t, "client-ca")
	otherCA := newTestCA(t, "other-ca")

	clientCAFile := filepath.Join(t.TempDir(), "client-ca.pem")
	require.NoError(t, os.WriteFile(clientCAFile,
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: clientCA.cert.Raw}), 0o600))

	serverCAPool := x509.NewCertPool()
	serverCAPool.AddCert(serverCA.cert)
	return testPKI{
		serverCAPool:       serverCAPool,
		clientCAFile:       clientCAFile,
		server:             newKeyPair(t, serverCA, "server", x509.ExtKeyUsageServerAuth),
		client:             newKeyPair(t, clientCA, "client", x509.ExtKeyUsageClientAuth),
		other:              newKeyPair(t, otherCA, "other", x509.ExtKeyUsageClientAuth),
		clientCAServerAuth: newKeyPair(t, clientCA, "client-ca-server-auth", x509.ExtKeyUsageServerAuth),
	}
}

func (pki testPKI) mtlsConfig() *BaseServerConfig {
	return &BaseServerConfig{TLS: auth.TLSConfigOptions{
		Enabled:                true,
		CertFile:               pki.server.certFile,
		KeyFile:                pki.server.keyFile,
		ClientCACertFiles:      []string{pki.clientCAFile},
		InternalClientCertFile: pki.client.certFile,
		InternalClientKeyFile:  pki.client.keyFile,
	}}
}

func startTLSHealthServer(t *testing.T, tlsConfig *tls.Config) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsConfig)))
	grpc_health_v1.RegisterHealthServer(srv, health.NewServer())
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

func checkHealth(t *testing.T, addr string, tlsConfig *tls.Config) error {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)))
	require.NoError(t, err)
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	return err
}

func clientTLS(pki testPKI, certs ...tls.Certificate) *tls.Config {
	return &tls.Config{RootCAs: pki.serverCAPool, Certificates: certs, MinVersion: tls.VersionTLS12}
}

func TestListenerTLSConfig_ClientCARequiresVerifiedClientCert(t *testing.T) {
	pki := newTestPKI(t)
	cfg := pki.mtlsConfig()

	listenerTLS, err := cfg.listenerTLSConfig(pki.server.tls)
	require.NoError(t, err)
	assert.Equal(t, tls.RequireAndVerifyClientCert, listenerTLS.ClientAuth)
	addr := startTLSHealthServer(t, listenerTLS)

	assert.Error(t, checkHealth(t, addr, clientTLS(pki)), "client without a certificate must be rejected")
	assert.Error(t, checkHealth(t, addr, clientTLS(pki, pki.other.tls)), "client certificate from another CA must be rejected")
	assert.Error(t, checkHealth(t, addr, clientTLS(pki, pki.clientCAServerAuth.tls)),
		"server-auth-only certificate from the trusted client CA must be rejected")
	assert.NoError(t, checkHealth(t, addr, clientTLS(pki, pki.client.tls)))
}

func TestGatewayDial_UsesInternalClientCertWithSeparateCAs(t *testing.T) {
	pki := newTestPKI(t)
	cfg := pki.mtlsConfig()

	tlsCert, serverCertPool, err := cfg.SetupTLSConfig()
	require.NoError(t, err)
	listenerTLS, err := cfg.listenerTLSConfig(tlsCert)
	require.NoError(t, err)
	addr := startTLSHealthServer(t, listenerTLS)

	internalCert, err := cfg.internalClientCertificate()
	require.NoError(t, err)
	require.NotNil(t, internalCert)
	assert.NoError(t, checkHealth(t, addr, gatewayDialTLSConfig(internalCert, serverCertPool)))
}

func TestInternalClientCertificate_ServerAuthOnlyCertFailsClearly(t *testing.T) {
	pki := newTestPKI(t)
	cfg := pki.mtlsConfig()
	cfg.TLS.InternalClientCertFile = ""
	cfg.TLS.InternalClientKeyFile = ""

	_, err := cfg.internalClientCertificate()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "tls.internal-client-cert-file")

	cfg.TLS.InternalClientCertFile = pki.client.certFile
	_, err = cfg.internalClientCertificate()
	require.Error(t, err, "a cert file without a key file must be rejected")
}

func TestInternalClientCertificate_NotNeededWithoutClientCA(t *testing.T) {
	pki := newTestPKI(t)
	cfg := pki.mtlsConfig()
	cfg.TLS.ClientCACertFiles = nil

	cert, err := cfg.internalClientCertificate()
	require.NoError(t, err)
	assert.Nil(t, cert)
	assert.Empty(t, gatewayDialTLSConfig(cert, pki.serverCAPool).Certificates)
}

func TestGrpcServer_PingWorksWithClientCA(t *testing.T) {
	previousMux := http.DefaultServeMux
	http.DefaultServeMux = http.NewServeMux()
	t.Cleanup(func() { http.DefaultServeMux = previousMux })

	pki := newTestPKI(t)
	cfg := pki.mtlsConfig()
	listenerTLS, err := cfg.listenerTLSConfig(pki.server.tls)
	require.NoError(t, err)
	addr := startTLSHealthServer(t, listenerTLS)

	cfg.Tracing = tracing.OTELConfig{Enabled: false}
	svr := NewGRPCServer(
		&GRPCConfig{BaseServerConfig: cfg, GRPCAddr: addr, HTTPAddr: "127.0.0.1:0", AdminAddr: "127.0.0.1:0"},
		WithLogger(log.NewNopLogger()),
		WithTracer(noop.NewTracerProvider()),
	).(*grpcServer)
	require.NoError(t, svr.Setup())

	resp := httptest.NewRecorder()
	http.DefaultServeMux.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, "/ping", nil))
	assert.Equal(t, http.StatusOK, resp.Code)
	assert.Equal(t, "OK", resp.Body.String())
}

func TestGrpcServer_SetupFailsWhenServerCertCannotBeInternalClient(t *testing.T) {
	previousMux := http.DefaultServeMux
	http.DefaultServeMux = http.NewServeMux()
	t.Cleanup(func() { http.DefaultServeMux = previousMux })

	pki := newTestPKI(t)
	cfg := pki.mtlsConfig()
	cfg.TLS.InternalClientCertFile = ""
	cfg.TLS.InternalClientKeyFile = ""
	cfg.Tracing = tracing.OTELConfig{Enabled: false}
	svr := NewGRPCServer(
		&GRPCConfig{BaseServerConfig: cfg, GRPCAddr: "127.0.0.1:0", HTTPAddr: "127.0.0.1:0", AdminAddr: "127.0.0.1:0"},
		WithLogger(log.NewNopLogger()),
		WithTracer(noop.NewTracerProvider()),
	)
	err := svr.Setup()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not a valid client certificate")
}

func TestListenerTLSConfig_WithoutClientCAAllowsClientsWithoutCert(t *testing.T) {
	pki := newTestPKI(t)
	cfg := &BaseServerConfig{TLS: auth.TLSConfigOptions{Enabled: true}}

	listenerTLS, err := cfg.listenerTLSConfig(pki.server.tls)
	require.NoError(t, err)
	assert.Equal(t, tls.NoClientCert, listenerTLS.ClientAuth)
	addr := startTLSHealthServer(t, listenerTLS)

	assert.NoError(t, checkHealth(t, addr, clientTLS(pki)))
}

func TestListenerTLSConfig_InvalidClientCAFile(t *testing.T) {
	pki := newTestPKI(t)
	badFile := filepath.Join(t.TempDir(), "bad.pem")
	require.NoError(t, os.WriteFile(badFile, []byte("not a certificate"), 0o600))

	cfg := &BaseServerConfig{TLS: auth.TLSConfigOptions{Enabled: true, ClientCACertFiles: []string{badFile}}}
	_, err := cfg.listenerTLSConfig(pki.server.tls)
	assert.Error(t, err)

	cfg.TLS.ClientCACertFiles = []string{filepath.Join(t.TempDir(), "missing.pem")}
	_, err = cfg.listenerTLSConfig(pki.server.tls)
	assert.Error(t, err)
}
