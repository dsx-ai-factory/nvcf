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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/nvkit/auth"
)

type testPKI struct {
	caPool     *x509.CertPool
	caFile     string
	serverCert tls.Certificate
	clientCert tls.Certificate
	otherCert  tls.Certificate
}

func newTestCA(t *testing.T, name string) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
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
	return cert, key
}

func newLeafCert(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, serial int64, name string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: name},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func newTestPKI(t *testing.T) testPKI {
	t.Helper()
	ca, caKey := newTestCA(t, "test-ca")
	otherCA, otherKey := newTestCA(t, "other-ca")

	caFile := filepath.Join(t.TempDir(), "client-ca.pem")
	require.NoError(t, os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.Raw}), 0o600))

	pool := x509.NewCertPool()
	pool.AddCert(ca)
	return testPKI{
		caPool:     pool,
		caFile:     caFile,
		serverCert: newLeafCert(t, ca, caKey, 2, "server"),
		clientCert: newLeafCert(t, ca, caKey, 3, "client"),
		otherCert:  newLeafCert(t, otherCA, otherKey, 4, "other"),
	}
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
	return &tls.Config{RootCAs: pki.caPool, ServerName: "localhost", Certificates: certs, MinVersion: tls.VersionTLS12}
}

func TestListenerTLSConfig_ClientCARequiresVerifiedClientCert(t *testing.T) {
	pki := newTestPKI(t)
	cfg := &BaseServerConfig{TLS: auth.TLSConfigOptions{Enabled: true, ClientCACertFiles: []string{pki.caFile}}}

	listenerTLS, err := cfg.listenerTLSConfig(pki.serverCert)
	require.NoError(t, err)
	assert.Equal(t, tls.RequireAndVerifyClientCert, listenerTLS.ClientAuth)
	addr := startTLSHealthServer(t, listenerTLS)

	assert.Error(t, checkHealth(t, addr, clientTLS(pki)), "client without a certificate must be rejected")
	assert.Error(t, checkHealth(t, addr, clientTLS(pki, pki.otherCert)), "client certificate from another CA must be rejected")
	assert.NoError(t, checkHealth(t, addr, clientTLS(pki, pki.clientCert)))

	gatewayTLS := cfg.gatewayDialTLSConfig(pki.serverCert, pki.caPool)
	gatewayTLS.ServerName = "localhost"
	assert.NoError(t, checkHealth(t, addr, gatewayTLS), "the HTTP gateway must still reach the gRPC listener")
}

func TestListenerTLSConfig_WithoutClientCAAllowsClientsWithoutCert(t *testing.T) {
	pki := newTestPKI(t)
	cfg := &BaseServerConfig{TLS: auth.TLSConfigOptions{Enabled: true}}

	listenerTLS, err := cfg.listenerTLSConfig(pki.serverCert)
	require.NoError(t, err)
	assert.Equal(t, tls.NoClientCert, listenerTLS.ClientAuth)
	addr := startTLSHealthServer(t, listenerTLS)

	assert.NoError(t, checkHealth(t, addr, clientTLS(pki)))
	assert.Empty(t, cfg.gatewayDialTLSConfig(pki.serverCert, pki.caPool).Certificates)
}

func TestListenerTLSConfig_InvalidClientCAFile(t *testing.T) {
	pki := newTestPKI(t)
	badFile := filepath.Join(t.TempDir(), "bad.pem")
	require.NoError(t, os.WriteFile(badFile, []byte("not a certificate"), 0o600))

	cfg := &BaseServerConfig{TLS: auth.TLSConfigOptions{Enabled: true, ClientCACertFiles: []string{badFile}}}
	_, err := cfg.listenerTLSConfig(pki.serverCert)
	assert.Error(t, err)

	cfg.TLS.ClientCACertFiles = []string{filepath.Join(t.TempDir(), "missing.pem")}
	_, err = cfg.listenerTLSConfig(pki.serverCert)
	assert.Error(t, err)
}
