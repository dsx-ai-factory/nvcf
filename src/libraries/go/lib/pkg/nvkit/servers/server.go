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
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	_ "net/http/pprof" //nolint:gosec // G108: pprof endpoint is intentionally exposed for debugging
	"os"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/spf13/cobra"
	"go.opentelemetry.io/otel/trace"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/nvkit/auth"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/nvkit/errors"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/nvkit/tracing"
)

const defaultShutdownEndpoint = "/shutdown"

type Server interface {
	Setup() error
	Run() error
}

type BaseServerConfig struct {
	ServiceName      string
	TLS              auth.TLSConfigOptions
	Tracing          tracing.OTELConfig
	SwaggerFile      string
	Version          string
	ShutdownEndpoint string
}

func (cfg *BaseServerConfig) AddServerFlags(cmd *cobra.Command) bool {
	if cmd == nil {
		return false
	}
	cmd.Flags().BoolVarP(&cfg.TLS.Enabled, "tls.enabled", "", false, "Enable TLS")
	cmd.Flags().StringVarP(&cfg.TLS.CertFile, "tls.cert-file", "", "", "Path to the server TLS Cert file")
	cmd.Flags().StringVarP(&cfg.TLS.KeyFile, "tls.key-file", "", "", "Path to the server TLS Key file")
	cmd.Flags().StringArrayVarP(&cfg.TLS.ClientCACertFiles, "tls.client-ca-cert-file", "", []string{},
		"(repeated) path to a client CA TLS cert file. When set, TLS listeners require client certs issued by these CAs. "+
			"Internal health and gateway calls then present tls.internal-client-cert-file, or the server cert when unset")
	cmd.Flags().StringVarP(&cfg.TLS.InternalClientCertFile, "tls.internal-client-cert-file", "", "",
		"Client cert for the server's own health and gateway calls when client certs are required. Must chain to a client CA")
	cmd.Flags().StringVarP(&cfg.TLS.InternalClientKeyFile, "tls.internal-client-key-file", "", "",
		"Private key for tls.internal-client-cert-file")
	cmd.Flags().BoolVarP(&cfg.Tracing.Enabled, "tracing.enabled", "", false, "Enable Tracing")
	cmd.Flags().StringVarP(&cfg.Tracing.Endpoint, "tracing.endpoint", "", "",
		"Tracing OTEL endpoint.")
	cmd.Flags().StringVarP(&cfg.Tracing.AccessToken, "tracing.access-token", "l", "", "Access token for accessing tracing APIs")
	cmd.Flags().BoolVarP(&cfg.Tracing.Insecure, "tracing.insecure", "", false, "Connect to trace endpoint without a certificate. Generally used for developer mode")
	cmd.Flags().StringVarP(&cfg.SwaggerFile, "swagger-file", "", "", "Swagger file location")
	cmd.Flags().StringVarP(&cfg.Version, "version", "v", "1.0.0", "Service version")
	return true
}

// SetupTLSConfig sets up the certificates and cert-pool based on the tls files provided
func (cfg *BaseServerConfig) SetupTLSConfig() (tls.Certificate, *x509.CertPool, error) {
	if !cfg.TLS.Enabled {
		return tls.Certificate{}, nil, nil
	}

	if cfg.TLS.CertFile == "" || cfg.TLS.KeyFile == "" {
		return tls.Certificate{}, nil, errors.ErrCertAndKeyRequired
	}
	cert, err := os.ReadFile(cfg.TLS.CertFile)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	key, err := os.ReadFile(cfg.TLS.KeyFile)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	tlsCert, err := tls.X509KeyPair(cert, key)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	certPool := x509.NewCertPool()
	ok := certPool.AppendCertsFromPEM(cert)
	if !ok {
		return tls.Certificate{}, nil, errors.ErrBadCerts
	}
	return tlsCert, certPool, nil
}

// listenerTLSConfig returns the TLS config shared by the gRPC and HTTP
// listeners. Configured client CA files make both listeners require and verify
// client certificates.
func (cfg *BaseServerConfig) listenerTLSConfig(cert tls.Certificate) (*tls.Config, error) {
	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}
	if err := cfg.TLS.ApplyClientCertPolicy(tlsConfig); err != nil {
		return nil, err
	}
	return tlsConfig, nil
}

// internalClientCertificate returns the client certificate the server presents
// when it calls its own gRPC listener. It returns nil when client certificates
// are not required. The certificate is verified against the configured client
// CAs for client auth so a misconfiguration fails at startup instead of at the
// first health check.
func (cfg *BaseServerConfig) internalClientCertificate() (*tls.Certificate, error) {
	if !cfg.TLS.RequiresClientCert() {
		return nil, nil
	}

	certFile, keyFile, source := cfg.TLS.CertFile, cfg.TLS.KeyFile, "server certificate"
	if cfg.TLS.InternalClientCertFile != "" || cfg.TLS.InternalClientKeyFile != "" {
		certFile, keyFile, source = cfg.TLS.InternalClientCertFile, cfg.TLS.InternalClientKeyFile, "internal client certificate"
	}
	if certFile == "" || keyFile == "" {
		return nil, fmt.Errorf("client certificates are required, but the %s or key file is not set", source)
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load %s for internal calls: %w", source, err)
	}

	pool, err := cfg.TLS.LoadClientCertVerificationPool()
	if err != nil {
		return nil, err
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return nil, fmt.Errorf("parse %s for internal calls: %w", source, err)
	}
	intermediates := x509.NewCertPool()
	for _, der := range cert.Certificate[1:] {
		if c, parseErr := x509.ParseCertificate(der); parseErr == nil {
			intermediates.AddCert(c)
		}
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots:         pool,
		Intermediates: intermediates,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}); err != nil {
		return nil, fmt.Errorf("the %s is not a valid client certificate for the configured client CAs; "+
			"set tls.internal-client-cert-file and tls.internal-client-key-file to a client certificate issued by one of them: %w",
			source, err)
	}
	return &cert, nil
}

// gatewayDialTLSConfig returns the TLS config the HTTP gateway uses to dial the
// local gRPC listener. clientCert is presented when it is not nil.
func gatewayDialTLSConfig(clientCert *tls.Certificate, serverCertPool *x509.CertPool) *tls.Config {
	tlsConfig := &tls.Config{
		RootCAs:    serverCertPool,
		MinVersion: tls.VersionTLS12,
	}
	if clientCert != nil {
		tlsConfig.Certificates = []tls.Certificate{*clientCert}
	}
	return tlsConfig
}

// StandardTracer - Setup standard OTEL based tracer
func StandardTracer(cfg *BaseServerConfig) (trace.TracerProvider, error) {
	cfg.Tracing.Attributes.ServiceName = cfg.ServiceName
	cfg.Tracing.Attributes.ServiceVersion = cfg.Version
	return tracing.SetupOTELTracer(&cfg.Tracing)
}

// SetAdminRoutes sets up common routes for all services.
func (cfg *BaseServerConfig) SetAdminRoutes(mux *http.ServeMux, shutdownHandler http.Handler) {
	mux.Handle("/metrics", promhttp.Handler())

	// Setup shutdown handler
	// This handler can be called during preStop lifecycle stage of a pod termination
	if cfg.ShutdownEndpoint == "" {
		cfg.ShutdownEndpoint = defaultShutdownEndpoint
	}
	mux.Handle(cfg.ShutdownEndpoint, shutdownHandler)

	if cfg.SwaggerFile != "" {
		mux.HandleFunc(
			"/openapiv2/swagger.json", func(writer http.ResponseWriter, request *http.Request) {
				http.ServeFile(writer, request, cfg.SwaggerFile)
			},
		)
	}
}
