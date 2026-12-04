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
	"crypto/tls"
	"fmt"
	"net"
	"net/url"
	"strings"

	natsgo "github.com/nats-io/nats.go"
	log "github.com/sirupsen/logrus"
)

func natsHostOverrideOptions(natsURL, host string) []natsgo.Option {
	if strings.TrimSpace(host) == "" {
		return nil
	}
	u, err := url.Parse(natsURLOrDefault(natsURL))
	if err != nil {
		log.WithError(err).Warnf("failed to parse NATS URL %q; skipping host override", natsURL)
		return nil
	}
	switch u.Scheme {
	case "tls", "wss":
		return []natsgo.Option{natsgo.Secure(&tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: host,
		})}
	default:
		return nil
	}
}

// TokenTransportPolicy decides what happens when a NATS URL would send the
// cluster identity token in plaintext (nats:// or ws://) to a host outside the
// cluster.
//
// By default such a URL is used with a warning. RequireSecure refuses it.
// AllowPlaintext permits it even when RequireSecure is set, so an operator who
// requires secure transport cluster-wide can still opt one compute plane in.
type TokenTransportPolicy struct {
	// RequireSecure refuses plaintext token transport to hosts outside the
	// cluster unless AllowPlaintext is also set.
	RequireSecure bool
	// AllowPlaintext permits plaintext token transport to hosts outside the
	// cluster, including when RequireSecure is set.
	AllowPlaintext bool
}

// checkTokenTransport returns the hosts in natsURL that would receive the
// bearer token in plaintext from outside the cluster. tls:// and wss:// URLs
// are always accepted. nats:// and ws:// URLs to loopback names (localhost,
// *.localhost and loopback IPs) and to in-cluster service names (*.svc and
// *.svc.cluster.local) are not reported. It returns an error for an
// unparseable URL or unsupported scheme, and when policy refuses a reported
// host.
func checkTokenTransport(natsURL string, policy TokenTransportPolicy) ([]string, error) {
	var plaintextHosts []string
	for _, raw := range strings.Split(natsURLOrDefault(natsURL), ",") {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if !strings.Contains(raw, "://") {
			raw = "nats://" + raw
		}
		u, err := url.Parse(raw)
		if err != nil {
			return nil, fmt.Errorf("parse NATS URL: %w", err)
		}
		switch strings.ToLower(u.Scheme) {
		case "tls", "wss":
			continue
		case "nats", "ws":
			if isClusterLocalHost(u.Hostname()) {
				continue
			}
			if policy.RequireSecure && !policy.AllowPlaintext {
				return nil, fmt.Errorf("refusing to send the cluster identity token over plaintext %s:// to %q "+
					"because secure token transport is required; use a tls:// or wss:// NATS URL, "+
					"or explicitly allow plaintext token authentication",
					u.Scheme, u.Hostname())
			}
			plaintextHosts = append(plaintextHosts, u.Hostname())
		default:
			return nil, fmt.Errorf("unsupported NATS URL scheme %q", u.Scheme)
		}
	}
	return plaintextHosts, nil
}

// hasPlaintextURL reports whether any configured NATS server URL uses a
// plaintext scheme (nats:// or ws://, including scheme-less host:port).
func hasPlaintextURL(natsURL string) bool {
	for _, raw := range strings.Split(natsURLOrDefault(natsURL), ",") {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if !strings.Contains(raw, "://") {
			return true
		}
		u, err := url.Parse(raw)
		if err != nil {
			return true
		}
		switch strings.ToLower(u.Scheme) {
		case "tls", "wss":
		default:
			return true
		}
	}
	return false
}

// isClusterLocalHost reports whether host is a loopback address or a
// fully qualified in-cluster Kubernetes service name. Single-label names are
// not accepted because resolver search domains can send them off-cluster,
// and zoned or unparseable addresses are treated as remote.
func isClusterLocalHost(host string) bool {
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	if host == "" || strings.Contains(host, "%") {
		return false
	}
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return true
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback()
	}
	if strings.Contains(host, ":") {
		return false
	}
	return strings.HasSuffix(host, ".svc") || strings.HasSuffix(host, ".svc.cluster.local")
}
