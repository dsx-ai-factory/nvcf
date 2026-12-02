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

// checkTokenTransport rejects NATS server URLs that would send a bearer token
// in plaintext to a host outside the cluster. tls:// and wss:// URLs are
// always accepted. nats:// and ws:// URLs are accepted only for loopback
// names (localhost, *.localhost and loopback IPs) and in-cluster service names
// (*.svc and *.svc.cluster.local), unless allowPlaintext is set.
func checkTokenTransport(natsURL string, allowPlaintext bool) error {
	if allowPlaintext {
		return nil
	}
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
			return fmt.Errorf("parse NATS URL: %w", err)
		}
		switch strings.ToLower(u.Scheme) {
		case "tls", "wss":
			continue
		case "nats", "ws":
			if isClusterLocalHost(u.Hostname()) {
				continue
			}
			return fmt.Errorf("refusing to send the cluster identity token over plaintext %s:// to %q; "+
				"use a tls:// or wss:// NATS URL, or explicitly allow plaintext token authentication",
				u.Scheme, u.Hostname())
		default:
			return fmt.Errorf("unsupported NATS URL scheme %q", u.Scheme)
		}
	}
	return nil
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
