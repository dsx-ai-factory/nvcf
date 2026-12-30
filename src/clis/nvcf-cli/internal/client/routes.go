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

package client

import (
	"net"
	"net/url"
	"os"
	"strings"

	"github.com/spf13/viper"
)

// Routes for services other than the NVCF API are derived from the
// configuration here, so the credential bindings and the clients that send
// those credentials resolve the same destination.

// controlPlaneHostPrefixes are the host prefixes of the self-hosted control
// plane services that share one domain.
var controlPlaneHostPrefixes = []string{"api.", "sis.", "reval.", "nats."}

// SiblingServiceHost replaces a control plane host prefix such as "api." with
// service. A host without a known prefix is returned unchanged.
func SiblingServiceHost(host, service string) string {
	for _, prefix := range controlPlaneHostPrefixes {
		if strings.HasPrefix(host, prefix) {
			return service + "." + strings.TrimPrefix(host, prefix)
		}
	}
	return host
}

// HostWithOptionalPort joins host and port, or returns host when port is empty.
func HostWithOptionalPort(host, port string) string {
	if port == "" {
		return host
	}
	return net.JoinHostPort(host, port)
}

// DeriveSiblingHTTPServiceURL returns rawURL with its host moved to the
// sibling service host. rawURL is returned unchanged when it has no host.
func DeriveSiblingHTTPServiceURL(rawURL, service string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return rawURL
	}
	u.Host = HostWithOptionalPort(SiblingServiceHost(u.Hostname(), service), u.Port())
	return u.String()
}

// DeriveICMSURL swaps the API host's leading "api." prefix for "sis.". It
// reports false, and returns rawURL, when the host has no "api." prefix.
func DeriveICMSURL(rawURL string) (string, bool) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return rawURL, false
	}
	if !strings.HasPrefix(u.Hostname(), "api.") {
		return rawURL, false
	}
	u.Host = HostWithOptionalPort("sis."+strings.TrimPrefix(u.Hostname(), "api."), u.Port())
	return u.String(), true
}

// ConfiguredICMSURL picks the ICMS URL from configuration alone:
// NVCF_ICMS_URL, then icms_url, then the URL derived from the API URL, then
// the API URL itself (single-host gateway deployments).
func ConfiguredICMSURL(c *Config) string {
	if v := os.Getenv("NVCF_ICMS_URL"); v != "" {
		return v
	}
	if c.ICMSURL != "" {
		return c.ICMSURL
	}
	if derived, ok := DeriveICMSURL(c.BaseHTTPURL); ok {
		return derived
	}
	return c.BaseHTTPURL
}

// eventLedgerHostService is the host prefix of the Event Ledger service.
const eventLedgerHostService = "events"

// EventLedgerURL returns event_ledger_url, or the URL derived from the API
// URL, or "" when neither is available.
func EventLedgerURL(c *Config) string {
	if v := viper.GetString("event_ledger_url"); v != "" {
		return v
	}
	if derived := DeriveSiblingHTTPServiceURL(c.BaseHTTPURL, eventLedgerHostService); derived != c.BaseHTTPURL {
		return derived
	}
	return ""
}
