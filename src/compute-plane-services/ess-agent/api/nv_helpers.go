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

package api

import (
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/vault/sdk/helper/consts"
)

const HttpHeaderNameEssAgentID = "X-ESS-Agent-ID"
const EnvEssAgentLocaldev = "ESS_AGENT_LOCALDEV"
const HttpHeaderVaultToken = "X-Vault-Token"
const HttpHeaderVaultNamespace = "X-Vault-Namespace"

// IsLocalDev checks if the specified localdev environment variable is set
func IsLocalDev() bool {
	return strings.ToLower(os.Getenv(EnvEssAgentLocaldev)) == "true"
}

// ShimVaultTokenHeader sets X-Vault-Token header if running from local development environment
func ShimVaultTokenHeader(req *http.Request, token string) {
	if req == nil || req.Header == nil {
		return
	}
	if IsLocalDev() {
		req.Header.Set(HttpHeaderVaultToken, token)
	}
}

// ShimVaultNamespaceHeader sets X-Vault-Namespace header if running from local development environment
func ShimVaultNamespaceHeader(req *Request, token string) {
	if req == nil || req.Headers == nil {
		return
	}
	if IsLocalDev() {
		req.Headers.Set(HttpHeaderVaultNamespace, token)
	}
}

// LogRequestId logs ESS agent requests
func LogRequestId(ns string, resp *Response, logger hclog.Logger) {
	if resp != nil && resp.Response.Request.Header.Get(HttpHeaderNameEssAgentID) != "" {
		namespace := ns
		if namespace == "" {
			namespace = "root"
		}

		logger.Info(fmt.Sprintf("ESS request | ESS Agent Id: %s | Namespace: %s | URL: %s %s | Code: %d | Request Id: %s",
			resp.Response.Request.Header.Get(HttpHeaderNameEssAgentID),
			namespace,
			resp.Request.Method,
			resp.Request.URL.String(),
			resp.StatusCode,
			resp.Header.Get(HttpHeaderNameEssRequestId)),
		)
	}
}

// credentialHeaders are request headers that carry caller credentials and
// must not be forwarded to a different host on redirect.
var credentialHeaders = []string{
	consts.AuthHeaderName,
	HttpHeaderVaultToken,
	"X-ESS-MFA",
	"Authorization",
	"Proxy-Authorization",
	"Cookie",
}

// sameRedirectHost reports whether a redirect target has the same origin
// (scheme, host and port) as the original request. Credentials are only
// forwarded in that case. Host names are compared with ASCII-only case
// folding; non-ASCII host names must match byte for byte.
func sameRedirectHost(from, to *url.URL) bool {
	if from == nil || to == nil {
		return false
	}
	fromScheme, toScheme := asciiLower(from.Scheme), asciiLower(to.Scheme)
	if fromScheme != toScheme {
		return false
	}
	if asciiLower(from.Hostname()) != asciiLower(to.Hostname()) {
		return false
	}
	return effectivePort(fromScheme, from.Port()) == effectivePort(toScheme, to.Port())
}

// asciiLower lowercases ASCII letters only, so that distinct Unicode
// characters are never folded together.
func asciiLower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if 'A' <= c && c <= 'Z' {
			b[i] = c + ('a' - 'A')
		}
	}
	return string(b)
}

// effectivePort returns the explicit port, or the default port for scheme.
func effectivePort(scheme, port string) string {
	if port != "" {
		return port
	}
	switch scheme {
	case "http":
		return "80"
	case "https":
		return "443"
	}
	return ""
}

// stripCredentialHeaders removes credential headers from h. Keys are matched
// without regard to case, because callers can write Request.Headers directly
// with keys that are not canonical.
func stripCredentialHeaders(h http.Header) {
	for key := range h {
		for _, name := range credentialHeaders {
			if asciiLower(key) == asciiLower(name) {
				delete(h, key)
				break
			}
		}
	}
}

// stripCredentials clears the credentials a Request would attach when it is
// converted to an HTTP request.
func (r *Request) stripCredentials() {
	r.ClientToken = ""
	r.MFAHeaderVals = nil
	if r.Headers != nil {
		stripCredentialHeaders(r.Headers)
	}
}
