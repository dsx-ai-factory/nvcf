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
	"log"
	"strings"
	"sync"

	"nvcf-cli/internal/state"
)

// A saved API key is bound to the account and to the route it is sent to:
// the URLs and Host overrides its client uses. A key whose recorded binding
// differs from the current configuration is not loaded from state, so a
// configuration change never sends a saved key to another deployment.

// KeyBinding joins route parts into a binding string. Trailing slashes are
// ignored because the clients trim them before building request URLs.
func KeyBinding(parts ...string) string {
	trimmed := make([]string, len(parts))
	for i, p := range parts {
		trimmed[i] = strings.TrimRight(p, "/")
	}
	return strings.Join(trimmed, "|")
}

// FunctionKeyBinding returns the binding for the function API key.
func FunctionKeyBinding(c *Config) string {
	return KeyBinding(c.ClientID, c.BaseHTTPURL, c.APIHost, c.BaseInvokeURL, c.InvokeHost, c.BaseGRPCURL)
}

// AdminTokenBinding returns the binding for the admin token: the account and
// every configured destination that receives it, namely the API, invoke,
// task, ICMS and API Keys service URLs and their Host overrides.
func AdminTokenBinding(c *Config) string {
	return KeyBinding(c.ClientID,
		c.BaseHTTPURL, c.APIHost,
		c.BaseInvokeURL, c.InvokeHost,
		c.BaseNVCTURL, c.NVCTHost,
		c.ICMSURL, c.ICMSHost,
		c.APIKeysServiceURL, c.APIKeysHost)
}

// TaskKeyBinding returns the binding for the task API key.
func TaskKeyBinding(c *Config) string {
	return KeyBinding(c.ClientID, c.BaseNVCTURL, c.NVCTHost)
}

var (
	eventLedgerBindingMu sync.RWMutex
	eventLedgerBinding   func(*Config) string
)

// SetEventLedgerKeyBinding registers how the Event Ledger key binding is
// computed. The Event Ledger route is resolved by the command layer, so it
// registers the function at startup.
func SetEventLedgerKeyBinding(fn func(*Config) string) {
	eventLedgerBindingMu.Lock()
	defer eventLedgerBindingMu.Unlock()
	eventLedgerBinding = fn
}

func currentEventLedgerKeyBinding(c *Config) (string, bool) {
	eventLedgerBindingMu.RLock()
	defer eventLedgerBindingMu.RUnlock()
	if eventLedgerBinding == nil {
		return "", false
	}
	return eventLedgerBinding(c), true
}

// boundStateCredentials returns a copy of s without the saved credentials
// that were issued for a different route than route.
//
// Credentials saved without a binding, by an older CLI version or rewritten
// by one, are dropped: the route and Host override they were issued for
// cannot be established. The user runs init or api-key generate again.
func boundStateCredentials(s *state.State, route *Config) *state.State {
	if s == nil {
		return &state.State{}
	}
	out := *s
	if mismatchedBinding(s.APIKey, s.APIKeyBinding, FunctionKeyBinding(route)) {
		logDroppedStateCredential(route, "function API key")
		out.APIKey = ""
	}
	if mismatchedBinding(s.NVCTAPIKey, s.NVCTAPIKeyBinding, TaskKeyBinding(route)) {
		logDroppedStateCredential(route, "task API key")
		out.NVCTAPIKey = ""
	}
	if current, ok := currentEventLedgerKeyBinding(route); ok &&
		mismatchedBinding(s.EventLedgerAPIKey, s.EventLedgerAPIKeyBinding, current) {
		logDroppedStateCredential(route, "Event Ledger API key")
		out.EventLedgerAPIKey = ""
	}
	if mismatchedBinding(s.Token, s.TokenBinding, AdminTokenBinding(route)) {
		logDroppedStateCredential(route, "admin token")
		out.Token = ""
	}
	return &out
}

// mismatchedBinding reports whether a saved key must not be used for the
// current route: it has no recorded binding, or a different one.
func mismatchedBinding(key, saved, current string) bool {
	if key == "" {
		return false
	}
	return saved == "" || saved != current
}

func logDroppedStateCredential(route *Config, what string) {
	if route.Debug {
		log.Printf("DEBUG: Ignoring saved %s: it was issued for a different endpoint configuration", what)
	}
}
