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
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/spf13/viper"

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

// EventLedgerKeyBinding returns the binding for the Event Ledger API key.
func EventLedgerKeyBinding(c *Config) string {
	return KeyBinding(c.ClientID, EventLedgerURL(c), viper.GetString("event_ledger_host"))
}

// ICMSKeyBinding returns the binding for an ICMS API key sent to the
// configured ICMS endpoint.
func ICMSKeyBinding(c *Config) string {
	return ICMSKeyBindingFor(c, ConfiguredICMSURL(c))
}

// ICMSKeyBindingFor returns the binding for an ICMS API key sent to icmsURL.
func ICMSKeyBindingFor(c *Config, icmsURL string) string {
	return KeyBinding(c.ClientID, icmsURL, c.ICMSHost)
}

// savedCredential names a credential kept in the state file, the config key
// that supplies it explicitly, and the command that saves a new one.
type savedCredential struct {
	name      string
	configKey string
	recovery  string
}

var (
	functionKeyCredential    = savedCredential{"function API key", "api_key", "nvcf-cli api-key generate --for function"}
	taskKeyCredential        = savedCredential{"task API key", "nvct_api_key", "nvcf-cli api-key generate --for task"}
	eventLedgerKeyCredential = savedCredential{"Event Ledger API key", "event_ledger_api_key", "nvcf-cli api-key generate --for event-ledger"}
	icmsKeyCredential        = savedCredential{"ICMS API key", "icms_api_key", "nvcf-cli api-key generate --for icms"}
	adminTokenCredential     = savedCredential{"admin token", "token", "nvcf-cli init"}
)

// boundStateCredentials returns a copy of s without the saved credentials
// that were issued for a different route than route.
//
// Credentials saved without a binding, by an older CLI version or rewritten
// by one, are dropped: the route and Host override they were issued for
// cannot be established. The user runs init or api-key generate again.
// Dropped credentials are reported, except those in quiet.
func boundStateCredentials(s *state.State, route *Config, quiet ...savedCredential) *state.State {
	if s == nil {
		return &state.State{}
	}
	out := *s
	drop := func(key *string, expiration time.Time, saved, current string, cred savedCredential) {
		if !mismatchedBinding(*key, saved, current) {
			return
		}
		if !slices.Contains(quiet, cred) {
			reportDroppedStateCredential(route, cred, saved == "", expiration)
		}
		*key = ""
	}
	drop(&out.APIKey, s.APIKeyExpiration, s.APIKeyBinding, FunctionKeyBinding(route), functionKeyCredential)
	drop(&out.NVCTAPIKey, s.NVCTAPIKeyExpiration, s.NVCTAPIKeyBinding, TaskKeyBinding(route), taskKeyCredential)
	drop(&out.EventLedgerAPIKey, s.EventLedgerAPIKeyExpiration, s.EventLedgerAPIKeyBinding, EventLedgerKeyBinding(route), eventLedgerKeyCredential)
	drop(&out.ICMSAPIKey, s.ICMSAPIKeyExpiration, s.ICMSAPIKeyBinding, ICMSKeyBinding(route), icmsKeyCredential)
	drop(&out.Token, s.TokenExpiration, s.TokenBinding, AdminTokenBinding(route), adminTokenCredential)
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

// droppedCredentialOutput receives the warnings about saved credentials that
// are not used. Warnings go to stderr so they do not mix with command output.
var droppedCredentialOutput io.Writer = os.Stderr

// warnedDroppedCredentials keeps each warning to once per process, since a
// command can load its configuration more than once.
var warnedDroppedCredentials sync.Map

// reportDroppedStateCredential tells the user that a saved credential is not
// used, why, and how to replace it. It stays silent when the credential is
// supplied explicitly through the environment or the config file, since that
// value is used instead, and when the saved one has expired anyway.
func reportDroppedStateCredential(route *Config, cred savedCredential, unbound bool, expiration time.Time) {
	explicit := viper.GetString(cred.configKey) != ""
	expired := !expiration.IsZero() && time.Now().After(expiration)
	reason := "it was issued for different endpoints than the current configuration"
	if unbound {
		reason = "it was saved by an older nvcf-cli without the endpoints it was issued for"
	}
	if route.Debug {
		log.Printf("DEBUG: Ignoring saved %s for account %s: %s", cred.name, route.ClientID, reason)
	}
	if explicit || expired {
		return
	}
	msg := fmt.Sprintf("Saved %s for account %s is not used: %s. Run '%s' to save one for the current endpoints.",
		cred.name, route.ClientID, reason, cred.recovery)
	if _, seen := warnedDroppedCredentials.LoadOrStore(msg, true); seen {
		return
	}
	fmt.Fprintf(droppedCredentialOutput, "[WARNING] %s\n", msg)
}
