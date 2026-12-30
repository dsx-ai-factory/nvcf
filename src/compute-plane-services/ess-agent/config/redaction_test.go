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

package config

import (
	"encoding/json"
	"strings"
	"testing"
)

// The runner logs the finalized configuration as JSON at debug level, so
// credential fields must never appear in that encoding.
func TestConfigJSONOmitsCredentials(t *testing.T) {
	c, err := Parse(`
consul {
  token = "consul-token-value"
  auth {
    username = "consul-user"
    password = "consul-password-value"
  }
}
ess {
  token = "ess-token-value"
  k8s_service_account_token = "k8s-sa-token-value"
}
nomad {
  token = "nomad-token-value"
  auth_username = "nomad-user"
  auth_password = "nomad-password-value"
}
`)
	if err != nil {
		t.Fatal(err)
	}
	c = DefaultConfig().Merge(c)
	c.Finalize()

	out, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}

	for _, secret := range []string{
		"consul-token-value",
		"consul-password-value",
		"ess-token-value",
		"k8s-sa-token-value",
		"nomad-token-value",
		"nomad-password-value",
	} {
		if strings.Contains(string(out), secret) {
			t.Errorf("JSON configuration contains credential %q", secret)
		}
	}
	if !strings.Contains(string(out), "nomad-user") {
		t.Errorf("expected non-secret fields to remain in JSON output")
	}
}
