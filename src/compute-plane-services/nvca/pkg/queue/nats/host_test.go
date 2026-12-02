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
	"testing"

	natsgo "github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNATSHostOverrideOptions(t *testing.T) {
	assert.Empty(t, natsHostOverrideOptions("nats://bare.example.test:4222", "nats.bare.example.test"))
	assert.Empty(t, natsHostOverrideOptions("tls://bare.example.test:4222", ""))
	assert.Empty(t, natsHostOverrideOptions("%", "nats.bare.example.test"))

	opts := natsHostOverrideOptions("tls://bare.example.test:4222", "nats.bare.example.test")
	require.Len(t, opts, 1)

	var natsOpts natsgo.Options
	require.NoError(t, opts[0](&natsOpts))
	require.NotNil(t, natsOpts.TLSConfig)
	assert.Equal(t, "nats.bare.example.test", natsOpts.TLSConfig.ServerName)
}

func TestCheckTokenTransport(t *testing.T) {
	tests := []struct {
		name    string
		url     string
		allow   bool
		wantErr bool
	}{
		{name: "default in-cluster URL", url: "", wantErr: false},
		{name: "svc.cluster.local", url: "nats://nats.nats-system.svc.cluster.local:4222", wantErr: false},
		{name: "svc suffix", url: "nats://nats.nats-system.svc:4222", wantErr: false},
		{name: "single-label name", url: "nats://broker:4222", wantErr: true},
		{name: "zoned IPv6 address", url: "nats://[2001:db8::1%25eth0]:4222", wantErr: true},
		{name: "zoned loopback IPv6 address", url: "nats://[::1%25lo]:4222", wantErr: true},
		{name: "loopback IPv6 address", url: "nats://[::1]:4222", wantErr: false},
		{name: "svc.cluster.local trailing dot", url: "nats://nats.nats-system.svc.cluster.local.:4222", wantErr: false},
		{name: "loopback", url: "nats://127.0.0.1:4222", wantErr: false},
		{name: "localhost without scheme", url: "localhost:4222", wantErr: false},
		{name: "localhost subdomain", url: "nats://nats.localhost:14222", wantErr: false},
		{name: "tls remote", url: "tls://nats.example.test:4222", wantErr: false},
		{name: "wss remote", url: "wss://nats.example.test:443", wantErr: false},
		{name: "plaintext remote host", url: "nats://nats.example.test:4222", wantErr: true},
		{name: "plaintext remote IP", url: "nats://203.0.113.10:4222", wantErr: true},
		{name: "plaintext websocket remote", url: "ws://nats.example.test:80", wantErr: true},
		{name: "remote without scheme", url: "nats.example.test:4222", wantErr: true},
		{name: "one plaintext remote in a list", url: "tls://a.example.test:4222,nats://b.example.test:4222", wantErr: true},
		{name: "suffix lookalike", url: "nats://nats.svc.example.test:4222", wantErr: true},
		{name: "explicit opt-in allows plaintext remote", url: "nats://nats.example.test:4222", allow: true, wantErr: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkTokenTransport(tt.url, tt.allow)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
