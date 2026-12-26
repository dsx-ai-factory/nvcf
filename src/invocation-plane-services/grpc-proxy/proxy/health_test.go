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

package proxy

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

type fakeNatsState struct {
	connected bool
	closed    bool
}

func (s fakeNatsState) Connected() bool { return s.connected }
func (s fakeNatsState) Closed() bool    { return s.closed }

// /livez must stay up while NATS is connected or reconnecting, and fail only
// once the connection is closed and a restart is the only recovery. That the
// state is read without the connection's lock is tested with ConnState in the
// invocation package.
func TestLivenessFailsOnlyWhenNatsIsClosed(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state fakeNatsState
		want  int
	}{
		{name: "connected", state: fakeNatsState{connected: true}, want: http.StatusOK},
		{name: "reconnecting", state: fakeNatsState{}, want: http.StatusOK},
		{name: "closed", state: fakeNatsState{closed: true}, want: http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			livenessHandler(tc.state).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/livez", nil))
			assert.Equal(t, tc.want, recorder.Code)
		})
	}
}

// The probe port serves /livez and nothing else, so metrics, profiling and
// client routes stay off it.
func TestProbeServerServesOnlyLivez(t *testing.T) {
	server := httptest.NewServer(newProbeServer(probeAddr, fakeNatsState{connected: true}).Handler)
	defer server.Close()

	for path, want := range map[string]int{
		"/livez":        http.StatusOK,
		"/livez/":       http.StatusNotFound,
		"/":             http.StatusNotFound,
		"/health":       http.StatusNotFound,
		"/metrics":      http.StatusNotFound,
		"/debug/pprof/": http.StatusNotFound,
	} {
		t.Run(path, func(t *testing.T) {
			response, err := http.Get(server.URL + path)
			if !assert.NoError(t, err) {
				return
			}
			defer response.Body.Close()
			assert.Equal(t, want, response.StatusCode)
		})
	}
}

// A client that sends a request body length and then withholds the body must
// not hold the probe listener open, or Shutdown would never return.
func TestProbeServerShutdownIsNotBlockedByStalledBody(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if !assert.NoError(t, err) {
		return
	}
	server := newProbeServer(listener.Addr().String(), fakeNatsState{connected: true})
	// StateActive is set once the server has read the request's first bytes.
	// From then on Shutdown waits for the connection, so it cannot return early.
	active := make(chan struct{})
	var activeOnce sync.Once
	server.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateActive {
			activeOnce.Do(func() { close(active) })
		}
	}
	go func() { _ = server.Serve(listener) }()

	conn, err := net.Dial("tcp", listener.Addr().String())
	if !assert.NoError(t, err) {
		return
	}
	defer conn.Close()
	_, err = conn.Write([]byte("POST /livez HTTP/1.1\r\nHost: probe\r\nContent-Length: 1\r\n\r\n"))
	assert.NoError(t, err)
	select {
	case <-active:
	case <-time.After(5 * time.Second):
		t.Fatal("probe server did not start reading the request")
	}

	ctx, cancel := context.WithTimeout(context.Background(), probeReadTimeout+2*time.Second)
	defer cancel()
	assert.NoError(t, server.Shutdown(ctx))
}
