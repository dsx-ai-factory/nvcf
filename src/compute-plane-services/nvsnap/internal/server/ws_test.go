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

package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// startWSServer serves the production handler chain (otelhttp, CORS, router
// middleware) so the test covers hijacking through every wrapper.
func startWSServer(t *testing.T, configure func(*Hub)) (s *Server, wsURL string) {
	t.Helper()
	s = newTestServer()
	if configure != nil {
		configure(s.hub)
	}
	go s.hub.Run()

	ts := httptest.NewServer(otelhttp.NewHandler(s.corsMiddleware(s.router), "nvsnap-server-test"))
	t.Cleanup(ts.Close)
	return s, "ws" + strings.TrimPrefix(ts.URL, "http") + "/api/v1/ws"
}

func dialWS(t *testing.T, url string, header http.Header) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, resp, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPHeader: header})
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("dial %s: %v", url, err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })
	return conn
}

func writeJSON(t *testing.T, conn *websocket.Conn, v interface{}) {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := conn.Write(ctx, websocket.MessageText, b); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func readMessage(t *testing.T, conn *websocket.Conn) (websocket.MessageType, WSMessage) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	typ, b, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var msg WSMessage
	if err := json.Unmarshal(b, &msg); err != nil {
		t.Fatalf("unmarshal %q: %v", b, err)
	}
	return typ, msg
}

// roundTrip sends an application ping and waits for the pong. readPump
// handles messages in order, so a pong proves earlier messages were applied.
func roundTrip(t *testing.T, conn *websocket.Conn) {
	t.Helper()
	writeJSON(t, conn, map[string]string{"type": "ping"})
	if _, msg := readMessage(t, conn); msg.Type != "pong" {
		t.Fatalf("expected pong, got %q", msg.Type)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestWebSocketSubscribeAndBroadcast(t *testing.T) {
	s, url := startWSServer(t, nil)
	conn := dialWS(t, url, nil)

	if got := conn.Subprotocol(); got != "" {
		t.Fatalf("expected no subprotocol, got %q", got)
	}
	waitFor(t, "client registration", func() bool { return s.hub.clientCount() == 1 })

	writeJSON(t, conn, map[string]string{"type": "subscribe", "topic": "demo:state"})
	roundTrip(t, conn)

	s.hub.BroadcastJSON("demo:logs", map[string]string{"line": "not subscribed"})
	s.hub.BroadcastJSON("demo:state", map[string]string{"phase": "ready"})

	typ, msg := readMessage(t, conn)
	if typ != websocket.MessageText {
		t.Fatalf("expected text frame, got %v", typ)
	}
	if msg.Type != "demo:state" {
		t.Fatalf("expected demo:state, got %q", msg.Type)
	}
	data, ok := msg.Data.(map[string]interface{})
	if !ok || data["phase"] != "ready" {
		t.Fatalf("unexpected payload: %#v", msg.Data)
	}

	writeJSON(t, conn, map[string]string{"type": "unsubscribe", "topic": "demo:state"})
	roundTrip(t, conn)
	s.hub.BroadcastJSON("demo:state", map[string]string{"phase": "dropped"})
	roundTrip(t, conn)
}

func TestWebSocketAcceptsBinaryClientFrames(t *testing.T) {
	_, url := startWSServer(t, nil)
	conn := dialWS(t, url, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := conn.Write(ctx, websocket.MessageBinary, []byte(`{"type":"ping"}`)); err != nil {
		t.Fatalf("write binary: %v", err)
	}
	if _, msg := readMessage(t, conn); msg.Type != "pong" {
		t.Fatalf("expected pong, got %q", msg.Type)
	}

	// Malformed JSON is ignored and the connection stays open.
	writeJSON(t, conn, "not an object")
	roundTrip(t, conn)
}

func TestWebSocketAcceptsCrossOrigin(t *testing.T) {
	_, url := startWSServer(t, nil)
	conn := dialWS(t, url, http.Header{"Origin": []string{"https://ui.example.com"}})
	roundTrip(t, conn)
}

func TestWebSocketRejectsPlainHTTP(t *testing.T) {
	s, url := startWSServer(t, nil)
	httpURL := "http" + strings.TrimPrefix(url, "ws")

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, httpURL, http.NoBody)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	_ = resp.Body.Close()

	if resp.StatusCode < 400 || resp.StatusCode >= 500 {
		t.Fatalf("expected a 4xx for a non-upgrade request, got %d", resp.StatusCode)
	}
	if n := s.hub.clientCount(); n != 0 {
		t.Fatalf("expected no registered clients, got %d", n)
	}
}

func TestWebSocketMessageAtReadLimitAccepted(t *testing.T) {
	_, url := startWSServer(t, nil)
	conn := dialWS(t, url, nil)

	prefix := `{"type":"ping","pad":"`
	suffix := `"}`
	msg := prefix + strings.Repeat("x", maxMessageSize-len(prefix)-len(suffix)) + suffix
	if len(msg) != maxMessageSize {
		t.Fatalf("test message is %d bytes, want %d", len(msg), maxMessageSize)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := conn.Write(ctx, websocket.MessageText, []byte(msg)); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, got := readMessage(t, conn); got.Type != "pong" {
		t.Fatalf("expected pong, got %q", got.Type)
	}
}

func TestWebSocketOversizeMessageClosesConnection(t *testing.T) {
	s, url := startWSServer(t, nil)
	conn := dialWS(t, url, nil)
	waitFor(t, "client registration", func() bool { return s.hub.clientCount() == 1 })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := conn.Write(ctx, websocket.MessageText, make([]byte, maxMessageSize+1)); err != nil {
		t.Fatalf("write: %v", err)
	}

	_, _, err := conn.Read(ctx)
	if got := websocket.CloseStatus(err); got != websocket.StatusMessageTooBig {
		t.Fatalf("expected close status %d, got %d (err %v)", websocket.StatusMessageTooBig, got, err)
	}
	waitFor(t, "client unregistration", func() bool { return s.hub.clientCount() == 0 })
}

func TestWebSocketClientCloseUnregisters(t *testing.T) {
	s, url := startWSServer(t, nil)
	conn := dialWS(t, url, nil)
	waitFor(t, "client registration", func() bool { return s.hub.clientCount() == 1 })

	if err := conn.Close(websocket.StatusNormalClosure, "bye"); err != nil {
		t.Fatalf("close: %v", err)
	}
	waitFor(t, "client unregistration", func() bool { return s.hub.clientCount() == 0 })

	// Broadcasting after the client left must not panic or block.
	s.hub.BroadcastJSON("demo:state", map[string]string{"phase": "after-close"})
}

func TestWebSocketHeartbeat(t *testing.T) {
	fastHeartbeat := func(h *Hub) {
		h.pingPeriod = 50 * time.Millisecond
		h.pongTimeout = 200 * time.Millisecond
	}

	t.Run("responsive client stays connected", func(t *testing.T) {
		s, url := startWSServer(t, fastHeartbeat)
		conn := dialWS(t, url, nil)
		// CloseRead keeps a reader running, which answers server pings.
		ctx := conn.CloseRead(context.Background())

		waitFor(t, "client registration", func() bool { return s.hub.clientCount() == 1 })
		time.Sleep(10 * s.hub.pingPeriod)

		if n := s.hub.clientCount(); n != 1 {
			t.Fatalf("expected the responsive client to stay registered, got %d clients", n)
		}
		if ctx.Err() != nil {
			t.Fatal("server closed a client that answered pings")
		}
	})

	t.Run("silent client is disconnected", func(t *testing.T) {
		s, url := startWSServer(t, fastHeartbeat)
		// No reader on the client, so pings are never answered.
		_ = dialWS(t, url, nil)

		waitFor(t, "client registration", func() bool { return s.hub.clientCount() == 1 })
		waitFor(t, "silent client disconnect", func() bool { return s.hub.clientCount() == 0 })
	})
}
