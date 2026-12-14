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

// WebSocket client and worker helpers for tests. The proxy itself never parses
// WebSocket frames: it forwards the upgrade request and then copies raw bytes.

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"time"

	"golang.org/x/net/websocket"
)

// webSocketRoundTripTimeout bounds each message exchange, so a stalled or
// truncated frame fails the test instead of hanging it.
const webSocketRoundTripTimeout = 10 * time.Second

// webSocketEchoServer is a worker that echoes each text message with prefix
// prepended. It accepts any origin and selects no subprotocol, because clients
// only use Sec-WebSocket-Protocol to carry routing metadata to the proxy.
func webSocketEchoServer(prefix string) websocket.Server {
	return websocket.Server{
		Handshake: func(config *websocket.Config, _ *http.Request) error {
			config.Protocol = nil
			return nil
		},
		Handler: func(ws *websocket.Conn) {
			defer func() { _ = ws.Close() }()
			for {
				if err := ws.SetDeadline(time.Now().Add(webSocketRoundTripTimeout)); err != nil {
					return
				}
				var message string
				if err := websocket.Message.Receive(ws, &message); err != nil {
					return
				}
				if err := websocket.Message.Send(ws, prefix+message); err != nil {
					return
				}
			}
		},
	}
}

// webSocketClient is a client connection that also keeps the raw TCP
// connection and the handshake response headers, which x/net/websocket does
// not expose.
type webSocketClient struct {
	*websocket.Conn
	tcp    net.Conn
	header http.Header
}

// Close drops the TCP connection without a close frame, so it never blocks.
func (c *webSocketClient) Close() error {
	return c.tcp.Close()
}

// roundTrip sends message and returns the reply, with fresh read and write
// deadlines for the exchange.
func (c *webSocketClient) roundTrip(message string) (string, error) {
	if err := c.tcp.SetDeadline(time.Now().Add(webSocketRoundTripTimeout)); err != nil {
		return "", err
	}
	if err := websocket.Message.Send(c.Conn, message); err != nil {
		return "", fmt.Errorf("write: %w", err)
	}
	var reply string
	if err := websocket.Message.Receive(c.Conn, &reply); err != nil {
		return "", fmt.Errorf("read: %w", err)
	}
	return reply, nil
}

// dialWebSocket opens a WebSocket to path through the proxy at addr. Like a
// browser, it sends an Origin header and offers protocols as one
// comma-separated Sec-WebSocket-Protocol header. Set separateHeaders to send
// one header line per protocol instead, as non-browser clients may.
func dialWebSocket(ctx context.Context, addr, path string, separateHeaders bool, protocols ...string) (*webSocketClient, error) {
	config, err := websocket.NewConfig("ws://"+addr+path, "http://"+addr)
	if err != nil {
		return nil, err
	}
	if separateHeaders {
		// x/net/websocket joins config.Protocol into one line and skips the
		// canonical key in config.Header, so use the non-canonical spelling.
		config.Header["Sec-WebSocket-Protocol"] = protocols
	} else {
		config.Protocol = protocols
	}
	tcp, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = tcp.SetDeadline(deadline)
	}
	recorder := &handshakeRecorder{Conn: tcp}
	ws, err := websocket.NewClient(config, recorder)
	if err != nil {
		_ = tcp.Close()
		return nil, err
	}
	recorder.done = true
	_ = tcp.SetDeadline(time.Time{})
	resp, err := http.ReadResponse(bufio.NewReader(bytes.NewReader(recorder.handshake.Bytes())), nil)
	if err != nil {
		_ = tcp.Close()
		return nil, fmt.Errorf("parse the recorded handshake response: %w", err)
	}
	return &webSocketClient{Conn: ws, tcp: tcp, header: resp.Header}, nil
}

// handshakeRecorder keeps a copy of what is read until the handshake is done.
type handshakeRecorder struct {
	net.Conn
	handshake bytes.Buffer
	done      bool
}

func (r *handshakeRecorder) Read(p []byte) (int, error) {
	n, err := r.Conn.Read(p)
	if !r.done {
		r.handshake.Write(p[:n])
	}
	return n, err
}
