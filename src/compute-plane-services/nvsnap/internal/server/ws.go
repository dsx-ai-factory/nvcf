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
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/sirupsen/logrus"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/metrics"
)

const (
	writeWait      = 10 * time.Second
	pongWait       = 60 * time.Second
	pingPeriod     = (pongWait * 9) / 10
	maxMessageSize = 4096
	sendBufSize    = 256
)

// acceptOptions accepts any origin, negotiates no subprotocol and leaves
// permessage-deflate off. The REST API already sends
// Access-Control-Allow-Origin: *, and the UI may be served from another host.
var acceptOptions = &websocket.AcceptOptions{
	InsecureSkipVerify: true,
	CompressionMode:    websocket.CompressionDisabled,
}

// WSMessage is the envelope for all WebSocket messages.
type WSMessage struct {
	Type string      `json:"type"`
	Data interface{} `json:"data,omitempty"`
}

// Hub manages WebSocket clients and topic-based broadcasting.
type Hub struct {
	mu         sync.RWMutex
	clients    map[*WSClient]struct{}
	register   chan *WSClient
	unregister chan *WSClient
	log        *logrus.Entry

	// pingPeriod is how often the server pings each client. pongTimeout
	// is how long a client has to answer before it is disconnected.
	pingPeriod  time.Duration
	pongTimeout time.Duration
}

// WSClient represents a single WebSocket connection.
type WSClient struct {
	hub    *Hub
	conn   *websocket.Conn
	ctx    context.Context
	cancel context.CancelFunc
	send   chan []byte
	topics map[string]bool
	mu     sync.Mutex
}

func newHub(log *logrus.Entry) *Hub {
	return &Hub{
		clients:     make(map[*WSClient]struct{}),
		register:    make(chan *WSClient),
		unregister:  make(chan *WSClient),
		log:         log.WithField("component", "ws-hub"),
		pingPeriod:  pingPeriod,
		pongTimeout: pongWait - pingPeriod,
	}
}

// Run processes register/unregister events. Must be called as a goroutine.
func (h *Hub) Run() {
	for {
		select {
		case client := <-h.register:
			h.mu.Lock()
			h.clients[client] = struct{}{}
			h.mu.Unlock()
			metrics.WebSocketConnections.Inc()
			h.log.WithField("clients", h.clientCount()).Debug("Client connected")

		case client := <-h.unregister:
			h.mu.Lock()
			if _, ok := h.clients[client]; ok {
				delete(h.clients, client)
				close(client.send)
				metrics.WebSocketConnections.Dec()
			}
			h.mu.Unlock()
			h.log.WithField("clients", h.clientCount()).Debug("Client disconnected")
		}
	}
}

func (h *Hub) clientCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

// BroadcastJSON sends a message to all clients subscribed to the given topic.
func (h *Hub) BroadcastJSON(topic string, data interface{}) {
	msg := WSMessage{Type: topic, Data: data}
	bytes, err := json.Marshal(msg)
	if err != nil {
		h.log.WithError(err).Warn("Failed to marshal broadcast message")
		return
	}

	h.mu.RLock()
	defer h.mu.RUnlock()

	for client := range h.clients {
		client.mu.Lock()
		subscribed := client.topics[topic]
		client.mu.Unlock()

		if !subscribed {
			continue
		}

		select {
		case client.send <- bytes:
		default:
			// Client send buffer full, drop message
		}
	}
}

func (c *WSClient) readPump() {
	defer func() {
		c.cancel()
		c.hub.unregister <- c
		_ = c.conn.CloseNow()
	}()

	c.conn.SetReadLimit(maxMessageSize)

	for {
		_, message, err := c.conn.Read(c.ctx)
		if err != nil {
			c.logReadEnd(err)
			break
		}

		var msg struct {
			Type  string `json:"type"`
			Topic string `json:"topic"`
		}
		if err := json.Unmarshal(message, &msg); err != nil {
			continue
		}

		c.mu.Lock()
		switch msg.Type {
		case "subscribe":
			if msg.Topic != "" {
				c.topics[msg.Topic] = true
			}
		case "unsubscribe":
			delete(c.topics, msg.Topic)
		case "ping":
			// Client-level ping, respond with pong
			select {
			case c.send <- mustMarshal(WSMessage{Type: "pong"}):
			default:
			}
		}
		c.mu.Unlock()
	}
}

func (c *WSClient) logReadEnd(err error) {
	status := websocket.CloseStatus(err)
	if status == websocket.StatusNormalClosure || status == websocket.StatusGoingAway || errors.Is(err, context.Canceled) {
		return
	}
	c.hub.log.WithError(err).Debug("WebSocket read ended")
}

// writePump is the only goroutine that writes data frames, so messages
// reach the client in the order they were queued.
func (c *WSClient) writePump() {
	defer func() { _ = c.conn.CloseNow() }()

	for message := range c.send {
		ctx, cancel := context.WithTimeout(c.ctx, writeWait)
		err := c.conn.Write(ctx, websocket.MessageText, message)
		cancel()
		if err != nil {
			return
		}
	}
}

// heartbeat pings the client every pingPeriod and drops the connection when
// a pong does not arrive within pongTimeout. Ping needs readPump to be
// reading, because pongs are only processed by an active Read.
func (c *WSClient) heartbeat() {
	ticker := time.NewTicker(c.hub.pingPeriod)
	defer ticker.Stop()

	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(c.ctx, c.hub.pongTimeout)
			err := c.conn.Ping(ctx)
			cancel()
			if err != nil {
				if c.ctx.Err() == nil {
					c.hub.log.WithError(err).Debug("WebSocket client missed pong, closing")
				}
				_ = c.conn.CloseNow()
				return
			}
		}
	}
}

func mustMarshal(v interface{}) []byte {
	b, _ := json.Marshal(v)
	return b
}

// handleWebSocket upgrades HTTP to WebSocket and registers the client.
func (s *Server) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, acceptOptions)
	if err != nil {
		s.log.WithError(err).Warn("WebSocket upgrade failed")
		return
	}

	// The request context must not be used after Accept hijacks the
	// connection, so each client gets its own lifetime context.
	ctx, cancel := context.WithCancel(context.Background())
	client := &WSClient{
		hub:    s.hub,
		conn:   conn,
		ctx:    ctx,
		cancel: cancel,
		send:   make(chan []byte, sendBufSize),
		topics: make(map[string]bool),
	}

	s.hub.register <- client

	go client.writePump()
	go client.heartbeat()
	go client.readPump()
}
