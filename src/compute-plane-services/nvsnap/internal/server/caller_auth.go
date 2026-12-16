// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"crypto/subtle"
	"net/http"
	"strings"
)

// requireAgentToken guards a route that reads checkpoint bytes from an
// agent, or makes an agent checkpoint or restore, on the caller's behalf.
// The server calls the agent with the shared agent token
// (agentAuthTransport), so without this any caller that can reach the
// server gets what the token gets, though the agent itself refuses that
// caller. When the agents require the token (RequireCallerToken) the
// caller presents it too, as a bearer token; otherwise the agents serve
// anyone and the route is left as it was.
func (s *Server) requireAgentToken(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.config.RequireCallerToken || s.config.AgentToken == "" {
			h(w, r)
			return
		}
		scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		if !ok || !strings.EqualFold(scheme, "Bearer") ||
			subtle.ConstantTimeCompare([]byte(token), []byte(s.config.AgentToken)) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="nvsnap"`)
			s.writeError(w, http.StatusUnauthorized, "this route uses the agents' credential: present the agent token as a bearer token")
			return
		}
		h(w, r)
	}
}
