// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"net/http"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/redact"
)

// redactErrors redacts every error reply's body (status 400 and up)
// before it leaves: handlers reply with an error's text, which can name a
// signed URL or a token. The body is held until the handler returns, so
// that a secret split across writes is redacted whole. Other replies (a
// checkpoint's files among them) pass as they are. (redact_guard_test.go
// fails on a server whose Handler is not this.)
func redactErrors(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		e := &errorReply{ResponseWriter: w}
		h.ServeHTTP(e, r)
		if e.failed && e.body.Len() > 0 {
			_, _ = w.Write([]byte(redact.String(e.body.String())))
		}
	})
}

// errorReply holds an error reply's body for redactErrors.
type errorReply struct {
	http.ResponseWriter
	wrote, failed bool
	body          bytes.Buffer
}

func (e *errorReply) WriteHeader(code int) {
	// An informational status (1xx) is not the reply's: the final one
	// that follows decides.
	if !e.wrote && code >= http.StatusOK {
		e.wrote, e.failed = true, code >= http.StatusBadRequest
		if e.failed {
			e.Header().Del("Content-Length") // redaction changes it
		}
	}
	e.ResponseWriter.WriteHeader(code)
}

func (e *errorReply) Write(b []byte) (int, error) {
	if !e.wrote {
		e.WriteHeader(http.StatusOK)
	}
	if e.failed {
		return e.body.Write(b)
	}
	return e.ResponseWriter.Write(b)
}

// Flush passes a successful reply's flush on (a streamed one); an error
// reply is written whole when its handler returns.
func (e *errorReply) Flush() {
	if f, ok := e.ResponseWriter.(http.Flusher); ok && !e.failed {
		f.Flush()
	}
}

// Unwrap is the writer beneath, for http.ResponseController.
func (e *errorReply) Unwrap() http.ResponseWriter { return e.ResponseWriter }
