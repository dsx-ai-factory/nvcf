package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestNewHealthServerEndpoints(t *testing.T) {
	server := newHealthServer()
	for _, path := range []string{"/healthz", "/readyz"} {
		t.Run(path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s status = %d, want %d", path, rec.Code, http.StatusOK)
			}
			if rec.Body.Len() != 0 {
				t.Fatalf("GET %s body = %q, want empty body", path, rec.Body.String())
			}
		})
	}
}
