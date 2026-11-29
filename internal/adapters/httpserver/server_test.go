package httpserver_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/scyther-cutter/scyther-worker/internal/adapters/httpserver"
)

func TestHealthEndpoints(t *testing.T) {
	ready := false
	handler := httpserver.Handler(func() bool { return ready })

	get := func(path string) int {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec.Code
	}

	if code := get("/healthz"); code != http.StatusOK {
		t.Errorf("/healthz = %d, want 200", code)
	}
	if code := get("/readyz"); code != http.StatusServiceUnavailable {
		t.Errorf("/readyz sem consumir = %d, want 503", code)
	}
	ready = true
	if code := get("/readyz"); code != http.StatusOK {
		t.Errorf("/readyz consumindo = %d, want 200", code)
	}
}
