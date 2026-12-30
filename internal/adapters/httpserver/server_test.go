package httpserver_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/scyther-cutter/scyther-worker/internal/adapters/httpserver"
)

func TestHealthEndpoints(t *testing.T) {
	ready := false
	metrics := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	handler := httpserver.Handler(func() bool { return ready }, metrics)

	get := func(path string) int {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec.Code
	}

	if code := get("/healthz"); code != http.StatusOK {
		t.Errorf("/healthz = %d, want 200", code)
	}
	if code := get("/metrics"); code != http.StatusTeapot {
		t.Errorf("/metrics = %d, want the metrics handler", code)
	}
	if code := get("/readyz"); code != http.StatusServiceUnavailable {
		t.Errorf("/readyz while not consuming = %d, want 503", code)
	}
	ready = true
	if code := get("/readyz"); code != http.StatusOK {
		t.Errorf("/readyz while consuming = %d, want 200", code)
	}
}
