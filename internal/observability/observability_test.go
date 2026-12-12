package observability_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/scyther-cutter/scyther-worker/internal/observability"
)

var quietLog = slog.New(slog.NewTextHandler(io.Discard, nil))

func TestMetricsExposeJobOutcomes(t *testing.T) {
	m := observability.NewMetrics()
	m.JobStarted()
	m.JobStarted()
	m.JobFinished("completed", 3*time.Second)

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()

	for _, want := range []string{
		`scyther_worker_jobs_total{outcome="completed"} 1`,
		`scyther_worker_job_duration_seconds_count{outcome="completed"} 1`,
		`scyther_worker_jobs_in_flight 1`,
		`go_goroutines`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics sem %q", want)
		}
	}
}

func TestTracingWithoutEndpointOnlyInstallsPropagator(t *testing.T) {
	shutdown := observability.StartTracing(context.Background(), "scyther-worker", "", quietLog)
	if _, ok := otel.GetTextMapPropagator().(propagation.TraceContext); !ok {
		t.Fatal("propagador W3C não instalado")
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestTracingExportsSpansToCollector(t *testing.T) {
	received := make(chan string, 1)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		select {
		case received <- r.URL.Path + " " + string(body):
		default:
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	shutdown := observability.StartTracing(context.Background(), "scyther-worker", collector.URL, quietLog)
	_, span := otel.Tracer("teste").Start(context.Background(), "um span")
	span.End()
	if err := shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	select {
	case got := <-received:
		if !strings.HasPrefix(got, "/v1/traces ") || !strings.Contains(got, "scyther-worker") {
			t.Fatalf("exportação inesperada: %.80q", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("nenhum span exportado")
	}
}
