package observability

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func TestTracingFailsWhenExporterCannotStart(t *testing.T) {
	original := newExporter
	t.Cleanup(func() { newExporter = original })
	newExporter = func(context.Context, string) (sdktrace.SpanExporter, error) {
		return nil, errors.New("exporter quebrado")
	}

	var logs strings.Builder
	log := slog.New(slog.NewTextHandler(&logs, nil))

	shutdown := StartTracing(context.Background(), "scyther-worker", "http://collector:4318", log)

	if err := shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "exporter quebrado") {
		t.Fatalf("a falha do exporter deve ir para o log: %s", logs.String())
	}
}
