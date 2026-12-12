package observability

import (
	"context"
	"log/slog"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

var newExporter = func(ctx context.Context, url string) (sdktrace.SpanExporter, error) {
	return otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(url))
}

// Sem endpoint o tracer global fica no-op: o traceparent recebido passa adiante intacto.
// Trace é diagnóstico, então um exporter que não sobe não impede o worker de processar.
func StartTracing(ctx context.Context, serviceName, otlpEndpoint string, log *slog.Logger) (shutdown func(context.Context) error) {
	noop := func(context.Context) error { return nil }
	otel.SetTextMapPropagator(propagation.TraceContext{})
	if otlpEndpoint == "" {
		return noop
	}

	exporter, err := newExporter(ctx, otlpEndpoint+"/v1/traces")
	if err != nil {
		log.Warn("tracing desligado: exporter OTLP não iniciou", "err", err)
		return noop
	}
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(resource.NewSchemaless(semconv.ServiceName(serviceName))),
	)
	otel.SetTracerProvider(provider)
	return provider.Shutdown
}
