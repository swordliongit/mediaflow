// Package telemetry sets up OpenTelemetry tracing.
//
// Trace context always propagates (W3C traceparent in gRPC metadata and NATS headers), so one job
// is one trace from SubmitJob through the queue, the worker, ffmpeg and back to the database.
// Spans are exported only when OTEL_EXPORTER_OTLP_ENDPOINT is set (Jaeger, Tempo, an OTel collector);
// otherwise tracing costs next to nothing.
package telemetry

import (
	"context"
	"os"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

// Setup installs the propagator and, if an endpoint is configured, an OTLP exporter.
// The returned function flushes pending spans; call it on shutdown.
func Setup(ctx context.Context, service string) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))

	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" && os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") == "" {
		return func(context.Context) error { return nil }, nil
	}
	exp, err := otlptracegrpc.New(ctx) // endpoint, headers, TLS from the standard OTEL_* variables
	if err != nil {
		return nil, err
	}
	res, err := resource.Merge(resource.Default(), resource.NewWithAttributes(semconv.SchemaURL, semconv.ServiceName(service)))
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exp), sdktrace.WithResource(res)) // sampler from OTEL_TRACES_SAMPLER
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}
