// Package telemetry configures process-wide OpenTelemetry providers.
package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const shutdownTimeout = 3 * time.Second

// Init enables OTLP/gRPC export for signals with a configured endpoint.
func Init(ctx context.Context) (func(), error) {
	shared := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")) != ""
	traces := shared || strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")) != ""
	metrics := shared || strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")) != ""

	if !traces && !metrics {
		return func() {}, nil
	}

	res, err := resource.New(ctx,
		resource.WithFromEnv(),
		resource.WithProcessPID(),
		resource.WithProcessExecutableName(),
		resource.WithHost(),
	)
	if err != nil {
		return nil, fmt.Errorf("create resource: %w", err)
	}

	var tp *sdktrace.TracerProvider
	var mp *metric.MeterProvider

	cleanup := func() {
		ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)

		go func() {
			defer cancel()

			if tp != nil {
				if err := tp.Shutdown(ctx); err != nil {
					slog.Error("failed to shut down trace provider", "error", err)
				}
			}

			if mp != nil {
				if err := mp.Shutdown(ctx); err != nil {
					slog.Error("failed to shut down metric provider", "error", err)
				}
			}
		}()

		<-ctx.Done()

		if ctx.Err() == context.DeadlineExceeded {
			slog.Warn("telemetry shutdown timed out")
		}
	}

	if traces {
		exporter, err := otlptracegrpc.New(ctx)
		if err != nil {
			return nil, fmt.Errorf("create trace exporter: %w", err)
		}

		tp = sdktrace.NewTracerProvider(
			sdktrace.WithBatcher(exporter),
			sdktrace.WithResource(res),
		)
	}

	if metrics {
		exporter, err := otlpmetricgrpc.New(ctx)
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("create metric exporter: %w", err)
		}

		mp = metric.NewMeterProvider(
			metric.WithReader(metric.NewPeriodicReader(exporter)),
			metric.WithResource(res),
		)
	}

	if tp != nil {
		otel.SetTracerProvider(tp)
	}

	if mp != nil {
		otel.SetMeterProvider(mp)
	}

	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	return cleanup, nil
}
