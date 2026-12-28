package frontend

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/logging"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/recovery"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/dynoinc/gh-go/internal/sqlbackend"
	frontendpb "github.com/dynoinc/gh-go/proto/frontend/v1"
)

const (
	lameDuckDuration         = 15 * time.Second
	telemetryShutdownTimeout = 3 * time.Second
)

// ServerOption configures the server.
type ServerOption func(*serverConfig)

type serverConfig struct {
	noopTelemetry bool
}

// WithNoopTelemetry disables OTLP exporters and uses noop telemetry providers.
// This is useful for testing to avoid connection timeouts.
func WithNoopTelemetry() ServerOption {
	return func(c *serverConfig) {
		c.noopTelemetry = true
	}
}

type Server struct {
	*grpc.Server
	health *health.Server
}

// Shutdown withdraws readiness before draining RPCs. The timeout starts
// after the lame duck period so clients have time to update their routes.
func (s *Server) Shutdown(drainTimeout time.Duration) {
	s.health.Shutdown()

	slog.Info("entering lame duck mode", "duration", lameDuckDuration)
	time.Sleep(lameDuckDuration)

	slog.Info("draining gRPC server", "timeout", drainTimeout)

	// Either stop can finish first. Let both signal without blocking.
	stopped := make(chan struct{}, 2)

	timer := time.AfterFunc(drainTimeout, func() {
		slog.Warn("drain timed out, closing connections")
		s.Stop()
		stopped <- struct{}{}
	})
	defer timer.Stop()

	go func() {
		s.GracefulStop()
		stopped <- struct{}{}
	}()

	<-stopped
}

// NewServer creates a new gRPC server with health checks, reflection, and OpenTelemetry instrumentation.
// The returned cleanup function must be called during shutdown to flush telemetry exporters.
func NewServer(ctx context.Context, backend sqlbackend.Backend, opts ...ServerOption) (*Server, func(), error) {
	cfg := &serverConfig{}
	for _, opt := range opts {
		opt(cfg)
	}

	cleanup := func() {}

	if !cfg.noopTelemetry {
		cleanupFn, err := setupOTLP(ctx)
		if err != nil {
			return nil, nil, err
		}
		cleanup = cleanupFn
	}

	// Create gRPC server with middleware chain
	server := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			recovery.UnaryServerInterceptor(),
			logging.UnaryServerInterceptor(
				logging.LoggerFunc(func(ctx context.Context, lvl logging.Level, msg string, fields ...any) {
					slog.Log(ctx, slog.Level(lvl), msg, fields...)
				}),
			),
		),
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
	)

	// Register the main service
	frontendpb.RegisterFrontendServiceServer(server, New(backend))

	// Register health check service
	healthServer := health.NewServer()
	healthServer.SetServingStatus(frontendpb.FrontendService_ServiceDesc.ServiceName, grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(server, healthServer)

	// Register reflection service
	reflection.Register(server)

	return &Server{Server: server, health: healthServer}, cleanup, nil
}

func setupOTLP(ctx context.Context) (func(), error) {
	traceExporter, err := otlptracegrpc.New(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create trace exporter: %w", err)
	}

	metricExporter, err := otlpmetricgrpc.New(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create metric exporter: %w", err)
	}

	res, err := resource.New(ctx,
		resource.WithFromEnv(),
		resource.WithProcessPID(),
		resource.WithProcessExecutableName(),
		resource.WithHost(),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create resource: %w", err)
	}

	tracerProvider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(traceExporter),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tracerProvider)

	meterProvider := metric.NewMeterProvider(
		metric.WithReader(metric.NewPeriodicReader(metricExporter)),
		metric.WithResource(res),
	)
	otel.SetMeterProvider(meterProvider)

	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), telemetryShutdownTimeout)

		go func() {
			defer cancel()

			if err := tracerProvider.Shutdown(ctx); err != nil {
				slog.Error("failed to shut down trace provider", "error", err)
			}

			if err := meterProvider.Shutdown(ctx); err != nil {
				slog.Error("failed to shut down metric provider", "error", err)
			}
		}()

		<-ctx.Done()

		if ctx.Err() == context.DeadlineExceeded {
			slog.Warn("telemetry shutdown timed out")
		}
	}, nil
}
