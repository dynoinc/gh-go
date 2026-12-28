package frontend

import (
	"context"
	"log/slog"
	"time"

	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/logging"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"

	"github.com/dynoinc/gh-go/internal/sqlbackend"
	frontendpb "github.com/dynoinc/gh-go/proto/frontend/v1"
)

const lameDuckDuration = 15 * time.Second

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

// NewServer creates a gRPC server with health checks, reflection and instrumentation.
func NewServer(backend sqlbackend.Backend) *Server {
	logger := logging.LoggerFunc(logRPC)
	events := logging.WithLogOnEvents(logging.FinishCall)

	server := grpc.NewServer(
		grpc.UnaryInterceptor(logging.UnaryServerInterceptor(logger, events)),
		grpc.StreamInterceptor(logging.StreamServerInterceptor(logger, events)),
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

	return &Server{Server: server, health: healthServer}
}

func logRPC(ctx context.Context, level logging.Level, msg string, fields ...any) {
	if method, _ := grpc.Method(ctx); method == grpc_health_v1.Health_Check_FullMethodName {
		for it := logging.Fields(fields).Iterator(); it.Next(); {
			if key, value := it.At(); key == "grpc.code" && value == codes.OK.String() {
				return
			}
		}
	}

	slog.Log(ctx, slog.Level(level), msg, fields...)
}
