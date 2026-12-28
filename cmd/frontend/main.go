package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/earthboundkid/versioninfo/v2"

	"github.com/dynoinc/gh-go/internal/config"
	"github.com/dynoinc/gh-go/internal/frontend"
	"github.com/dynoinc/gh-go/internal/sqlbackend"
	"github.com/dynoinc/gh-go/internal/telemetry"
)

func main() {
	slog.SetDefault(slog.New(traceHandler{slog.NewJSONHandler(os.Stdout, nil)}))

	versioninfo.AddFlag(flag.CommandLine)
	flag.Parse()

	if err := run(); err != nil {
		slog.Error("frontend failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	backend, cleanupBackend, err := sqlbackend.New(ctx)
	if err != nil {
		return fmt.Errorf("create backend: %w", err)
	}
	defer cleanupBackend()

	cleanupTelemetry, err := telemetry.Init(ctx)
	if err != nil {
		return fmt.Errorf("initialize telemetry: %w", err)
	}
	defer cleanupTelemetry()

	server := frontend.NewServer(backend)

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.Port))
	if err != nil {
		return err
	}

	slog.Info("starting gRPC server", "address", lis.Addr())

	served := make(chan error, 1)
	go func() { served <- server.Serve(lis) }()

	select {
	case err := <-served:
		server.Stop()
		return err
	case <-ctx.Done():
		stop() // Restore default signal handling for a second interrupt.
	}

	server.Shutdown(cfg.DrainTimeout)

	return <-served
}
