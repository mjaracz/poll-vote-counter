package main

import (
	"context"
	"errors"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/mjaracz/twitter-voting/internal/platform/config"
	"github.com/mjaracz/twitter-voting/internal/platform/logging"
	"github.com/mjaracz/twitter-voting/internal/platform/natsx"
	"github.com/mjaracz/twitter-voting/internal/platform/telemetry"
	"github.com/mjaracz/twitter-voting/internal/sourceingestion"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	serviceName := config.String("SERVICE_NAME", "source-ingestion")
	logger := logging.New(serviceName)

	shutdownTelemetry, err := telemetry.Setup(ctx, serviceName, config.String("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4318"))
	if err != nil {
		logger.Error("setup telemetry", "error", err)
		return
	}
	defer shutdownTelemetry(context.Background())

	bus, err := natsx.Connect(config.String("NATS_URL", "nats://localhost:4222"))
	if err != nil {
		logger.Error("connect nats", "error", err)
		return
	}
	defer bus.Close()

	if err := bus.EnsureStream(); err != nil {
		logger.Error("ensure stream", "error", err)
		return
	}

	service := sourceingestion.NewService(
		bus,
		logger,
		map[string]sourceingestion.PollSourceProvider{
			"mock": sourceingestion.NewMockProviderClient(config.String("PROVIDER_MOCK_BASE_URL", "http://localhost:8081")),
			"x":    sourceingestion.NewUnsupportedProvider("x"),
		},
	)
	if err := service.RegisterSubscriptions(ctx); err != nil {
		logger.Error("register subscriptions", "error", err)
		return
	}

	go service.Run(ctx)

	server := &http.Server{
		Addr:              config.String("HTTP_ADDR", ":8082"),
		Handler:           service.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()

	logger.Info("starting server", "addr", server.Addr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("server exited", "error", err)
	}
}
