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
	"github.com/mjaracz/twitter-voting/internal/platform/telemetry"
	mockprovider "github.com/mjaracz/twitter-voting/internal/provider/mock"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	serviceName := config.String("SERVICE_NAME", "provider-mock")
	logger := logging.New(serviceName)

	shutdownTelemetry, err := telemetry.Setup(ctx, serviceName, config.String("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4318"))
	if err != nil {
		logger.Error("setup telemetry", "error", err)
		return
	}
	defer shutdownTelemetry(context.Background())

	server := &http.Server{
		Addr:              config.String("HTTP_ADDR", ":8081"),
		Handler:           mockprovider.NewService().Handler(),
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
