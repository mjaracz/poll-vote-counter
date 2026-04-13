package main

import (
	"context"
	"errors"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/mjaracz/twitter-voting/internal/contracts"
	"github.com/mjaracz/twitter-voting/internal/platform/config"
	"github.com/mjaracz/twitter-voting/internal/platform/logging"
	"github.com/mjaracz/twitter-voting/internal/platform/natsx"
	"github.com/mjaracz/twitter-voting/internal/platform/postgres"
	"github.com/mjaracz/twitter-voting/internal/platform/redisx"
	"github.com/mjaracz/twitter-voting/internal/platform/telemetry"
	"github.com/mjaracz/twitter-voting/internal/queryapi"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	serviceName := config.String("SERVICE_NAME", "query-api")
	logger := logging.New(serviceName)

	shutdownTelemetry, err := telemetry.Setup(ctx, serviceName, config.String("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4318"))
	if err != nil {
		logger.Error("setup telemetry", "error", err)
		return
	}
	defer shutdownTelemetry(context.Background())

	db, err := postgres.Open(ctx, config.String("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/twitter_voting?sslmode=disable"))
	if err != nil {
		logger.Error("open postgres", "error", err)
		return
	}
	defer db.Close()

	cache, err := redisx.New(ctx, config.String("REDIS_ADDR", "localhost:6379"))
	if err != nil {
		logger.Error("connect redis", "error", err)
		return
	}
	defer cache.Close()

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

	repo := queryapi.NewRepository(db)
	if err := repo.EnsureSchema(ctx); err != nil {
		logger.Error("ensure schema", "error", err)
		return
	}

	service := queryapi.NewService(
		repo,
		bus,
		cache,
		logger,
		config.Int("PUBLIC_RATE_LIMIT_RPM", contracts.DefaultPublicRateLimitPerMin),
	)
	if err := service.RegisterSubscriptions(ctx); err != nil {
		logger.Error("register subscriptions", "error", err)
		return
	}

	server := &http.Server{
		Addr:              config.String("HTTP_ADDR", ":8084"),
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
