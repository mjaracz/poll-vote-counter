package voteaggregator

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/mjaracz/twitter-voting/internal/contracts"
	"github.com/mjaracz/twitter-voting/internal/platform/httpx"
	"github.com/mjaracz/twitter-voting/internal/platform/natsx"
	"github.com/mjaracz/twitter-voting/internal/platform/telemetry"
)

type Service struct {
	repo   *Repository
	bus    *natsx.Bus
	logger *slog.Logger
}

func NewService(repo *Repository, bus *natsx.Bus, logger *slog.Logger) *Service {
	return &Service{repo: repo, bus: bus, logger: logger}
}

func (s *Service) RegisterSubscriptions(ctx context.Context) error {
	_, err := natsx.SubscribeJSON[contracts.SnapshotCapturedEvent](ctx, s.bus, contracts.SubjectPollSnapshotCaptured, func(ctx context.Context, event contracts.SnapshotCapturedEvent) error {
		result, err := s.repo.ApplySnapshot(ctx, event)
		if err != nil {
			return err
		}

		if !result.Accepted {
			return s.bus.Publish(context.Background(), contracts.SubjectPollSnapshotRejected, contracts.SnapshotRejectedEvent{
				PollID:         event.PollID,
				ExternalPollID: event.ExternalPollID,
				Stage:          "validation",
				Reason:         result.Reason,
				Snapshot:       &event.Snapshot,
				OccurredAt:     time.Now().UTC(),
			})
		}

		return s.bus.Publish(context.Background(), contracts.SubjectPollTallied, contracts.PollTalliedEvent{
			PollID:         event.PollID,
			ExternalPollID: event.ExternalPollID,
			Question:       event.Question,
			Snapshot:       event.Snapshot,
			OccurredAt:     time.Now().UTC(),
		})
	})
	return err
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /healthz", telemetry.Wrap("vote-aggregator", "GET /healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})))
	return mux
}
