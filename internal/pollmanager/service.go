package pollmanager

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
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
	apiKey string
}

func NewService(repo *Repository, bus *natsx.Bus, logger *slog.Logger, apiKey string) *Service {
	return &Service{repo: repo, bus: bus, logger: logger, apiKey: apiKey}
}

func (s *Service) RegisterSubscriptions(ctx context.Context) error {
	if _, err := natsx.SubscribeJSON(ctx, s.bus, contracts.SubjectPollSnapshotCaptured, func(ctx context.Context, event contracts.SnapshotCapturedEvent) error {
		return s.repo.UpdateStatus(ctx, event.PollID, "captured", "", &event.Snapshot.CapturedAt)
	}); err != nil {
		return err
	}

	if _, err := natsx.SubscribeJSON(ctx, s.bus, contracts.SubjectPollSnapshotRejected, func(ctx context.Context, event contracts.SnapshotRejectedEvent) error {
		return s.repo.UpdateStatus(ctx, event.PollID, "rejected", event.Reason, nil)
	}); err != nil {
		return err
	}

	return nil
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.Handle("GET /healthz", telemetry.Wrap("poll-manager", "GET /healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})))

	adminMux := http.NewServeMux()
	adminMux.Handle("POST /admin/polls", telemetry.Wrap("poll-manager", "POST /admin/polls", http.HandlerFunc(s.handleCreatePoll)))
	adminMux.Handle("GET /admin/polls", telemetry.Wrap("poll-manager", "GET /admin/polls", http.HandlerFunc(s.handleListPolls)))
	adminMux.Handle("GET /admin/polls/{id}", telemetry.Wrap("poll-manager", "GET /admin/polls/{id}", http.HandlerFunc(s.handleGetPoll)))
	adminMux.Handle("POST /admin/polls/{id}/tracking/start", telemetry.Wrap("poll-manager", "POST /admin/polls/{id}/tracking/start", http.HandlerFunc(s.handleStartTracking)))
	adminMux.Handle("POST /admin/polls/{id}/tracking/stop", telemetry.Wrap("poll-manager", "POST /admin/polls/{id}/tracking/stop", http.HandlerFunc(s.handleStopTracking)))

	mux.Handle("/admin/", httpx.RequireAPIKey(s.apiKey, adminMux))
	return mux
}

func (s *Service) handleCreatePoll(w http.ResponseWriter, r *http.Request) {
	var req contracts.CreatePollRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.ExternalPollID) == "" || strings.TrimSpace(req.Question) == "" {
		httpx.WriteError(w, http.StatusBadRequest, "external_poll_id and question are required")
		return
	}
	if req.ProviderKind == "" {
		req.ProviderKind = "mock"
	}
	if req.FetchIntervalSeconds <= 0 {
		req.FetchIntervalSeconds = contracts.DefaultFetchIntervalSeconds
	}

	record, err := s.repo.CreatePoll(r.Context(), req)
	if err != nil {
		httpx.WriteError(w, http.StatusConflict, err.Error())
		return
	}

	event := contracts.PollRegisteredEvent{Poll: record}
	if err := s.bus.Publish(r.Context(), contracts.SubjectPollRegistered, event); err != nil {
		s.logger.Error("publish registered event", "error", err, "poll_id", record.PollID)
		httpx.WriteError(w, http.StatusInternalServerError, "failed to publish poll.registered event")
		return
	}

	httpx.WriteJSON(w, http.StatusCreated, record)
}

func (s *Service) handleListPolls(w http.ResponseWriter, r *http.Request) {
	records, err := s.repo.ListPolls(r.Context())
	if err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string][]contracts.PollRecord{"items": records})
}

func (s *Service) handleGetPoll(w http.ResponseWriter, r *http.Request) {
	record, err := s.repo.GetPoll(r.Context(), r.PathValue("id"))
	if err != nil {
		if IsNotFound(err) {
			httpx.WriteError(w, http.StatusNotFound, "poll not found")
			return
		}
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, record)
}

func (s *Service) handleStartTracking(w http.ResponseWriter, r *http.Request) {
	s.handleTrackingChange(w, r, true, contracts.SubjectPollTrackingEnabled)
}

func (s *Service) handleStopTracking(w http.ResponseWriter, r *http.Request) {
	s.handleTrackingChange(w, r, false, contracts.SubjectPollTrackingDisabled)
}

func (s *Service) handleTrackingChange(w http.ResponseWriter, r *http.Request, enabled bool, subject string) {
	record, err := s.repo.SetTracking(r.Context(), r.PathValue("id"), enabled)
	if err != nil {
		if IsNotFound(err) {
			httpx.WriteError(w, http.StatusNotFound, "poll not found")
			return
		}
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}

	event := contracts.PollTrackingEvent{
		PollID:               record.PollID,
		ExternalPollID:       record.ExternalPollID,
		Question:             record.Question,
		ProviderKind:         record.ProviderKind,
		FetchIntervalSeconds: record.FetchIntervalSeconds,
		TrackingEnabled:      enabled,
		OccurredAt:           time.Now().UTC(),
	}
	if err := s.bus.Publish(r.Context(), subject, event); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, "failed to publish tracking event")
		return
	}

	httpx.WriteJSON(w, http.StatusOK, record)
}

func IgnoreClosedNetwork(err error) error {
	if err == nil || errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
