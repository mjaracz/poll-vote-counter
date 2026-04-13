package queryapi

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/mjaracz/twitter-voting/internal/contracts"
	"github.com/mjaracz/twitter-voting/internal/platform/httpx"
	"github.com/mjaracz/twitter-voting/internal/platform/natsx"
	"github.com/mjaracz/twitter-voting/internal/platform/redisx"
	"github.com/mjaracz/twitter-voting/internal/platform/telemetry"
)

type subscriber chan contracts.PublicPollResponse

type Hub struct {
	mu          sync.Mutex
	subscribers map[string]map[subscriber]struct{}
}

func NewHub() *Hub {
	return &Hub{
		subscribers: make(map[string]map[subscriber]struct{}),
	}
}

func (h *Hub) Subscribe(pollID string) (subscriber, func()) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.subscribers[pollID] == nil {
		h.subscribers[pollID] = make(map[subscriber]struct{})
	}

	ch := make(subscriber, 8)
	h.subscribers[pollID][ch] = struct{}{}

	cancel := func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.subscribers[pollID], ch)
		close(ch)
		if len(h.subscribers[pollID]) == 0 {
			delete(h.subscribers, pollID)
		}
	}

	return ch, cancel
}

func (h *Hub) Publish(pollID string, value contracts.PublicPollResponse) {
	h.mu.Lock()
	defer h.mu.Unlock()

	for ch := range h.subscribers[pollID] {
		select {
		case ch <- value:
		default:
		}
	}
}

type Service struct {
	repo        *Repository
	bus         *natsx.Bus
	cache       *redisx.Cache
	logger      *slog.Logger
	rateLimiter *httpx.RateLimiter
	hub         *Hub
}

func NewService(repo *Repository, bus *natsx.Bus, cache *redisx.Cache, logger *slog.Logger, rateLimitPerMinute int) *Service {
	return &Service{
		repo:        repo,
		bus:         bus,
		cache:       cache,
		logger:      logger,
		rateLimiter: httpx.NewRateLimiter(rateLimitPerMinute, time.Minute),
		hub:         NewHub(),
	}
}

func (s *Service) RegisterSubscriptions(ctx context.Context) error {
	if _, err := natsx.SubscribeJSON[contracts.PollRegisteredEvent](ctx, s.bus, contracts.SubjectPollRegistered, func(ctx context.Context, event contracts.PollRegisteredEvent) error {
		return s.repo.UpsertPoll(ctx, event.Poll)
	}); err != nil {
		return err
	}

	if _, err := natsx.SubscribeJSON[contracts.PollTrackingEvent](ctx, s.bus, contracts.SubjectPollTrackingEnabled, func(ctx context.Context, event contracts.PollTrackingEvent) error {
		return s.repo.SetTracking(ctx, event)
	}); err != nil {
		return err
	}

	if _, err := natsx.SubscribeJSON[contracts.PollTrackingEvent](ctx, s.bus, contracts.SubjectPollTrackingDisabled, func(ctx context.Context, event contracts.PollTrackingEvent) error {
		return s.repo.SetTracking(ctx, event)
	}); err != nil {
		return err
	}

	if _, err := natsx.SubscribeJSON[contracts.PollTalliedEvent](ctx, s.bus, contracts.SubjectPollTallied, func(ctx context.Context, event contracts.PollTalliedEvent) error {
		current, err := s.repo.ApplyTallied(ctx, event)
		if err != nil {
			return err
		}

		if err := s.cache.SetJSON(context.Background(), cacheKey(event.PollID), current, 30*time.Second); err != nil {
			s.logger.Warn("cache current result", "error", err, "poll_id", event.PollID)
		}

		return s.bus.Publish(context.Background(), contracts.SubjectPollReadModelUpdated, contracts.PollReadModelUpdatedEvent{
			PollID:         event.PollID,
			ExternalPollID: event.ExternalPollID,
			TotalVotes:     current.TotalVotes,
			LastSnapshotAt: event.Snapshot.CapturedAt,
			UpdatedAt:      time.Now().UTC(),
		})
	}); err != nil {
		return err
	}

	if _, err := natsx.SubscribeJSON[contracts.PollReadModelUpdatedEvent](ctx, s.bus, contracts.SubjectPollReadModelUpdated, func(ctx context.Context, event contracts.PollReadModelUpdatedEvent) error {
		current, err := s.repo.GetCurrent(ctx, event.PollID)
		if err != nil {
			return err
		}
		s.hub.Publish(event.PollID, current)
		return nil
	}); err != nil {
		return err
	}

	return nil
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /healthz", telemetry.Wrap("query-api", "GET /healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})))

	publicMux := http.NewServeMux()
	publicMux.Handle("GET /public/polls/{id}", telemetry.Wrap("query-api", "GET /public/polls/{id}", http.HandlerFunc(s.handleGetCurrent)))
	publicMux.Handle("GET /public/polls/{id}/history", telemetry.Wrap("query-api", "GET /public/polls/{id}/history", http.HandlerFunc(s.handleGetHistory)))
	publicMux.Handle("GET /public/polls/{id}/stream", telemetry.Wrap("query-api", "GET /public/polls/{id}/stream", http.HandlerFunc(s.handleStream)))

	mux.Handle("/public/", s.rateLimiter.Middleware(publicMux))
	return mux
}

func (s *Service) handleGetCurrent(w http.ResponseWriter, r *http.Request) {
	pollID := r.PathValue("id")
	var response contracts.PublicPollResponse
	found, err := s.cache.GetJSON(r.Context(), cacheKey(pollID), &response)
	if err != nil {
		s.logger.Warn("cache read failed", "error", err, "poll_id", pollID)
	}
	if found {
		httpx.WriteJSON(w, http.StatusOK, response)
		return
	}

	response, err = s.repo.GetCurrent(r.Context(), pollID)
	if err != nil {
		if IsNotFound(err) {
			httpx.WriteError(w, http.StatusNotFound, "poll not found")
			return
		}
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}

	_ = s.cache.SetJSON(context.Background(), cacheKey(pollID), response, 30*time.Second)
	httpx.WriteJSON(w, http.StatusOK, response)
}

func (s *Service) handleGetHistory(w http.ResponseWriter, r *http.Request) {
	response, err := s.repo.GetHistory(r.Context(), r.PathValue("id"))
	if err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, response)
}

func (s *Service) handleStream(w http.ResponseWriter, r *http.Request) {
	pollID := r.PathValue("id")
	flusher, ok := w.(http.Flusher)
	if !ok {
		httpx.WriteError(w, http.StatusInternalServerError, "streaming is not supported")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	subscription, cancel := s.hub.Subscribe(pollID)
	defer cancel()

	if current, err := s.repo.GetCurrent(r.Context(), pollID); err == nil {
		_, _ = fmt.Fprintf(w, "event: snapshot\ndata: %s\n\n", mustJSON(current))
		flusher.Flush()
	}

	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case value, ok := <-subscription:
			if !ok {
				return
			}
			_, _ = fmt.Fprintf(w, "event: snapshot\ndata: %s\n\n", mustJSON(value))
			flusher.Flush()
		case <-ticker.C:
			_, _ = w.Write([]byte(": keep-alive\n\n"))
			flusher.Flush()
		}
	}
}

func cacheKey(pollID string) string {
	return "public:poll:" + pollID
}

func mustJSON(value any) string {
	body, _ := json.Marshal(value)
	return string(body)
}
