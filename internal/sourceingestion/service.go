package sourceingestion

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/mjaracz/twitter-voting/internal/contracts"
	"github.com/mjaracz/twitter-voting/internal/platform/httpx"
	"github.com/mjaracz/twitter-voting/internal/platform/natsx"
	"github.com/mjaracz/twitter-voting/internal/platform/telemetry"
)

type trackedPoll struct {
	event      contracts.PollTrackingEvent
	nextFetch  time.Time
	attempts   int
	inFlight   bool
	lastReason string
}

type Service struct {
	bus       *natsx.Bus
	providers map[string]PollSourceProvider
	logger    *slog.Logger

	mu     sync.Mutex
	active map[string]*trackedPoll
}

func NewService(bus *natsx.Bus, logger *slog.Logger, providers map[string]PollSourceProvider) *Service {
	return &Service{
		bus:       bus,
		providers: providers,
		logger:    logger,
		active:    make(map[string]*trackedPoll),
	}
}

func (s *Service) RegisterSubscriptions(ctx context.Context) error {
	if _, err := natsx.SubscribeJSON[contracts.PollTrackingEvent](ctx, s.bus, contracts.SubjectPollTrackingEnabled, func(ctx context.Context, event contracts.PollTrackingEvent) error {
		s.mu.Lock()
		s.active[event.PollID] = &trackedPoll{
			event:     event,
			nextFetch: time.Now().UTC(),
		}
		s.mu.Unlock()
		s.logger.Info("tracking enabled", "poll_id", event.PollID, "external_poll_id", event.ExternalPollID)
		return nil
	}); err != nil {
		return err
	}

	if _, err := natsx.SubscribeJSON[contracts.PollTrackingEvent](ctx, s.bus, contracts.SubjectPollTrackingDisabled, func(ctx context.Context, event contracts.PollTrackingEvent) error {
		s.mu.Lock()
		delete(s.active, event.PollID)
		s.mu.Unlock()
		s.logger.Info("tracking disabled", "poll_id", event.PollID)
		return nil
	}); err != nil {
		return err
	}

	return nil
}

func (s *Service) Run(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			s.tick(ctx, now.UTC())
		}
	}
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /healthz", telemetry.Wrap("source-ingestion", "GET /healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})))
	mux.Handle("GET /internal/tracked-polls", telemetry.Wrap("source-ingestion", "GET /internal/tracked-polls", http.HandlerFunc(s.handleTrackedPolls)))
	return mux
}

func (s *Service) handleTrackedPolls(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()

	items := make([]map[string]any, 0, len(s.active))
	for _, poll := range s.active {
		items = append(items, map[string]any{
			"poll_id":          poll.event.PollID,
			"external_poll_id": poll.event.ExternalPollID,
			"next_fetch_at":    poll.nextFetch,
			"attempts":         poll.attempts,
			"in_flight":        poll.inFlight,
			"last_reason":      poll.lastReason,
		})
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Service) tick(ctx context.Context, now time.Time) {
	s.mu.Lock()
	due := make([]*trackedPoll, 0, len(s.active))
	for _, poll := range s.active {
		if poll.inFlight || now.Before(poll.nextFetch) {
			continue
		}
		poll.inFlight = true
		due = append(due, poll)
	}
	s.mu.Unlock()

	for _, poll := range due {
		go s.fetchOnce(ctx, poll)
	}
}

func (s *Service) fetchOnce(ctx context.Context, poll *trackedPoll) {
	provider, ok := s.providers[poll.event.ProviderKind]
	if !ok {
		provider = NewUnsupportedProvider(poll.event.ProviderKind)
	}

	snapshot, err := provider.FetchPollSnapshot(ctx, poll.event.ExternalPollID)
	now := time.Now().UTC()

	s.mu.Lock()
	defer s.mu.Unlock()

	current := s.active[poll.event.PollID]
	if current == nil {
		return
	}

	if err != nil {
		current.inFlight = false
		current.attempts++
		current.lastReason = err.Error()
		current.nextFetch = now.Add(backoffDuration(current.event.FetchIntervalSeconds, current.attempts))
		_ = s.bus.Publish(context.Background(), contracts.SubjectPollSnapshotRejected, contracts.SnapshotRejectedEvent{
			PollID:         current.event.PollID,
			ExternalPollID: current.event.ExternalPollID,
			Stage:          "provider",
			Reason:         err.Error(),
			OccurredAt:     now,
		})
		return
	}

	current.inFlight = false
	current.attempts = 0
	current.lastReason = ""
	current.nextFetch = now.Add(time.Duration(current.event.FetchIntervalSeconds) * time.Second)

	_ = s.bus.Publish(context.Background(), contracts.SubjectPollSnapshotCaptured, contracts.SnapshotCapturedEvent{
		PollID:         current.event.PollID,
		ExternalPollID: current.event.ExternalPollID,
		Question:       current.event.Question,
		Snapshot:       snapshot,
		OccurredAt:     now,
	})
}

func backoffDuration(baseSeconds, attempts int) time.Duration {
	if baseSeconds <= 0 {
		baseSeconds = contracts.DefaultFetchIntervalSeconds
	}
	if attempts < 1 {
		return time.Duration(baseSeconds) * time.Second
	}

	multiplier := 1 << min(attempts-1, 4)
	return time.Duration(baseSeconds*multiplier) * time.Second
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
