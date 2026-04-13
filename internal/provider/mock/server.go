package mock

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"net/http"
	"time"

	"github.com/mjaracz/twitter-voting/internal/contracts"
	"github.com/mjaracz/twitter-voting/internal/platform/httpx"
	"github.com/mjaracz/twitter-voting/internal/platform/telemetry"
)

type Service struct{}

func NewService() *Service {
	return &Service{}
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /healthz", telemetry.Wrap("provider-mock", "GET /healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})))
	mux.Handle("GET /mock/polls/{externalPollID}/snapshot", telemetry.Wrap("provider-mock", "GET /mock/polls/{externalPollID}/snapshot", http.HandlerFunc(s.handleSnapshot)))
	return mux
}

func (s *Service) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	externalPollID := r.PathValue("externalPollID")
	if externalPollID == "" {
		httpx.WriteError(w, http.StatusBadRequest, "external poll id is required")
		return
	}

	snapshot := buildSnapshot(externalPollID, time.Now().UTC())
	httpx.WriteJSON(w, http.StatusOK, snapshot)
}

func buildSnapshot(externalPollID string, now time.Time) contracts.PollSnapshot {
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(externalPollID))
	seed := hash.Sum64()

	optionCount := int(seed%3) + 2
	anchor := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	if now.Before(anchor) {
		now = anchor
	}
	bucketStart := now.Truncate(15 * time.Second)
	progress := int64(bucketStart.Sub(anchor) / (15 * time.Second))

	options := make([]contracts.PollOptionVote, 0, optionCount)
	var total int64
	for index := 0; index < optionCount; index++ {
		base := int64((seed>>uint(index*7))%40 + 10)
		growth := int64((seed>>uint(index*9))%7 + 1)
		wave := int64((progress / int64(index+1)) % 13)
		votes := base + growth*progress + wave
		options = append(options, contracts.PollOptionVote{
			OptionID: fmt.Sprintf("option-%d", index+1),
			Label:    fmt.Sprintf("Option %c", 'A'+index),
			Votes:    votes,
		})
		total += votes
	}

	checksumSource := fmt.Sprintf("%s|%s|%d", externalPollID, bucketStart.Format(time.RFC3339), total)
	sum := sha256.Sum256([]byte(checksumSource))

	return contracts.PollSnapshot{
		ExternalPollID: externalPollID,
		CapturedAt:     bucketStart,
		TotalVotes:     total,
		Options:        options,
		SourceVersion:  "mock-v1",
		RawChecksum:    hex.EncodeToString(sum[:]),
	}
}
