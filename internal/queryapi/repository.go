package queryapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/mjaracz/twitter-voting/internal/contracts"
)

type Repository struct {
	db *sql.DB
}

func NewRepository(db *sql.DB) *Repository {
	return &Repository{db: db}
}

func (r *Repository) EnsureSchema(ctx context.Context) error {
	ddl := `
CREATE SCHEMA IF NOT EXISTS query_api;

CREATE TABLE IF NOT EXISTS query_api.polls (
  poll_id TEXT PRIMARY KEY,
  external_poll_id TEXT NOT NULL,
  question TEXT NOT NULL,
  provider_kind TEXT NOT NULL,
  fetch_interval_seconds INTEGER NOT NULL,
  tracking_enabled BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMPTZ NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS query_api.current_results (
  poll_id TEXT PRIMARY KEY,
  external_poll_id TEXT NOT NULL,
  checksum TEXT NOT NULL,
  last_snapshot_at TIMESTAMPTZ NOT NULL,
  total_votes BIGINT NOT NULL,
  options_json JSONB NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS query_api.result_history (
  id BIGSERIAL PRIMARY KEY,
  poll_id TEXT NOT NULL,
  checksum TEXT NOT NULL,
  captured_at TIMESTAMPTZ NOT NULL,
  total_votes BIGINT NOT NULL,
  options_json JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL,
  UNIQUE (poll_id, checksum)
);`
	_, err := r.db.ExecContext(ctx, ddl)
	return err
}

func (r *Repository) UpsertPoll(ctx context.Context, poll contracts.PollRecord) error {
	_, err := r.db.ExecContext(ctx, `
INSERT INTO query_api.polls (
  poll_id, external_poll_id, question, provider_kind,
  fetch_interval_seconds, tracking_enabled, created_at, updated_at
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
ON CONFLICT (poll_id) DO UPDATE SET
  external_poll_id = EXCLUDED.external_poll_id,
  question = EXCLUDED.question,
  provider_kind = EXCLUDED.provider_kind,
  fetch_interval_seconds = EXCLUDED.fetch_interval_seconds,
  updated_at = EXCLUDED.updated_at`,
		poll.PollID,
		poll.ExternalPollID,
		poll.Question,
		poll.ProviderKind,
		poll.FetchIntervalSeconds,
		poll.TrackingEnabled,
		poll.CreatedAt,
		poll.UpdatedAt,
	)
	return err
}

func (r *Repository) SetTracking(ctx context.Context, event contracts.PollTrackingEvent) error {
	_, err := r.db.ExecContext(ctx, `
INSERT INTO query_api.polls (
  poll_id, external_poll_id, question, provider_kind,
  fetch_interval_seconds, tracking_enabled, created_at, updated_at
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
ON CONFLICT (poll_id) DO UPDATE SET
  external_poll_id = EXCLUDED.external_poll_id,
  question = EXCLUDED.question,
  provider_kind = EXCLUDED.provider_kind,
  fetch_interval_seconds = EXCLUDED.fetch_interval_seconds,
  tracking_enabled = EXCLUDED.tracking_enabled,
  updated_at = EXCLUDED.updated_at`,
		event.PollID,
		event.ExternalPollID,
		event.Question,
		event.ProviderKind,
		event.FetchIntervalSeconds,
		event.TrackingEnabled,
		event.OccurredAt,
		event.OccurredAt,
	)
	return err
}

func (r *Repository) ApplyTallied(ctx context.Context, event contracts.PollTalliedEvent) (contracts.PublicPollResponse, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return contracts.PublicPollResponse{}, err
	}
	defer tx.Rollback()

	optionsJSON, err := json.Marshal(event.Snapshot.Options)
	if err != nil {
		return contracts.PublicPollResponse{}, err
	}

	_, err = tx.ExecContext(ctx, `
INSERT INTO query_api.polls (
  poll_id, external_poll_id, question, provider_kind,
  fetch_interval_seconds, tracking_enabled, created_at, updated_at
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
ON CONFLICT (poll_id) DO NOTHING`,
		event.PollID,
		event.ExternalPollID,
		event.Question,
		"unknown",
		contracts.DefaultFetchIntervalSeconds,
		true,
		event.OccurredAt,
		event.OccurredAt,
	)
	if err != nil {
		return contracts.PublicPollResponse{}, err
	}

	_, err = tx.ExecContext(ctx, `
INSERT INTO query_api.result_history (
  poll_id, checksum, captured_at, total_votes, options_json, created_at
) VALUES ($1,$2,$3,$4,$5,NOW())
ON CONFLICT (poll_id, checksum) DO NOTHING`,
		event.PollID,
		event.Snapshot.RawChecksum,
		event.Snapshot.CapturedAt,
		event.Snapshot.TotalVotes,
		optionsJSON,
	)
	if err != nil {
		return contracts.PublicPollResponse{}, err
	}

	_, err = tx.ExecContext(ctx, `
INSERT INTO query_api.current_results (
  poll_id, external_poll_id, checksum, last_snapshot_at,
  total_votes, options_json, updated_at
) VALUES ($1,$2,$3,$4,$5,$6,NOW())
ON CONFLICT (poll_id) DO UPDATE SET
  external_poll_id = EXCLUDED.external_poll_id,
  checksum = EXCLUDED.checksum,
  last_snapshot_at = EXCLUDED.last_snapshot_at,
  total_votes = EXCLUDED.total_votes,
  options_json = EXCLUDED.options_json,
  updated_at = NOW()`,
		event.PollID,
		event.ExternalPollID,
		event.Snapshot.RawChecksum,
		event.Snapshot.CapturedAt,
		event.Snapshot.TotalVotes,
		optionsJSON,
	)
	if err != nil {
		return contracts.PublicPollResponse{}, err
	}

	if err := tx.Commit(); err != nil {
		return contracts.PublicPollResponse{}, err
	}

	return r.GetCurrent(ctx, event.PollID)
}

func (r *Repository) GetCurrent(ctx context.Context, pollID string) (contracts.PublicPollResponse, error) {
	row := r.db.QueryRowContext(ctx, `
SELECT p.poll_id, p.external_poll_id, p.question, p.tracking_enabled, p.fetch_interval_seconds,
       c.last_snapshot_at, c.total_votes, c.options_json
FROM query_api.polls p
LEFT JOIN query_api.current_results c ON c.poll_id = p.poll_id
WHERE p.poll_id = $1`, pollID)

	var (
		response             contracts.PublicPollResponse
		fetchIntervalSeconds int
		lastSnapshotAt       sql.NullTime
		totalVotes           sql.NullInt64
		optionsJSON          []byte
	)
	if err := row.Scan(
		&response.PollID,
		&response.ExternalPollID,
		&response.Question,
		&response.TrackingEnabled,
		&fetchIntervalSeconds,
		&lastSnapshotAt,
		&totalVotes,
		&optionsJSON,
	); err != nil {
		return contracts.PublicPollResponse{}, err
	}

	if lastSnapshotAt.Valid {
		response.LastSnapshotAt = &lastSnapshotAt.Time
		response.Freshness = freshness(lastSnapshotAt.Time, fetchIntervalSeconds)
	}
	if totalVotes.Valid {
		response.TotalVotes = totalVotes.Int64
	}
	if len(optionsJSON) > 0 {
		if err := json.Unmarshal(optionsJSON, &response.Options); err != nil {
			return contracts.PublicPollResponse{}, err
		}
	}
	if response.Freshness == "" {
		response.Freshness = "pending"
	}
	return response, nil
}

func (r *Repository) GetHistory(ctx context.Context, pollID string) (contracts.PollHistoryResponse, error) {
	rows, err := r.db.QueryContext(ctx, `
SELECT checksum, captured_at, total_votes, options_json
FROM query_api.result_history
WHERE poll_id = $1
ORDER BY captured_at ASC`, pollID)
	if err != nil {
		return contracts.PollHistoryResponse{}, err
	}
	defer rows.Close()

	response := contracts.PollHistoryResponse{PollID: pollID}
	for rows.Next() {
		var (
			item        contracts.PollHistoryItem
			optionsJSON []byte
		)
		if err := rows.Scan(&item.Checksum, &item.CapturedAt, &item.TotalVotes, &optionsJSON); err != nil {
			return contracts.PollHistoryResponse{}, err
		}
		if len(optionsJSON) > 0 {
			if err := json.Unmarshal(optionsJSON, &item.Options); err != nil {
				return contracts.PollHistoryResponse{}, err
			}
		}
		response.History = append(response.History, item)
	}
	return response, rows.Err()
}

func freshness(lastSnapshotAt time.Time, fetchIntervalSeconds int) string {
	if fetchIntervalSeconds <= 0 {
		fetchIntervalSeconds = contracts.DefaultFetchIntervalSeconds
	}
	if time.Since(lastSnapshotAt) <= time.Duration(fetchIntervalSeconds*3)*time.Second {
		return "fresh"
	}
	return "stale"
}

func IsNotFound(err error) bool {
	return errors.Is(err, sql.ErrNoRows)
}
