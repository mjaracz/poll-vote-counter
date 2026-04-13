package pollmanager

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/mjaracz/twitter-voting/internal/contracts"
	"github.com/mjaracz/twitter-voting/internal/platform/id"
)

type Repository struct {
	db *sql.DB
}

func NewRepository(db *sql.DB) *Repository {
	return &Repository{db: db}
}

func (r *Repository) EnsureSchema(ctx context.Context) error {
	ddl := `
CREATE SCHEMA IF NOT EXISTS poll_manager;

CREATE TABLE IF NOT EXISTS poll_manager.polls (
  poll_id TEXT PRIMARY KEY,
  external_poll_id TEXT NOT NULL UNIQUE,
  question TEXT NOT NULL,
  provider_kind TEXT NOT NULL,
  fetch_interval_seconds INTEGER NOT NULL,
  tracking_enabled BOOLEAN NOT NULL DEFAULT FALSE,
  last_ingestion_status TEXT NOT NULL DEFAULT 'pending',
  last_error TEXT NOT NULL DEFAULT '',
  last_snapshot_at TIMESTAMPTZ NULL,
  created_at TIMESTAMPTZ NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL
);`
	_, err := r.db.ExecContext(ctx, ddl)
	return err
}

func (r *Repository) CreatePoll(ctx context.Context, req contracts.CreatePollRequest) (contracts.PollRecord, error) {
	now := time.Now().UTC()
	record := contracts.PollRecord{
		PollID:               id.New(),
		ExternalPollID:       req.ExternalPollID,
		Question:             req.Question,
		ProviderKind:         req.ProviderKind,
		FetchIntervalSeconds: req.FetchIntervalSeconds,
		TrackingEnabled:      false,
		LastIngestionStatus:  "pending",
		CreatedAt:            now,
		UpdatedAt:            now,
	}

	if record.ProviderKind == "" {
		record.ProviderKind = "mock"
	}
	if record.FetchIntervalSeconds <= 0 {
		record.FetchIntervalSeconds = contracts.DefaultFetchIntervalSeconds
	}

	_, err := r.db.ExecContext(ctx, `
INSERT INTO poll_manager.polls (
  poll_id, external_poll_id, question, provider_kind, fetch_interval_seconds,
  tracking_enabled, last_ingestion_status, last_error, created_at, updated_at
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
		record.PollID,
		record.ExternalPollID,
		record.Question,
		record.ProviderKind,
		record.FetchIntervalSeconds,
		record.TrackingEnabled,
		record.LastIngestionStatus,
		"",
		record.CreatedAt,
		record.UpdatedAt,
	)
	return record, err
}

func (r *Repository) ListPolls(ctx context.Context) ([]contracts.PollRecord, error) {
	rows, err := r.db.QueryContext(ctx, `
SELECT poll_id, external_poll_id, question, provider_kind, fetch_interval_seconds,
       tracking_enabled, last_ingestion_status, last_error, last_snapshot_at,
       created_at, updated_at
FROM poll_manager.polls
ORDER BY created_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	records := []contracts.PollRecord{}
	for rows.Next() {
		record, err := scanPoll(rows)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, rows.Err()
}

func (r *Repository) GetPoll(ctx context.Context, pollID string) (contracts.PollRecord, error) {
	row := r.db.QueryRowContext(ctx, `
SELECT poll_id, external_poll_id, question, provider_kind, fetch_interval_seconds,
       tracking_enabled, last_ingestion_status, last_error, last_snapshot_at,
       created_at, updated_at
FROM poll_manager.polls
WHERE poll_id = $1`, pollID)
	return scanPoll(row)
}

func (r *Repository) SetTracking(ctx context.Context, pollID string, enabled bool) (contracts.PollRecord, error) {
	result, err := r.db.ExecContext(ctx, `
UPDATE poll_manager.polls
SET tracking_enabled = $2, updated_at = $3
WHERE poll_id = $1`, pollID, enabled, time.Now().UTC())
	if err != nil {
		return contracts.PollRecord{}, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return contracts.PollRecord{}, err
	}
	if affected == 0 {
		return contracts.PollRecord{}, sql.ErrNoRows
	}
	return r.GetPoll(ctx, pollID)
}

func (r *Repository) UpdateStatus(ctx context.Context, pollID, status, lastError string, snapshotAt *time.Time) error {
	_, err := r.db.ExecContext(ctx, `
UPDATE poll_manager.polls
SET last_ingestion_status = $2,
    last_error = $3,
    last_snapshot_at = COALESCE($4, last_snapshot_at),
    updated_at = $5
WHERE poll_id = $1`, pollID, status, lastError, snapshotAt, time.Now().UTC())
	return err
}

func scanPoll(scanner interface {
	Scan(dest ...any) error
}) (contracts.PollRecord, error) {
	var (
		record         contracts.PollRecord
		lastSnapshotAt sql.NullTime
		lastError      sql.NullString
	)

	err := scanner.Scan(
		&record.PollID,
		&record.ExternalPollID,
		&record.Question,
		&record.ProviderKind,
		&record.FetchIntervalSeconds,
		&record.TrackingEnabled,
		&record.LastIngestionStatus,
		&lastError,
		&lastSnapshotAt,
		&record.CreatedAt,
		&record.UpdatedAt,
	)
	if err != nil {
		return contracts.PollRecord{}, err
	}
	if lastSnapshotAt.Valid {
		record.LastSnapshotAt = &lastSnapshotAt.Time
	}
	if lastError.Valid {
		record.LastError = lastError.String
	}
	return record, nil
}

func IsNotFound(err error) bool {
	return errors.Is(err, sql.ErrNoRows)
}
