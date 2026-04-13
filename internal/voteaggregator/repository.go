package voteaggregator

import (
	"context"
	"database/sql"
	"encoding/json"

	"github.com/mjaracz/twitter-voting/internal/contracts"
)

type Repository struct {
	db *sql.DB
}

type ApplyResult struct {
	Accepted bool
	Reason   string
}

func NewRepository(db *sql.DB) *Repository {
	return &Repository{db: db}
}

func (r *Repository) EnsureSchema(ctx context.Context) error {
	ddl := `
CREATE SCHEMA IF NOT EXISTS vote_aggregator;

CREATE TABLE IF NOT EXISTS vote_aggregator.snapshots (
  id BIGSERIAL PRIMARY KEY,
  poll_id TEXT NOT NULL,
  external_poll_id TEXT NOT NULL,
  checksum TEXT NOT NULL,
  captured_at TIMESTAMPTZ NOT NULL,
  total_votes BIGINT NOT NULL,
  source_version TEXT NOT NULL,
  options_json JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL,
  UNIQUE (poll_id, checksum)
);

CREATE TABLE IF NOT EXISTS vote_aggregator.current_tallies (
  poll_id TEXT PRIMARY KEY,
  external_poll_id TEXT NOT NULL,
  question TEXT NOT NULL,
  checksum TEXT NOT NULL,
  captured_at TIMESTAMPTZ NOT NULL,
  total_votes BIGINT NOT NULL,
  options_json JSONB NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL
);`
	_, err := r.db.ExecContext(ctx, ddl)
	return err
}

func (r *Repository) ApplySnapshot(ctx context.Context, event contracts.SnapshotCapturedEvent) (ApplyResult, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return ApplyResult{}, err
	}
	defer tx.Rollback()

	var exists bool
	if err := tx.QueryRowContext(ctx, `
SELECT EXISTS(
  SELECT 1 FROM vote_aggregator.snapshots
  WHERE poll_id = $1 AND checksum = $2
)`, event.PollID, event.Snapshot.RawChecksum).Scan(&exists); err != nil {
		return ApplyResult{}, err
	}
	if exists {
		if err := tx.Commit(); err != nil {
			return ApplyResult{}, err
		}
		return ApplyResult{Accepted: false, Reason: "duplicate snapshot checksum"}, nil
	}

	current, err := r.currentForUpdate(ctx, tx, event.PollID)
	if err != nil {
		return ApplyResult{}, err
	}
	if validationErr := ValidateSnapshot(ValidationInput{
		Current:  current,
		Snapshot: event.Snapshot,
	}); validationErr != nil {
		if err := tx.Commit(); err != nil {
			return ApplyResult{}, err
		}
		return ApplyResult{Accepted: false, Reason: validationErr.Error()}, nil
	}

	optionsJSON, err := json.Marshal(event.Snapshot.Options)
	if err != nil {
		return ApplyResult{}, err
	}

	_, err = tx.ExecContext(ctx, `
INSERT INTO vote_aggregator.snapshots (
  poll_id, external_poll_id, checksum, captured_at,
  total_votes, source_version, options_json, created_at
) VALUES ($1,$2,$3,$4,$5,$6,$7,NOW())`,
		event.PollID,
		event.ExternalPollID,
		event.Snapshot.RawChecksum,
		event.Snapshot.CapturedAt,
		event.Snapshot.TotalVotes,
		event.Snapshot.SourceVersion,
		optionsJSON,
	)
	if err != nil {
		return ApplyResult{}, err
	}

	_, err = tx.ExecContext(ctx, `
INSERT INTO vote_aggregator.current_tallies (
  poll_id, external_poll_id, question, checksum,
  captured_at, total_votes, options_json, updated_at
) VALUES ($1,$2,$3,$4,$5,$6,$7,NOW())
ON CONFLICT (poll_id) DO UPDATE SET
  external_poll_id = EXCLUDED.external_poll_id,
  question = EXCLUDED.question,
  checksum = EXCLUDED.checksum,
  captured_at = EXCLUDED.captured_at,
  total_votes = EXCLUDED.total_votes,
  options_json = EXCLUDED.options_json,
  updated_at = NOW()`,
		event.PollID,
		event.ExternalPollID,
		event.Question,
		event.Snapshot.RawChecksum,
		event.Snapshot.CapturedAt,
		event.Snapshot.TotalVotes,
		optionsJSON,
	)
	if err != nil {
		return ApplyResult{}, err
	}

	if err := tx.Commit(); err != nil {
		return ApplyResult{}, err
	}

	return ApplyResult{Accepted: true}, nil
}

func (r *Repository) currentForUpdate(ctx context.Context, tx *sql.Tx, pollID string) (*CurrentTally, error) {
	row := tx.QueryRowContext(ctx, `
SELECT external_poll_id, question, checksum, captured_at, total_votes, options_json
FROM vote_aggregator.current_tallies
WHERE poll_id = $1
FOR UPDATE`, pollID)

	var (
		current     CurrentTally
		capturedAt  sql.NullTime
		optionsJSON []byte
	)
	if err := row.Scan(
		&current.ExternalPollID,
		&current.Question,
		&current.Checksum,
		&capturedAt,
		&current.TotalVotes,
		&optionsJSON,
	); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}

	current.PollID = pollID
	current.CapturedAt = contracts.NullTime{Time: capturedAt.Time, Valid: capturedAt.Valid}
	if err := json.Unmarshal(optionsJSON, &current.Options); err != nil {
		return nil, err
	}
	return &current, nil
}
