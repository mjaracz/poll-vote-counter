package contracts

import "time"

const (
	SubjectPollRegistered        = "poll.registered.v1"
	SubjectPollTrackingEnabled   = "poll.tracking.enabled.v1"
	SubjectPollTrackingDisabled  = "poll.tracking.disabled.v1"
	SubjectPollSnapshotCaptured  = "poll.snapshot.captured.v1"
	SubjectPollSnapshotRejected  = "poll.snapshot.rejected.v1"
	SubjectPollTallied           = "poll.tallied.v1"
	SubjectPollReadModelUpdated  = "poll.readmodel.updated.v1"
	DefaultFetchIntervalSeconds  = 5
	DefaultPublicRateLimitPerMin = 120
)

type PollOptionVote struct {
	OptionID string `json:"option_id"`
	Label    string `json:"label"`
	Votes    int64  `json:"votes"`
}

type PollSnapshot struct {
	ExternalPollID string           `json:"external_poll_id"`
	CapturedAt     time.Time        `json:"captured_at"`
	TotalVotes     int64            `json:"total_votes"`
	Options        []PollOptionVote `json:"options"`
	SourceVersion  string           `json:"source_version"`
	RawChecksum    string           `json:"raw_checksum"`
}

type NullTime struct {
	Time  time.Time
	Valid bool
}

type PollRecord struct {
	PollID               string     `json:"poll_id"`
	ExternalPollID       string     `json:"external_poll_id"`
	Question             string     `json:"question"`
	ProviderKind         string     `json:"provider_kind"`
	FetchIntervalSeconds int        `json:"fetch_interval_seconds"`
	TrackingEnabled      bool       `json:"tracking_enabled"`
	LastIngestionStatus  string     `json:"last_ingestion_status"`
	LastError            string     `json:"last_error,omitempty"`
	LastSnapshotAt       *time.Time `json:"last_snapshot_at,omitempty"`
	CreatedAt            time.Time  `json:"created_at"`
	UpdatedAt            time.Time  `json:"updated_at"`
}

type CreatePollRequest struct {
	ExternalPollID       string `json:"external_poll_id"`
	Question             string `json:"question"`
	ProviderKind         string `json:"provider_kind"`
	FetchIntervalSeconds int    `json:"fetch_interval_seconds"`
}

type PollRegisteredEvent struct {
	Poll PollRecord `json:"poll"`
}

type PollTrackingEvent struct {
	PollID               string    `json:"poll_id"`
	ExternalPollID       string    `json:"external_poll_id"`
	Question             string    `json:"question"`
	ProviderKind         string    `json:"provider_kind"`
	FetchIntervalSeconds int       `json:"fetch_interval_seconds"`
	TrackingEnabled      bool      `json:"tracking_enabled"`
	OccurredAt           time.Time `json:"occurred_at"`
}

type SnapshotCapturedEvent struct {
	PollID         string       `json:"poll_id"`
	ExternalPollID string       `json:"external_poll_id"`
	Question       string       `json:"question"`
	Snapshot       PollSnapshot `json:"snapshot"`
	OccurredAt     time.Time    `json:"occurred_at"`
}

type SnapshotRejectedEvent struct {
	PollID         string        `json:"poll_id"`
	ExternalPollID string        `json:"external_poll_id"`
	Stage          string        `json:"stage"`
	Reason         string        `json:"reason"`
	Snapshot       *PollSnapshot `json:"snapshot,omitempty"`
	OccurredAt     time.Time     `json:"occurred_at"`
}

type PollTalliedEvent struct {
	PollID         string       `json:"poll_id"`
	ExternalPollID string       `json:"external_poll_id"`
	Question       string       `json:"question"`
	Snapshot       PollSnapshot `json:"snapshot"`
	OccurredAt     time.Time    `json:"occurred_at"`
}

type PollReadModelUpdatedEvent struct {
	PollID         string    `json:"poll_id"`
	ExternalPollID string    `json:"external_poll_id"`
	TotalVotes     int64     `json:"total_votes"`
	LastSnapshotAt time.Time `json:"last_snapshot_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

type PublicPollResponse struct {
	PollID          string           `json:"poll_id"`
	ExternalPollID  string           `json:"external_poll_id"`
	Question        string           `json:"question"`
	TrackingEnabled bool             `json:"tracking_enabled"`
	Freshness       string           `json:"freshness"`
	LastSnapshotAt  *time.Time       `json:"last_snapshot_at,omitempty"`
	TotalVotes      int64            `json:"total_votes"`
	Options         []PollOptionVote `json:"options"`
}

type PollHistoryItem struct {
	CapturedAt time.Time        `json:"captured_at"`
	TotalVotes int64            `json:"total_votes"`
	Checksum   string           `json:"checksum"`
	Options    []PollOptionVote `json:"options"`
}

type PollHistoryResponse struct {
	PollID  string            `json:"poll_id"`
	History []PollHistoryItem `json:"history"`
}
