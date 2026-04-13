package voteaggregator

import (
	"testing"
	"time"

	"github.com/mjaracz/twitter-voting/internal/contracts"
)

func TestValidateSnapshot(t *testing.T) {
	currentTime := time.Date(2026, time.April, 9, 12, 0, 0, 0, time.UTC)
	current := &CurrentTally{
		CapturedAt: contracts.NullTime{Time: currentTime, Valid: true},
		TotalVotes: 15,
		Options: []contracts.PollOptionVote{
			{OptionID: "a", Votes: 10},
			{OptionID: "b", Votes: 5},
		},
	}

	t.Run("accepts monotonic snapshot", func(t *testing.T) {
		err := ValidateSnapshot(ValidationInput{
			Current: current,
			Snapshot: contracts.PollSnapshot{
				CapturedAt: currentTime.Add(15 * time.Second),
				TotalVotes: 18,
				Options: []contracts.PollOptionVote{
					{OptionID: "a", Votes: 12},
					{OptionID: "b", Votes: 6},
				},
			},
		})
		if err != nil {
			t.Fatalf("ValidateSnapshot() unexpected error: %v", err)
		}
	})

	t.Run("rejects decreasing total", func(t *testing.T) {
		err := ValidateSnapshot(ValidationInput{
			Current: current,
			Snapshot: contracts.PollSnapshot{
				CapturedAt: currentTime.Add(15 * time.Second),
				TotalVotes: 14,
				Options: []contracts.PollOptionVote{
					{OptionID: "a", Votes: 9},
					{OptionID: "b", Votes: 5},
				},
			},
		})
		if err != ErrTotalVotesDecreased {
			t.Fatalf("ValidateSnapshot() = %v, want %v", err, ErrTotalVotesDecreased)
		}
	})

	t.Run("rejects out of order snapshot", func(t *testing.T) {
		err := ValidateSnapshot(ValidationInput{
			Current: current,
			Snapshot: contracts.PollSnapshot{
				CapturedAt: currentTime.Add(-15 * time.Second),
				TotalVotes: 18,
				Options: []contracts.PollOptionVote{
					{OptionID: "a", Votes: 12},
					{OptionID: "b", Votes: 6},
				},
			},
		})
		if err != ErrSnapshotOutOfOrder {
			t.Fatalf("ValidateSnapshot() = %v, want %v", err, ErrSnapshotOutOfOrder)
		}
	})

	t.Run("rejects option decrease", func(t *testing.T) {
		err := ValidateSnapshot(ValidationInput{
			Current: current,
			Snapshot: contracts.PollSnapshot{
				CapturedAt: currentTime.Add(15 * time.Second),
				TotalVotes: 18,
				Options: []contracts.PollOptionVote{
					{OptionID: "a", Votes: 8},
					{OptionID: "b", Votes: 10},
				},
			},
		})
		if err != ErrOptionVotesDecreased {
			t.Fatalf("ValidateSnapshot() = %v, want %v", err, ErrOptionVotesDecreased)
		}
	})
}
