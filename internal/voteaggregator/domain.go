package voteaggregator

import (
	"errors"

	"github.com/mjaracz/twitter-voting/internal/contracts"
)

var (
	ErrTotalVotesMismatch   = errors.New("total votes do not match option sum")
	ErrTotalVotesDecreased  = errors.New("total votes decreased")
	ErrSnapshotOutOfOrder   = errors.New("snapshot is older than the current tally")
	ErrOptionVotesDecreased = errors.New("option votes decreased")
	ErrOptionSetChanged     = errors.New("option set changed")
)

type CurrentTally struct {
	PollID         string
	ExternalPollID string
	Question       string
	Checksum       string
	CapturedAt     contracts.NullTime
	TotalVotes     int64
	Options        []contracts.PollOptionVote
}

type ValidationInput struct {
	Current  *CurrentTally
	Snapshot contracts.PollSnapshot
}

func ValidateSnapshot(input ValidationInput) error {
	var optionSum int64
	for _, option := range input.Snapshot.Options {
		optionSum += option.Votes
	}
	if input.Snapshot.TotalVotes != optionSum {
		return ErrTotalVotesMismatch
	}

	if input.Current == nil || !input.Current.CapturedAt.Valid {
		return nil
	}

	if input.Snapshot.CapturedAt.Before(input.Current.CapturedAt.Time) {
		return ErrSnapshotOutOfOrder
	}
	if input.Snapshot.TotalVotes < input.Current.TotalVotes {
		return ErrTotalVotesDecreased
	}

	previous := make(map[string]int64, len(input.Current.Options))
	for _, option := range input.Current.Options {
		previous[option.OptionID] = option.Votes
	}
	if len(input.Snapshot.Options) != len(previous) {
		return ErrOptionSetChanged
	}

	for _, option := range input.Snapshot.Options {
		previousVotes, exists := previous[option.OptionID]
		if !exists {
			return ErrOptionSetChanged
		}
		if option.Votes < previousVotes {
			return ErrOptionVotesDecreased
		}
	}
	return nil
}
