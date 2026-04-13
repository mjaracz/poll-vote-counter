package sourceingestion

import (
	"testing"
	"time"
)

func TestBackoffDuration(t *testing.T) {
	tests := []struct {
		name     string
		attempts int
		want     time.Duration
	}{
		{name: "first attempt", attempts: 1, want: 5 * time.Second},
		{name: "second attempt", attempts: 2, want: 10 * time.Second},
		{name: "third attempt", attempts: 3, want: 20 * time.Second},
		{name: "clamped exponential", attempts: 8, want: 80 * time.Second},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := backoffDuration(5, test.attempts); got != test.want {
				t.Fatalf("backoffDuration() = %s, want %s", got, test.want)
			}
		})
	}
}
