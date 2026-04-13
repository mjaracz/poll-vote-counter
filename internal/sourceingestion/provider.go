package sourceingestion

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/mjaracz/twitter-voting/internal/contracts"
)

type PollSourceProvider interface {
	FetchPollSnapshot(ctx context.Context, externalPollID string) (contracts.PollSnapshot, error)
}

type MockProviderClient struct {
	baseURL string
	client  *http.Client
}

func NewMockProviderClient(baseURL string) *MockProviderClient {
	return &MockProviderClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

func (c *MockProviderClient) FetchPollSnapshot(ctx context.Context, externalPollID string) (contracts.PollSnapshot, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/mock/polls/%s/snapshot", c.baseURL, externalPollID), nil)
	if err != nil {
		return contracts.PollSnapshot{}, err
	}

	response, err := c.client.Do(request)
	if err != nil {
		return contracts.PollSnapshot{}, err
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		return contracts.PollSnapshot{}, fmt.Errorf("provider returned %s", response.Status)
	}

	var snapshot contracts.PollSnapshot
	if err := json.NewDecoder(response.Body).Decode(&snapshot); err != nil {
		return contracts.PollSnapshot{}, err
	}
	return snapshot, nil
}

type UnsupportedProvider struct {
	kind string
}

func NewUnsupportedProvider(kind string) *UnsupportedProvider {
	return &UnsupportedProvider{kind: kind}
}

func (p *UnsupportedProvider) FetchPollSnapshot(context.Context, string) (contracts.PollSnapshot, error) {
	return contracts.PollSnapshot{}, fmt.Errorf("provider kind %q is not implemented", p.kind)
}
