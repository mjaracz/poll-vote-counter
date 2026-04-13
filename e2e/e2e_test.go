package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mjaracz/twitter-voting/internal/contracts"
)

const defaultComposeProject = "twitter-voting-e2e"

var (
	adminBaseURL    = envOrDefault("E2E_ADMIN_BASE_URL", "http://127.0.0.1:18080")
	providerBaseURL = envOrDefault("E2E_PROVIDER_BASE_URL", "http://127.0.0.1:18081")
	sourceBaseURL   = envOrDefault("E2E_SOURCE_BASE_URL", "http://127.0.0.1:18082")
	aggregatorURL   = envOrDefault("E2E_AGGREGATOR_BASE_URL", "http://127.0.0.1:18083")
	queryBaseURL    = envOrDefault("E2E_QUERY_BASE_URL", "http://127.0.0.1:18084")
	repoRootDir     = detectRepoRoot()
)

func TestPollLifecycleEndToEnd(t *testing.T) {
	if os.Getenv("RUN_E2E") != "1" {
		t.Skip("set RUN_E2E=1 to run Docker Compose end-to-end tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	if manageStackEnabled() {
		ensureComposeStack(t, ctx)
	}

	waitForHealth(t, ctx, []string{
		adminBaseURL + "/healthz",
		providerBaseURL + "/healthz",
		sourceBaseURL + "/healthz",
		aggregatorURL + "/healthz",
		queryBaseURL + "/healthz",
	})

	createRequest := contracts.CreatePollRequest{
		ExternalPollID:       fmt.Sprintf("e2e-poll-%d", time.Now().UnixNano()),
		Question:             "Which option should ship first?",
		ProviderKind:         "mock",
		FetchIntervalSeconds: 2,
	}

	var poll contracts.PollRecord
	adminRequest(t, ctx, http.MethodPost, adminBaseURL+"/admin/polls", createRequest, http.StatusCreated, &poll)
	if poll.PollID == "" {
		t.Fatal("create poll returned empty poll_id")
	}

	adminRequest(t, ctx, http.MethodPost, adminBaseURL+"/admin/polls/"+poll.PollID+"/tracking/start", nil, http.StatusOK, &poll)
	if !poll.TrackingEnabled {
		t.Fatal("tracking should be enabled after start request")
	}

	waitUntil(t, 45*time.Second, 500*time.Millisecond, "poll appears in source-ingestion tracked list", func() (bool, error) {
		var tracked struct {
			Items []struct {
				PollID string `json:"poll_id"`
			} `json:"items"`
		}
		requestJSON(t, ctx, http.MethodGet, sourceBaseURL+"/internal/tracked-polls", nil, nil, http.StatusOK, &tracked)
		for _, item := range tracked.Items {
			if item.PollID == poll.PollID {
				return true, nil
			}
		}
		return false, nil
	})

	var current contracts.PublicPollResponse
	waitUntil(t, 60*time.Second, 1*time.Second, "query-api current result becomes available", func() (bool, error) {
		response, status, err := rawJSONRequest(ctx, http.MethodGet, queryBaseURL+"/public/polls/"+poll.PollID, nil, nil)
		if err != nil {
			return false, err
		}
		defer response.Body.Close()

		if status == http.StatusNotFound {
			return false, nil
		}
		if status != http.StatusOK {
			body, _ := io.ReadAll(response.Body)
			return false, fmt.Errorf("unexpected status %d: %s", status, strings.TrimSpace(string(body)))
		}

		if err := json.NewDecoder(response.Body).Decode(&current); err != nil {
			return false, err
		}
		return current.LastSnapshotAt != nil && current.TotalVotes > 0 && len(current.Options) > 0, nil
	})

	if current.PollID != poll.PollID {
		t.Fatalf("current poll_id = %q, want %q", current.PollID, poll.PollID)
	}
	if current.Freshness == "" || current.Freshness == "pending" {
		t.Fatalf("current freshness = %q, want non-pending value", current.Freshness)
	}

	var history contracts.PollHistoryResponse
	waitUntil(t, 45*time.Second, 1*time.Second, "query-api history is populated", func() (bool, error) {
		requestJSON(t, ctx, http.MethodGet, queryBaseURL+"/public/polls/"+poll.PollID+"/history", nil, nil, http.StatusOK, &history)
		return len(history.History) >= 1, nil
	})

	if len(history.History) == 0 {
		t.Fatal("history should contain at least one snapshot")
	}

	streamed := readFirstSSESnapshot(t, poll.PollID)
	if streamed.PollID != poll.PollID {
		t.Fatalf("SSE poll_id = %q, want %q", streamed.PollID, poll.PollID)
	}
	if streamed.TotalVotes <= 0 {
		t.Fatalf("SSE total_votes = %d, want > 0", streamed.TotalVotes)
	}

	adminRequest(t, ctx, http.MethodPost, adminBaseURL+"/admin/polls/"+poll.PollID+"/tracking/stop", nil, http.StatusOK, &poll)
	if poll.TrackingEnabled {
		t.Fatal("tracking should be disabled after stop request")
	}

	waitUntil(t, 30*time.Second, 500*time.Millisecond, "poll disappears from source-ingestion tracked list", func() (bool, error) {
		var tracked struct {
			Items []struct {
				PollID string `json:"poll_id"`
			} `json:"items"`
		}
		requestJSON(t, ctx, http.MethodGet, sourceBaseURL+"/internal/tracked-polls", nil, nil, http.StatusOK, &tracked)
		for _, item := range tracked.Items {
			if item.PollID == poll.PollID {
				return false, nil
			}
		}
		return true, nil
	})
}

func manageStackEnabled() bool {
	value := strings.TrimSpace(os.Getenv("E2E_MANAGE_STACK"))
	return value == "" || value == "1"
}

func ensureComposeStack(t *testing.T, ctx context.Context) {
	t.Helper()

	project := composeProjectName()
	_, _ = runCommand(ctx, "docker", composeArgs(project, "down", "-v", "--remove-orphans")...)

	if output, err := runCommand(ctx, "docker", composeArgs(project, "up", "--build", "-d")...); err != nil {
		t.Fatalf("docker compose up failed: %v\n%s", err, output)
	}

	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		if output, err := runCommand(cleanupCtx, "docker", composeArgs(project, "down", "-v", "--remove-orphans")...); err != nil {
			t.Logf("docker compose down failed: %v\n%s", err, output)
		}
	})
}

func composeArgs(project string, args ...string) []string {
	composeFile := strings.TrimSpace(os.Getenv("E2E_COMPOSE_FILE"))
	if composeFile == "" {
		composeFile = "docker-compose.e2e.yml"
	}

	base := []string{"compose", "-f", composeFile, "-p", project}
	return append(base, args...)
}

func composeProjectName() string {
	if value := strings.TrimSpace(os.Getenv("E2E_COMPOSE_PROJECT")); value != "" {
		return value
	}
	return defaultComposeProject
}

func envOrDefault(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

func waitForHealth(t *testing.T, ctx context.Context, urls []string) {
	t.Helper()
	for _, url := range urls {
		name := url
		waitUntil(t, 90*time.Second, 1*time.Second, "health check for "+name, func() (bool, error) {
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			if err != nil {
				return false, err
			}

			response, err := http.DefaultClient.Do(request)
			if err != nil {
				return false, nil
			}
			defer response.Body.Close()

			return response.StatusCode == http.StatusOK, nil
		})
	}
}

func adminRequest(t *testing.T, ctx context.Context, method, url string, body any, wantStatus int, target any) {
	t.Helper()
	requestJSON(
		t,
		ctx,
		method,
		url,
		map[string]string{"X-API-Key": "change-me"},
		body,
		wantStatus,
		target,
	)
}

func requestJSON(t *testing.T, ctx context.Context, method, url string, headers map[string]string, body any, wantStatus int, target any) {
	t.Helper()

	response, status, err := rawJSONRequest(ctx, method, url, headers, body)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, url, err)
	}
	defer response.Body.Close()

	if status != wantStatus {
		payload, _ := io.ReadAll(response.Body)
		t.Fatalf("%s %s returned %d, want %d: %s", method, url, status, wantStatus, strings.TrimSpace(string(payload)))
	}

	if target != nil {
		if err := json.NewDecoder(response.Body).Decode(target); err != nil {
			t.Fatalf("decode %s %s response: %v", method, url, err)
		}
	}
}

func rawJSONRequest(ctx context.Context, method, url string, headers map[string]string, body any) (*http.Response, int, error) {
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return nil, 0, err
		}
		reader = bytes.NewReader(payload)
	}

	request, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return nil, 0, err
	}
	request.Header.Set("Content-Type", "application/json")
	for key, value := range headers {
		request.Header.Set(key, value)
	}

	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return nil, 0, err
	}
	return response, response.StatusCode, nil
}

func readFirstSSESnapshot(t *testing.T, pollID string) contracts.PublicPollResponse {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, queryBaseURL+"/public/polls/"+pollID+"/stream", nil)
	if err != nil {
		t.Fatalf("create SSE request: %v", err)
	}

	client := &http.Client{}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("open SSE stream: %v", err)
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("SSE returned %d: %s", response.StatusCode, strings.TrimSpace(string(body)))
	}

	scanner := bufio.NewScanner(response.Body)
	var eventName string
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "event: ") {
			eventName = strings.TrimPrefix(line, "event: ")
			continue
		}
		if strings.HasPrefix(line, "data: ") && eventName == "snapshot" {
			var response contracts.PublicPollResponse
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &response); err != nil {
				t.Fatalf("decode SSE snapshot: %v", err)
			}
			return response
		}
	}

	if err := scanner.Err(); err != nil {
		t.Fatalf("read SSE stream: %v", err)
	}
	t.Fatal("SSE stream ended before snapshot event was received")
	return contracts.PublicPollResponse{}
}

func waitUntil(t *testing.T, timeout, interval time.Duration, description string, check func() (bool, error)) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		done, err := check()
		if err == nil && done {
			return
		}
		if err != nil {
			lastErr = err
		}
		time.Sleep(interval)
	}

	if lastErr != nil {
		t.Fatalf("%s: timed out waiting after %s: %v", description, timeout, lastErr)
	}
	t.Fatalf("%s: timed out waiting after %s", description, timeout)
}

func runCommand(ctx context.Context, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env = append(os.Environ(), "COMPOSE_PROJECT_NAME="+composeProjectName())
	cmd.Dir = repoRootDir

	output, err := cmd.CombinedOutput()
	if err == nil {
		return string(output), nil
	}

	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return string(output), fmt.Errorf("%w", exitErr)
	}
	return string(output), err
}

func detectRepoRoot() string {
	wd, err := os.Getwd()
	if err != nil {
		return "."
	}

	dir := wd
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return wd
		}
		dir = parent
	}
}
