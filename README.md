# X Poll Vote Counter

Go microservices project that tracks poll results through an event-driven pipeline. The repository demonstrates DDD-flavoured service boundaries, NATS JetStream messaging, PostgreSQL-backed write and read models, Redis-backed public caching, Server-Sent Events for live updates and OpenTelemetry-based observability.

The current implementation is intentionally built around a deterministic mock provider. Real X/Twitter integration is not implemented yet, but the architecture is prepared for it through the `PollSourceProvider` abstraction.

## Project Overview

This project is designed to demonstrate more than a CRUD API:

- command-side poll registration and tracking control
- asynchronous ingestion of external poll snapshots
- domain validation and idempotent tallying
- eventual-consistent public read models
- live streaming of result changes
- cross-service observability

It is a good example for showing that you can design a distributed system with clear service ownership, explicit contracts and operational tooling around it.

## Architecture At A Glance

```text
admin client
  -> poll-manager
  -> poll.registered / poll.tracking.enabled / poll.tracking.disabled
  -> source-ingestion
  -> provider-mock (or future X provider)
  -> poll.snapshot.captured / poll.snapshot.rejected
  -> vote-aggregator
  -> poll.tallied
  -> query-api
  -> public HTTP API / SSE stream
```

Infrastructure used by the solution:

- `NATS JetStream` for durable event transport
- `PostgreSQL` for command-side metadata, tally history and query-side projections
- `Redis` for caching the public current-result endpoint
- `OpenTelemetry + Prometheus + Grafana` for observability

## Service Boundaries

- `poll-manager`: admin API for creating polls, listing them, loading details, starting tracking, stopping tracking and updating admin-side ingestion status from domain events.
- `provider-mock`: deterministic HTTP provider that simulates an external poll source and returns reproducible snapshots.
- `source-ingestion`: runtime scheduler and provider adapter that tracks active polls, fetches snapshots and emits captured or rejected events.
- `vote-aggregator`: domain validation layer that rejects invalid snapshots, stores immutable snapshot history and maintains the current tally.
- `query-api`: public read API with current result, historical result timeline, Redis caching and SSE-based live updates.

## Functional Capabilities

The table below lists the main capabilities of the architecture, which service owns them from a domain perspective and how to verify them.

| Capability | Domain Owner | What It Does | How To Test It |
| --- | --- | --- | --- |
| Poll registration and metadata persistence | `poll-manager` | Creates a poll, validates the admin payload, stores metadata and emits `poll.registered.v1`. | `POST /admin/polls`, then `GET /admin/polls` and `GET /admin/polls/{id}`. |
| Tracking lifecycle control | `poll-manager` and `source-ingestion` | Starts and stops active tracking through events instead of direct service coupling. | `POST /admin/polls/{id}/tracking/start`, then inspect `GET /internal/tracked-polls`; repeat with `/tracking/stop`. |
| Admin-side ingestion status propagation | `poll-manager` | Subscribes to captured and rejected snapshot events and updates `last_ingestion_status`, `last_error` and `last_snapshot_at`. | Start a `mock` poll and re-read `GET /admin/polls/{id}`; create a poll with `provider_kind: "x"` to observe rejection state. |
| External provider abstraction | `source-ingestion` | Uses the `PollSourceProvider` interface so the runtime pipeline does not depend on a concrete upstream implementation. | Read the code path and compare runtime behaviour for `provider_kind: "mock"` and `provider_kind: "x"`. |
| Deterministic mock snapshots | `provider-mock` | Simulates a poll source with stable option sets, increasing votes and predictable checksums per time bucket. | `GET /mock/polls/{externalPollID}/snapshot` and compare responses within the same 15-second bucket. |
| Scheduled ingestion with retry/backoff | `source-ingestion` | Polls active sources on a schedule and increases retry delay after provider failures. | Run `go test ./internal/sourceingestion`; manually use `provider_kind: "x"` and inspect `GET /internal/tracked-polls` plus admin status. |
| Snapshot validation and deduplication | `vote-aggregator` | Rejects duplicate, out-of-order or decreasing snapshots and stores accepted ones as immutable history. | Run `go test ./internal/voteaggregator`; manually use a fast polling interval and inspect history growth over time. |
| Immutable snapshot history and current tally | `vote-aggregator` | Maintains an append-only snapshot log and a separate latest tally view. | Start tracking and query `GET /public/polls/{id}/history` plus `GET /public/polls/{id}`. |
| Public read model projection | `query-api` | Builds an eventual-consistent query model from events and exposes it through a public API. | After enabling tracking, poll `GET /public/polls/{id}` until `freshness` becomes `fresh`. |
| Live push updates | `query-api` | Publishes `snapshot` events over Server-Sent Events whenever the read model changes. | Run `curl -N http://localhost:8084/public/polls/{id}/stream` and wait for streamed snapshots. |
| Low-latency current-result reads | `query-api` | Caches the current public result in Redis to reduce repeated read-model lookups. | Repeatedly call `GET /public/polls/{id}` while the stack is running; verified indirectly by the e2e suite. |
| Cross-service observability | cross-cutting across all services plus `otel-collector`, `prometheus`, `grafana` | Emits telemetry from HTTP handlers, exposes metrics and makes distributed behaviour inspectable during demos and debugging. | Run the happy path and inspect Grafana, Prometheus and NATS monitoring. |

## Quick Start

1. Start the stack:

```bash
docker compose up --build
```

2. Register a poll:

```bash
curl -X POST http://localhost:8080/admin/polls \
  -H "Content-Type: application/json" \
  -H "X-API-Key: change-me" \
  -d '{
    "external_poll_id": "demo-x-poll-001",
    "question": "Which option should ship first?",
    "fetch_interval_seconds": 5,
    "provider_kind": "mock"
  }'
```

3. Enable tracking:

```bash
curl -X POST http://localhost:8080/admin/polls/<poll-id>/tracking/start \
  -H "X-API-Key: change-me"
```

4. Query the live read model:

```bash
curl http://localhost:8084/public/polls/<poll-id>
curl http://localhost:8084/public/polls/<poll-id>/history
curl http://localhost:8084/public/polls/<poll-id>/stream
```

## Manual Verification Scenarios

### Happy path

Use this scenario to validate the main business flow:

1. Start the stack with `docker compose up --build`.
2. Create a poll with `provider_kind: "mock"`.
3. Start tracking.
4. Check `GET /internal/tracked-polls` on `source-ingestion`.
5. Check `GET /public/polls/{id}` until it returns a populated response.
6. Check `GET /public/polls/{id}/history` to confirm snapshots are being stored.
7. Open `GET /public/polls/{id}/stream` to observe live SSE updates.

### Rejection path

Use this scenario to validate domain rejection handling:

1. Create a poll with `provider_kind: "x"`.
2. Start tracking.
3. Re-read `GET /admin/polls/{id}` from `poll-manager`.
4. Confirm `last_ingestion_status` becomes `rejected` and `last_error` is populated.

### Stop-tracking path

Use this scenario to validate command-side control over the scheduler:

1. Start tracking a `mock` poll.
2. Confirm it appears in `GET /internal/tracked-polls`.
3. Call `POST /admin/polls/{id}/tracking/stop`.
4. Confirm it disappears from `GET /internal/tracked-polls`.

## Automated Tests

### Unit and domain tests

Run all package tests:

```bash
go test ./...
```

Focused domain checks:

```bash
go test ./internal/sourceingestion
go test ./internal/voteaggregator
```

These tests currently cover:

- ingestion retry backoff logic
- snapshot monotonicity and validation rules

### End-to-end tests

The repository includes an opt-in Docker Compose end-to-end suite in `./e2e`.

Prerequisites:

- Docker Desktop is running and reachable from the terminal.
- Ports `18080-18084` are free if the test is allowed to manage its own stack.

Run it with:

```bash
RUN_E2E=1 go test ./e2e -v
```

By default the suite boots `docker-compose.e2e.yml`, which avoids collisions with the normal local stack by using alternate host ports.

Useful environment variables:

- `E2E_MANAGE_STACK=0` to reuse an already running stack instead of calling `docker compose up/down`.
- `E2E_COMPOSE_FILE=docker-compose.yml` to point the suite at a different Compose file.
- `E2E_COMPOSE_PROJECT=my-project` to override the Compose project name used by the test.
- `E2E_ADMIN_BASE_URL`, `E2E_PROVIDER_BASE_URL`, `E2E_SOURCE_BASE_URL`, `E2E_AGGREGATOR_BASE_URL`, `E2E_QUERY_BASE_URL` to target a stack that is already running on custom URLs.

The e2e suite verifies:

- poll creation
- tracking start
- snapshot ingestion
- public current-result projection
- history projection
- SSE delivery
- tracking stop

## Observability

- Grafana: `http://localhost:3000`
- Prometheus: `http://localhost:9090`
- NATS monitoring: `http://localhost:8222`

Grafana is included to make the distributed flow observable during demos and debugging. HTTP handlers emit OpenTelemetry data, the collector exposes metrics to Prometheus, and Grafana gives you a ready-made place to inspect traffic, errors and service behaviour across the stack.

## Configuration

The Docker stack uses `.env.example` directly via Compose. You do not need a separate `.env` file to run the mock-based flow.

Important note:

- `X-API-Key` is only the admin key for your own `poll-manager` service.
- it is not a credential for the external X platform

## Current Scope And Limitations

- Real X integration is intentionally isolated behind `PollSourceProvider`, but not implemented.
- The `provider_kind: "x"` path currently exists to demonstrate unsupported-provider handling.
- `setup.bat` contains placeholders only. Do not commit real credentials.
