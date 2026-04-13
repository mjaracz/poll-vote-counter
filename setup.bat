@ECHO OFF
REM Local development placeholders only. Never commit real X credentials.
SET ADMIN_API_KEY=change-me
SET PROVIDER_MOCK_BASE_URL=http://localhost:8081
SET DATABASE_URL=postgres://postgres:postgres@localhost:5432/twitter_voting?sslmode=disable
SET NATS_URL=nats://localhost:4222
SET REDIS_ADDR=localhost:6379
SET OTEL_EXPORTER_OTLP_ENDPOINT=localhost:4318
