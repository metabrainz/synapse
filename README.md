# Synapse

Synapse is an internal event fan-out and notification system for MetaBrainz. Internal services publish events; Synapse fans them out to subscriber channels — webhooks, Telegram, and more — with at-least-once delivery guarantees.

## Services

| Binary | Role |
|--------|------|
| `cmd/api` | HTTP management plane — tenant, channel, subscription CRUD, direct event ingestion, and each user's in-app notification inbox and preferences |
| `cmd/ingest` | Consumes events from RabbitMQ and writes them atomically to Postgres |
| `cmd/relay` | Polls the Postgres outbox and publishes rows to RabbitMQ with publisher confirms |
| `cmd/worker` | Consumes from RabbitMQ and delivers to subscriber channels (webhook, Telegram, …) |
| `cmd/cleanup` | Periodic housekeeping — prunes old events and expired notifications, reconciles stuck deliveries, manages partitions |
| `cmd/migrate` | Runs database migrations (up, down, force) |
| `cmd/backfill-users` | One-off copy of MetaBrainz users and their confirmed emails into Synapse |

## Quick start

```bash
# Start infrastructure
make infra

# Apply migrations
make migrate

# Start all services (separate terminals)
make api
make ingest
make relay
make worker
```

## Setup

```bash
cp config.example.yaml config.yaml
```

Edit `config.yaml` with your Postgres, RabbitMQ, Redis, and OAuth credentials.

## Infrastructure

| Dependency | Purpose |
|-----------|---------|
| PostgreSQL 16+ | Event storage, delivery tracking, transactional outbox |
| RabbitMQ 3+ | Message routing between services |
| Redis 7+ | Rate limiting, OAuth token cache, Telegram connect flow, inbox live updates (pub/sub) |

## Testing

```bash
# Lint and vet (no modifications)
make check

# Integration tests (requires Docker)
make test-integration
```

Integration tests spin up Postgres, Redis, and RabbitMQ containers, run all migrations, and exercise the full pipeline end-to-end.

## Types

`clients/` holds generated types for the events Synapse accepts and for its API: a Python package (installed as `metabrainz-synapse`, imported as `synapse_events`, one module per tenant) and TypeScript declarations (`import type { listenbrainz } from "@metabrainz/synapse-types"` gives `listenbrainz.FollowEvent`, `listenbrainz.ListenbrainzEvents`, `listenbrainz.Notification`, …). They are built from the spec Synapse produces in code, so they do not depend on what is deployed.

```bash
make types         # regenerate after changing a schema or the API (needs Go, uv and node)
make types-check   # fails if clients/ is stale; CI runs it
```

Depend on a release tag, a branch or a commit:

```
metabrainz-synapse @ git+https://github.com/metabrainz/synapse.git@<ref>#subdirectory=clients/python
npm install github:metabrainz/synapse#<ref>
```

To try a schema change from a consumer before it is released, point at the local checkout:

```bash
PYTHONPATH=/path/to/synapse/clients/python pytest   # no install needed, the package has no dependencies
npm install --no-save /path/to/synapse
```

## Cleanup job

The cleanup binary handles periodic maintenance. Run it on a daily cron schedule.

```bash
go run ./cmd/cleanup -config config.yaml \
  --event-age 2160h \    # 90 days retention (default)
  --pending-age 1h \     # mark stuck PENDING deliveries as DEAD
  --retry-age 3h \       # mark stuck RETRYING deliveries as DEAD
  --expired-batch 5000   # delete expired in-app notifications in batches of this size
```

It deletes in-app notifications past their `expires_at` (set per tenant by `in_app_retention_days`). The API hides expired notifications as soon as they expire, so how often the job runs only affects how long they occupy the table.

It also creates future monthly partitions for the deliveries table and drops partitions older than the retention window.

## Docs

| Document | Contents |
|----------|----------|
| [Architecture](docs/architecture.md) | Data flow, outbox pattern, subscription cache |
| [Worker](docs/worker.md) | Worker pipeline, retry logic, rate limiting |
| [Relay](docs/relay.md) | Outbox relay, publisher confirms, crash recovery |
| [Failure handling](docs/failure-handling.md) | What happens when each dependency goes down |
| [Infrastructure primer](docs/infra.md) | RabbitMQ and Redis fundamentals |
| [Tenant integration](docs/tenant-integration.md) | Onboarding a tenant, publishing events, building the inbox and live updates |
