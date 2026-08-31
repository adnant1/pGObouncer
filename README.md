# pGObouncer

pGObouncer is a small PostgreSQL transaction connection pooler written in Go.

## What it supports

- PostgreSQL startup and wire-protocol framing.
- Independent client and backend authentication.
- SCRAM-SHA-256 client authentication with protected verifier files.
- Bounded transaction pooling with reusable backend connections.
- Simple-query and unnamed extended-query protocol flows.
- FIFO backpressure, client limits, and acquisition timeouts.
- Safe PostgreSQL query cancellation through proxy-owned cancellation keys.
- Transaction-aware graceful shutdown.
- Backend recovery after broken connections or PostgreSQL restarts.
- JSON logs, health checks, readiness checks, and Prometheus-style metrics.

The central safety rule is:

```text
A backend has exactly one owner and returns to the pool only after
PostgreSQL proves that it is idle and safe to reuse.
```

## Quick start

Requirements:

- Go 1.26 or newer.
- Docker for the integration PostgreSQL instance.
- A PostgreSQL client such as `psql` for manual testing.

Start the existing development PostgreSQL container:

```sh
docker start pgobouncer-postgres
```

Run pGObouncer with local trust authentication:

```sh
PGOBOUNCER_BACKEND_PASSWORD=pgobouncer go run ./cmd/pgobouncer
```

Connect through the proxy:

```sh
psql "host=127.0.0.1 port=6432 dbname=pgobouncer user=application sslmode=disable"
```

Inspect the operations endpoints:

```sh
curl http://127.0.0.1:8080/healthz
curl http://127.0.0.1:8080/readyz
curl http://127.0.0.1:8080/metrics
```

Stop PostgreSQL when finished:

```sh
docker stop pgobouncer-postgres
```

Trust authentication is restricted to loopback listeners.
For SCRAM configuration and production-facing security boundaries, see [Feature 8](docs/08-secure-client-authentication.md).

## Configuration

pGObouncer can be configured with command-line flags, a protected JSON file, or both.
Explicit flags override values loaded from the file.

```sh
go run ./cmd/pgobouncer \
  -config ./pgobouncer.json \
  -max-backends 20
```

See [Feature 9](docs/09-operations-and-mvp-hardening.md) for the complete configuration example, metrics, readiness behavior, and graceful shutdown flow.

## Testing

Run the unit and concurrency tests:

```sh
go test ./...
go test -race ./...
```

Run the Docker-backed integration suite:

```sh
docker start pgobouncer-postgres
go test -tags=integration ./...
docker stop pgobouncer-postgres
```

## Current boundaries

pGObouncer currently supports one PostgreSQL destination and one configured backend identity.
TLS termination, named prepared-statement virtualization, automatic failover, dynamic configuration reload, and a PgBouncer-compatible administration console are intentionally outside the MVP.
