# Milestone 9: Operations and MVP Hardening

## What this milestone adds

Milestone 9 turns the protocol and pooling implementation into a service that can be configured, observed, drained, and recovered predictably.

The milestone adds:

- JSON file configuration with explicit flag overrides.
- Startup validation before either listener opens.
- JSON structured operational logs by default.
- Separate liveness, readiness, and metrics HTTP endpoints.
- Traffic, pool saturation, failure, and lifecycle metrics.
- Transaction-aware graceful shutdown with a fixed deadline.
- Recovery from stale backend connections and PostgreSQL restarts.
- Concurrent load, drain, failure-recovery, and restart integration tests.

The core transaction-pooling protocol does not change.
This milestone builds an operational boundary around it.

## Startup sequence

The command now completes configuration and server construction before it opens network listeners.

```text
defaults and environment
        |
        v
optional JSON configuration file
        |
        v
explicit command-line overrides
        |
        v
parse and validate all values
        |
        v
construct proxy and load SCRAM verifiers
        |
        v
open PostgreSQL and operations listeners
```

An unknown configuration field, malformed duration, invalid address, unsupported log setting, invalid pool limit, or invalid authentication configuration prevents startup.
This avoids partially starting a process that cannot safely serve traffic.

Listener bind failures can still occur after validation because port availability is external state.
If the operations listener cannot bind after the PostgreSQL listener opens, the PostgreSQL listener is closed before the command exits.

## Configuration precedence

Configuration sources have this precedence from lowest to highest:

1. Built-in defaults.
2. `PGOBOUNCER_BACKEND_PASSWORD` for the default backend password.
3. Values from the optional JSON configuration file.
4. Explicit command-line flags.

This lets an operator keep stable settings in a file while overriding one value during a controlled test.

The configuration file is selected with `-config`:

```sh
go run ./cmd/pgobouncer -config ./pgobouncer.json
```

The file must be a regular file, must not be a symbolic link, and must not be accessible by group or other users.
Mode `0600` is the expected choice.
The loader rejects files larger than 1 MiB and rejects unknown JSON fields.

These restrictions matter because the file can contain a backend password and the path to client authentication verifiers.
Prefer `PGOBOUNCER_BACKEND_PASSWORD` when the surrounding process manager can inject secrets securely.
The configuration is loaded once at startup and is not reloaded online.

## JSON configuration example

```json
{
  "listen": "127.0.0.1:6432",
  "admin_listen": "127.0.0.1:8080",
  "backend": "127.0.0.1:5432",
  "backend_database": "pgobouncer",
  "backend_user": "pgobouncer",
  "backend_password": "replace-me",
  "client_auth": "scram-sha-256",
  "client_scram_verifier_file": "./client-users.conf",
  "dial_timeout": "5s",
  "max_message_size": 16777216,
  "protocol_debug": false,
  "max_backends": 10,
  "max_clients": 100,
  "max_pool_waiters": 100,
  "pool_acquire_timeout": "30s",
  "drain_timeout": "30s",
  "log_level": "info",
  "log_format": "json"
}
```

Every JSON key has a matching command-line flag that uses hyphens instead of underscores.
For example, `max_backends` maps to `-max-backends` and `drain_timeout` maps to `-drain-timeout`.

Durations use Go duration syntax such as `250ms`, `5s`, or `2m`.
Log levels are `debug`, `info`, `warn`, and `error`.
Log formats are `json` and `text`.

Enabling protocol debug also enables debug-level output when the configured log level would otherwise hide those messages.
Protocol logging still records only frame metadata and never records message payloads.

## Structured operational logs

JSON is the default log format.
Each event includes the standard time, level, and message fields plus event-specific attributes.

Examples of operational attributes include:

- `listen` and `admin_listen` when the process starts.
- `backend` for backend connection and readiness failures.
- `client` for connection lifecycle events.
- `timeout` when draining starts or reaches its deadline.
- `direction`, `type`, and `size` for optional protocol frame logging.

Passwords, SCRAM payloads, cancellation secrets, query bodies, and configuration contents are not logged.
Text logging remains available for local interactive development with `-log-format text`.

## Operations listener

The command opens a separate HTTP listener configured by `admin_listen` or `-admin-listen`.
It exposes three read-only `GET` endpoints:

```text
/healthz
/readyz
/metrics
```

Unsupported HTTP methods receive `405 Method Not Allowed`.

The operations listener has no authentication or TLS in the MVP.
Keep it bound to loopback or place it on a protected management network.

## Liveness

`GET /healthz` answers whether the process and HTTP handler are alive.
It returns HTTP `200` with the current lifecycle state:

```json
{"state":"running","status":"ok"}
```

Possible lifecycle states are `initialized`, `running`, `draining`, and `stopped`.

Liveness remains successful while draining because the process is still operating correctly.
Restarting a process merely because it is draining would interfere with graceful shutdown.

## Readiness

`GET /readyz` answers whether the proxy should receive new client traffic.

Readiness requires both conditions:

- The proxy lifecycle is `running` and accepting connections.
- pGObouncer can open and authenticate a fresh connection to PostgreSQL.

The probe uses a short-lived independent backend connection.
It does not borrow a pooled backend, change pool ownership, or execute reset traffic on a client backend.

A successful check returns HTTP `200`:

```json
{"status":"ready"}
```

A draining proxy or unavailable PostgreSQL backend returns HTTP `503` with a non-sensitive reason.
Detailed backend errors are available only at debug log level.

## Metrics

`GET /metrics` returns Prometheus text exposition format.
The endpoint takes race-safe point-in-time snapshots and does not block network relay operations.

Lifecycle and client metrics include:

- `pgobouncer_accepting_connections`
- `pgobouncer_clients_active`
- `pgobouncer_client_connections_total`
- `pgobouncer_client_connections_rejected_total`
- `pgobouncer_authentication_failures_total`

Traffic and transaction metrics include:

- `pgobouncer_frontend_messages_total`
- `pgobouncer_frontend_bytes_total`
- `pgobouncer_backend_messages_total`
- `pgobouncer_backend_bytes_total`
- `pgobouncer_transactions_completed_total`

Pool metrics include:

- `pgobouncer_backends_active`
- `pgobouncer_backends_idle`
- `pgobouncer_backends_connecting`
- `pgobouncer_backends_total`
- `pgobouncer_pool_waiting_clients`
- `pgobouncer_pool_waits_total`
- `pgobouncer_pool_wait_seconds_total`
- `pgobouncer_backend_acquire_failures_total`
- `pgobouncer_backend_connection_failures_total`
- `pgobouncer_backends_discarded_total`

Together these values show pool saturation, wait pressure, connection churn, client rejection, authentication failure, and traffic volume.
They intentionally avoid labels such as client addresses or usernames that could create unbounded metric cardinality.

## Graceful draining

Process signals use the same context-driven shutdown path as tests and embedding callers.
Shutdown changes the lifecycle from `running` to `draining` before closing the PostgreSQL listener.

The drain sequence is:

1. Stop accepting new PostgreSQL connections.
2. Mark readiness unavailable while keeping liveness and metrics available.
3. Close clients that are still in startup or authentication.
4. Cancel clients waiting to acquire a backend.
5. Close idle clients that own no backend.
6. Allow clients with an owned backend to continue their current transaction.
7. Release and close those clients when PostgreSQL reports an idle `ReadyForQuery` boundary.
8. Force-close remaining clients and uncertain backends when `drain_timeout` expires.
9. Close every idle pooled backend and mark the server stopped.

The rule for active work is:

```text
drain permits an owned transaction to reach idle, but permits no new transaction afterward
```

This uses PostgreSQL protocol state rather than SQL text.
An explicit transaction may issue more statements and commit or roll back during its grace period.
An autocommit query may finish its current response cycle.

If a client never finishes, the bounded deadline cancels its connection.
The backend is discarded because its final state is uncertain.

The operations HTTP server remains available during this period and shuts down after the proxy drain completes.

## Backend failure and restart recovery

The pool validates every idle backend before assigning it to another client.
Validation sends `DISCARD ALL` and requires a complete idle `ReadyForQuery` response.

If a PostgreSQL process has terminated, a socket has broken, or a server restart has invalidated an idle connection, validation fails.
The pool closes and records that backend, removes it from the size accounting, and creates a replacement within the configured maximum.

A failed attempt to establish a new backend also releases its connecting reservation.
Later client acquisitions can retry without restarting pGObouncer.

Active backend failures are never returned to the idle pool.
The affected client receives a connection failure, while later clients can acquire replacement connections after PostgreSQL recovers.

## Integration and load coverage

The normal integration suite now verifies:

- Replacement after PostgreSQL terminates a pooled backend process.
- Graceful completion of an active explicit transaction.
- Forced cleanup when the drain deadline expires.
- Thirty concurrent clients completing 300 queries through a three-backend pool.
- Existing startup, authentication, transaction pooling, backpressure, cancellation, and disconnect behavior.

An opt-in integration test performs a real restart of the development Docker container while the proxy remains running.
It is opt-in because restarting the shared container would disrupt other integration tests.

Run it explicitly with:

```sh
docker start pgobouncer-postgres
PGOBOUNCER_DOCKER_RESTART_TEST=1 \
  go test -tags=integration \
  -run '^TestProxyRecoversAfterPostgreSQLRestart$' \
  ./internal/proxy
docker stop pgobouncer-postgres
```

The test restores the container to a running state if the restart sequence fails after stopping it.
The surrounding commands keep the development convention that the container is stopped when testing is complete.

## Implementation map

- `cmd/pgobouncer/config.go` owns defaults, protected JSON loading, flag overrides, parsing, and command-level validation.
- `cmd/pgobouncer/main.go` constructs structured logging, opens both listeners, coordinates signals, and keeps operations reporting alive through drain.
- `internal/proxy/server.go` owns lifecycle state, bounded drain, connection counters, and aggregate statistics.
- `internal/proxy/operations.go` serves health, readiness, and metrics.
- `internal/proxy/relay.go` distinguishes idle clients from active transactional owners during drain.
- `internal/proxy/pool.go` records connection failures and discarded backends while preserving replacement capacity.

## MVP operational boundaries

This milestone supports controlled testing and small deployments on trusted networks.
It does not add TLS, an authenticated management API, dynamic configuration reload, multi-process coordination, distributed metrics aggregation, automatic failover routing, or a PgBouncer-compatible admin console.

Those features can build on the lifecycle, readiness, statistics, and recovery boundaries introduced here without changing the transaction ownership rules at the center of the MVP.
