# Milestone 1: Transparent TCP Proxy

## What this milestone adds

Milestone 1 adds a runnable TCP proxy between PostgreSQL clients and one PostgreSQL server.
The proxy accepts a client connection, opens a dedicated backend connection, and forwards bytes in both directions without interpreting them.

```text
PostgreSQL client
       |
       | TCP connection to 127.0.0.1:6432
       v
   pGObouncer
       |
       | dedicated TCP connection to 127.0.0.1:5432
       v
   PostgreSQL
```

This is not connection pooling yet.
If ten clients connect to pGObouncer, pGObouncer opens ten PostgreSQL connections.
Later milestones will separate the number and lifetime of client connections from those of backend connections.

## Why start with a transparent proxy

Every later feature depends on a reliable network path between a PostgreSQL client and server.
Starting with opaque byte forwarding lets us validate that path before adding PostgreSQL protocol parsing, authentication, or pool state.

This boundary also makes failures easier to understand.
If `psql` works through this milestone, future failures introduced while parsing messages or changing connection ownership can be localized to the new behavior.

## Running the proxy

The integration PostgreSQL container must already be running:

```sh
docker start pgobouncer-postgres
```

Start pGObouncer from the repository root:

```sh
go run ./cmd/pgobouncer
```

The default addresses are:

```text
pGObouncer listener: 127.0.0.1:6432
PostgreSQL backend:   127.0.0.1:5432
```

Connect a PostgreSQL client to port `6432` instead of directly to port `5432`.
For example, if `psql` is installed:

```sh
PGPASSWORD=pgobouncer psql \
  --host 127.0.0.1 \
  --port 6432 \
  --username pgobouncer \
  --dbname pgobouncer
```

The listener address, backend address, and backend dial timeout can be changed with flags:

```sh
go run ./cmd/pgobouncer \
  -listen 127.0.0.1:6432 \
  -backend 127.0.0.1:5432 \
  -dial-timeout 5s
```

Stop the proxy with `Ctrl+C`.
Stop the integration PostgreSQL instance when it is no longer needed:

```sh
docker stop pgobouncer-postgres
```

## How a connection flows through the system

The main connection lifecycle is:

1. The command creates a TCP listener.
2. `Server.Serve` waits for a client with `Accept`.
3. The accepted client is handled in its own goroutine.
4. The handler opens a new TCP connection to PostgreSQL.
5. One goroutine copies client bytes to PostgreSQL.
6. A second goroutine copies PostgreSQL bytes to the client.
7. Both connections are closed when the conversation ends or the server shuts down.

Each client handler owns exactly one backend connection.
No connection or byte stream is shared between clients in this milestone.

## Why copying requires two goroutines

A TCP connection is full duplex.
The client can send data while PostgreSQL is sending data in the other direction.

`io.Copy` handles only one source and one destination at a time.
The proxy therefore runs these operations concurrently:

```text
client     --io.Copy--> backend
client     <--io.Copy-- backend
```

Using two goroutines avoids making either direction wait for the other direction to finish.
The PostgreSQL protocol remains opaque because `io.Copy` transfers raw bytes without examining message boundaries.

## Connection shutdown and half-closes

TCP can close one direction of a connection independently from the other direction.
This is called a half-close.

When one copy operation reaches end-of-file, `copyConnection` closes the write side of its destination and the read side of its source.
This communicates the end-of-stream while allowing the opposite copy operation to finish any remaining bytes.

When the process receives `SIGINT` or `SIGTERM`, the command cancels the server context.
Cancellation closes the listener so no new clients are accepted.
It also closes active client and backend connections, waits for their handlers to exit, and then lets the process terminate.

Waiting for handlers matters because returning from `Serve` while copy goroutines still own connections would make shutdown timing unpredictable and could leak work.

## Project structure

```text
cmd/pgobouncer/main.go
internal/proxy/server.go
internal/proxy/server_test.go
internal/proxy/postgres_integration_test.go
```

### `cmd/pgobouncer/main.go`

The command is intentionally thin.
It reads flags, creates the logger and listener, installs signal handling, and calls the proxy server.

Networking behavior remains in the `internal/proxy` package so it can be tested without starting a separate process.

### `internal/proxy/server.go`

`Config` contains the PostgreSQL backend address and connection timeout.
`NewServer` validates those values and constructs the backend dialer.

`Server.Serve` owns the accept loop and tracks active connection handlers.
`Server.handleConnection` creates the one-to-one backend connection for a client.
`Server.relay` coordinates the two copy directions and cancellation.
`copyConnection` performs one direction of byte forwarding and its TCP half-close.

### Tests

`server_test.go` uses a local TCP echo server to test forwarding without requiring PostgreSQL.
It verifies byte forwarding, concurrent clients, graceful shutdown, and configuration validation.

`postgres_integration_test.go` connects several real PostgreSQL clients through pGObouncer and runs `select 42` from each one.
The integration test uses `pgx` only as its client driver.
The pGObouncer implementation itself has no PostgreSQL driver dependency.

## Running the tests

Run the normal test suite:

```sh
go test ./...
```

Run it with Go's race detector:

```sh
go test -race ./...
```

The PostgreSQL integration test is behind the `integration` build tag so the normal test suite does not require a running external service.
Start the existing container and run:

```sh
docker start pgobouncer-postgres
go test -tags=integration ./internal/proxy
docker stop pgobouncer-postgres
```

The test fails with a setup message when it cannot connect to PostgreSQL.
It does not start or remove the container.

To use a different PostgreSQL instance, set `PGOBOUNCER_TEST_DATABASE_URL`:

```sh
PGOBOUNCER_TEST_DATABASE_URL='postgres://user:password@127.0.0.1:5432/database?sslmode=disable' \
  go test -tags=integration ./internal/proxy
```

## Current invariants

- Each accepted client is handled independently.
- Each client receives a newly opened backend connection.
- Client bytes and backend bytes are forwarded unchanged.
- Cancelling the server stops new accepts and closes active connections.
- `Serve` does not return during graceful shutdown until its connection handlers exit.
- Invalid configuration is rejected before the server begins accepting clients.

## Current limitations

- There is no connection pooling.
- There is no PostgreSQL message parsing or validation.
- Authentication is performed directly between the client and PostgreSQL.
- There are no client or backend connection limits.
- There are no idle connection or query timeouts.
- Backend connection failures are visible to clients only as a closed connection.
- The proxy logs connection lifecycle events but has no metrics.

These limitations are intentional.
Milestone 2 will preserve the same connection model while teaching the proxy to recognize PostgreSQL protocol message boundaries.
