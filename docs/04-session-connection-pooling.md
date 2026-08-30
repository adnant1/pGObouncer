# Milestone 4: Session Connection Pooling

## What this milestone adds

Milestone 4 introduces a bounded pool of authenticated PostgreSQL backend connections.
Each connected client still owns exactly one backend for its entire session, but a backend can now serve a later client after the first client disconnects cleanly.

```text
client A session ---- checkout backend 1 ---- return backend 1
                                                    |
client B session ---- checkout backend 1 <----------+
```

This is session pooling because the ownership boundary is the complete client session.
Milestone 5 will shorten that ownership boundary to a transaction so more connected clients can share fewer backends while they remain connected.

## Why the pool belongs to the server

Before this milestone, every client handler called `connectBackend` and closed the resulting socket when the client session ended.
That made backend ownership local to one handler and prevented reuse.

The `Server` now owns one `backendPool`, and every handler checks a backend out from that shared pool.
The pool is the single authority for the configured connection limit, idle backends, checked-out backends, and shutdown.

```text
Server
  |
  +-- client handler A -- owns checked-out backend 1
  |
  +-- client handler B -- waits because the limit is reached
  |
  +-- backendPool
        maximum: 1
        all: backend 1
        idle: none
```

A backend appears in the idle collection only when no client handler owns it.
Removing an idle backend during checkout transfers exclusive ownership to exactly one handler.

## Pool configuration

The `-max-backends` command-line option sets the maximum number of established and currently connecting PostgreSQL backends.
Its default value is `10`.
The server rejects zero and negative values during configuration validation.

```sh
PGOBOUNCER_BACKEND_PASSWORD=pgobouncer \
  go run ./cmd/pgobouncer -max-backends 4
```

The limit applies to PostgreSQL backend connections rather than client connections.
More clients may connect, but a client cannot complete startup until it acquires a backend in this session-pooling milestone.

Milestone 6 will add a bounded FIFO waiting queue and acquisition timeouts.
The current pool uses a simple change-notification channel so waiting handlers sleep without polling until a backend is returned, discarded, or newly available.

## Lazy creation

The pool starts empty and does not connect to PostgreSQL during server construction.
A checkout follows this order:

1. Return an idle backend after it passes validation.
2. Reserve a connection slot and create a backend if the configured limit has not been reached.
3. Wait for a pool state change if every slot is already occupied.
4. Stop waiting if the server context is cancelled or the pool closes.

Reserving a slot before connecting prevents concurrent handlers from all observing free capacity and exceeding the configured maximum.
The reservation is removed whether the connection attempt succeeds or fails.

New backends use the Milestone 3 startup path, including configured credentials, PostgreSQL authentication, synchronization, and socket handoff from `pgconn`.

## Exclusive ownership

An `establishedBackend` is represented by a pointer while it is managed by the pool.
The pool tracks every live pointer in an `all` set and tracks currently available pointers in an `idle` slice.

```text
all backends = idle backends + checked-out backends
live and connecting backends <= configured maximum
```

The pool mutex protects these collections and the connection-slot reservation count.
Network operations occur after releasing the mutex so a slow PostgreSQL connection or health check does not block unrelated pool bookkeeping.

The pool does not lend one backend to two clients at the same time.
A checked-out backend becomes available again only through an explicit release operation.

## Deciding whether a session is reusable

Backend reuse must be conservative because a client can disconnect at any protocol point.
The relay returns a backend only when all of the following conditions are true:

- The client sent a valid PostgreSQL `Terminate` message.
- Every forwarded frontend protocol cycle reached a matching backend `ReadyForQuery` message.
- The last `ReadyForQuery` transaction status was `I`, meaning idle.
- Neither relay direction reported an unexpected connection or framing failure.

The frontend `Terminate` message is consumed by pGObouncer rather than forwarded to PostgreSQL.
Forwarding it would make PostgreSQL close the backend and defeat pooling.

The relay tracks frontend message sequence numbers and the cycle boundaries created by Simple Query and Sync messages.
Each backend `ReadyForQuery` completes one recorded boundary.
This prevents a pipelined query from being mistaken for completed work merely because an earlier query already reported `ReadyForQuery`.

An ordinary TCP disconnect is not treated as a clean session end.
The proxy cannot know whether that disconnect abandoned unprocessed work, a partial extended-protocol exchange, or a transaction.
Its backend is therefore closed and removed from the pool.

## Validation and session reset

An idle socket may have become unusable while it waited in the pool.
The pool validates every reused backend before handing it to another client.

The validation sends `DISCARD ALL` through PostgreSQL's Simple Query protocol and reads messages until `ReadyForQuery`.
The backend is reusable only if the command succeeds and PostgreSQL reports idle transaction status.
The operation uses the configured dial timeout as a network deadline so an unresponsive socket cannot block checkout indefinitely.

`DISCARD ALL` also resets session-level state such as changed runtime parameters and prepared statements.
This prevents basic state from one client session leaking into the next client session.

If writing, reading, resetting, or validating fails, the pool closes and removes that backend.
The same checkout then creates or waits for a replacement while respecting the maximum connection count.

## Client startup with a pooled backend

The client-facing startup flow remains controlled by pGObouncer.
Only the source of the backend changes from a direct connection call to a pool checkout.

```text
Client                    pGObouncer pool                 PostgreSQL
  |                              |                            |
  | StartupMessage               |                            |
  |----------------------------->|                            |
  |                              | checkout                   |
  |                              |---- idle backend?           |
  |                              |---- or connect ----------->|
  |                              |                            |
  | AuthenticationOk             |                            |
  | ParameterStatus              |                            |
  | BackendKeyData placeholder   |                            |
  | ReadyForQuery                |                            |
  |<-----------------------------|                            |
  |                                                           |
  |<================ session relay over owned backend ========>|
  |                                                           |
  | Terminate                    |                            |
  |----------------------------->| return or discard           |
```

Backend parameter statuses retained during the original PostgreSQL startup are used to complete each client startup.
The client receives startup success only after a backend has been exclusively acquired and is known to be idle.

## Cancellation behavior

Reusing a backend makes its real PostgreSQL process ID and secret unsafe to expose to a client.
A stale cancellation key from an earlier client could otherwise target work performed later by another client on the same backend.

This milestone sends a zero-valued `BackendKeyData` placeholder instead of the backend's real credentials.
Cancellation requests can still be recognized and forwarded, but ordinary clients cannot cancel queries successfully with the placeholder.
Milestone 7 will create client-facing cancellation keys and safely map them to the backend currently owned by that client.

## Shutdown

Pool shutdown marks the pool closed, wakes every waiting checkout, and closes every tracked backend connection.
This includes both idle backends and backends currently checked out by client handlers.

Closing checked-out sockets unblocks relay reads and writes so the server can wait for all client handlers to finish.
A connection attempt that finishes after shutdown closes its new socket instead of adding it to the pool.
Calling pool shutdown more than once is safe.

## Project structure

```text
cmd/pgobouncer/main.go
internal/protocol/frame.go
internal/proxy/server.go
internal/proxy/startup.go
internal/proxy/pool.go
internal/proxy/relay.go
```

### `internal/proxy/pool.go`

This file owns capacity accounting, lazy connection creation, waiting, checkout, release, discard, backend validation, and shutdown.

### `internal/proxy/relay.go`

This file now distinguishes a clean PostgreSQL session termination from an uncertain TCP disconnect.
It tracks completed protocol cycles and returns a Boolean decision that tells the handler whether the backend is safe to release.

### `internal/proxy/startup.go`

This file acquires an established backend from the pool and ensures every exit path either releases or discards it.
It also hides real backend cancellation credentials from pooled clients.

### `internal/protocol/frame.go`

This file exposes the transaction status carried by a correctly framed `ReadyForQuery` message without exposing message payloads to logging.

## Tests

Run the normal verification with:

```sh
go test ./...
go test -race ./...
go vet ./...
```

The focused unit tests verify:

- Connections are created lazily and reused.
- A checked-out backend cannot be acquired concurrently by another client.
- The configured maximum is never exceeded while another checkout waits.
- A reused backend completes its validation and reset exchange.
- A broken idle backend is discarded and replaced.
- Shutdown closes idle and checked-out backends.
- Pipelined and incomplete protocol cycles remain marked uncertain.
- Invalid maximum-backend configuration is rejected.

Run the real PostgreSQL integration tests with:

```sh
docker start pgobouncer-postgres
go test -tags=integration -race ./...
docker stop pgobouncer-postgres
```

The integration tests prove that sequential clients reuse the same PostgreSQL backend process.
They also prove that `DISCARD ALL` clears a session setting before the backend is assigned to the next client.
The existing concurrent simple-query and extended-query coverage continues to run with fewer allowed backends than clients.

## Current invariants

- The number of live and connecting backends never exceeds `MaxBackends`.
- Each checked-out backend has exactly one owning client handler.
- Only cleanly terminated, idle, and protocol-certain backends enter the idle collection.
- Every reused backend passes a bounded reset and health check before checkout completes.
- Any backend whose state is uncertain is closed rather than reused.
- Pool shutdown closes idle, checked-out, and late-arriving backend connections.
- Real PostgreSQL cancellation credentials are not exposed to pooled clients.

## Current limitations

- Backend ownership lasts for the entire client session.
- A client waiting for pool capacity has no dedicated acquisition timeout yet.
- The waiting mechanism is not a bounded FIFO queue yet.
- Client cancellation is intentionally nonfunctional until safe identity translation is added.
- Client trust authentication remains restricted to loopback listeners.
- Only one configured backend database and identity are supported.
- Backend TLS remains disabled.

Milestone 5 will introduce transaction pooling by releasing a backend after each completed idle protocol cycle instead of waiting for the client session to end.

## References

- [PostgreSQL 17 protocol message flow](https://www.postgresql.org/docs/17/protocol-flow.html)
- [PostgreSQL 17 frontend and backend message formats](https://www.postgresql.org/docs/17/protocol-message-formats.html)
- [PostgreSQL 17 DISCARD command](https://www.postgresql.org/docs/17/sql-discard.html)
