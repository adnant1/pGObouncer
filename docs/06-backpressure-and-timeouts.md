# Milestone 6: Backpressure and Timeouts

## What this milestone adds

Milestone 6 makes overload behavior bounded, ordered, observable, and time limited.
pGObouncer now controls how many clients may remain connected, how many clients may wait for a backend, and how long each backend acquisition may take.

```text
connected clients
       |
       | MaxClients
       v
transaction relay
       |
       | backend unavailable
       v
bounded FIFO wait queue
       |
       | MaxPoolWaiters and PoolAcquireTimeout
       v
bounded backend pool
```

Without these limits, transaction pooling could protect PostgreSQL's connection count while still allowing unbounded memory use inside the proxy.
Backpressure makes the proxy reject excess work predictably instead of accepting more state than it can safely hold.

## Configuration

The command now accepts three overload controls in addition to `-max-backends`:

```text
-max-clients           maximum admitted client connections
-max-pool-waiters      maximum clients queued for a backend
-pool-acquire-timeout  maximum duration of one backend acquisition
```

The defaults are:

```text
max clients:           100
max backends:          10
max pool waiters:      100
pool acquire timeout:  30s
```

An example with intentionally small development limits is:

```sh
PGOBOUNCER_BACKEND_PASSWORD=pgobouncer \
  go run ./cmd/pgobouncer \
  -max-clients 20 \
  -max-backends 4 \
  -max-pool-waiters 8 \
  -pool-acquire-timeout 2s
```

Every limit and timeout must be greater than zero.
Invalid values are rejected before the listener starts.

## Client connection limit

The server uses a fixed-capacity channel as its client admission counter.
Accepting a socket succeeds at the operating-system level before pGObouncer decides whether a client slot is available.

If a slot is available, the handler owns that slot until its client connection closes.
If every slot is occupied, pGObouncer sends a PostgreSQL fatal error and closes the new socket without starting a handler.

The rejected connection receives SQLSTATE `53300`, which PostgreSQL defines as `too_many_connections`.

```text
client 1 ---- admitted ---- handler 1
client 2 ---- admitted ---- handler 2
client 3 ---- 53300 ------> closed
```

The rejection write has a deadline and occurs directly in the accept loop.
This prevents a stream of rejected sockets from creating an unbounded number of rejection goroutines.

## Bounded FIFO backend queue

When no idle backend and no connection slot are available, acquisition creates a waiter and appends it to the end of a slice.
Released backends and newly available connection slots are assigned from the front of that slice.

```text
front                                              back
waiter A -> waiter B -> waiter C -> remaining capacity
   |
   +---- receives the next available backend
```

The queue is FIFO because only `dispatchLocked` removes waiters for assignment, and it always removes index zero.
New arrivals cannot bypass existing waiters even if they race with a backend release.

The same pool mutex protects backend capacity, idle ownership, connection reservations, and the waiter order.
Network connection and health-check operations still occur without holding that mutex.

## Queue capacity

`MaxPoolWaiters` bounds the number of acquisitions sleeping for backend capacity.
It does not count clients that already own a backend or clients that have not submitted protocol work.

When the queue is full, a new acquisition fails immediately instead of allocating another waiter.
The client receives SQLSTATE `53300` with a message explaining that the backend wait queue is full.

```text
backend owner:       1
allowed waiters:     2
queued clients:      A, B
new client C:        immediate 53300
```

An immediate rejection leaves the existing FIFO order unchanged.

## Acquisition timeout

Every startup metadata checkout and transaction checkout receives its own timeout context.
The timeout covers waiting, backend connection creation, and reuse validation.

If the timeout expires while a waiter is still queued, the pool removes that exact waiter while holding the pool mutex.
The removed waiter cannot receive a backend from a later release.

The client receives SQLSTATE `57014`, which PostgreSQL defines as `query_canceled`, with a message explaining that backend acquisition timed out.

The timeout is not a query execution timeout.
Once a client owns a backend and PostgreSQL is executing its work, the transaction lifecycle rules from Milestone 5 apply.

## Cancellation races

Cancellation can race with a backend release after the waiter has been removed from the FIFO slice for assignment.
The pool handles both possible orders explicitly.

If cancellation removes a still-queued waiter, acquisition returns the context error immediately.
If assignment won first, the cancelled acquisition receives and reclaims the assigned resource before returning.

Reclaiming an idle backend releases it to the next waiter.
Reclaiming a reserved connection slot decrements the connecting count and dispatches the next eligible waiter.

This ensures a timed-out or cancelled waiter cannot silently consume future backend capacity.

## Detecting a disconnected waiting client

Startup and the transaction relay continue reading a bounded amount of frontend protocol traffic while backend acquisition waits.
This lets it observe EOF or a valid `Terminate` message and cancel the queued acquisition immediately.

Extended-query clients commonly send Parse, Bind, Describe, Execute, and Sync without waiting between every frame.
The relay temporarily retains these frames so they can be forwarded in order after acquisition succeeds.

The temporary buffer is bounded by both message count and aggregate framed bytes.
It stores at most 64 messages and stops requesting more input after their combined size reaches the configured maximum message size.
Because the final accepted frame can itself be as large as that limit, the aggregate remains below twice the configured maximum.
TCP backpressure then prevents an actively streaming waiter from causing unbounded proxy memory growth.

If the client disconnects before hitting that bound, the relay cancels acquisition and the pool removes or reclaims its waiter.
If buffered work already reached the bound, the configured acquisition timeout still guarantees eventual removal.
Protocol traffic sent before startup completes is rejected because a conforming PostgreSQL client must wait for the startup response.

## Pool dispatch

Pool dispatch runs after every event that can make capacity available:

- A checked-out backend is released.
- A broken backend is discarded.
- A backend connection attempt finishes.
- A cancelled assignment reservation is reclaimed.

Dispatch repeatedly assigns available resources to the front waiter until either the queue is empty or backend capacity is exhausted.

An idle backend is assigned before a new connection is created.
New connections remain lazy and the sum of established plus connecting backends never exceeds `MaxBackends`.

## PostgreSQL-compatible errors

Overload failures are sent as PostgreSQL `ErrorResponse` messages so normal drivers expose SQLSTATE values.

```text
53300  client connection limit reached
53300  backend wait queue full
57014  backend acquisition timed out
08006  backend connection failed for another reason
```

These errors are fatal to the affected client connection because its current protocol operation could not be assigned safely.
Other clients and backend owners continue unaffected.

## Metrics snapshots

`Server.Stats()` returns a race-safe point-in-time snapshot.
It does not perform network operations and holds the pool mutex only while copying counters.

`ServerStats` reports:

```text
ActiveClients
Pool
```

`PoolStats` reports:

```text
ActiveBackends  checked-out established backends
IdleBackends    established backends available in the pool
Connecting      connection slots currently establishing PostgreSQL sessions
WaitingClients  acquisitions currently in the FIFO queue
TotalBackends   established plus connecting backends
WaitCount       cumulative number of acquisitions that entered the queue
TotalWaitTime   cumulative duration spent by completed or cancelled waiters
```

Average wait duration can be calculated as `TotalWaitTime / WaitCount` when `WaitCount` is nonzero.
The counters are process-lifetime values and reset when a new server is constructed.

This milestone exposes an in-process snapshot rather than adding an HTTP metrics server.
An external metrics endpoint can translate the snapshot later without coupling pool correctness to a particular monitoring system.

## End-to-end overload flow

```text
Client sends protocol work
        |
        v
Is a backend immediately available?
        |
        +-- yes --> checkout and execute
        |
        +-- no --> Is the FIFO queue full?
                     |
                     +-- yes --> ErrorResponse 53300
                     |
                     +-- no --> enqueue waiter
                                  |
                                  +-- backend arrives --> execute
                                  |
                                  +-- client closes --> remove waiter
                                  |
                                  +-- timeout -------> ErrorResponse 57014
```

No waiting path busy loops.
Every wait ends through assignment, cancellation, timeout, queue shutdown, or backend connection failure.

## Shutdown

Pool shutdown sends a pool-closed result to every queued waiter and records each completed wait duration.
It then closes all established backends as in Milestone 4.

The server context cancels in-progress acquisition contexts and closes admitted client sockets.
The server waits for admitted handlers to return before `Serve` finishes.

Rejected clients never own admission slots and therefore cannot delay shutdown.

## Project structure

```text
cmd/pgobouncer/main.go
internal/proxy/server.go
internal/proxy/pool.go
internal/proxy/relay.go
internal/proxy/startup.go
```

### `cmd/pgobouncer/main.go`

This file defines the client limit, queue limit, and acquisition timeout command-line options.

### `internal/proxy/server.go`

This file validates overload configuration, enforces client admission, creates acquisition deadlines, and exposes server statistics.

### `internal/proxy/pool.go`

This file owns the FIFO queue, waiter cancellation, assignment reclamation, capacity dispatch, and pool metrics.

### `internal/proxy/relay.go`

This file monitors bounded client traffic while acquisition waits so disconnected clients can leave the queue promptly.
It also maps pool overload errors to PostgreSQL SQLSTATE responses.

### `internal/proxy/startup.go`

This file defines the SQLSTATE constants and applies the same bounded acquisition path to startup metadata checkouts.

## Tests

Run the normal verification with:

```sh
go test ./...
go test -race ./...
go vet ./...
```

The focused tests verify:

- Waiters receive released backends in FIFO order.
- A second waiter is rejected when a one-entry queue is full.
- Context cancellation removes a queued waiter.
- Capacity remains usable after cancellation.
- Active, idle, waiting, count, and duration metrics change consistently.
- A second client receives SQLSTATE `53300` when `MaxClients` is one.
- Invalid client, waiter, and acquisition-timeout settings are rejected.

Run the real PostgreSQL integration tests with:

```sh
docker start pgobouncer-postgres
go test -tags=integration -race ./...
docker stop pgobouncer-postgres
```

The integration tests prove:

- Queue overflow returns SQLSTATE `53300` while another transaction owns the only backend.
- A queued acquisition returns SQLSTATE `57014` after its configured timeout.
- Queue metrics report the wait and return to zero after timeout.
- Closing a waiting client removes it before the acquisition timeout expires.
- Closing a client waiting for its startup metadata backend also removes it immediately.
- Capacity is usable after the owner rolls back and the stale waiter is gone.
- All transaction-pooling behavior from Milestone 5 remains valid under the new limits.

## Current invariants

- Admitted client handlers never exceed `MaxClients`.
- Established plus connecting backends never exceed `MaxBackends`.
- Queued acquisitions never exceed `MaxPoolWaiters`.
- Waiters are assigned resources in arrival order.
- No waiter remains queued after its context cancellation is processed.
- A cancellation and assignment race always reclaims the assigned resource.
- Waiting uses notifications and contexts without polling.
- Pending frontend traffic retained during acquisition is bounded.
- Metrics are read and updated under race-safe synchronization.

## Current limitations

- Metrics are available through the Go API rather than an HTTP or Prometheus endpoint.
- Query execution has no separate timeout after backend acquisition.
- A client that fills the bounded pending-message buffer may remain queued until acquisition timeout even if it disconnects afterward.
- Cancellation keys remain placeholders until Milestone 7.
- Named prepared statements and named portals remain unsupported in transaction mode.
- Client authentication remains loopback-restricted trust mode.

Milestone 7 will add cancellation identity translation and race-safe cleanup when query cancellation, completion, and disconnect occur together.

## References

- [PostgreSQL error codes](https://www.postgresql.org/docs/17/errcodes-appendix.html)
- [PostgreSQL protocol ErrorResponse message](https://www.postgresql.org/docs/17/protocol-message-formats.html#PROTOCOL-MESSAGE-FORMATS-ERRORRESPONSE)
- [PostgreSQL protocol flow](https://www.postgresql.org/docs/17/protocol-flow.html)
