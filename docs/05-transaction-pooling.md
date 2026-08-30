# Milestone 5: Transaction Pooling

## What this milestone adds

Milestone 5 changes backend ownership from a complete client session to a PostgreSQL transaction or autocommit protocol cycle.
A connected client no longer occupies a PostgreSQL backend while it is idle.

```text
client A query       checkout backend 1       ReadyForQuery I       release
client A idle
client B query       checkout backend 1       ReadyForQuery I       release
```

This allows more connected clients than backend connections to complete work.
The client TCP sessions remain open while a small bounded set of PostgreSQL sessions moves between them.

## The ownership boundary

PostgreSQL reports transaction state in the final byte of every `ReadyForQuery` message.
pGObouncer uses that protocol field as the source of truth instead of attempting to classify SQL text.

The possible status bytes are:

```text
I  idle, with no active transaction
T  inside a transaction
E  inside a failed transaction
```

An idle `I` status permits release only when every frontend protocol cycle already forwarded to that backend has completed.
A `T` status retains the backend because later statements must execute in the same transaction.
An `E` status also retains the backend because PostgreSQL requires that same failed transaction to receive its rollback.

```text
BEGIN       -> ReadyForQuery T -> keep backend
SELECT      -> ReadyForQuery T -> keep backend
bad query   -> ReadyForQuery E -> keep backend
ROLLBACK    -> ReadyForQuery I -> release backend
```

## Client startup no longer owns a session backend

Client startup still needs real backend metadata such as server version, encoding, and time zone.
The startup path therefore checks out a backend, sends the synthetic client startup response, and immediately returns that backend to the pool.

The client then enters its normal message loop without an assigned backend.
This means clients can all finish connecting even when the number of connected clients exceeds `MaxBackends`.

```text
client startup
    |
    | temporary metadata checkout
    v
client connected with no backend
    |
    | first protocol work
    v
transaction checkout
```

The startup checkout remains exclusive and uses the same pool limits as transaction checkouts.

## Acquiring a backend

The first non-`Terminate` frontend message received while a client has no backend starts a checkout.
That message is held until the checkout succeeds and is then forwarded to the acquired backend.

The client reader accepts only one requested frame at a time.
This naturally applies backpressure while a handler waits for pool capacity and prevents unbounded buffering of client messages.

Once a backend is owned, frontend and backend frames can progress independently.
The same backend remains assigned until a safe idle boundary is observed.

## Releasing an autocommit query

A Simple Query message starts one protocol cycle whose completion is marked by `ReadyForQuery`.
For an autocommit query, PostgreSQL reports status `I` after its result messages.

```text
Client                         pGObouncer                         PostgreSQL
  |                                |                                  |
  | Query                          |                                  |
  |------------------------------->| checkout backend                 |
  |                                |--------------------------------->|
  |                                |<------------- result messages ----|
  |<-------------------------------|                                  |
  |                                |<------ ReadyForQuery I ------------|
  |<------ ReadyForQuery I --------| release backend                   |
  |                                |                                  |
  | remains connected, no backend  |                                  |
```

The backend response is written to the client before the backend is released.
The client therefore observes a normal PostgreSQL protocol cycle even though ownership changes immediately afterward.

## Retaining explicit and failed transactions

An explicit `BEGIN` finishes its first protocol cycle with status `T`.
pGObouncer records the status but does not release the backend.

Every following message from that client continues to use the same socket.
The socket remains owned through successful statements, errors, and the failed `E` state.

Only a later `COMMIT` or `ROLLBACK` that produces an idle `ReadyForQuery` can make the backend eligible for release.
If the client disconnects before that point, the backend is discarded rather than returned with an abandoned transaction.

## Simple and extended query protocols

Simple Query uses `Q` as both the work message and its protocol-cycle boundary.
Extended Query may contain Parse, Bind, Describe, Execute, Flush, and other frames before a Sync message.
Sync is the extended protocol boundary that eventually produces `ReadyForQuery`.

The relay assigns a sequence number to every forwarded frontend message.
It records the sequence numbers of Simple Query and Sync messages in order.
Each received `ReadyForQuery` completes one recorded boundary.

The backend is protocol-certain only when the latest forwarded sequence has been covered by the latest completed boundary.
This prevents the first response in a pipelined sequence from releasing a backend that already contains a second query.

```text
forward Q1     boundary 1
forward Q2     boundary 2
receive Z1 I   Q2 is still pending, so retain
receive Z2 I   all forwarded work is complete, so release
```

Unnamed extended-query messages are supported.
This includes the Parse, Bind, Execute, and Sync sequence used by clients that do not cache server-side prepared statements.

## Request-driven socket readers

A continuously reading backend goroutine could read beyond an idle `ReadyForQuery` after ownership should end.
That would allow the old handler and the next handler to compete for bytes from the same socket.

The relay avoids this by using a request-driven reader.
The reader performs exactly one framed socket read for each request from its owner and then waits.

When the owner receives a releasable `ReadyForQuery`, it does not request another read.
It stops the reader while the reader is between socket operations and then returns the backend to the pool.

The client uses the same reader shape so the relay can select between frontend and backend frames without accumulating an unbounded client-side queue.

## Session-bound feature policy

Transaction pooling cannot preserve state that a client expects to remain on one PostgreSQL session after an idle transaction boundary.
pGObouncer applies two explicit policies for the currently known cases.

First, every reused backend runs `DISCARD ALL` before checkout.
Session changes made through SQL, such as `SET`, prepared statements, and temporary session state, are therefore not preserved after an idle boundary and cannot leak to another client.
pGObouncer intentionally does not inspect SQL text because SQL parsing is not a reliable protocol state machine.

Second, protocol features that explicitly name server-side objects are rejected with SQLSTATE `0A000` and a fatal client error.
The rejected forms are:

- Named prepared statements in Parse, Bind, Describe, and Close messages.
- Named portals in Bind, Describe, Execute, and Close messages.
- The legacy Function Call protocol.

Unnamed extended-query objects are allowed because they can be created and consumed within the backend ownership period.
A client that wants extended protocol through transaction pooling must use an execution mode that does not cache named server-side statements across transactions.

The current integration client uses `pgx.QueryExecModeExec` for this reason.

## Backend reset before reuse

The Milestone 4 pool health check remains active at every checkout of an idle backend.
It sends `DISCARD ALL`, requires a successful idle `ReadyForQuery`, and applies the configured network deadline.

This reset occurs between owners rather than while the old owner still controls the socket.
A reset failure closes and removes the backend, after which checkout creates or waits for a replacement within the configured limit.

The reset policy provides isolation for supported stateless work.
It does not make session-dependent application behavior compatible with transaction pooling.

## Disconnects and uncertain state

If a client disconnects while it owns no backend, only the client connection is closed.
If it disconnects while it owns a backend, that backend is closed and discarded.

The active backend is also discarded when:

- A frontend or backend frame is malformed.
- A socket read or write fails.
- A client sends `Terminate` while a backend is still active.
- A session-bound protocol feature is rejected after acquisition.
- Server shutdown interrupts the relay.

This conservative rule avoids returning a socket whose unread responses or transaction state are uncertain.

## Cancellation behavior

The zero-valued cancellation placeholder introduced in Milestone 4 remains in place.
Real backend process IDs and secrets still cannot be exposed because backend ownership changes during a client connection.

Safe cancellation requires a client-facing key and a race-safe mapping to the backend currently assigned to that client.
That mapping is part of Milestone 7.

## Project structure

```text
internal/protocol/frame.go
internal/proxy/startup.go
internal/proxy/relay.go
internal/proxy/pool.go
```

### `internal/protocol/frame.go`

This file exposes a copied message body for decoding selected frontend protocol messages.
It continues to expose validated `ReadyForQuery` transaction status without making logging include payloads.

### `internal/proxy/startup.go`

This file now returns the startup metadata backend before entering normal client traffic.
It also provides the shared PostgreSQL fatal-error response used for unsupported runtime features.

### `internal/proxy/relay.go`

This file owns the transaction-pooling state machine, request-driven readers, transaction-status tracking, release decisions, and session-feature validation.

### `internal/proxy/pool.go`

The bounded pool API does not change substantially.
Its checkout and release operations now happen many times during one client connection rather than once for the whole session.

## Tests

Run the normal verification with:

```sh
go test ./...
go test -race ./...
go vet ./...
```

The focused tests verify:

- Protocol message bodies can be decoded without exposing mutable frame storage.
- Pipelined cycles are not considered certain until every boundary completes.
- Unnamed Parse, Bind, Describe, Execute, and Close messages are accepted.
- Named prepared statements and portals are rejected.
- Existing startup, framing, pool ownership, and shutdown behavior remains intact.

Run the real PostgreSQL integration tests with:

```sh
docker start pgobouncer-postgres
go test -tags=integration -race ./...
docker stop pgobouncer-postgres
```

The integration tests prove:

- More concurrently connected clients than backends can run simple and unnamed extended queries.
- Two idle clients share one PostgreSQL backend while both client connections remain open.
- An explicit transaction keeps the same backend while another client uses a different backend.
- A failed transaction prevents another client from acquiring its backend until rollback.
- Autocommit session state is reset before another client uses the backend.
- Named prepared statements receive SQLSTATE `0A000`.

## Current invariants

- A client with no active protocol work owns no backend.
- An active or failed transaction never changes backend.
- An autocommit cycle releases only after an idle and protocol-certain `ReadyForQuery`.
- Pipelined work already forwarded to a backend completes before that backend can be released.
- An uncertain, disconnected, or interrupted backend is discarded.
- Reused backends are reset and health checked before a new owner receives them.
- Named server-side protocol objects cannot cross transaction-pooling boundaries.

## Current limitations

- Pool waiters are not bounded or FIFO and do not have an acquisition timeout yet.
- Named prepared statements and named portals are unsupported.
- SQL-level session state is reset rather than preserved.
- Features such as `LISTEN`, session advisory locks, and temporary objects do not provide session semantics through transaction pooling.
- Query cancellation remains unavailable until proxy cancellation identities are implemented.
- Client authentication remains loopback-restricted trust mode.
- Only one configured backend database and identity are supported.

Milestone 6 will add bounded waiting, acquisition timeouts, client limits, and pool metrics so overload behavior becomes explicit and predictable.

## References

- [PostgreSQL 17 ReadyForQuery message](https://www.postgresql.org/docs/17/protocol-message-formats.html#PROTOCOL-MESSAGE-FORMATS-READYFORQUERY)
- [PostgreSQL 17 simple query flow](https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-FLOW-SIMPLE-QUERY)
- [PostgreSQL 17 extended query flow](https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-FLOW-EXT-QUERY)
- [PostgreSQL 17 DISCARD command](https://www.postgresql.org/docs/17/sql-discard.html)
