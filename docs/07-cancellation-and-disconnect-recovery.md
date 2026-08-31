# Milestone 7: Cancellation and Disconnect Recovery

## What this milestone adds

Milestone 7 makes PostgreSQL's out-of-band cancellation protocol safe when backend connections move between clients.
It also makes the disconnect policy explicit for clients that abandon active or failed transactions.

The central rule is:

```text
a client cancellation identity targets only the backend that client owns now
```

A cancellation identity cannot expose a reusable backend's real process ID or secret.
A stale identity cannot follow that backend into work performed for another client.

## Why backend cancellation keys cannot be forwarded

PostgreSQL sends `BackendKeyData` during startup.
It contains a process ID and a four-byte secret that a client later presents in a separate cancellation connection.

Direct PostgreSQL sessions can safely expose those values because the backend belongs to one client for the complete connection.
Transaction pooling changes that ownership relationship.

```text
backend 1 serves client A transaction
backend 1 becomes idle
backend 1 serves client B transaction
```

If client A retained backend 1's real key, it could send a late cancellation request while client B owns backend 1.
That request could cancel client B's query.

Milestone 4 temporarily sent a zero-valued placeholder to prevent this vulnerability.
Milestone 7 replaces the placeholder with a functional proxy identity.

## Client-facing cancellation identities

Each admitted normal client receives a new random cancellation identity when its startup is validated.
The identity contains:

```text
proxy process ID:  random nonzero uint32
proxy secret:      random four-byte value
```

The process ID is unique among currently registered client sessions.
The combined process ID and secret provide 64 bits of random key material before the nonzero process-ID restriction.

The identity is stored in a server-owned cancellation registry and sent to the client in `BackendKeyData`.
Real backend process IDs and secrets remain inside pGObouncer.

```text
Client startup response
    AuthenticationOk
    ParameterStatus messages
    BackendKeyData with proxy identity
    ReadyForQuery I
```

The registry entry exists for the client connection lifetime.
It is removed when startup fails, the client disconnects, the client sends `Terminate`, or server shutdown ends the handler.

## Cancellation request packet support

The protocol package can now decode the process ID and secret from an exact sixteen-byte cancellation request.
It can also construct a new cancellation request from a process ID and four-byte secret.

These operations copy secret bytes instead of retaining caller-owned slices.
Malformed packet kinds and incorrectly sized secrets return explicit errors.

The proxy uses the decoder for the client-facing packet and the constructor for the backend-facing packet.

## Identity translation

A cancellation request arrives on a new short-lived TCP connection rather than the client's ordinary query connection.
pGObouncer performs these steps:

1. Frame and classify the startup packet as a cancellation request.
2. Decode the proxy process ID and proxy secret.
3. Look up the client session by proxy process ID.
4. Compare the supplied secret with the registered secret.
5. Check whether that client currently owns a backend.
6. Construct a new packet with the current backend process ID and backend secret.
7. Open a separate TCP connection to PostgreSQL and send the translated packet.
8. Close the short-lived cancellation connection without waiting for a response.

PostgreSQL cancellation intentionally has no success response.
A successful packet write means only that the request was delivered, not that PostgreSQL found an active matching query in time.

Unknown process IDs, incorrect secrets, idle clients, and stale identities are ignored without revealing whether a registry entry exists.

## Current-backend mapping

Each `clientSession` has a mutex-protected pointer to its currently owned `establishedBackend`.
The transaction relay sets this pointer immediately after backend acquisition and before forwarding protocol work.

```text
client has no backend
       |
       | pool checkout
       v
session.assignBackend
       |
       | forward query messages
       v
backend executes work
```

The mapping remains present through idle, active, and failed transaction states while the backend is owned.
It is cleared immediately before the backend is released or discarded.

An idle connected client therefore retains its proxy cancellation identity but maps to no backend.
Sending its cancellation key during another client's work has no effect.

## Race-safe cancellation delivery

Query completion can race with a cancellation connection.
The dangerous sequence would be copying a backend key, releasing that backend, assigning it to another client, and only then sending the old cancellation.

pGObouncer prevents this by holding the client-session mutex through cancellation delivery.
The relay must acquire the same mutex before clearing the backend mapping and returning the backend to the pool.

```text
cancellation goroutine          transaction relay
        |                              |
        | lock session                 |
        | copy current backend key     |
        | dial PostgreSQL              |
        | write cancel packet          |
        | unlock session               |
        |                              | lock session
        |                              | clear backend
        |                              | release backend
```

If query completion clears the mapping first, a later cancellation sees no backend and is ignored.
If cancellation locks first, backend release waits until the translated packet has been written.

Both orders are safe because the target backend cannot acquire a new owner between key selection and packet delivery.

## Stale cancellation keys

Registry lookup requires both the process ID and secret associated with a live client session.
Unregistering a session removes its process ID from the registry and marks the session closed.

A cancellation goroutine that obtained the session pointer just before unregistering still checks the session's closed state and current backend while holding the session mutex.
A closed session cannot acquire another backend.

Even if a random process ID is eventually reused by a later session, its independently generated secret must also match before cancellation can proceed.

Unit tests explicitly assign one backend to a later client and prove that the earlier client's stale packet does not reach it.

## Backend ownership changes

The transaction relay now coordinates pool operations with the cancellation mapping.

Backend acquisition follows this order:

```text
pool acquire
session assign
start backend reader
forward frontend work
```

Safe idle release follows this order:

```text
receive protocol-certain ReadyForQuery I
stop backend reader
clear session mapping
pool release
```

Failure cleanup follows this order:

```text
clear session mapping
pool discard and close backend
stop backend reader
```

The mapping is never left pointing at a backend after that backend becomes available to the pool.

## Disconnect during a transaction

A client can disappear without sending `ROLLBACK`, `COMMIT`, or `Terminate`.
The backend may then contain an active transaction, a failed transaction, unread results, or partially received extended-protocol work.

pGObouncer does not attempt to infer a safe rollback exchange after the client socket has vanished.
It chooses the conservative disposal policy allowed by the roadmap.

```text
client disconnects while backend owned
        |
        v
clear cancellation mapping
        |
        v
close and remove backend
        |
        v
create a fresh backend for later work
```

Closing the PostgreSQL connection causes PostgreSQL to abort its transaction and release server-side resources.
The abandoned socket never enters the idle pool.

An integration test records the abandoned PostgreSQL process ID, abruptly closes the client socket inside a transaction, and proves the replacement client receives a different backend process.

## Failed transactions

The Milestone 5 `ReadyForQuery` policy remains unchanged.
Status `E` retains the backend and its cancellation mapping until the client rolls back, disconnects, or the backend fails.

A cancellation may interrupt the statement that caused or followed the failure, but it does not make an `E` backend idle.
Only PostgreSQL's later `ReadyForQuery I` permits normal release.

If the client disconnects first, the backend is discarded.

## Cancellation at the client limit

A cancellation request requires an additional short-lived TCP connection.
If every normal client slot were already occupied, applying `MaxClients` to that extra connection would make cancellation unavailable under load.

The server therefore separates bounded socket admission from normal client admission.
It permits at most `MaxClients + 1` accepted sockets and reserves the extra bounded position for out-of-band startup classification.

Normal startup packets must still acquire one of exactly `MaxClients` normal client slots.
Cancellation packets bypass normal client admission and use the short-lived extra position.

```text
MaxClients normal sessions: full
one cancellation connection: admitted and translated
another ordinary session: rejected with 53300
```

The extra position remains bounded and does not allow an additional normal session to remain connected.
An integration test sets `MaxClients` to one and proves that the sole connected client can still cancel its query.

## Cross-client isolation

The real PostgreSQL integration test runs long queries for two clients on two different backends.
It waits until both queries appear active in `pg_stat_activity` and then sends one client's proxy cancellation key.

The target query returns SQLSTATE `57014` from PostgreSQL.
The other client's query completes normally.
The canceled client then successfully runs another query, proving that its protocol session recovered at `ReadyForQuery I`.

This test verifies identity translation, current-backend mapping, separate cancellation delivery, and post-cancellation transaction cleanup together.

## Project structure

```text
internal/protocol/frame.go
internal/proxy/cancellation.go
internal/proxy/server.go
internal/proxy/startup.go
internal/proxy/relay.go
```

### `internal/protocol/frame.go`

This file decodes and constructs exact PostgreSQL cancellation request packets.

### `internal/proxy/cancellation.go`

This file owns random client cancellation identities, registry lookup, constant-time secret comparison, backend mapping synchronization, and translated packet delivery.

### `internal/proxy/server.go`

This file separates bounded socket admission from normal client admission so cancellation remains possible at the configured client limit.

### `internal/proxy/startup.go`

This file registers client sessions, sends proxy `BackendKeyData`, unregisters sessions on every exit path, and routes cancellation startup packets to the registry.

### `internal/proxy/relay.go`

This file assigns and clears the session's current backend around every pool ownership period.
Its existing failure paths dispose of abandoned transactional backends after disconnects.

## Tests

Run the normal verification with:

```sh
go test ./...
go test -race ./...
go vet ./...
```

The focused tests verify:

- Cancellation packets encode and decode process IDs and copied four-byte secrets.
- Client startup receives a nonzero proxy cancellation identity.
- A valid proxy identity maps to only the current backend.
- Incorrect secrets and unknown process IDs are ignored.
- A stale identity cannot target a backend assigned to a later session.
- An idle session identity targets no backend.
- Cancellation delivery blocks backend clearing until packet forwarding completes.
- A closed client session cannot acquire another backend.
- Backend packet forwarding uses translated PostgreSQL credentials rather than client credentials.

Run the real PostgreSQL integration tests with:

```sh
docker start pgobouncer-postgres
go test -tags=integration -race ./...
docker stop pgobouncer-postgres
```

The integration tests prove:

- A client can cancel its active `pg_sleep` query through pGObouncer.
- Cancellation produces PostgreSQL SQLSTATE `57014` for only the target query.
- A concurrent query owned by another client is not cancelled.
- The canceled client remains usable after PostgreSQL returns to idle.
- Cancellation works when all normal client slots are occupied.
- An abrupt disconnect inside a transaction discards the PostgreSQL backend process.
- Existing transaction pooling, queueing, timeout, and reset behavior remains intact.

## Current invariants

- Clients never receive real backend process IDs or cancellation secrets.
- A proxy cancellation identity belongs to one live client session.
- A client maps to at most one currently owned backend.
- Cancellation secret comparison does not branch on secret-byte equality.
- Backend release cannot pass cancellation delivery for that backend.
- Clearing a mapping happens before pool release or disposal.
- Unknown, incorrect, idle, and stale cancellation identities target no backend.
- A disconnected client never returns an abandoned transaction to the idle pool.
- Normal client admission remains bounded while one out-of-band connection can carry cancellation.

## Current limitations

- Only one additional out-of-band socket is reserved, so simultaneous cancellation bursts may still receive connection-limit errors.
- Cancellation delivery uses the configured unencrypted backend TCP path.
- PostgreSQL cancellation is inherently best effort and has no success acknowledgement.
- A disconnected transactional backend is discarded rather than explicitly rolled back and reused.
- Named prepared statements and named portals remain unsupported in transaction mode.
- Client authentication remains loopback-restricted trust mode.

Milestone 8 will replace client trust authentication with SCRAM-SHA-256 and secure verifier storage.

## References

- [PostgreSQL 17 cancellation request flow](https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-FLOW-CANCELING-REQUESTS)
- [PostgreSQL 17 BackendKeyData message](https://www.postgresql.org/docs/17/protocol-message-formats.html#PROTOCOL-MESSAGE-FORMATS-BACKENDKEYDATA)
- [PostgreSQL 17 cancellation request message](https://www.postgresql.org/docs/17/protocol-message-formats.html#PROTOCOL-MESSAGE-FORMATS-CANCELREQUEST)
