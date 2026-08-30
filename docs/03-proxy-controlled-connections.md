# Milestone 3: Proxy-Controlled Connections

## What this milestone adds

Milestone 3 separates the client-facing PostgreSQL session from the backend-facing PostgreSQL session.
pGObouncer no longer forwards the client's startup packet and authentication exchange directly to PostgreSQL.

Instead, pGObouncer acts as a PostgreSQL server toward the client and as a PostgreSQL client toward the backend.

```text
Application client
       |
       | client identity and startup
       v
   pGObouncer
       |
       | configured backend identity and startup
       v
   PostgreSQL
```

The client can request user `application-user`, while pGObouncer independently connects to PostgreSQL as the configured user `pgobouncer`.
This separation is necessary before one authenticated backend connection can eventually serve more than one client.

There is still one backend connection per client in this milestone.
Connection reuse begins in Milestone 4.

## Before and after this milestone

In Milestone 2, startup was transparent:

```text
Client StartupMessage --------------------> PostgreSQL
Client <---------- PostgreSQL authentication exchange
Client <---------- PostgreSQL startup metadata
```

The client and PostgreSQL were participants in one shared startup conversation.
pGObouncer only framed and forwarded their messages.

Milestone 3 creates two conversations:

```text
Client                         pGObouncer                       PostgreSQL
  |                                |                                 |
  | StartupMessage                 |                                 |
  |------------------------------->|                                 |
  |                                | configured StartupMessage       |
  |                                |-------------------------------->|
  |                                |<------ backend authentication -->|
  |                                |<------ startup metadata ----------|
  | AuthenticationOk              |                                 |
  | ParameterStatus messages      |                                 |
  | BackendKeyData                |                                 |
  | ReadyForQuery                 |                                 |
  |<-------------------------------|                                 |
  |                                |                                 |
  |<====================== normal framed relay =====================>|
```

pGObouncer does not report client startup success until its independent backend connection is authenticated, synchronized, and idle.

## Client-facing startup

### Encryption requests

The current client authentication mode is a local development trust mode.
pGObouncer does not terminate TLS or GSS encryption in this milestone, so it answers client SSL and GSS encryption requests with `N`.

The client can then send its ordinary unencrypted startup packet.
Common PostgreSQL clients using a preferred-but-not-required SSL mode perform this fallback automatically.

### Startup parameter parsing

The startup parser now validates the contents of a normal protocol 3.0 startup message.
It reads null-terminated name and value pairs and rejects:

- Unsupported protocol versions.
- Missing user parameters.
- Empty parameter names.
- Duplicate parameters.
- Unterminated names or values.
- Missing parameter-list termination.
- Data following the parameter-list terminator.

If no database parameter is present, PostgreSQL semantics default the requested database to the requested user.

The parsed result is represented by `protocol.Startup`:

```go
type Startup struct {
    ProtocolVersion uint32
    User            string
    Database        string
    Parameters      map[string]string
}
```

Only the single configured database is accepted by the current MVP.
A client requesting another database receives a PostgreSQL `ErrorResponse` with SQLSTATE `3D000`.

Additional startup parameters are parsed and retained for validation, but they are not applied to backend sessions yet.

### Local trust authentication

Trust authentication means pGObouncer accepts the client identity without asking for a password.
It sends `AuthenticationOk` after the independent backend connection is ready.

Trust authentication is intentionally restricted to a listener whose resolved TCP address is loopback.
Starting the server with `0.0.0.0`, `::`, or another non-loopback address fails before the accept loop begins.

This restriction matters because any local process can claim any client username in trust mode.
Trust mode must not be exposed to a network with untrusted clients.

Secure client SCRAM-SHA-256 authentication remains part of Milestone 8.

## Backend-facing startup

pGObouncer opens the backend connection with independently configured values:

```text
backend address
backend database
backend user
backend password
connection timeout
```

The client-supplied username and password are not used for this connection.

The backend startup is established with `pgconn`, the low-level PostgreSQL connection package already provided by the `pgx` dependency.
It performs the backend startup and authentication exchange, including the SCRAM-SHA-256 exchange required by the development PostgreSQL container.

After authentication, pGObouncer calls `SyncConn`.
This drains internal read buffers and stops background work before direct use of the socket.

pGObouncer then calls `Hijack` to take ownership of:

- The authenticated raw `net.Conn`.
- Backend parameter statuses.
- The backend process ID.
- The backend cancellation secret.
- The current transaction status.

`pgconn.Hijack` is specifically intended for software such as proxies and load balancers that use `pgconn` to establish a session and then take direct control of the connection.

The resulting value is represented as `establishedBackend`.
Only a fully authenticated and synchronized backend can be constructed as this type.

The backend must report transaction status `I`, meaning idle, before pGObouncer will use it.
An uncertain or non-idle backend is closed instead of being exposed to a client.

Backend TLS is disabled in this milestone to keep the deployment scope local and the raw connection lifecycle straightforward while pooling is introduced.

## Completing the client startup

Once the backend is established, pGObouncer constructs a new startup-success sequence for the client:

```text
AuthenticationOk
ParameterStatus, sorted by parameter name
BackendKeyData
ReadyForQuery with idle transaction status
```

The `ParameterStatus` values originate from the authenticated backend.
They tell the client about settings such as server version, encoding, date style, and time zone.

The backend process ID and cancellation secret are also forwarded.
This preserves direct cancellation behavior while every client still owns one backend connection.
Milestone 7 will replace these backend credentials with client-facing cancellation identities that remain safe when backends are reassigned.

After `ReadyForQuery`, the existing Milestone 2 framed relay begins.
Authentication frames are no longer part of that relay because both startup conversations have already finished.

## How state is represented

This milestone represents startup progress through concrete values rather than a collection of mutable Boolean flags.

```text
raw client connection
        |
        v
StartupPacket
        |
        | parsing and validation
        v
protocol.Startup

configured backend credentials
        |
        | connect, authenticate, synchronize, hijack
        v
establishedBackend
        |
        | synthesize client startup success
        v
normal framed relay
```

A raw socket cannot accidentally be treated as an established backend because the relay receives the connection only from `establishedBackend` after authentication succeeds.
This type-driven flow is simpler than maintaining state flags that every code path would need to update consistently.

## Startup failures

Startup failures are returned using PostgreSQL `ErrorResponse` messages so normal clients can understand them.

The current error mapping includes:

```text
08P01  invalid or unsupported client startup message
3D000  client requested an unconfigured database
08006  pGObouncer could not establish a backend connection
```

When PostgreSQL itself rejects the backend connection, pGObouncer preserves PostgreSQL's SQLSTATE and safe error message.
For example, an invalid backend password is returned to the client as SQLSTATE `28P01`.

The client never receives the configured backend password.
Protocol debug logs continue to exclude all startup and authentication payloads.

## Cancellation requests

A PostgreSQL cancellation request arrives on a new short-lived client connection instead of the normal query connection.

pGObouncer identifies the cancellation packet before attempting normal startup.
It opens a short-lived raw connection to PostgreSQL, forwards the packet, and closes the connection.

This works in Milestone 3 because the client received the real process ID and secret belonging to its dedicated backend.
It will not be sufficient once backend connections are shared, which is why cancellation identity translation remains a later milestone.

## Connection ownership

The connection ownership model remains one-to-one:

```text
handler A
  client connection A
  authenticated backend A

handler B
  client connection B
  authenticated backend B
```

The important change is that the handler owns two independently established PostgreSQL sessions instead of one transparently forwarded startup conversation.

The server context still controls all handlers.
A startup-specific cancellation watcher closes a client that is blocked before a backend exists.
After startup succeeds, the normal relay watcher closes both sockets during server shutdown.

## Project structure

```text
cmd/pgobouncer/main.go
internal/protocol/frame.go
internal/proxy/server.go
internal/proxy/startup.go
internal/proxy/relay.go
```

### `internal/protocol/frame.go`

This file now parses and validates startup parameters in addition to framing packets.
It also validates the exact eight-byte size of SSL and GSS requests and the exact sixteen-byte size of cancellation requests.

### `internal/proxy/server.go`

This file validates backend credentials and the trust-mode listener restriction.
It constructs the reusable backend connection configuration but does not open a backend until a client passes startup validation.

### `internal/proxy/startup.go`

This file owns both startup conversations.
It handles client startup, backend authentication, `pgconn` synchronization and handoff, synthetic startup responses, startup errors, and cancellation forwarding.

### `internal/proxy/relay.go`

This file now handles only post-startup framed traffic.
Removing startup negotiation from the relay makes the separation between setup and normal operation explicit.

## Running pGObouncer

Start the development PostgreSQL container:

```sh
docker start pgobouncer-postgres
```

Provide the backend password through the development environment variable and start pGObouncer:

```sh
PGOBOUNCER_BACKEND_PASSWORD=pgobouncer go run ./cmd/pgobouncer
```

The relevant defaults are:

```text
listener:          127.0.0.1:6432
backend:           127.0.0.1:5432
backend database:  pgobouncer
backend user:      pgobouncer
client auth mode:  trust
```

The backend settings can be changed with:

```sh
go run ./cmd/pgobouncer \
  -backend 127.0.0.1:5432 \
  -backend-database pgobouncer \
  -backend-user pgobouncer \
  -backend-password pgobouncer
```

Using the environment variable avoids placing the password directly in the command line and shell history.

Because client trust authentication is active, the client password is not required:

```sh
psql \
  --host 127.0.0.1 \
  --port 6432 \
  --username application-user \
  --dbname pgobouncer \
  --command 'select current_user, current_database();'
```

The requested client user is `application-user`, but the query reports the configured backend user `pgobouncer`.

## Tests

Run the normal verification:

```sh
go test ./...
go test -race ./...
go vet ./...
```

The unit tests cover:

- Startup parameter parsing and default database behavior.
- Malformed, duplicate, and unterminated startup parameters.
- Unsupported protocol versions.
- Exact SSL, GSS, and cancellation packet lengths.
- Loopback enforcement for trust authentication.
- Client SSL rejection followed by ordinary startup.
- Synthetic `AuthenticationOk`, `ParameterStatus`, `BackendKeyData`, and `ReadyForQuery` messages.
- PostgreSQL protocol errors for invalid startup messages.
- Direct forwarding of cancellation requests without backend authentication.
- Continued simple and extended frame forwarding after controlled startup.

Run the real PostgreSQL integration tests with:

```sh
docker start pgobouncer-postgres
go test -tags=integration -race ./...
docker stop pgobouncer-postgres
```

The integration tests prove:

- Several clients can connect concurrently through independent backend sessions.
- Simple and extended query protocols still work.
- Arbitrary trusted client usernames use the configured backend username.
- The backend database and reported current database match.
- An unconfigured client database is rejected with SQLSTATE `3D000`.
- An invalid backend password is reported with SQLSTATE `28P01`.
- The development container's SCRAM-SHA-256 backend authentication succeeds.

## Current invariants

- Trust authentication can run only on a loopback TCP listener.
- Client startup validation completes before a backend connection is opened.
- Client credentials are never forwarded to PostgreSQL.
- Backend credentials come only from pGObouncer configuration.
- A client receives `AuthenticationOk` only after its backend is authenticated and idle.
- Backend startup metadata is sent before the client receives `ReadyForQuery`.
- A backend with uncertain or non-idle state is closed.
- Startup and authentication payloads are never written to protocol logs.

## Current limitations

- Client authentication supports only loopback-restricted trust mode.
- Only PostgreSQL protocol version 3.0 startup messages are accepted.
- Client TLS and GSS encryption are rejected.
- Backend TLS is disabled.
- Only one client-visible database maps to one configured backend database.
- Client startup runtime parameters are parsed but not applied to the backend.
- Every client still creates and owns a dedicated backend connection.
- Backend authentication is delegated to `pgconn` before pGObouncer takes over the raw socket.
- `pgconn.Hijack` intentionally exposes internal connection details and is not covered by `pgx` semantic-version compatibility.

Milestone 4 will place these independently authenticated backend connections into a bounded session pool so a backend can be reused after one client disconnects.

## References

- [PostgreSQL 17 startup message flow](https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-FLOW-START-UP)
- [PostgreSQL 17 message formats](https://www.postgresql.org/docs/17/protocol-message-formats.html)
- [PostgreSQL 17 SASL authentication](https://www.postgresql.org/docs/17/sasl-authentication.html)
- [`pgconn.PgConn.Hijack` documentation](https://pkg.go.dev/github.com/jackc/pgx/v5/pgconn#PgConn.Hijack)
