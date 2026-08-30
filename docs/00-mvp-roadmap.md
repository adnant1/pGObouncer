# pGObouncer MVP Roadmap

## Goal

pGObouncer is a PostgreSQL connection pooler written in Go.
The MVP will accept PostgreSQL client connections, authenticate them, and safely multiplex their transactions over a bounded set of PostgreSQL backend connections.

The project favors protocol correctness, readable code, and explicit state over feature parity with PgBouncer.
Every milestone must leave the repository in a runnable and testable state.

## Milestone principles

- Each milestone introduces one main system concept.
- Each milestone includes automated tests appropriate to the behavior it adds.
- Integration tests use a real PostgreSQL server whenever protocol behavior matters.
- PostgreSQL messages, not SQL text parsing, are the source of truth for connection state.
- A backend connection is discarded whenever its state is uncertain.
- The implementation stays direct until repeated requirements justify an abstraction.
- Each milestone's implementation, tests, and documentation are delivered together in a single commit.

## Integration test PostgreSQL instance

Integration tests can use the local Docker container named `pgobouncer-postgres` as their PostgreSQL instance.
The container uses the `postgres:17-alpine` image and is intentionally created in a stopped state so tests and developers control when PostgreSQL runs.

The development connection settings are:

```text
host: 127.0.0.1
port: 5432
database: pgobouncer
user: pgobouncer
password: pgobouncer
```

Start and stop the existing container with:

```sh
docker start pgobouncer-postgres
docker stop pgobouncer-postgres
```

Tests that depend on PostgreSQL should report a clear skip or setup error when this container is not running.
They must not silently start or remove the container.

## Milestone 1: Transparent TCP Proxy

Document: `docs/01-transparent-tcp-proxy.md`

Build the smallest end-to-end proxy that can sit between a PostgreSQL client and one PostgreSQL server.
Each client receives its own backend connection, and bytes are copied unchanged in both directions.

### Features

- A Go command that starts the proxy from explicit configuration.
- A TCP listener for PostgreSQL clients.
- One PostgreSQL backend connection per client connection.
- Bidirectional byte forwarding.
- Correct connection cleanup when either side disconnects.
- Basic lifecycle logging and graceful process shutdown.

### Definition of done

- `psql` can connect through pGObouncer and run a query.
- Multiple clients can connect concurrently.
- Closing either side does not leak the paired connection or goroutines.
- An integration test proves the basic proxy path.

### Learning focus

- TCP connection lifecycles.
- Go concurrency and cancellation.
- The shape of a PostgreSQL client-to-server conversation before parsing it.

## Milestone 2: PostgreSQL Protocol Framing

Document: `docs/02-postgres-protocol-framing.md`

Teach the proxy how to identify PostgreSQL protocol messages while preserving the dedicated client-to-backend connection model.
The proxy still forwards messages without changing their meaning.

### Features

- Parsing of startup packets, including SSL and cancellation request packet types.
- Parsing of typed frontend and backend messages.
- Safe handling of PostgreSQL's length-prefixed framing.
- Configurable protocol-level debug logging without logging passwords or sensitive payloads.
- Explicit errors for malformed or oversized messages.

### Definition of done

- Normal `psql` traffic still works through the proxy.
- Unit tests cover fragmented reads, multiple messages in one read, invalid lengths, and size limits.
- Integration tests exercise both simple and extended query traffic.

### Learning focus

- PostgreSQL wire protocol framing.
- Stream parsing and partial network reads.
- Trust boundaries around untrusted message lengths.

## Milestone 3: Proxy-Controlled Connections

Document: `docs/03-proxy-controlled-connections.md`

Separate the client-facing PostgreSQL session from the backend-facing PostgreSQL session.
pGObouncer will complete each side's startup sequence instead of blindly tunneling it.

### Features

- Parsing and validation of the client's startup parameters.
- Creation of independent backend connections using configured credentials.
- Backend startup and authentication against PostgreSQL.
- Forwarding of backend parameter status information needed by clients.
- A local-development client authentication mode that is restricted to loopback listeners.
- A clear representation of frontend and backend connection state.

### Definition of done

- A client completes startup with pGObouncer while pGObouncer independently completes startup with PostgreSQL.
- Client and backend startup failures return useful PostgreSQL protocol errors.
- Default PostgreSQL password authentication used by the development environment is supported.
- Integration tests cover successful startup and rejected startup cases.

### Learning focus

- PostgreSQL startup and authentication exchanges.
- The distinction between client identity and backend identity.
- Why connection pooling requires the proxy to control both sessions.

## Milestone 4: Session Connection Pooling

Document: `docs/04-session-connection-pooling.md`

Introduce a bounded pool of established backend connections.
A client owns one backend for its entire session, but that backend can be reused by a later client.

### Features

- A fixed maximum number of backend connections.
- Lazy backend creation up to the configured limit.
- Checkout and return operations with exclusive ownership.
- Backend health validation before reuse.
- Safe cleanup or disposal when a client disconnects.
- Pool shutdown that closes every backend connection.

### Definition of done

- Sequential clients reuse an established PostgreSQL connection.
- Concurrent clients never share a backend at the same time.
- Broken or uncertain backends are discarded rather than reused.
- Tests verify the pool's ownership and size invariants.

### Learning focus

- Resource pooling.
- Exclusive ownership under concurrency.
- The difference between client connections and PostgreSQL backend connections.

## Milestone 5: Transaction Pooling

Document: `docs/05-transaction-pooling.md`

Change backend ownership from client-session scope to transaction scope.
This is the central feature of the MVP.

### Features

- Backend acquisition when a client begins protocol work.
- Backend retention through an active or failed transaction.
- Backend release only after PostgreSQL reports an idle `ReadyForQuery` state.
- Support for simple-query and extended-query protocol cycles.
- Explicit handling or rejection of session-bound features that cannot yet be made safe.
- Backend reset before reuse when required by the supported feature policy.

### Definition of done

- More connected clients than backend connections can successfully execute work.
- Every explicit transaction remains on a single backend.
- Autocommit queries release their backend after `ReadyForQuery` reports idle.
- Failed transactions retain their backend until rollback or client cleanup.
- One client cannot observe supported session state left by another client.

### Learning focus

- PostgreSQL's `ReadyForQuery` transaction status values.
- Simple and extended query protocol state machines.
- Why SQL-text inspection is not a safe transaction boundary detector.

## Milestone 6: Backpressure and Timeouts

Document: `docs/06-backpressure-and-timeouts.md`

Make overload behavior bounded and predictable when all backend connections are busy.

### Features

- A bounded FIFO queue of clients waiting for a backend.
- Configurable maximum client and backend connection counts.
- A configurable pool acquisition timeout.
- Correct removal of disconnected or cancelled waiters.
- PostgreSQL-compatible errors when limits or timeouts are reached.
- Metrics for active, idle, and waiting connections and pool wait duration.

### Definition of done

- Clients wait without busy looping when the pool is exhausted.
- A released backend is handed to one eligible waiter.
- Queue memory usage is bounded.
- Timed-out and disconnected clients do not consume future pool capacity.
- Concurrency tests pass under Go's race detector.

### Learning focus

- Backpressure instead of unbounded concurrency.
- Fairness, cancellation, and timeout behavior.
- Why pool sizing protects PostgreSQL.

## Milestone 7: Cancellation and Disconnect Recovery

Document: `docs/07-cancellation-and-disconnect-recovery.md`

Handle the PostgreSQL behaviors that occur outside the normal request-response stream.

### Features

- Client-facing cancellation keys that do not expose backend secrets.
- Mapping of cancellation requests to the backend currently serving the client.
- Forwarding of valid cancellation requests over a separate backend connection.
- Rollback or disposal of a backend when its client disconnects during a transaction.
- Race-safe cleanup when cancellation, query completion, and disconnect happen together.

### Definition of done

- A client can cancel a long-running query through pGObouncer.
- Cancellation targets only the correct active backend operation.
- Stale cancellation keys cannot cancel later work performed by another client.
- An abandoned transaction is never returned to the pool as ready.

### Learning focus

- PostgreSQL's out-of-band cancellation protocol.
- Identity translation through a proxy.
- Cleanup under concurrent failure paths.

## Milestone 8: Secure Client Authentication

Document: `docs/08-secure-client-authentication.md`

Replace the local-development client authentication mode with a deployable authentication mechanism.

### Features

- SCRAM-SHA-256 client authentication.
- Secure storage and loading of configured SCRAM verifiers.
- Constant-time validation where applicable.
- Redaction of credentials and authentication payloads from logs.
- Clear rejection of unsupported authentication configurations.

### Definition of done

- Valid configured users can connect using common PostgreSQL clients.
- Invalid credentials fail without opening a usable backend session.
- Authentication secrets never appear in logs or errors.
- Protocol-vector and integration tests cover successful and failed SCRAM exchanges.

### Learning focus

- PostgreSQL SCRAM authentication.
- Nonce, salt, iteration, proof, and channel-binding concepts.
- Credential handling at a proxy boundary.

## Milestone 9: Operations and MVP Hardening

Document: `docs/09-operations-and-mvp-hardening.md`

Make the completed MVP observable, configurable, and resilient enough for controlled testing outside a developer laptop.

### Features

- File or flag-based configuration with startup validation.
- Structured operational logs.
- Health and readiness reporting.
- Pool and traffic metrics.
- Graceful draining with a shutdown deadline.
- Recovery after backend connection failure or PostgreSQL restart.
- End-to-end integration and load tests.

### Definition of done

- Invalid configuration fails before the listener starts.
- Shutdown stops new clients and gives active transactions a bounded drain period.
- PostgreSQL can restart without requiring pGObouncer to restart.
- Operators can observe pool saturation and failure rates.
- The full test suite passes under normal execution and the Go race detector.

### Learning focus

- Operating a long-running network service.
- Distinguishing liveness from readiness.
- Failure recovery without violating pool safety.

## MVP completion criteria

The MVP is complete when:

- Common PostgreSQL clients can authenticate and connect through pGObouncer.
- Transaction pooling safely serves more clients than there are backend connections.
- Simple and extended query protocol traffic works within the documented feature policy.
- Pool limits, waiting, cancellation, disconnects, and backend failures have bounded behavior.
- Logs and metrics expose enough information to diagnose pool saturation and connection failures.
- Integration tests demonstrate that one client's supported state cannot leak to another client.

## Explicitly deferred features

- Full PgBouncer configuration compatibility.
- Statement pooling.
- Multiple PostgreSQL destinations and routing rules.
- Replica routing or automatic failover.
- TLS termination and certificate-based client authentication.
- PAM, LDAP, cloud IAM, and operating-system user authentication.
- Prepared-statement virtualization across backend connections.
- Online configuration reload.
- A PgBouncer-compatible administrative console.
- Per-user and per-database pool sizing.
- DNS-based backend discovery.

These features can be considered after the transaction-pooling core is demonstrably correct.
