# Milestone 2: PostgreSQL Protocol Framing

## What this milestone adds

Milestone 2 teaches pGObouncer how to recognize PostgreSQL message boundaries.
The proxy still gives every client a dedicated PostgreSQL connection and still forwards every message without changing its meaning.

The difference from Milestone 1 is that forwarding now happens one complete PostgreSQL frame at a time instead of through an undifferentiated byte stream.

```text
Milestone 1: TCP bytes -> TCP bytes
Milestone 2: PostgreSQL frame -> PostgreSQL frame
```

This creates the protocol foundation needed for later milestones to track authentication, transactions, and backend ownership.

## The PostgreSQL byte stream

TCP provides an ordered stream of bytes, not a stream of application messages.
A sender can write one PostgreSQL message and the receiver can observe it across several reads.
A sender can also write several messages and the receiver can observe them in one read.

For example, these are all valid ways for the same two messages to arrive:

```text
Read 1: [complete message A]
Read 2: [complete message B]

Read 1: [part of A]
Read 2: [rest of A][part of B]
Read 3: [rest of B]

Read 1: [complete A][complete B]
```

The parser uses `io.ReadFull` for fixed-size headers and advertised bodies so its behavior does not depend on TCP read boundaries.

## The two frame formats

PostgreSQL protocol version 3 uses a special format for the first client packet and a regular typed format after startup.

### Startup packets

A startup packet has no one-byte message type.
Its first four bytes contain the total packet length, including the length field itself.
The following four bytes identify a protocol version or a special request.

```text
  4 bytes       4 bytes              remaining bytes
+-----------+----------------+----------------------------+
| length    | code/version   | startup-specific payload   |
+-----------+----------------+----------------------------+
```

pGObouncer recognizes these startup packet kinds:

- A normal startup message containing a protocol version and connection parameters.
- An SSL request with code `80877103`.
- A cancellation request with code `80877102`.
- A GSS encryption request with code `80877104`.

The parser identifies the kind but does not inspect usernames, database names, cancellation secrets, or other payload fields in this milestone.

### Typed messages

After an ordinary startup packet, frontend and backend messages share the same outer frame format.

```text
  1 byte       4 bytes              remaining bytes
+----------+-------------+--------------------------------+
| type     | length      | type-specific payload          |
+----------+-------------+--------------------------------+
```

The four-byte length includes the length field itself but does not include the one-byte type.
The smallest valid typed message therefore advertises a length of four and occupies five bytes on the wire.

Examples of message types include:

```text
Q  frontend Query
P  frontend Parse
B  frontend Bind
E  frontend Execute or backend ErrorResponse
R  backend Authentication
D  frontend Describe or backend DataRow
Z  backend ReadyForQuery
X  frontend Terminate
```

The same type byte can have different meanings depending on its direction.
Milestone 2 records direction and type but does not interpret the payload or validate whether a type is legal in the current protocol state.

## Startup and encryption negotiation

Startup cannot immediately switch to regular typed framing because a client can first ask for SSL or GSS encryption.

The proxy follows this decision flow:

```text
Read startup-style packet
          |
          +-- normal startup ----------> typed frame forwarding
          |
          +-- cancellation request ----> raw forwarding until close
          |
          +-- SSL or GSS request
                    |
                    +-- backend rejects -> read another startup packet
                    |
                    +-- backend accepts -> raw encrypted forwarding
                    |
                    +-- backend error ---> raw forwarding until close
```

PostgreSQL answers an SSL request with exactly one `S` or `N` byte.
It answers a GSS encryption request with exactly one `G` or `N` byte.

After an acceptance response, the following bytes belong to TLS or GSS and no longer look like PostgreSQL frames.
pGObouncer therefore returns to the Milestone 1 raw-copy path for that connection.
Attempting to parse encrypted bytes as PostgreSQL messages would corrupt the stream and disconnect the client.

If encryption is rejected, the client sends another startup-style packet and pGObouncer continues framing the unencrypted connection.

## How framing is implemented

### `internal/protocol/frame.go`

The `protocol` package owns only wire framing.
It does not know about sockets, clients, backends, authentication state, or connection pools.

`ReadStartupPacket` performs these steps:

1. Read the four-byte length.
2. Validate the length before allocating memory.
3. Read exactly the remaining bytes.
4. Decode the four-byte code or protocol version.
5. Classify the packet without inspecting its remaining payload.

`ReadMessage` performs these steps:

1. Read the one-byte type and four-byte length.
2. Validate the length before allocating memory.
3. Read exactly the advertised payload.
4. Retain the complete frame for unchanged forwarding.

Both `StartupPacket` and `Message` implement `io.WriterTo`.
Their `WriteTo` methods forward the complete buffered frame and report how many bytes were written.

Buffering one complete message follows PostgreSQL's own protocol guidance.
If a connection fails in the middle of a frame, message synchronization cannot be recovered safely and the connection must be abandoned.

### `internal/proxy/relay.go`

The proxy relay owns connection-level protocol flow.
It decides whether the current connection needs startup framing, typed framing, or opaque copying.

`forwardStartup` reads and forwards startup-style packets until it can select a relay mode.
`forwardEncryptionResponse` handles the backend's single-byte SSL or GSS decision.
`forwardMessages` repeatedly reads and writes complete typed messages for one direction.
`relayBidirectional` runs independent client-to-backend and backend-to-client forwarding loops.

The two forwarding directions remain concurrent because PostgreSQL can send asynchronous backend messages and because TCP is full duplex.

## Message size limits

Every advertised length is untrusted input.
Allocating a buffer before checking the length would let a malformed or hostile client request an enormous allocation.

pGObouncer validates that:

- A startup packet is at least eight bytes.
- A typed message advertises at least four bytes.
- An advertised length fits PostgreSQL's signed 32-bit length representation.
- An advertised length does not exceed the configured maximum.

The default maximum is 16 MiB.
It can be changed with:

```sh
go run ./cmd/pgobouncer -max-message-size 33554432
```

The limit applies to the value in PostgreSQL's length field.
The one-byte type of a regular message is not included in that value.

Larger limits permit larger legitimate messages but also permit more memory to be occupied by each active connection.

## Protocol debug logging

Protocol metadata logging is disabled by default.
Enable it with:

```sh
go run ./cmd/pgobouncer -protocol-debug
```

Each unencrypted frame records only:

- Its direction.
- Its startup kind or one-byte message type.
- Its wire size.

For example:

```text
level=DEBUG msg="PostgreSQL startup packet" direction=client_to_backend kind=startup size=67
level=DEBUG msg="PostgreSQL message" direction=client_to_backend type=Q size=16
level=DEBUG msg="PostgreSQL message" direction=backend_to_client type=Z size=6
```

Payloads are deliberately excluded.
Query text, passwords, SCRAM data, usernames, database names, row values, error details, and cancellation secrets are therefore not written to protocol logs.

Encrypted connections have no frame logs after encryption is accepted because pGObouncer cannot see their PostgreSQL message boundaries.

## Running the proxy

Start the PostgreSQL integration container:

```sh
docker start pgobouncer-postgres
```

Run pGObouncer with optional protocol logs:

```sh
go run ./cmd/pgobouncer -protocol-debug
```

Connect through port `6432` as before:

```sh
PGPASSWORD=pgobouncer psql \
  --host 127.0.0.1 \
  --port 6432 \
  --username pgobouncer \
  --dbname pgobouncer \
  --command 'select 42;'
```

The local PostgreSQL container rejects SSL because it has no server certificate configured.
This makes `psql` send an SSL request, receive `N`, and then continue with an ordinary startup packet that pGObouncer can frame.

## Tests

Run the normal and race-enabled suites:

```sh
go test ./...
go test -race ./...
go vet ./...
```

The protocol tests cover:

- Startup packets fragmented across many reads.
- Typed messages fragmented across many reads.
- Several messages already available in one reader.
- Normal startup, SSL, GSS, and cancellation packet classification.
- Invalid minimum lengths.
- Lengths whose signed bit is set.
- Oversized frames rejected before their bodies are read.
- Truncated message bodies.
- Byte-for-byte forwarding through `WriteTo`.

The proxy tests cover:

- Framed startup and typed traffic.
- Concurrent protocol clients.
- Graceful shutdown while framing is active.
- Switching to raw forwarding after SSL acceptance.
- Excluding startup and message payloads from debug logs.

The tagged PostgreSQL integration test runs both simple and extended query protocol traffic from several concurrent clients:

```sh
docker start pgobouncer-postgres
go test -tags=integration -race ./...
docker stop pgobouncer-postgres
```

## Current invariants

- A frame is validated and completely read before any of it is forwarded.
- A malformed or partially received frame makes the connection unusable.
- No allocation uses an advertised frame length before that length passes validation.
- Unencrypted startup and typed messages are forwarded byte for byte.
- Encrypted traffic is never treated as PostgreSQL framing data.
- Protocol logs never include message payload bytes.
- Client-to-backend and backend-to-client traffic remain independent and concurrent.

## Current limitations

- The proxy recognizes outer message boundaries but does not interpret message payloads.
- Message types are not validated against the current authentication or query state.
- Direct TLS negotiation without an initial PostgreSQL SSL request is not supported.
- Encrypted sessions become opaque after encryption is accepted.
- Cancellation requests are identified and transparently forwarded, but their keys are not remapped.
- There is still one dedicated backend connection per client.
- There is no connection reuse or transaction state tracking.

Milestone 3 will use these frame boundaries to let pGObouncer control the frontend and backend startup conversations independently.

## References

- [PostgreSQL 17 frontend/backend protocol overview](https://www.postgresql.org/docs/17/protocol-overview.html)
- [PostgreSQL 17 message flow](https://www.postgresql.org/docs/17/protocol-flow.html)
- [PostgreSQL 17 message formats](https://www.postgresql.org/docs/17/protocol-message-formats.html)
