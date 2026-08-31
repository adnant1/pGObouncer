# Milestone 8: Secure Client Authentication

## What this milestone adds

Milestone 8 adds PostgreSQL-compatible SCRAM-SHA-256 authentication to the client-facing side of pGObouncer.
Clients now prove that they know a password without sending that password to pGObouncer.

pGObouncer stores only PostgreSQL SCRAM verifiers.
It does not need plaintext client passwords and cannot reconstruct a password from a verifier.

The existing `trust` mode remains available for local development.
It is still restricted to loopback TCP listeners.
Deployments can select SCRAM with `-client-auth scram-sha-256` and a protected verifier file.

## Where authentication fits in startup

Client authentication happens after pGObouncer validates the startup packet and requested database, but before it acquires a PostgreSQL backend.

```text
client startup packet
        |
        v
validate user and database fields
        |
        v
SCRAM-SHA-256 exchange
        |
        | valid proof
        v
acquire an initial backend
        |
        v
AuthenticationOk, parameters, cancellation key, ReadyForQuery
```

This ordering prevents an unauthenticated client from consuming a backend connection or learning backend startup metadata.
The client connection still counts toward the bounded client limit while authentication is in progress.

## SCRAM verifier storage

The verifier file contains one user per line in this format:

```text
username:SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>
```

The value after the first colon is PostgreSQL's native SCRAM verifier format.
The salt, `StoredKey`, and `ServerKey` fields are Base64 encoded.
Blank lines and lines beginning with `#` are ignored.

For example, a PostgreSQL administrator can obtain existing SCRAM verifiers from `pg_authid.rolpassword` and place the role name before each verifier.
Access to `pg_authid` and the resulting file must be treated as privileged because an attacker can use a stolen verifier for offline password guessing.

The loader applies these rules before the server starts:

- The file must be a regular file rather than a symbolic link.
- Group and other permission bits must be clear, such as mode `0600`.
- Every line must contain a unique, nonempty username and a valid SCRAM-SHA-256 verifier.
- Decoded salts must contain between 1 and 1024 bytes.
- Stored and server keys must be exactly 32 bytes after Base64 decoding.
- Iteration counts must be between 4096 and 10,000,000.
- Every verifier must use the same iteration count and salt length.

The final rule keeps the public challenge shape consistent for known and unknown users.
It avoids revealing whether a user exists through a different iteration count or salt length.

## The SCRAM-SHA-256 exchange

SCRAM is a challenge-response protocol.
The password itself never crosses the connection.

### 1. Mechanism negotiation

pGObouncer sends `AuthenticationSASL` and advertises only `SCRAM-SHA-256`.
It does not advertise `SCRAM-SHA-256-PLUS` because TLS channel binding is outside the current MVP.

The client replies with a `SASLInitialResponse` containing the selected mechanism and a client-first message.
The client-first message supplies a random client nonce.

### 2. Server challenge

pGObouncer appends a new cryptographically random server nonce to the client nonce.
It returns the combined nonce, configured salt, and iteration count in `AuthenticationSASLContinue`.

The combined nonce ensures that neither side controls the complete challenge.
The client uses the salt and iteration count to derive password-dependent keys.

### 3. Client proof

The client sends its combined nonce and a proof in a SASL response.
Conceptually, SCRAM computes:

```text
ClientSignature = HMAC(StoredKey, AuthMessage)
ClientKey       = ClientProof XOR ClientSignature
candidate key   = SHA256(ClientKey)
```

pGObouncer compares the candidate key with the configured `StoredKey` using a constant-time comparison.
A matching value proves that the client derived the correct password key without exposing that key.

### 4. Server proof and startup completion

After validating the client, pGObouncer computes a server signature from `ServerKey` and the same authenticated transcript.
It returns that signature in `AuthenticationSASLFinal` so the client can verify the server side of the exchange.

pGObouncer then continues its normal startup work.
After a backend is available, it sends `AuthenticationOk`, backend parameter status messages, the proxy cancellation key, and `ReadyForQuery`.

## Unknown users and invalid passwords

The verifier set creates a random dummy verifier at startup.
Its iteration count and salt length match the real verifier set.

An unknown user completes the same challenge and proof calculations against this dummy verifier.
The final result is still rejected, but the proxy does not fail immediately after seeing the username.

Wrong passwords and unknown users both receive SQLSTATE `28P01` with the standard form:

```text
password authentication failed for user "<startup user>"
```

No backend is acquired for either failure.

## Authentication payload handling

The authentication reader frames password-message packets directly and never sends them through protocol debug logging.
Errors identify the failed exchange stage without including nonces, proofs, passwords, verifier strings, or decoded keys.

The existing protocol logger records only message direction, type, and frame size for normal traffic.
It never records message bodies.

Secrets still exist briefly in process memory while cryptographic calculations run.
Go does not provide a reliable way to guarantee immediate zeroing of all copies created by strings, slices, and compiler transformations.
The design therefore minimizes retained secret material and stores only verifiers for the server lifetime.

## Configuration

Local trust mode remains the default:

```sh
go run ./cmd/pgobouncer \
  -client-auth trust
```

SCRAM mode requires a verifier file:

```sh
chmod 600 ./client-users.conf

go run ./cmd/pgobouncer \
  -client-auth scram-sha-256 \
  -client-scram-verifier-file ./client-users.conf
```

Startup fails clearly when the authentication mode is unsupported, SCRAM has no verifier file, trust mode is given a verifier file, or verifier loading fails.

The current listener rejects SSL and GSS encryption requests.
SCRAM protects the password during authentication, but it does not encrypt later queries or results.
Use pGObouncer only on a trusted network or behind an encrypted transport until TLS termination is implemented after the MVP.

## Implementation map

The milestone is intentionally split along existing responsibilities:

- `internal/proxy/auth.go` loads verifiers, parses SCRAM messages, validates proofs, and writes SASL authentication messages.
- `internal/proxy/startup.go` places authentication before backend acquisition and maps failure to a PostgreSQL error.
- `internal/proxy/server.go` validates the selected mode and holds the immutable verifier set.
- `cmd/pgobouncer/main.go` exposes the authentication mode and verifier-file flags.

The authentication code uses PostgreSQL protocol frames already introduced in Milestone 2.
It uses pgproto3 only to encode backend authentication messages, while the small SASL frontend payloads are parsed explicitly because both client SASL messages share PostgreSQL's `PasswordMessage` type byte.

## Tests

Unit tests cover:

- Native PostgreSQL verifier parsing.
- Secure file permissions and symbolic-link rejection.
- Empty, duplicate, malformed, and unsupported verifier configurations.
- A complete SCRAM proof exchange and server-signature validation.
- Identical failure behavior for a wrong password and an unknown user.
- Authentication configuration validation.

Integration tests use pgx as a normal PostgreSQL client against the Docker-backed proxy.
They prove that a valid SCRAM user can connect and query, invalid credentials receive SQLSTATE `28P01`, and authentication failures create no backend connections.

## Current boundaries

Milestone 8 deliberately supports one deployable client authentication mechanism.
It does not add TLS termination, channel binding, certificate authentication, password expiry, online verifier reload, authentication rules by address or database, or external identity providers.

The proxy still maps every authenticated client to the one configured backend identity and database.
Client authentication establishes who may use the proxy, while backend authentication remains the separate proxy-to-PostgreSQL login introduced in Milestone 3.
