# Testing

Tests are in:

```text
egressd/egressd_test.go
```

Run:

```sh
cd egressd
go test ./...
```

Run race tests:

```sh
go test -race ./...
```

The race detector requires CGO and a working C toolchain.

## Covered Areas

Runner lifecycle:

- same runner reconnect;
- duplicate runner conflict;
- one-time initial token invalidation;
- runner death while a stream is active;
- runner death closes UDP associations;
- draining runner selection rules;
- emergency draining hard-stop behavior.

SOCKS behavior:

- malformed handshake handling;
- unsupported command reply;
- fast failure when no runner exists;
- UDP associate fast failure when no suitable UDP runner exists;
- public unauthenticated SOCKS config rejection.

Protocol behavior:

- max frame size enforcement;
- partial or malformed frame decode errors;
- unknown stream data ignored;
- malformed SOCKS UDP datagrams rejected;
- workflow dispatch success status handling.

Stream and buffer behavior:

- open timeout cleanup;
- idempotent close;
- bounded stream buffer under slow-client conditions.

Policy behavior:

- DNS dial target uses a checked IP;
- unsupported protocol version rejected;
- UDP port policy is separate from TCP policy;
- UDP loopback/private policy enforced.

Local smoke flows:

- TCP echo through SOCKS and runner;
- UDP echo through SOCKS UDP ASSOCIATE and runner;
- SOCKS UDP fragment reassembly;
- UDP source port pinning;
- graceful shutdown stops new SOCKS accepts;
- runner death during an active stream does not crash the server.

## CI

Recommended CI commands:

```sh
cd egressd
go test ./...
go test -race ./...
```

The tests do not require GitHub credentials. GitHub API behavior is covered by
local unit tests and should also be validated in an integration repository when
changing workflow dispatch behavior.
