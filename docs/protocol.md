# Protocol

The runner tunnel uses WebSocket binary messages. Each WebSocket message carries
one `egressd` frame.

## Frame Header

```text
type      uint8
flags     uint8
stream_id uint32
length    uint32
payload   bytes
```

Integers use network byte order. The header is 10 bytes.

`length` is validated against `tunnel.max_frame_size`. A malformed or oversized
frame closes the tunnel path.

## Frame Types

```text
1   HELLO
2   HELLO_OK
3   HELLO_ERR
4   PING
5   PONG
6   TCP_OPEN
7   TCP_OPEN_OK
8   TCP_OPEN_ERR
9   TCP_DATA
10  TCP_CLOSE
11  DRAINING
12  STATS
13  GOAWAY
20  UDP_ASSOC
21  UDP_ASSOC_OK
22  UDP_DATA
23  UDP_CLOSE
24  UDP_ERROR
```

Control payloads are JSON. `TCP_DATA` payloads are raw bytes. `UDP_DATA`
payloads are binary datagrams with an address prefix.

## Version and Features

Protocol version:

```json
{ "protocol_version": 1 }
```

Feature names:

```text
tcp-connect
heartbeat
drain
udp-associate
udp-data
udp-frag-none
```

The server rejects unsupported protocol versions and runners missing required
features. UDP runners must advertise `udp-associate` and `udp-data` together.

## HELLO

Runner to server:

```json
{
  "type": "HELLO",
  "protocol_version": 1,
  "runner_id": "r_xxx",
  "generation": 42,
  "token_id": "rt_xxx",
  "server_id": "srv-main",
  "repo": "OWNER/github-egress",
  "ref": "main",
  "workflow": "egress-runner.yml",
  "run_id": "123456789",
  "run_attempt": "1",
  "job": "egress-runner",
  "started_at": "2026-07-06T10:00:00Z",
  "expected_lifetime_sec": 21300,
  "drain_after_sec": 20400,
  "version": "0.2.0",
  "features": ["tcp-connect", "heartbeat", "drain", "udp-associate", "udp-data", "udp-frag-none"]
}
```

Server to runner:

```json
{
  "type": "HELLO_OK",
  "server_time": "2026-07-06T10:00:02Z",
  "heartbeat_interval_sec": 5,
  "heartbeat_timeout_sec": 30,
  "max_streams": 256,
  "session_token": "st_xxx"
}
```

Rejection:

```json
{
  "type": "HELLO_ERR",
  "code": "bad_repo_ref",
  "message": "runner ref does not match configured ref"
}
```

After `HELLO_ERR`, the server closes the tunnel.

## Heartbeat

The runner sends `PING` at the configured interval. The server responds with
`PONG`.

`PONG` and `STATS` from the runner also refresh heartbeat state. If heartbeat is
stale, the server marks the runner `LOST`.

## TCP Frames

`TCP_OPEN` payload:

```json
{
  "type": "OPEN",
  "host": "example.com",
  "port": 443,
  "deny_private_ips": true,
  "deny_loopback_ips": true,
  "deny_link_local_ips": true,
  "connect_timeout_sec": 15,
  "idle_timeout_sec": 600,
  "tcp_keepalive_sec": 30
}
```

`TCP_OPEN_OK`:

```json
{ "type": "OPEN_OK" }
```

`TCP_OPEN_ERR`:

```json
{
  "type": "OPEN_ERR",
  "code": "connect_failed",
  "message": "dial tcp ..."
}
```

`TCP_DATA` carries raw TCP bytes. `stream_id` identifies the TCP stream.

`TCP_CLOSE` payload:

```json
{
  "type": "CLOSE",
  "reason": "target_closed"
}
```

Close is idempotent.

## UDP Frames

`UDP_ASSOC` payload:

```json
{
  "type": "UDP_ASSOC",
  "deny_private_ips": true,
  "deny_loopback_ips": true,
  "deny_link_local_ips": true,
  "allow_ports": [53, 123, 443],
  "idle_timeout_sec": 120,
  "fragment_timeout_sec": 5,
  "max_datagram_size": 65507
}
```

`UDP_ASSOC_OK`:

```json
{ "type": "UDP_ASSOC_OK" }
```

`UDP_ERROR`:

```json
{
  "type": "UDP_ERROR",
  "code": "policy_denied",
  "message": "destination port 25 is not allowed"
}
```

Before `UDP_ASSOC_OK`, `UDP_ERROR` fails association setup. After
`UDP_ASSOC_OK`, `UDP_ERROR` is diagnostic and does not close the whole
association.

`UDP_DATA` payload format:

```text
ATYP | ADDR | PORT | DATAGRAM
```

It uses the SOCKS address encoding without SOCKS `RSV` and `FRAG`. The tunnel
carries complete datagrams only.

`UDP_CLOSE` closes the association.

## Protocol Errors

Handled without process panic:

- malformed frame header;
- length mismatch;
- oversized frame;
- malformed JSON control payload;
- unknown stream data;
- unknown UDP association data;
- duplicate close.

Unsupported frame types from a runner are treated as protocol errors and close
the runner tunnel.
