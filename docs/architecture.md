# Architecture

`egressd` is a reverse-tunnel SOCKS egress daemon. The target host runs
`egressd server`; each GitHub Actions job runs `egressd runner`.

The server owns control-plane decisions:

- accepts local SOCKS5 clients;
- accepts runner tunnels;
- validates runner identity and features;
- selects a runner for each new TCP stream or UDP association;
- tracks runner lifecycle and heartbeat;
- dispatches replacement GitHub workflows when configured.

The runner is a data-plane worker:

- connects to the server over WebSocket;
- sends `HELLO`;
- sends heartbeat;
- opens outbound TCP sockets for `TCP_OPEN`;
- opens outbound UDP sockets for `UDP_ASSOC` / `UDP_DATA`;
- reports draining before job shutdown.

## Process Topology

```text
target host
  egressd server
    |-- SOCKS5 listener       127.0.0.1:1080 by default
    |-- tunnel listener       127.0.0.1:8081 by default
    |-- admin listener        127.0.0.1:8080 by default
    `-- runner registry

GitHub Actions job
  egressd runner
    |-- WebSocket client to server
    |-- outbound TCP sockets
    `-- outbound UDP sockets
```

## Code Map

```text
main.go          CLI entry point and command routing
config.go        YAML config, defaults, validation
server.go        server listeners, WebSocket handshake, lifecycle, admin API
socks.go         SOCKS5 handshake, TCP CONNECT, UDP ASSOCIATE
registry.go      runner records, states, selection, stream accounting
protocol.go      frame codec, frame types, JSON payload structs, features
tunnel.go        WebSocket wrapper, max-frame check, bounded write queue
stream.go        server-side TCP stream lifecycle and client I/O
runner.go        runner session, heartbeat, TCP target I/O
udp.go           server-side SOCKS UDP relay and fragment reassembly
runner_udp.go    runner-side UDP associations and per-destination UDP sockets
security.go      destination validation and DNS TOCTOU-safe dial selection
github.go        GitHub repository preflight and workflow dispatch
log.go           structured logs with sensitive-field redaction
```

## Server Startup

Startup flow:

1. Load `egressd.yaml` over `DefaultConfig()`.
2. Validate required fields and unsafe listener combinations.
3. If GitHub dispatch is enabled, run repository preflight.
4. Start the tunnel listener.
5. Start the SOCKS5 listener.
6. Start the admin listener.
7. Start the lifecycle loop.
8. Request startup dispatch if GitHub dispatch is enabled and repository health
   is OK.

If preflight fails:

- with `github.allow_degraded_start: false`, startup returns an error;
- with `github.allow_degraded_start: true`, listeners start but auto-dispatch is
  disabled after the failed preflight. Periodic recovery is performed only when
  `github.strict_repo_check` is enabled.

## Runner Handshake

The first tunnel frame must be `HELLO`. The server validates:

- protocol version;
- runner ID and generation;
- token validity and expiry;
- server ID;
- repo/ref/workflow fields when configured;
- runner version presence;
- required feature support;
- strict GitHub run identity when strict mode is enabled.

On success, the server replies with `HELLO_OK`, assigns heartbeat parameters,
and may include a reconnect session token. On failure, it sends `HELLO_ERR` and
closes the WebSocket.

## Runner States

Runner states:

```text
NEW
CONNECTING
READY
DRAINING
LOST
RECONNECTED
DEAD
EXPIRED
REVOKED
```

`RECONNECTED` exists as a state label, but the accepted reconnect path stores the
record as `READY` or `DRAINING` based on age. Reconnect is still exposed through
logs and by keeping the same runner record.

Selection uses only eligible runners:

- state is `READY`;
- heartbeat is fresh;
- tunnel connection exists;
- active TCP streams plus UDP associations are below the per-runner limit;
- runner is not inside the drain window;
- required features are present.

`DRAINING` runners are excluded unless `runner.emergency_use_draining` is true.
Even then, draining runners are used only when no ready runner exists and they
are outside the hard-stop window.

## TCP CONNECT Path

```text
SOCKS client
  -> server reads CONNECT
  -> server validates destination policy
  -> server selects runner
  -> server creates stream_id
  -> server sends TCP_OPEN
  -> runner resolves and dials target
  <- runner sends TCP_OPEN_OK or TCP_OPEN_ERR
  -> server sends SOCKS success or failure
  <-> TCP_DATA frames
  -> TCP_CLOSE from either side
```

The server sends SOCKS success only after the runner reports a successful remote
dial. If the runner dies during opening or does not respond before
`limits.connect_timeout`, the SOCKS client receives a failure.

TCP streams are not migrated between runners.

## UDP ASSOCIATE Path

```text
SOCKS client
  -> server reads UDP ASSOCIATE on TCP control socket
  -> server selects runner with UDP features
  -> server creates local UDP relay socket
  -> server sends UDP_ASSOC
  <- runner sends UDP_ASSOC_OK or UDP_ERROR
  -> server replies with UDP relay address
  <-> client sends SOCKS UDP packets to relay
  <-> server and runner exchange UDP_DATA frames
```

The TCP control socket owns the association lifetime. When the control socket
closes, the UDP relay and runner-side UDP flows close.

The server pins the first UDP source address and port for an association. This
prevents another local process from injecting packets into an existing
association.

SOCKS UDP fragments are reassembled at the server edge. The tunnel carries only
complete UDP datagrams.

## Backpressure and Memory Bounds

The implementation avoids unbounded buffering:

- WebSocket writes go through a bounded per-tunnel queue.
- Each WebSocket write has a write deadline.
- Server-side TCP stream buffers are bounded by `limits.per_stream_buffer`.
- Server-side UDP response buffers are bounded by
  `limits.udp_per_association_buffer`.
- Runner-side stream and UDP queues are bounded.

When a bound is exceeded, the affected stream, UDP association, or tunnel is
closed. This preserves process stability under slow clients, slow targets, or
broken tunnels.

## Availability Model

The source of truth for runner availability is the live tunnel plus heartbeat.
GitHub workflow status is used for dispatch and diagnostics; it does not make a
runner selectable if the tunnel or heartbeat is dead.

On tunnel loss:

1. runner becomes `LOST`;
2. active TCP streams and UDP associations are closed;
3. new work avoids that runner;
4. replacement dispatch is requested when configured;
5. the same runner may reconnect within `runner.reconnect_grace`.

## Shutdown

On process shutdown:

1. listeners stop accepting new work;
2. server sends `GOAWAY` to runners;
3. active work receives `server.shutdown_grace`;
4. remaining runners are marked `DEAD`;
5. process exits.
