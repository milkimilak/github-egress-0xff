# Operations

This page covers day-to-day use of `egressd`.

## Build and Test

```sh
cd egressd
go test ./...
go build -o egressd .
```

Race tests are recommended in CI:

```sh
go test -race ./...
```

## Run the Server

```sh
./egressd server --config ./egressd.yaml
```

The server starts three listeners:

- SOCKS5 listener from `socks.listen`;
- tunnel listener from `tunnel.listen`;
- admin listener from `admin.listen`.

Useful startup events:

```text
repo_preflight_ok
repo_preflight_failed
server_started
runner_dispatch
```

## Run a Manual Runner

Manual runner mode is useful for local testing or a custom scheduler.

```sh
./egressd runner \
  --target ws://127.0.0.1:8081/runner \
  --token local-dev-token \
  --runner-id r-local \
  --generation 1 \
  --server-id srv-local
```

Common runner flags:

- `--target`: WebSocket URL ending in `/runner`;
- `--token`: initial runner token;
- `--runner-id`: runner identity;
- `--generation`: runner generation;
- `--server-id`: expected server ID;
- `--repo`, `--ref`, `--workflow`: repository identity fields;
- `--run-id`, `--run-attempt`, `--job`: GitHub run metadata;
- `--expected-lifetime`, `--drain-before`, `--hard-stop-before`: lifecycle
  timing;
- `--heartbeat-interval`: heartbeat cadence.

The runner reconnects with backoff after transient tunnel failures. After a
successful `HELLO`, reconnects use the server-issued session token.

## Use SOCKS5 TCP

```sh
curl --socks5 127.0.0.1:1080 https://ifconfig.me
```

For domain targets, the domain is forwarded to the runner. The runner resolves
the domain, validates all returned IPs against policy, and dials a checked IP.

## Use SOCKS5 UDP

`egressd` implements SOCKS5 `UDP ASSOCIATE`. Client support depends on the
application.

Operational rules:

- the TCP control connection must remain open;
- the server replies with a local UDP relay address;
- the first UDP source IP/port is pinned to the association;
- UDP ports are controlled by `limits.udp_allow_ports`;
- SOCKS UDP fragments are reassembled by the server before entering the tunnel.

UDP forwarding is datagram relay. It does not provide reliability or ordering.

## Admin API

Default admin address:

```text
127.0.0.1:8080
```

Commands:

```sh
./egressd status
./egressd runners
./egressd spawn
./egressd drain r_xxx
./egressd revoke r_xxx
```

Use a custom admin address:

```sh
./egressd status --addr http://127.0.0.1:8082
```

Endpoints:

```text
GET  /status
GET  /runners
POST /spawn
POST /drain/{runner_id}
POST /revoke/{runner_id}
```

`/status` reports aggregate health:

```json
{
  "server_id": "srv-main",
  "socks_listen": "127.0.0.1:1080",
  "repo_health": "ok",
  "ready_runners": 1,
  "draining_runners": 0,
  "connecting_runners": 0,
  "active_streams": 3,
  "active_udp_associations": 1,
  "active_udp_flows": 2,
  "lost_runners": 0,
  "last_dispatch": "2026-07-06T10:00:00Z",
  "last_error": ""
}
```

`/runners` reports per-runner state.

`/spawn` asks GitHub to dispatch a runner. It requires GitHub to be enabled and
repository health to be fresh.

`/drain/{runner_id}` stops new work from being assigned to a runner.

`/revoke/{runner_id}` closes and blocks a runner.

## Runner Lifecycle During Operation

### No Ready Runner

TCP and UDP SOCKS requests fail quickly with general SOCKS failure unless
`limits.wait_runner_timeout` is configured.

The server requests urgent dispatch when GitHub auto-dispatch is available.

### Runner Lost

The server marks a runner `LOST` when:

- WebSocket read fails;
- WebSocket write fails or times out;
- heartbeat timeout expires;
- unsupported protocol frame is received;
- the runner process exits.

Active TCP streams and UDP associations close. New work is routed to another
eligible runner.

### Runner Reconnect

A `LOST` runner can reconnect within `runner.reconnect_grace` if identity and
session token match. Reconnect keeps the registry record but does not restore
old stream IDs or UDP associations.

### Server Restart

Runner tokens and session tokens are in-memory. After a server restart, old
GitHub jobs from the previous daemon process cannot authenticate and should not
be treated as usable capacity.

For production GitHub dispatch, use the bundled workflow `run-name` and enable:

```yaml
github:
  cancel_stale_runs_on_start: true
```

Startup then cancels queued/in-progress runs whose `run-name` belongs to the
same `server.id`. If GitHub still reports stale runs while local ready/connecting
runners are below `runner.min_ready_runners`, recovery dispatch is allowed so
the daemon does not remain stuck without READY runners.

### Draining

A runner becomes `DRAINING` when:

- it sends `DRAINING`;
- it enters the configured drain window;
- an admin command drains it.

Draining runners do not receive new work unless emergency draining is enabled
and no ready runner exists.

## Logs

Text log format:

```text
ts=2026-07-06T10:00:00Z level=info event=runner_ready runner_id=r_xxx
```

JSON log format is enabled with:

```yaml
logging:
  json: true
```

Useful events:

```text
server_started
repo_preflight_ok
repo_preflight_failed
runner_dispatch
runner_hello
runner_ready
runner_draining
runner_lost
runner_dead
runner_expired
stream_open
stream_close
udp_association_open
udp_association_close
github_api_error
```

Sensitive field names are redacted by the logger.

## Troubleshooting

### SOCKS returns failure immediately

Check runner availability:

```sh
./egressd status
./egressd runners
```

Eligible runners must be `READY`, heartbeat-fresh, connected, under stream
limit, and outside the drain window.

### Destination rejected

Check:

- private/loopback/link-local deny settings;
- TCP `allow_ports`;
- UDP `udp_allow_ports`;
- whether the target domain resolves to a denied IP.

### GitHub dispatch does not happen

Check:

- `repo_health` in `/status`;
- `last_error` in `/status`;
- GitHub token permissions;
- workflow state;
- dispatch cooldown/backoff;
- queued and in-progress workflow run counts for this `server.id`.

After a reboot, stale old jobs should either be cancelled on startup or ignored
while local runner count is below `runner.min_ready_runners`.

### Runner repeatedly reconnects

Check tunnel reachability, WebSocket proxy timeouts, `tunnel.write_timeout`, and
server logs for `runner_lost` reasons.
