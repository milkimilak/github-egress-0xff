# github-egress

`github-egress` provides a local SOCKS5 egress endpoint backed by ephemeral
GitHub Actions runners.

The `egressd` daemon runs on a target host, accepts reverse tunnels from
GitHub-hosted runners, and proxies selected TCP and UDP traffic through those
runners.

```text
application / service / VPN gateway
        |
        | SOCKS5
        v
127.0.0.1:1080
        |
        v
egressd server
        |
        | reverse WebSocket tunnel
        v
GitHub Actions runner
        |
        v
Internet
```

## Features

- One binary with two modes: `server` and `runner`.
- SOCKS5 `CONNECT` for TCP traffic.
- SOCKS5 `UDP ASSOCIATE` for UDP datagrams.
- Reverse WebSocket tunnel from runner to server.
- Runner heartbeat, reconnect, draining, expiry, and replacement dispatch.
- GitHub Actions `workflow_dispatch` integration.
- Repository/workflow preflight checks before dispatch.
- Server-scoped stale GitHub run cleanup for restart recovery.
- Local admin/status API.
- Safe defaults: localhost SOCKS, destination policy, bounded buffers, token
  redaction, and guardrails for unspecified unauthenticated SOCKS binds.

## Typical Use

`egressd` is useful when a host should send selected outbound connections through
a short-lived GitHub Actions runner instead of using its own direct egress path.

Common uses:

- integration tests that need GitHub-hosted runner egress;
- controlled comparison of direct egress versus CI-runner egress;
- temporary network diagnostics through a runner region/provider;
- selective application or gateway traffic through a bounded reverse tunnel.

This is not a general-purpose public proxy or anonymity service.

## Build

```sh
cd egressd
go test ./...
go build -o egressd .
```

On Windows, build with `go build -o egressd.exe .` and replace `./egressd` with
`.\egressd.exe` in commands.

## Quick Local Run

Create `egressd.yaml` in the repository root:

```yaml
server:
  id: "srv-local"
  public_url: "ws://127.0.0.1:8081/runner"

socks:
  listen: "127.0.0.1:1080"

tunnel:
  listen: "127.0.0.1:8081"
  token: "local-dev-token"
  transport: "websocket"

runner:
  min_ready_runners: 0

github:
  enabled: false

limits:
  deny_private_ips: false
  deny_loopback_ips: false
  deny_link_local_ips: false
  allow_ports: []
  udp_allow_ports: [53, 123, 443]
```

Terminal 1:

```sh
cd egressd
./egressd server --config ../egressd.yaml
```

Terminal 2:

```sh
cd egressd
./egressd runner \
  --target ws://127.0.0.1:8081/runner \
  --token local-dev-token \
  --runner-id r-local \
  --server-id srv-local \
  --generation 1
```

Test TCP through SOCKS:

```sh
curl --socks5 127.0.0.1:1080 https://ifconfig.me
```

## Running With GitHub Actions

In GitHub-backed mode, `egressd server` validates the configured repository and
workflow, creates a one-time runner token, and calls GitHub's workflow dispatch
API. The workflow starts `egressd runner`, which connects back to the server.

Minimal server command:

```sh
export GITHUB_PAT=<github-token>
./egressd server --config ./egressd.yaml
```

See [docs/github-actions.md](docs/github-actions.md) for workflow requirements,
preflight behavior, token handling, dispatch backoff, and restart recovery.

## Admin Commands

The admin API listens on `127.0.0.1:8080` by default.

```sh
./egressd status
./egressd runners
./egressd spawn
./egressd drain r_xxx
./egressd revoke r_xxx
```

Example status response:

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
  "last_error": ""
}
```

## Repository Layout

```text
.
|-- README.md
|-- docs/
`-- egressd/
    |-- main.go          # CLI entry point
    |-- config.go        # config defaults and validation
    |-- server.go        # server listeners, lifecycle, admin API
    |-- socks.go         # SOCKS5 TCP and UDP handling
    |-- registry.go      # runner state and selection
    |-- protocol.go      # tunnel frame protocol
    |-- tunnel.go        # WebSocket transport wrapper
    |-- stream.go        # server-side TCP streams
    |-- runner.go        # runner session and TCP forwarding
    |-- udp.go           # server-side UDP association relay
    |-- runner_udp.go    # runner-side UDP forwarding
    |-- security.go      # destination policy
    |-- github.go        # GitHub REST integration
    |-- log.go           # structured logging
    `-- egressd_test.go  # tests and local smoke scenarios
```

## Documentation

- [Documentation index](docs/README.md)
- [Architecture](docs/architecture.md)
- [Configuration](docs/configuration.md)
- [Operations](docs/operations.md)
- [Protocol](docs/protocol.md)
- [GitHub Actions](docs/github-actions.md)
- [Security](docs/security.md)
- [Testing](docs/testing.md)
- [Limitations](docs/limitations.md)

## License

See [LICENSE](LICENSE).
