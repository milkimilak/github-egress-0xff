# Configuration

`egressd server` reads YAML config:

```sh
./egressd server --config ./egressd.yaml
```

Fields omitted from YAML use defaults from `DefaultConfig()`.

For production, keep the runtime config outside the source checkout, for example
`/etc/egressd/egressd.yaml`. The repository should contain workflow code and
documentation, not host-specific tokens, ports, or strict `expected_head_sha`
values.

## Example

```yaml
server:
  id: "srv-main"
  public_url: "wss://example.com/runner"
  shutdown_grace: "10s"

socks:
  listen: "127.0.0.1:1080"
  allow_public_bind: false
  allow_unauthenticated_public_bind: false
  username: ""
  password: ""

tunnel:
  listen: "127.0.0.1:8081"
  token: "long-random-shared-token"
  transport: "websocket"
  max_frame_size: 1048576
  outbound_queue_frames: 1024
  read_timeout: "60s"
  write_timeout: "60s"

runner:
  expected_lifetime: "355m"
  prewarm_before: "25m"
  drain_before: "15m"
  hard_stop_before: "2m"
  token_ttl: "10m"
  heartbeat_interval: "5s"
  heartbeat_timeout: "30s"
  reconnect_grace: "90s"
  connect_deadline: "5m"
  max_ready_runners: 3
  min_ready_runners: 1
  max_streams_per_runner: 256
  emergency_use_draining: false

github:
  enabled: true
  owner: "OWNER"
  repo: "github-egress"
  workflow_id: "egress-runner.yml"
  workflow_path: ".github/workflows/egress-runner.yml"
  ref: "main"
  token_env: "GITHUB_PAT"
  strict_repo_check: false
  expected_head_sha: ""
  allow_degraded_start: false
  dispatch_cooldown: "60s"
  dispatch_backoff_max: "10m"
  max_queued_runs: 3
  max_in_progress_runs: 3
  cancel_stale_runs_on_start: false
  required_secrets: []

limits:
  deny_private_ips: true
  deny_loopback_ips: true
  deny_link_local_ips: true
  allow_ports: [80, 443, 5222, 5223, 853]
  udp_allow_ports: [53, 123, 443]
  max_conn_per_client: 64
  max_total_streams: 1024
  connect_timeout: "15s"
  idle_stream_timeout: "10m"
  udp_idle_timeout: "2m"
  udp_fragment_timeout: "5s"
  udp_max_datagram_size: 65507
  udp_per_association_buffer: 1048576
  tcp_keepalive: "30s"
  wait_runner_timeout: "0s"
  per_stream_buffer: 1048576
  per_runner_buffer: 33554432

logging:
  level: "info"
  json: false

admin:
  listen: "127.0.0.1:8080"
```

## `server`

`id`
: Server identity expected by runners.

`public_url`
: WebSocket URL that runners use to reach the server. GitHub dispatch passes this
  value to the workflow. Use the `/runner` path.

`shutdown_grace`
: Time to wait after sending `GOAWAY` during shutdown.

## `socks`

`listen`
: SOCKS5 listen address. Default is `127.0.0.1:1080`.

`allow_public_bind`
: Required when binding SOCKS to an unspecified address such as `0.0.0.0`,
  `[::]`, or `:1080`. The current validation does not classify a concrete
  interface IP as public or private.

`allow_unauthenticated_public_bind`
: Required in addition to `allow_public_bind` when an unspecified SOCKS bind has
  no username/password auth.

`username`, `password`
: Optional SOCKS5 username/password auth. If either is set, password auth is
  required by the SOCKS handshake. The unspecified-bind safety check treats auth
  as configured only when both username and password are non-empty.

## `tunnel`

`listen`
: WebSocket tunnel listen address. The default is a localhost backend intended
  for a TLS reverse proxy on standard HTTPS port `443`. If you expose the
  tunnel listener directly, bind it explicitly and protect it at the network
  edge.

`token`
: Static token for manual/local runner mode. GitHub dispatch uses generated
  one-time runner tokens.

`transport`
: Must be `websocket`.

`max_frame_size`
: Maximum tunnel frame payload size in bytes.

`outbound_queue_frames`
: Maximum queued outbound WebSocket frames per tunnel.

`read_timeout`, `write_timeout`
: Per-frame WebSocket read/write timeouts.

## `runner`

`expected_lifetime`
: Expected runner job lifetime. Keep this lower than the GitHub job timeout.

`prewarm_before`
: When to dispatch a replacement before expected lifetime ends.

`drain_before`
: When a runner stops receiving new work.

`hard_stop_before`
: Final window before job end. Draining runners are not selected for new work in
  this window.

`token_ttl`
: Lifetime for generated initial runner tokens.

`heartbeat_interval`, `heartbeat_timeout`
: Runner heartbeat cadence and server-side timeout.

`reconnect_grace`
: Time window in which a `LOST` runner can reconnect with the same identity.

`connect_deadline`
: Maximum time a dispatched runner may remain `NEW`/`CONNECTING`.

`max_ready_runners`, `min_ready_runners`
: Runner pool bounds used by lifecycle dispatch decisions.

`max_streams_per_runner`
: Maximum active TCP streams plus UDP associations on one runner.

`emergency_use_draining`
: Allows a draining runner to receive new work only when no ready runner exists
  and the runner is outside the hard-stop window.

## `github`

`enabled`
: Enables repository preflight and workflow dispatch.

`owner`, `repo`, `workflow_id`, `workflow_path`, `ref`
: Repository and workflow identity.

`token_env`
: Environment variable containing the GitHub token.

`strict_repo_check`
: Enables strict startup checks and runner `run_id` validation. With a branch
  ref such as `main`, set `expected_head_sha`; otherwise preflight rejects the
  config. Alternatively set `ref` to a commit SHA.

`expected_head_sha`
: Optional pinned commit SHA for strict deployments.

`allow_degraded_start`
: Allows listeners to start when repository preflight fails. Auto-dispatch stays
  disabled after the failed preflight. When `strict_repo_check` is enabled, the
  periodic repository health check can re-enable auto-dispatch after health
  recovers; without strict mode, restart the server after fixing the repository
  or token issue.

`dispatch_cooldown`, `dispatch_backoff_max`
: Dispatch throttling controls.

`max_queued_runs`, `max_in_progress_runs`
: Limits used to avoid dispatch storms. Runs are counted only when the workflow
  `run-name` belongs to this `server.id`, using the bundled
  `egress-runner <server_id> <runner_id>` naming convention.

`cancel_stale_runs_on_start`
: Best-effort startup cleanup for queued/in-progress GitHub runs whose
  `run-name` belongs to this `server.id`. Enable it for single-server
  production deployments so jobs from a previous daemon process do not keep
  retrying with credentials that were lost on restart.

`required_secrets`
: Optional preflight policy for custom workflows. Standard `egressd` runner
  dispatch does not require repository secrets: `runner_token` and `target_url`
  are sent through `workflow_dispatch.inputs`. If names are listed here, the
  server only checks that those repository secrets exist; it never reads their
  values.

## `limits`

`deny_private_ips`, `deny_loopback_ips`, `deny_link_local_ips`
: Destination address filters.

`allow_ports`
: TCP destination port allowlist. Empty means TCP ports are unrestricted.

`udp_allow_ports`
: UDP destination port allowlist. Empty means UDP is denied.

`max_conn_per_client`
: Maximum simultaneous SOCKS TCP client connections per client IP.

`max_total_streams`
: Global TCP stream limit.

`connect_timeout`
: Timeout for runner `TCP_OPEN` / `UDP_ASSOC` response and outbound dial.

`idle_stream_timeout`
: TCP stream read/write idle timeout.

`udp_idle_timeout`
: UDP association idle timeout.

`udp_fragment_timeout`
: Timeout for SOCKS UDP fragment reassembly.

`udp_max_datagram_size`
: Maximum UDP datagram payload size.

`udp_per_association_buffer`
: Server-side buffer budget for queued UDP responses to a SOCKS client.

`tcp_keepalive`
: TCP keepalive period for local and outbound TCP sockets.

`wait_runner_timeout`
: Optional wait time for a runner to become available before failing a SOCKS
  request. Default `0s` fails immediately.

`per_stream_buffer`
: Server-side per-stream buffer budget for runner-to-client TCP data.

`per_runner_buffer`
: Reserved config field for per-runner aggregate buffering policy.

## `logging`

`level`
: `debug`, `info`, `warn`, or `error`.

`json`
: Emits JSON logs when true.

## `admin`

`listen`
: Admin HTTP listen address. Keep this on localhost unless protected by an
  external authenticated control plane.
