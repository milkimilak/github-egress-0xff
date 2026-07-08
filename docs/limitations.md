# Limitations

## No Live TCP Migration

TCP streams are tied to the runner that accepted `TCP_OPEN`. If that runner is
lost, the stream closes. New SOCKS requests can use another ready runner.

## UDP Is Datagram Relay

UDP support implements SOCKS5 `UDP ASSOCIATE`. It does not provide reliability,
ordering, retransmission, congestion control, or QUIC-specific behavior.

SOCKS UDP fragments are accepted only in strict order per client and
destination. Ambiguous or out-of-order fragments are dropped.

## In-memory Registry

Runner records, generated tokens, session tokens, streams, and UDP associations
are stored in memory.

After server restart:

- existing tunnels are gone;
- runner session tokens are gone;
- active TCP streams are gone;
- active UDP associations are gone;
- GitHub dispatch can create replacements if configured.

Old GitHub jobs cannot authenticate after the server loses its in-memory token
state. With the bundled workflow `run-name` and
`github.cancel_stale_runs_on_start: true`, the server cancels stale jobs for the
same `server.id` during startup. Recovery dispatch also ignores stale remote run
limits while local runners are below `runner.min_ready_runners`.

## Admin API Has No Authentication

The admin API is intended for localhost or a separately protected management
plane. It exposes status and runner control operations without built-in auth.

## Workflow Token Exposure

Generated runner tokens are one-time and short-lived, but they are passed as
workflow inputs. Treat workflow inputs as sensitive and avoid printing them.
The bundled workflow masks token-bearing inputs before runner startup.

## Repository Preflight Is Conservative

Workflow file validation uses text checks for required properties such as
`workflow_dispatch`, `timeout-minutes`, and `egressd runner`. It is not a full
GitHub Actions YAML semantic validator.

## No Transparent Proxy or TUN Mode

Supported SOCKS commands:

- `CONNECT`;
- `UDP ASSOCIATE`.

Unsupported modes:

- SOCKS `BIND`;
- transparent proxy;
- TUN/IP packet forwarding;
- kernel routing integration;
- QUIC-aware tunnel semantics.

## No Metrics Exporter

The daemon exposes JSON admin status. It does not expose Prometheus metrics or a
metrics push integration.

## Single Server Authority

There is no shared persistent state, clustering, or leader election. Use one
authoritative server for a given `server.id`.

## Runner Reachability Required

GitHub-hosted runners must be able to reach `server.public_url`. Deployments
behind NAT or firewalls need a suitable public endpoint, reverse proxy, or
tunnel.
