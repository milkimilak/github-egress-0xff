# github-egress

`github-egress` is an experimental GitHub Actions based egress relay.

It connects a target node, such as a VPS or VPN gateway, to ephemeral GitHub-hosted runners using reverse tunnels. Selected outbound traffic can then leave through the runner network instead of leaving directly from the original server.

```text
target node / VPS / VPN gateway
        ⇄ reverse tunnel
GitHub-hosted runner
        ⇄ Internet
```

The project is built around the fact that GitHub-hosted runners are temporary. A runner has a limited lifetime, so the system should not depend on a single long-lived process. Instead, it tries to keep the egress path alive by preparing a replacement runner before the current one exits, switching traffic to the new tunnel when possible, and reconnecting after unexpected disconnects.

## What it does

* starts an outbound tunnel from a GitHub Actions runner to a target node
* uses the runner as a temporary egress point for selected traffic
* keeps the target node reachable without exposing it as the final outbound address
* detects runner shutdowns and tunnel drops
* starts a replacement runner before the current one reaches its lifetime limit
* attempts to restore the egress path after interruptions
* supports controlled experiments with exit IP changes, routing behavior, and tunnel handoff

## Example use cases

* changing the observed outbound address of a test VPN gateway
* routing selected service traffic through an ephemeral CI runner
* testing how external services react to GitHub-hosted runner egress
* building temporary egress paths for integration tests
* validating reconnect and failover behavior for reverse tunnels
* comparing direct server egress vs CI-runner egress

## Non-goals

This project is not an open proxy, public VPN, CDN, spam relay, scanner, DDoS tool, or production anonymity service.

It is intended for controlled, authenticated, rate-limited use where the traffic is explicitly selected and the tunnel exists only for bounded experiments or development workflows.
