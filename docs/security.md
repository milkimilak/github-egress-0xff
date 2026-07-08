# Security

`egressd` is intended for controlled egress. It should not be exposed as an
unauthenticated public proxy.

## Listener Exposure

Default listeners:

```yaml
socks:
  listen: "127.0.0.1:1080"

admin:
  listen: "127.0.0.1:8080"

tunnel:
  listen: "127.0.0.1:8081"
```

Recommended exposure:

- keep SOCKS local unless there is a clear access-control boundary;
- keep admin local or behind an authenticated management plane;
- expose the runner endpoint through an authenticated/token-checked WebSocket
  path behind TLS on port `443`; keep the tunnel backend on localhost when a
  reverse proxy is available.

The admin API has no built-in authentication.

## SOCKS Bind Protection

An unspecified SOCKS bind, such as `0.0.0.0:1080`, requires:

```yaml
socks:
  listen: "0.0.0.0:1080"
  allow_public_bind: true
  username: "user"
  password: "strong-password"
```

An unspecified SOCKS bind without auth requires an additional explicit flag:

```yaml
socks:
  listen: "0.0.0.0:1080"
  allow_public_bind: true
  allow_unauthenticated_public_bind: true
```

Use unauthenticated non-local SOCKS only in isolated test networks. Config
validation guards unspecified binds; it does not classify a concrete interface
IP as public or private.

## Destination Policy

Default policy denies private, loopback, and link-local destinations.

TCP ports use:

```yaml
limits:
  allow_ports: [80, 443, 5222, 5223, 853]
```

UDP ports use:

```yaml
limits:
  udp_allow_ports: [53, 123, 443]
```

An empty TCP allowlist allows all TCP ports. An empty UDP allowlist denies UDP.

Address checks use Go `netip` classification:

- loopback;
- private;
- link-local unicast.

## DNS Handling

Domain names are resolved on the runner, not on the server. This keeps DNS
policy aligned with the actual egress environment.

For domain targets:

1. runner resolves the domain;
2. all returned IPs are policy-checked;
3. a checked IP is selected;
4. dial uses the checked IP literal.

The code avoids a check-then-dial pattern where policy resolves one address and
`net.Dial(domain:port)` performs a second DNS lookup.

## Token Model

Runner tokens are hashed in memory and compared in constant time.

Initial runner token:

- generated before dispatch;
- expires after `runner.token_ttl`;
- accepted once;
- invalidated after successful `HELLO`.

Session token:

- returned in `HELLO_OK`;
- used for reconnects;
- tied to the same runner record;
- expires after expected lifetime plus reconnect grace.

`DEAD`, `EXPIRED`, and `REVOKED` runners cannot reconnect.

## GitHub Workflow Inputs

The dispatch workflow receives a one-time runner token as an input. Workflow
inputs can appear in metadata or logs if the workflow prints them.

The standard runner workflow does not require GitHub repository secrets. The
runner token is not sourced from GitHub Secrets; it is delivered as
`workflow_dispatch.inputs.runner_token`.

The bundled workflow masks `runner_token` and `target_url` before the runner
step. The masking step reads values from `GITHUB_EVENT_PATH` instead of passing
them through the step `env:` block, because GitHub prints a step's environment
before `add-mask` can take effect. Its `run-name` includes only `server_id` and
`runner_id`, which are not secrets; this lets the server identify stale runs
from the same deployment without exposing credentials.

`github.required_secrets` only checks that configured repository secret names
exist for custom workflows. It is not part of the default token delivery path.

Operational rules:

- do not echo the runner token;
- avoid `set -x` around runner startup;
- keep the mask step before any command that could print inputs;
- do not pass token-bearing inputs through the masking step's `env:` block;
- keep token TTL short;
- revoke unexpected runner IDs.

## Logging

The logger redacts values whose field key contains:

```text
token
secret
authorization
password
```

Avoid placing secrets inside generic fields such as `message`.

## Backpressure

Backpressure limits are part of the security model. Slow clients and broken
tunnels should not create unbounded memory growth.

Bounded resources:

- tunnel outbound frame queue;
- per-stream server-to-client TCP buffer;
- runner stream queue;
- per-UDP-association response buffer;
- runner UDP queue.

On overflow, `egressd` closes the affected stream, association, or tunnel.

## Operational Checklist

- Keep SOCKS and admin on localhost unless externally protected.
- Use SOCKS auth for any non-local SOCKS bind, including concrete public
  interface addresses.
- Keep destination policy restrictive.
- Prefer pinned workflow refs in strict deployments.
- Keep runner token TTL short.
- Monitor `runner_lost`, `github_api_error`, and `repo_unhealthy`.
