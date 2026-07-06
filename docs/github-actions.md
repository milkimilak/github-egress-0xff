# GitHub Actions

`egressd server` can start replacement runners through GitHub Actions
`workflow_dispatch`.

The GitHub integration handles:

- repository and workflow preflight;
- workflow dispatch;
- queued/in-progress workflow run limits;
- dispatch cooldown and rate-limit backoff;
- strict validation of connecting runners by `run_id`.

Network availability is still determined by the live tunnel and heartbeat.

## GitHub Token

Configure a token environment variable:

```sh
export GITHUB_PAT=ghp_xxx
```

Then reference it from config:

```yaml
github:
  enabled: true
  token_env: "GITHUB_PAT"
```

The token must be able to read repository/workflow metadata and dispatch the
workflow.

## Workflow Dispatch Request

Endpoint:

```text
POST /repos/{owner}/{repo}/actions/workflows/{workflow_id}/dispatches
```

Request body:

```json
{
  "ref": "main",
  "inputs": {
    "generation": "42",
    "reason": "startup",
    "server_id": "srv-main",
    "runner_id": "r_xxx",
    "runner_token": "rt_xxx",
    "target_url": "wss://example.com:8443/runner"
  }
}
```

The client treats `200 OK` and `204 No Content` as successful dispatch
responses.

## Workflow Example

```yaml
name: egress-runner

on:
  workflow_dispatch:
    inputs:
      generation:
        type: string
        required: true
      reason:
        type: string
        required: true
      server_id:
        type: string
        required: true
      runner_id:
        type: string
        required: true
      runner_token:
        type: string
        required: true
      target_url:
        type: string
        required: true

jobs:
  egress-runner:
    runs-on: ubuntu-latest
    timeout-minutes: 355
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-go@v5
        with:
          go-version: stable
      - name: Build
        run: |
          cd egressd
          go build -o egressd .
      - name: Run runner
        run: |
          ./egressd/egressd runner \
            --target "${{ inputs.target_url }}" \
            --token "${{ inputs.runner_token }}" \
            --runner-id "${{ inputs.runner_id }}" \
            --generation "${{ inputs.generation }}" \
            --server-id "${{ inputs.server_id }}" \
            --repo "${{ github.repository }}" \
            --ref "${{ github.ref_name }}" \
            --workflow "egress-runner.yml" \
            --run-id "${{ github.run_id }}" \
            --run-attempt "${{ github.run_attempt }}" \
            --job "${{ github.job }}" \
            --expected-lifetime 355m \
            --drain-before 15m \
            --hard-stop-before 2m
```

`timeout-minutes` must be below 360. The runner should stop before the job's hard
timeout so the server can drain or replace it cleanly.

## Server Config

```yaml
server:
  id: "srv-main"
  public_url: "wss://example.com:8443/runner"

github:
  enabled: true
  owner: "OWNER"
  repo: "github-egress"
  workflow_id: "egress-runner.yml"
  workflow_path: ".github/workflows/egress-runner.yml"
  ref: "main"
  token_env: "GITHUB_PAT"
  strict_repo_check: true
  dispatch_cooldown: "60s"
  max_queued_runs: 2
  max_in_progress_runs: 2
```

## Preflight

Preflight checks:

- token environment variable exists;
- owner, repo, workflow ID, and ref are configured;
- repository is accessible;
- workflow exists;
- workflow state is `active`;
- workflow path matches config;
- ref resolves to a commit;
- `expected_head_sha` matches when configured;
- strict mode uses a SHA ref or `expected_head_sha`;
- workflow file contains `workflow_dispatch`;
- workflow sets `timeout-minutes` below 360;
- workflow appears to run `egressd runner`;
- required secrets exist when configured.

Workflow content checks are conservative text checks. Runner identity is
validated again during `HELLO`.

## Strict Runner Validation

With `github.strict_repo_check: true`, the server validates connecting runner
metadata through:

```text
GET /repos/{owner}/{repo}/actions/runs/{run_id}
```

Validation includes:

- workflow path;
- expected head SHA when configured;
- branch/ref when applicable;
- rejected completed failure, cancelled, or timed-out runs.

## Dispatch Backoff

Dispatch is suppressed when:

- cooldown is active;
- GitHub backoff is active;
- queued runs exceed `github.max_queued_runs`;
- in-progress runs exceed `github.max_in_progress_runs`;
- ready plus connecting runners reach `runner.max_ready_runners`;
- repository health is stale or degraded.

Rate-limit handling order:

1. Honor `Retry-After`.
2. If `X-RateLimit-Remaining` is `0`, wait until `X-RateLimit-Reset`.
3. Otherwise use exponential backoff up to `github.dispatch_backoff_max`.

For `401` and `403`, auto-dispatch is disabled. Connected runners continue until
normal lifecycle handling closes them.

## Runner Token Handling

For each dispatch, the server creates:

- `runner_id`;
- generation;
- one-time initial token;
- token expiry from `runner.token_ttl`.

The first successful `HELLO` invalidates the initial token and returns a session
token for reconnects.

The dispatch input model passes the initial token to the workflow. Treat it as
sensitive:

- do not echo workflow inputs;
- avoid verbose shell tracing;
- keep `runner.token_ttl` short;
- revoke unexpected runners through the admin API.
