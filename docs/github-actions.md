# GitHub Actions

`egressd server` can start replacement runners through GitHub Actions
`workflow_dispatch`.

The GitHub integration handles:

- repository and workflow preflight;
- workflow dispatch;
- queued/in-progress workflow run limits;
- server-scoped stale run cleanup on startup, when enabled;
- dispatch cooldown and rate-limit backoff;
- strict validation of connecting runners by `run_id`.

Network availability is still determined by the live tunnel and heartbeat.

## GitHub Token

Configure a token environment variable:

```sh
export GITHUB_PAT=<github-token>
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
    "target_url": "wss://example.com/runner"
  }
}
```

The client treats `200 OK` and `204 No Content` as successful dispatch
responses. Current GitHub REST API documentation returns `200 OK` with run
metadata for this endpoint; older API behavior returned `204 No Content`.

## Workflow Example

```yaml
name: egress-runner
run-name: egress-runner ${{ inputs.server_id }} ${{ inputs.runner_id }}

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
      - name: Mask runner inputs
        run: |
          python3 - <<'PY'
          import json
          import os

          with open(os.environ["GITHUB_EVENT_PATH"], encoding="utf-8") as fh:
              inputs = json.load(fh).get("inputs", {})

          for name in ("target_url", "runner_token"):
              value = inputs.get(name, "")
              if value:
                  print(f"::add-mask::{value}", flush=True)
          PY
      - name: Run runner
        env:
          TARGET_URL: ${{ inputs.target_url }}
          RUNNER_TOKEN: ${{ inputs.runner_token }}
          RUNNER_ID: ${{ inputs.runner_id }}
          GENERATION: ${{ inputs.generation }}
          SERVER_ID: ${{ inputs.server_id }}
        run: |
          ./egressd/egressd runner \
            --target "$TARGET_URL" \
            --token "$RUNNER_TOKEN" \
            --runner-id "$RUNNER_ID" \
            --generation "$GENERATION" \
            --server-id "$SERVER_ID" \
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
  public_url: "wss://example.com/runner"

github:
  enabled: true
  owner: "OWNER"
  repo: "github-egress"
  workflow_id: "egress-runner.yml"
  workflow_path: ".github/workflows/egress-runner.yml"
  ref: "main"
  token_env: "GITHUB_PAT"
  strict_repo_check: false
  dispatch_cooldown: "60s"
  max_queued_runs: 3
  max_in_progress_runs: 3
  cancel_stale_runs_on_start: true
```

For strict deployments using a branch ref, pin the expected commit:

```yaml
github:
  ref: "main"
  strict_repo_check: true
  expected_head_sha: "0123456789abcdef0123456789abcdef01234567"
```

Strict mode also accepts a commit SHA directly as `ref`. If `github.ref` is a
SHA, the runner command must pass that same SHA as `--ref`; the branch-oriented
workflow example below uses `${{ github.ref_name }}` and is intended for branch
refs.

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
- workflows that pass `runner_token` mask token-bearing inputs before the runner
  step and do not pass those inputs through the masking step's `env:` block;
- `cancel_stale_runs_on_start` deployments use a `run-name` containing
  `inputs.server_id` and `inputs.runner_id`;
- names listed in `github.required_secrets` exist, when that policy is used.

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

Queued/in-progress run limits are scoped by workflow `run-name`. The bundled
workflow names runs as `egress-runner <server_id> <runner_id>`, so a server does
not count runs belonging to a different `server.id`. If local ready/connecting
runners are below `runner.min_ready_runners`, recovery dispatch is allowed even
when stale remote runs still appear in GitHub.

When `github.cancel_stale_runs_on_start: true`, startup preflight is followed by
best-effort cancellation of queued/in-progress runs whose `run-name` belongs to
the same `server.id`. This prevents old jobs from retrying with credentials that
were lost during a server restart.

Rate-limit handling order:

1. Honor `Retry-After`.
2. If `X-RateLimit-Remaining` is `0`, wait until `X-RateLimit-Reset`.
3. Otherwise use exponential backoff up to `github.dispatch_backoff_max`.

For `401` and `403`, auto-dispatch is disabled. Connected runners continue until
normal lifecycle handling closes them.

If startup preflight fails with `github.allow_degraded_start: true`,
auto-dispatch remains disabled. Periodic health checks re-enable it only when
`github.strict_repo_check` is enabled; otherwise restart the server after fixing
the repository or token issue.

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
- mask token-bearing inputs before runner startup;
- keep `runner.token_ttl` short;
- revoke unexpected runners through the admin API.

The standard runner workflow does not require GitHub repository secrets.
`runner_token` is not read from GitHub Secrets: the server generates it for each
dispatch and sends it as `${{ inputs.runner_token }}`.

`github.required_secrets` is only a preflight policy for custom workflows. If it
is configured, the server checks that the listed repository secret names exist;
it does not read their values and does not use them to start the runner.
