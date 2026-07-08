package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

type GitHubClient struct {
	cfg    Config
	log    *Logger
	token  string
	client *http.Client

	dispatchMu   sync.Mutex
	mu           sync.Mutex
	lastDispatch time.Time
	backoffUntil time.Time
	backoff      time.Duration
	lastError    string
}

// Keep this pinned to the current GitHub REST API version used by the official
// examples. If GitHub advances the version, re-check workflow_dispatch response
// status/body and rate-limit headers before changing it.
const githubAPIVersion = "2026-03-10"

type GitHubHTTPError struct {
	StatusCode         int
	Message            string
	RetryAfter         time.Duration
	RateLimitRemaining string
	RateLimitReset     time.Time
}

func (e *GitHubHTTPError) Error() string {
	return fmt.Sprintf("github status=%d message=%s", e.StatusCode, e.Message)
}

type workflowRun struct {
	ID           int64     `json:"id"`
	Status       string    `json:"status"`
	Conclusion   string    `json:"conclusion"`
	DisplayTitle string    `json:"display_title"`
	CreatedAt    time.Time `json:"created_at"`
	HeadBranch   string    `json:"head_branch"`
	HeadSHA      string    `json:"head_sha"`
}

func NewGitHubClient(cfg Config, log *Logger) *GitHubClient {
	return &GitHubClient{
		cfg:    cfg,
		log:    log,
		token:  os.Getenv(cfg.GitHub.TokenEnv),
		client: &http.Client{Timeout: 20 * time.Second},
	}
}

func (g *GitHubClient) Preflight(ctx context.Context) error {
	if g.token == "" {
		return fmt.Errorf("github token env %s is not set", g.cfg.GitHub.TokenEnv)
	}
	if g.cfg.GitHub.Owner == "" || g.cfg.GitHub.Repo == "" || g.cfg.GitHub.WorkflowID == "" || g.cfg.GitHub.Ref == "" {
		return fmt.Errorf("github owner, repo, workflow_id, and ref are required")
	}

	var repo struct {
		FullName      string `json:"full_name"`
		DefaultBranch string `json:"default_branch"`
	}
	if err := g.getJSON(ctx, fmt.Sprintf("/repos/%s/%s", pathEscape(g.cfg.GitHub.Owner), pathEscape(g.cfg.GitHub.Repo)), &repo); err != nil {
		return fmt.Errorf("repository is not accessible: %w", err)
	}

	var workflow struct {
		ID    int64  `json:"id"`
		Name  string `json:"name"`
		Path  string `json:"path"`
		State string `json:"state"`
	}
	if err := g.getJSON(ctx, fmt.Sprintf("/repos/%s/%s/actions/workflows/%s", pathEscape(g.cfg.GitHub.Owner), pathEscape(g.cfg.GitHub.Repo), pathEscape(g.cfg.GitHub.WorkflowID)), &workflow); err != nil {
		return fmt.Errorf("workflow is not accessible: %w", err)
	}
	if workflow.State != "active" {
		return fmt.Errorf("workflow state is %q, expected active", workflow.State)
	}
	if g.cfg.GitHub.WorkflowPath != "" && workflow.Path != g.cfg.GitHub.WorkflowPath {
		return fmt.Errorf("workflow path is %q, expected %q", workflow.Path, g.cfg.GitHub.WorkflowPath)
	}

	headSHA, err := g.checkRef(ctx)
	if err != nil {
		return err
	}
	if g.cfg.GitHub.ExpectedHeadSHA != "" && !strings.EqualFold(headSHA, g.cfg.GitHub.ExpectedHeadSHA) {
		return fmt.Errorf("ref %s points to %s, expected %s", g.cfg.GitHub.Ref, headSHA, g.cfg.GitHub.ExpectedHeadSHA)
	}
	if g.cfg.GitHub.StrictRepoCheck && g.cfg.GitHub.ExpectedHeadSHA == "" && !isSHA(g.cfg.GitHub.Ref) {
		return fmt.Errorf("strict_repo_check requires github.expected_head_sha or a SHA ref, got %q", g.cfg.GitHub.Ref)
	}

	content, err := g.workflowContent(ctx, workflow.Path)
	if err != nil {
		return err
	}
	// This is a conservative text preflight, not a full YAML interpreter. It is
	// meant to catch common unsafe/misconfigured workflows before dispatch; exact
	// runner identity, repo/ref/workflow, version, and features are still
	// validated again during HELLO.
	if !strings.Contains(content, "workflow_dispatch") {
		return fmt.Errorf("workflow does not contain workflow_dispatch")
	}
	timeout, ok := workflowTimeout(content)
	if !ok {
		return fmt.Errorf("workflow must set jobs.<job_id>.timeout-minutes below 360")
	}
	if timeout >= 360 {
		return fmt.Errorf("workflow timeout-minutes is %d, expected less than 360", timeout)
	}
	if !strings.Contains(content, "egressd runner") {
		return fmt.Errorf("workflow does not appear to run egressd runner")
	}
	if strings.Contains(content, "runner_token") && !workflowMasksRunnerInputsSafely(content) {
		return fmt.Errorf("workflow passes runner_token but does not safely mask token-bearing inputs")
	}
	if g.cfg.GitHub.CancelStaleRunsOnStart && !hasServerScopedRunName(content) {
		return fmt.Errorf("github.cancel_stale_runs_on_start requires workflow run-name with server_id and runner_id")
	}
	if len(g.cfg.GitHub.RequiredSecrets) > 0 {
		if err := g.checkSecrets(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (g *GitHubClient) checkRef(ctx context.Context) (string, error) {
	var commit struct {
		SHA string `json:"sha"`
	}
	if err := g.getJSON(ctx, fmt.Sprintf("/repos/%s/%s/commits/%s", pathEscape(g.cfg.GitHub.Owner), pathEscape(g.cfg.GitHub.Repo), pathEscape(g.cfg.GitHub.Ref)), &commit); err != nil {
		return "", fmt.Errorf("ref %q is not accessible: %w", g.cfg.GitHub.Ref, err)
	}
	if commit.SHA == "" {
		return "", fmt.Errorf("ref %q did not resolve to a commit", g.cfg.GitHub.Ref)
	}
	return commit.SHA, nil
}

func (g *GitHubClient) workflowContent(ctx context.Context, path string) (string, error) {
	var contents struct {
		Encoding string `json:"encoding"`
		Content  string `json:"content"`
	}
	endpoint := fmt.Sprintf("/repos/%s/%s/contents/%s?ref=%s",
		pathEscape(g.cfg.GitHub.Owner),
		pathEscape(g.cfg.GitHub.Repo),
		escapePathSegments(strings.TrimPrefix(path, "/")),
		url.QueryEscape(g.cfg.GitHub.Ref),
	)
	if err := g.getJSON(ctx, endpoint, &contents); err != nil {
		return "", fmt.Errorf("workflow content is not accessible at ref %s: %w", g.cfg.GitHub.Ref, err)
	}
	if contents.Encoding != "base64" {
		return "", fmt.Errorf("unexpected workflow content encoding %q", contents.Encoding)
	}
	raw := strings.ReplaceAll(contents.Content, "\n", "")
	data, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return "", fmt.Errorf("decode workflow content: %w", err)
	}
	return string(data), nil
}

func (g *GitHubClient) checkSecrets(ctx context.Context) error {
	var response struct {
		Secrets []struct {
			Name string `json:"name"`
		} `json:"secrets"`
	}
	endpoint := fmt.Sprintf("/repos/%s/%s/actions/secrets?per_page=100", pathEscape(g.cfg.GitHub.Owner), pathEscape(g.cfg.GitHub.Repo))
	if err := g.getJSON(ctx, endpoint, &response); err != nil {
		return fmt.Errorf("check required secrets: %w", err)
	}
	seen := make(map[string]bool, len(response.Secrets))
	for _, secret := range response.Secrets {
		seen[secret.Name] = true
	}
	missing := []string{}
	for _, required := range g.cfg.GitHub.RequiredSecrets {
		if !seen[required] {
			missing = append(missing, required)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing required GitHub secrets: %s", strings.Join(missing, ", "))
	}
	return nil
}

func (g *GitHubClient) ValidateRun(ctx context.Context, hello HelloPayload) error {
	if hello.RunID == "" {
		return fmt.Errorf("run_id is required in strict mode")
	}
	var run struct {
		ID         int64  `json:"id"`
		Event      string `json:"event"`
		Status     string `json:"status"`
		Conclusion string `json:"conclusion"`
		HeadBranch string `json:"head_branch"`
		HeadSHA    string `json:"head_sha"`
		Path       string `json:"path"`
	}
	endpoint := fmt.Sprintf("/repos/%s/%s/actions/runs/%s", pathEscape(g.cfg.GitHub.Owner), pathEscape(g.cfg.GitHub.Repo), pathEscape(hello.RunID))
	if err := g.getJSON(ctx, endpoint, &run); err != nil {
		return fmt.Errorf("run_id %s is not accessible: %w", hello.RunID, err)
	}
	if run.Path != "" && g.cfg.GitHub.WorkflowPath != "" && run.Path != g.cfg.GitHub.WorkflowPath {
		return fmt.Errorf("run workflow path %q does not match %q", run.Path, g.cfg.GitHub.WorkflowPath)
	}
	if g.cfg.GitHub.ExpectedHeadSHA != "" && !strings.EqualFold(run.HeadSHA, g.cfg.GitHub.ExpectedHeadSHA) {
		return fmt.Errorf("run head_sha %s does not match expected %s", run.HeadSHA, g.cfg.GitHub.ExpectedHeadSHA)
	}
	if g.cfg.GitHub.Ref != "" && !isSHA(g.cfg.GitHub.Ref) && run.HeadBranch != "" && run.HeadBranch != g.cfg.GitHub.Ref {
		return fmt.Errorf("run head_branch %q does not match ref %q", run.HeadBranch, g.cfg.GitHub.Ref)
	}
	if run.Conclusion == "cancelled" || run.Conclusion == "timed_out" || run.Conclusion == "failure" {
		return fmt.Errorf("run already completed with conclusion %q", run.Conclusion)
	}
	return nil
}

func (g *GitHubClient) Dispatch(ctx context.Context, registry *RunnerRegistry, reason string) error {
	// Multiple server paths can request a runner at once: startup, SOCKS fast
	// failure, heartbeat loss, and lifecycle min-ready checks. Serialize the
	// complete check/count/create/dispatch sequence so they cannot all observe
	// the same pre-cooldown state and burst several GitHub runs in parallel.
	g.dispatchMu.Lock()
	defer g.dispatchMu.Unlock()

	g.mu.Lock()
	now := time.Now()
	if !g.lastDispatch.IsZero() && now.Sub(g.lastDispatch) < g.cfg.GitHub.DispatchCooldown.Duration {
		g.mu.Unlock()
		g.log.Debug("runner_dispatch_suppressed", "reason", reason, "cause", "cooldown")
		return nil
	}
	if !g.backoffUntil.IsZero() && now.Before(g.backoffUntil) {
		until := g.backoffUntil
		g.mu.Unlock()
		g.log.Debug("runner_dispatch_suppressed", "reason", reason, "cause", "backoff", "until", until.UTC().Format(time.RFC3339))
		return nil
	}
	g.mu.Unlock()

	localReady := registry.ReadyCount()
	localConnecting := registry.ConnectingCount()
	minReady := g.cfg.Runner.MinReadyRunners
	localRecovery := minReady > 0 && localReady+localConnecting < minReady

	if g.cfg.GitHub.MaxQueuedRuns > 0 {
		count, err := g.workflowRunCount(ctx, "queued")
		if err != nil {
			return err
		}
		if count >= g.cfg.GitHub.MaxQueuedRuns {
			if localRecovery {
				g.log.Warn("runner_dispatch_remote_limit_ignored", "reason", reason, "status", "queued", "count", count, "local_ready", localReady, "local_connecting", localConnecting, "min_ready", minReady)
			} else {
				g.log.Debug("runner_dispatch_suppressed", "reason", reason, "cause", "max_queued_runs", "count", count)
				return nil
			}
		}
	}
	if g.cfg.GitHub.MaxInProgressRuns > 0 {
		count, err := g.workflowRunCount(ctx, "in_progress")
		if err != nil {
			return err
		}
		if count >= g.cfg.GitHub.MaxInProgressRuns {
			if localRecovery {
				g.log.Warn("runner_dispatch_remote_limit_ignored", "reason", reason, "status", "in_progress", "count", count, "local_ready", localReady, "local_connecting", localConnecting, "min_ready", minReady)
			} else {
				g.log.Debug("runner_dispatch_suppressed", "reason", reason, "cause", "max_in_progress_runs", "count", count)
				return nil
			}
		}
	}

	generation := int(time.Now().Unix())
	runnerID, token, err := registry.CreatePending(reason, generation, g.cfg.Runner.ExpectedLifetime.Duration)
	if err != nil {
		return err
	}
	body := map[string]any{
		"ref": g.cfg.GitHub.Ref,
		"inputs": map[string]string{
			"generation":   fmt.Sprint(generation),
			"reason":       reason,
			"server_id":    g.cfg.Server.ID,
			"runner_id":    runnerID,
			"runner_token": token,
			"target_url":   g.cfg.Server.PublicURL,
		},
	}
	// workflow_dispatch inputs are intentionally tiny: GitHub limits top-level
	// input properties to 25 and the payload to 65,535 characters. Inputs also
	// surface in workflow metadata, so do not place long-lived secrets or bulky
	// bootstrap data here.
	data, _ := json.Marshal(body)
	endpoint := fmt.Sprintf("/repos/%s/%s/actions/workflows/%s/dispatches", pathEscape(g.cfg.GitHub.Owner), pathEscape(g.cfg.GitHub.Repo), pathEscape(g.cfg.GitHub.WorkflowID))
	resp, err := g.request(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		g.setDispatchBackoff(nil)
		if rec := registry.Get(runnerID); rec != nil {
			registry.MarkDead(rec, "dispatch_failed")
		}
		return err
	}
	defer resp.Body.Close()
	// Current GitHub REST docs for 2026-03-10 return 200 with workflow_run_id
	// and run URLs. Keep 204 as a legacy success for older deployments/proxies
	// that still expose the historical no-content behavior.
	if !isWorkflowDispatchSuccess(resp.StatusCode) {
		httpErr := githubResponseError(resp)
		g.setDispatchBackoff(httpErr)
		if rec := registry.Get(runnerID); rec != nil {
			registry.MarkDead(rec, "dispatch_failed")
		}
		return httpErr
	}
	registry.MarkDispatched(runnerID)
	runID := int64(0)
	if resp.StatusCode == http.StatusOK {
		var dispatchResponse struct {
			WorkflowRunID int64 `json:"workflow_run_id"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&dispatchResponse)
		runID = dispatchResponse.WorkflowRunID
	}
	g.mu.Lock()
	g.lastDispatch = time.Now()
	g.backoff = 0
	g.backoffUntil = time.Time{}
	g.lastError = ""
	g.mu.Unlock()
	if runID > 0 {
		g.log.Info("runner_dispatch", "reason", reason, "generation", generation, "runner_id", runnerID, "run_id", runID)
	} else {
		g.log.Info("runner_dispatch", "reason", reason, "generation", generation, "runner_id", runnerID)
	}
	return nil
}

func isWorkflowDispatchSuccess(status int) bool {
	return status == http.StatusOK || status == http.StatusNoContent
}

func (g *GitHubClient) workflowRunCount(ctx context.Context, status string) (int, error) {
	runs, err := g.workflowRuns(ctx, status)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, run := range runs {
		if g.ownedWorkflowRun(run) {
			count++
		}
	}
	return count, nil
}

func (g *GitHubClient) workflowRuns(ctx context.Context, status string) ([]workflowRun, error) {
	var response struct {
		WorkflowRuns []workflowRun `json:"workflow_runs"`
	}
	endpoint := fmt.Sprintf("/repos/%s/%s/actions/workflows/%s/runs?branch=%s&status=%s&per_page=100",
		pathEscape(g.cfg.GitHub.Owner),
		pathEscape(g.cfg.GitHub.Repo),
		pathEscape(g.cfg.GitHub.WorkflowID),
		url.QueryEscape(g.cfg.GitHub.Ref),
		url.QueryEscape(status),
	)
	if err := g.getJSON(ctx, endpoint, &response); err != nil {
		return nil, err
	}
	return response.WorkflowRuns, nil
}

func (g *GitHubClient) ownedWorkflowRun(run workflowRun) bool {
	if g.cfg.Server.ID == "" {
		return true
	}
	// The bundled workflow sets run-name to:
	//   egress-runner <server_id> <runner_id>
	// Filtering on that marker avoids counting/cancelling runs that belong to a
	// different egressd server sharing the same repository.
	return strings.HasPrefix(run.DisplayTitle, "egress-runner "+g.cfg.Server.ID+" ")
}

func (g *GitHubClient) CancelStaleRuns(ctx context.Context) error {
	for _, status := range []string{"queued", "in_progress"} {
		runs, err := g.workflowRuns(ctx, status)
		if err != nil {
			return err
		}
		for _, run := range runs {
			if !g.ownedWorkflowRun(run) {
				continue
			}
			if err := g.cancelWorkflowRun(ctx, run.ID); err != nil {
				return err
			}
			g.log.Info("github_run_cancel_requested", "run_id", run.ID, "status", status, "reason", "startup_stale")
		}
	}
	return nil
}

func (g *GitHubClient) cancelWorkflowRun(ctx context.Context, runID int64) error {
	if runID <= 0 {
		return nil
	}
	endpoint := fmt.Sprintf("/repos/%s/%s/actions/runs/%d/cancel",
		pathEscape(g.cfg.GitHub.Owner),
		pathEscape(g.cfg.GitHub.Repo),
		runID,
	)
	resp, err := g.request(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusConflict {
		return nil
	}
	return githubResponseError(resp)
}

func (g *GitHubClient) setDispatchBackoff(httpErr *GitHubHTTPError) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if httpErr != nil {
		g.lastError = httpErr.Error()
		// GitHub's retry guidance is ordered: Retry-After first, then
		// X-RateLimit-Reset when remaining is 0, then exponential backoff for
		// secondary/abuse limits. Do not tight-loop dispatch when this path runs.
		if httpErr.RetryAfter > 0 {
			g.backoff = httpErr.RetryAfter
			g.backoffUntil = time.Now().Add(g.backoff)
			return
		}
		if httpErr.RateLimitRemaining == "0" && !httpErr.RateLimitReset.IsZero() {
			wait := time.Until(httpErr.RateLimitReset)
			if wait > 0 {
				g.backoff = wait
				g.backoffUntil = time.Now().Add(wait)
				return
			}
		}
	}
	if g.backoff <= 0 {
		g.backoff = g.cfg.GitHub.DispatchCooldown.Duration
		if g.backoff <= 0 {
			g.backoff = 30 * time.Second
		}
	} else {
		g.backoff *= 2
	}
	maxBackoff := g.cfg.GitHub.DispatchBackoffMax.Duration
	if maxBackoff <= 0 {
		maxBackoff = 10 * time.Minute
	}
	if g.backoff > maxBackoff {
		g.backoff = maxBackoff
	}
	g.backoffUntil = time.Now().Add(g.backoff)
}

func (g *GitHubClient) getJSON(ctx context.Context, endpoint string, out any) error {
	resp, err := g.request(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		err := githubResponseError(resp)
		g.setDispatchBackoff(err)
		return err
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (g *GitHubClient) request(ctx context.Context, method, endpoint string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, "https://api.github.com"+endpoint, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", githubAPIVersion)
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}
	if g.token != "" {
		req.Header.Set("Authorization", "Bearer "+g.token)
	}
	return g.client.Do(req)
}

func responseMessage(resp *http.Response) string {
	// Call only once per response: this consumes the body. All callers either
	// return the error immediately or have no further need to decode the payload.
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if len(data) == 0 {
		return resp.Status
	}
	var payload struct {
		Message string `json:"message"`
	}
	if err := json.Unmarshal(data, &payload); err == nil && payload.Message != "" {
		return payload.Message
	}
	return strings.TrimSpace(string(data))
}

func githubResponseError(resp *http.Response) *GitHubHTTPError {
	err := &GitHubHTTPError{
		StatusCode:         resp.StatusCode,
		Message:            responseMessage(resp),
		RateLimitRemaining: resp.Header.Get("X-RateLimit-Remaining"),
	}
	if retryAfter := resp.Header.Get("Retry-After"); retryAfter != "" {
		if seconds, parseErr := strconv.Atoi(retryAfter); parseErr == nil && seconds > 0 {
			err.RetryAfter = time.Duration(seconds) * time.Second
		}
	}
	if reset := resp.Header.Get("X-RateLimit-Reset"); reset != "" {
		if unix, parseErr := strconv.ParseInt(reset, 10, 64); parseErr == nil && unix > 0 {
			err.RateLimitReset = time.Unix(unix, 0)
		}
	}
	return err
}

func isGitHubAuthError(err error) bool {
	httpErr, ok := err.(*GitHubHTTPError)
	if !ok {
		return false
	}
	return httpErr.StatusCode == http.StatusUnauthorized || httpErr.StatusCode == http.StatusForbidden
}

func (g *GitHubClient) LastDispatch() time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.lastDispatch
}

func (g *GitHubClient) LastError() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.lastError
}

func workflowTimeout(content string) (int, bool) {
	re := regexp.MustCompile(`(?m)^\s*timeout-minutes:\s*([0-9]+)\s*$`)
	m := re.FindStringSubmatch(content)
	if len(m) != 2 {
		return 0, false
	}
	var timeout int
	_, err := fmt.Sscanf(m[1], "%d", &timeout)
	return timeout, err == nil
}

func hasServerScopedRunName(content string) bool {
	return strings.Contains(content, "run-name:") &&
		strings.Contains(content, "egress-runner") &&
		strings.Contains(content, "inputs.server_id") &&
		strings.Contains(content, "inputs.runner_id")
}

func workflowMasksRunnerInputsSafely(content string) bool {
	block := workflowStepBlock(content, "Mask runner inputs")
	if block == "" || !strings.Contains(block, "add-mask") || !strings.Contains(block, "GITHUB_EVENT_PATH") {
		return false
	}
	// GitHub prints a step's `env:` block before the script runs. Passing
	// workflow_dispatch inputs into the masking step through env therefore leaks
	// the values into public logs before add-mask can take effect.
	if strings.Contains(block, "inputs.runner_token") ||
		strings.Contains(block, "inputs.target_url") ||
		strings.Contains(block, "RUNNER_TOKEN:") ||
		strings.Contains(block, "TARGET_URL:") {
		return false
	}
	return true
}

func workflowStepBlock(content, stepName string) string {
	lines := strings.Split(content, "\n")
	start := -1
	for i, line := range lines {
		if strings.Contains(line, "name: "+stepName) || strings.Contains(line, `name: "`+stepName+`"`) || strings.Contains(line, `name: '`+stepName+`'`) {
			start = i
			break
		}
	}
	if start == -1 {
		return ""
	}
	end := len(lines)
	for i := start + 1; i < len(lines); i++ {
		if strings.Contains(lines[i], "- name:") {
			end = i
			break
		}
	}
	return strings.Join(lines[start:end], "\n")
}

func pathEscape(value string) string {
	return url.PathEscape(value)
}

func escapePathSegments(path string) string {
	parts := strings.Split(path, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}
	return strings.Join(parts, "/")
}

func isSHA(value string) bool {
	if len(value) != 40 {
		return false
	}
	for _, r := range value {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') && (r < 'A' || r > 'F') {
			return false
		}
	}
	return true
}
