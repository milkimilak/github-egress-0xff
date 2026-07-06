package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

const version = "0.1.0"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	switch os.Args[1] {
	case "server":
		if err := runServerCommand(ctx, os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	case "runner":
		if err := runRunnerCommand(ctx, os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	case "status", "runners", "spawn", "drain", "revoke":
		if err := runAdminCommand(ctx, os.Args[1], os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	case "version", "--version", "-version":
		fmt.Println(version)
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage:")
	fmt.Fprintln(os.Stderr, "  egressd server --config ./egressd.yaml")
	fmt.Fprintln(os.Stderr, "  egressd runner --target ws://host:8443/runner --token xxx --runner-id r_xxx")
	fmt.Fprintln(os.Stderr, "  egressd status [--addr http://127.0.0.1:18080]")
	fmt.Fprintln(os.Stderr, "  egressd runners [--addr http://127.0.0.1:18080]")
	fmt.Fprintln(os.Stderr, "  egressd spawn [--addr http://127.0.0.1:18080]")
	fmt.Fprintln(os.Stderr, "  egressd drain <runner_id> [--addr http://127.0.0.1:18080]")
	fmt.Fprintln(os.Stderr, "  egressd revoke <runner_id> [--addr http://127.0.0.1:18080]")
}

func runServerCommand(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("server", flag.ContinueOnError)
	configPath := fs.String("config", "egressd.yaml", "path to YAML config")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := LoadConfig(*configPath)
	if err != nil {
		return err
	}
	log := NewLogger(cfg.Logging)

	srv, err := NewServer(cfg, log)
	if err != nil {
		return err
	}
	return srv.Run(ctx)
}

func runRunnerCommand(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("runner", flag.ContinueOnError)
	target := fs.String("target", "", "server websocket URL")
	token := fs.String("token", "", "runner or shared tunnel token")
	runnerID := fs.String("runner-id", "", "runner identity")
	generation := fs.Int("generation", 0, "runner generation")
	serverID := fs.String("server-id", "", "expected server id")
	repo := fs.String("repo", "", "owner/repo")
	ref := fs.String("ref", "", "workflow ref")
	workflow := fs.String("workflow", "", "workflow id or file")
	runID := fs.String("run-id", getenvDefault("GITHUB_RUN_ID", ""), "GitHub run id")
	runAttempt := fs.String("run-attempt", getenvDefault("GITHUB_RUN_ATTEMPT", "1"), "GitHub run attempt")
	job := fs.String("job", getenvDefault("GITHUB_JOB", "egress-runner"), "GitHub job name")
	expectedLifetime := fs.Duration("expected-lifetime", 355*time.Minute, "expected runner lifetime")
	drainBefore := fs.Duration("drain-before", 15*time.Minute, "time before lifetime to drain")
	hardStopBefore := fs.Duration("hard-stop-before", 2*time.Minute, "time before lifetime to stop")
	heartbeat := fs.Duration("heartbeat-interval", 5*time.Second, "heartbeat interval")
	connectTimeout := fs.Duration("connect-timeout", 15*time.Second, "outbound TCP connect timeout")
	startupDeadline := fs.Duration("startup-deadline", 2*time.Minute, "max time to establish first tunnel")
	logJSON := fs.Bool("json-logs", false, "write JSON logs")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *target == "" || *token == "" || *runnerID == "" {
		return fmt.Errorf("runner requires --target, --token, and --runner-id")
	}

	log := NewLogger(LoggingConfig{Level: "info", JSON: *logJSON})
	client := &RunnerClient{
		TargetURL:        *target,
		Token:            *token,
		RunnerID:         *runnerID,
		Generation:       *generation,
		ServerID:         *serverID,
		Repo:             *repo,
		Ref:              *ref,
		Workflow:         *workflow,
		RunID:            *runID,
		RunAttempt:       *runAttempt,
		Job:              *job,
		ExpectedLifetime: *expectedLifetime,
		DrainBefore:      *drainBefore,
		HardStopBefore:   *hardStopBefore,
		Heartbeat:        *heartbeat,
		ConnectTimeout:   *connectTimeout,
		StartupDeadline:  *startupDeadline,
		Logger:           log,
	}
	return client.Run(ctx)
}

func runAdminCommand(ctx context.Context, command string, args []string) error {
	fs := flag.NewFlagSet(command, flag.ContinueOnError)
	addr := fs.String("addr", "http://127.0.0.1:18080", "admin base URL")
	if err := fs.Parse(args); err != nil {
		return err
	}

	method := http.MethodGet
	path := "/" + command
	if command == "spawn" {
		method = http.MethodPost
		path = "/spawn"
	}
	if command == "drain" || command == "revoke" {
		method = http.MethodPost
		rest := fs.Args()
		if len(rest) != 1 || rest[0] == "" {
			return fmt.Errorf("%s requires runner_id", command)
		}
		path = "/" + command + "/" + urlPathEscape(rest[0])
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(*addr, "/")+path, bytes.NewReader(nil))
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("admin %s failed: %s: %s", command, resp.Status, strings.TrimSpace(string(body)))
	}
	fmt.Print(string(body))
	if len(body) > 0 && body[len(body)-1] != '\n' {
		fmt.Println()
	}
	return nil
}

func urlPathEscape(value string) string {
	return strings.NewReplacer("/", "%2F", "?", "%3F", "#", "%23").Replace(value)
}

func getenvDefault(name, fallback string) string {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	return value
}
