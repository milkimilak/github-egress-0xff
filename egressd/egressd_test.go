package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func testLogger() *Logger {
	return &Logger{level: levelError, out: log.New(io.Discard, "", 0)}
}

func testConfig() Config {
	cfg := DefaultConfig()
	cfg.Server.ID = "srv-test"
	cfg.Server.ShutdownGrace = Duration{10 * time.Millisecond}
	cfg.Socks.Listen = "127.0.0.1:0"
	cfg.Tunnel.Listen = "127.0.0.1:0"
	cfg.Admin.Listen = "127.0.0.1:0"
	cfg.Tunnel.Token = "test-token"
	cfg.Tunnel.OutboundQueueFrames = 8
	cfg.GitHub.Enabled = false
	cfg.Runner.MinReadyRunners = 0
	cfg.Runner.MaxReadyRunners = 4
	cfg.Runner.TokenTTL = Duration{10 * time.Minute}
	cfg.Runner.ConnectDeadline = Duration{500 * time.Millisecond}
	cfg.Runner.HeartbeatInterval = Duration{50 * time.Millisecond}
	cfg.Runner.HeartbeatTimeout = Duration{500 * time.Millisecond}
	cfg.Runner.ReconnectGrace = Duration{500 * time.Millisecond}
	cfg.Limits.AllowPorts = nil
	cfg.Limits.DenyPrivateIPs = false
	cfg.Limits.DenyLoopbackIPs = false
	cfg.Limits.DenyLinkLocalIPs = false
	cfg.Limits.ConnectTimeout = Duration{200 * time.Millisecond}
	cfg.Limits.IdleStreamTimeout = Duration{500 * time.Millisecond}
	cfg.Limits.TCPKeepAlive = Duration{100 * time.Millisecond}
	cfg.Limits.PerStreamBuffer = 64 * 1024
	return cfg
}

func testHello(token string) HelloPayload {
	return HelloPayload{
		Type:                "HELLO",
		ProtocolVersion:     protocolVersion,
		RunnerID:            "r-test",
		Generation:          1,
		TokenID:             token,
		ServerID:            "srv-test",
		RunID:               "run-1",
		RunAttempt:          "1",
		StartedAt:           time.Now().UTC().Format(time.RFC3339),
		ExpectedLifetimeSec: 3600,
		DrainAfterSec:       3300,
		Version:             version,
		Features:            []string{"tcp-connect", "heartbeat", "drain"},
	}
}

func acceptTestRunner(t *testing.T, registry *RunnerRegistry, token string) (*RunnerRecord, string) {
	t.Helper()
	result, code, msg := registry.AcceptHello(testHello(token), nil)
	if code != "" {
		t.Fatalf("AcceptHello failed: %s %s", code, msg)
	}
	if result.sessionToken == "" {
		t.Fatalf("expected session token")
	}
	return result.record, result.sessionToken
}

func TestSameRunnerReconnect(t *testing.T) {
	cfg := testConfig()
	registry := NewRunnerRegistry(cfg, testLogger())
	rec, sessionToken := acceptTestRunner(t, registry, cfg.Tunnel.Token)
	registry.MarkLost(rec, "test_disconnect")

	hello := testHello(sessionToken)
	result, code, msg := registry.AcceptHello(hello, nil)
	if code != "" {
		t.Fatalf("reconnect rejected: %s %s", code, msg)
	}
	if !result.reconnected {
		t.Fatalf("expected reconnect flag")
	}
	if got := len(registry.Snapshots()); got != 1 {
		t.Fatalf("expected one registry record, got %d", got)
	}
}

func TestDuplicateRunnerConflict(t *testing.T) {
	cfg := testConfig()
	registry := NewRunnerRegistry(cfg, testLogger())
	_, sessionToken := acceptTestRunner(t, registry, cfg.Tunnel.Token)

	hello := testHello(sessionToken)
	hello.RunID = "different-run"
	_, code, _ := registry.AcceptHello(hello, nil)
	if code != "duplicate_runner_conflict" {
		t.Fatalf("expected duplicate_runner_conflict, got %q", code)
	}
}

func TestRunnerTokenOneTimeInvalidation(t *testing.T) {
	cfg := testConfig()
	registry := NewRunnerRegistry(cfg, testLogger())
	acceptTestRunner(t, registry, cfg.Tunnel.Token)

	_, code, _ := registry.AcceptHello(testHello(cfg.Tunnel.Token), nil)
	if code != "bad_token" {
		t.Fatalf("expected reused initial token rejection, got %q", code)
	}
}

func TestDrainingDoesNotReceiveNewStreams(t *testing.T) {
	cfg := testConfig()
	registry := NewRunnerRegistry(cfg, testLogger())
	rec, _ := acceptTestRunner(t, registry, cfg.Tunnel.Token)
	registry.MarkDraining(rec, "test")
	if got := registry.SelectRunner(); got != nil {
		t.Fatalf("draining runner selected with emergency disabled: %s", got.ID)
	}
}

func TestRunnerSelectionIgnoresLostDrainingExpired(t *testing.T) {
	cfg := testConfig()
	registry := NewRunnerRegistry(cfg, testLogger())
	now := time.Now()
	records := []*RunnerRecord{
		{ID: "lost", State: RunnerLOST, StartedAt: now, LastHeartbeat: now, Active: map[uint32]*ServerStream{}},
		{ID: "draining", State: RunnerDRAINING, StartedAt: now, LastHeartbeat: now, Active: map[uint32]*ServerStream{}},
		{ID: "expired", State: RunnerEXPIRED, StartedAt: now, LastHeartbeat: now, Active: map[uint32]*ServerStream{}},
		{ID: "ready", State: RunnerREADY, StartedAt: now, LastHeartbeat: now, Conn: &TunnelConn{}, Active: map[uint32]*ServerStream{}},
	}
	registry.mu.Lock()
	for _, rec := range records {
		registry.runners[rec.ID] = rec
	}
	registry.mu.Unlock()
	if got := registry.SelectRunner(); got == nil || got.ID != "ready" {
		t.Fatalf("expected ready runner, got %#v", got)
	}
}

func TestEmergencyUseDrainingOnlyWithoutReadyAndBeforeHardStop(t *testing.T) {
	cfg := testConfig()
	cfg.Runner.EmergencyUseDraining = true
	cfg.Runner.ExpectedLifetime = Duration{10 * time.Minute}
	cfg.Runner.DrainBefore = Duration{1 * time.Minute}
	cfg.Runner.HardStopBefore = Duration{2 * time.Minute}
	registry := NewRunnerRegistry(cfg, testLogger())
	now := time.Now()
	draining := &RunnerRecord{ID: "draining", State: RunnerDRAINING, StartedAt: now.Add(-7 * time.Minute), LastHeartbeat: now, Conn: &TunnelConn{}, Active: map[uint32]*ServerStream{}}
	ready := &RunnerRecord{ID: "ready", State: RunnerREADY, StartedAt: now, LastHeartbeat: now, Conn: &TunnelConn{}, Active: map[uint32]*ServerStream{}}
	registry.mu.Lock()
	registry.runners[draining.ID] = draining
	registry.runners[ready.ID] = ready
	registry.mu.Unlock()
	if got := registry.SelectRunner(); got == nil || got.ID != "ready" {
		t.Fatalf("READY should win over DRAINING, got %#v", got)
	}
	registry.MarkLost(ready, "test")
	if got := registry.SelectRunner(); got == nil || got.ID != "draining" {
		t.Fatalf("expected DRAINING fallback, got %#v", got)
	}
	draining.mu.Lock()
	draining.StartedAt = now.Add(-9 * time.Minute)
	draining.mu.Unlock()
	if got := registry.SelectRunner(); got != nil {
		t.Fatalf("hard-stop-window DRAINING runner must not be selected, got %#v", got)
	}
}

func newTestServerWithRecord(t *testing.T) (*Server, *RunnerRecord, net.Conn, *ServerStream) {
	t.Helper()
	cfg := testConfig()
	srv, err := NewServer(cfg, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	rec := &RunnerRecord{ID: "r-stream", State: RunnerREADY, StartedAt: time.Now(), LastHeartbeat: time.Now(), Active: map[uint32]*ServerStream{}}
	srv.registry.mu.Lock()
	srv.registry.runners[rec.ID] = rec
	srv.registry.mu.Unlock()
	client, serverSide := net.Pipe()
	stream := NewServerStream(srv, rec, serverSide, 1)
	rec.Active[1] = stream
	return srv, rec, client, stream
}

func TestRunnerDiesWhileStreamActive(t *testing.T) {
	srv, rec, client, _ := newTestServerWithRecord(t)
	defer client.Close()
	srv.registry.MarkLost(rec, "test")
	if got := srv.registry.ActiveStreamCount(); got != 0 {
		t.Fatalf("active stream leaked after runner lost: %d", got)
	}
	if _, err := client.Write([]byte("x")); err == nil {
		t.Fatalf("client side should be closed after runner loss")
	}
}

func TestOpenTimeoutCleanup(t *testing.T) {
	srv, rec, client, stream := newTestServerWithRecord(t)
	defer client.Close()
	result := stream.WaitOpen(10 * time.Millisecond)
	if result.ok {
		t.Fatalf("unexpected open success")
	}
	if got := srv.registry.FindStream(rec, stream.ID); got != nil {
		t.Fatalf("stream still registered after OPEN timeout")
	}
}

func TestDoubleCloseNoPanic(t *testing.T) {
	_, _, client, stream := newTestServerWithRecord(t)
	defer client.Close()
	stream.Close("first", false)
	stream.Close("second", false)
}

func TestUnknownStreamDataIgnored(t *testing.T) {
	cfg := testConfig()
	srv, err := NewServer(cfg, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	rec := &RunnerRecord{ID: "r", State: RunnerREADY, StartedAt: time.Now(), LastHeartbeat: time.Now(), Active: map[uint32]*ServerStream{}}
	done := make(chan string, 1)
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Upgrade(w, r, nil, 1024, 1024)
		if err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		conn := NewTunnelConn(ws, 1024, time.Second, time.Second, 4)
		done <- srv.runnerReadLoop(context.Background(), rec, conn)
	}))
	defer httpSrv.Close()

	wsURL := "ws" + strings.TrimPrefix(httpSrv.URL, "http")
	ws, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	data, err := EncodeFrame(Frame{Type: FrameTCPDATA, StreamID: 999, Payload: []byte("ignored")}, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if err := ws.WriteMessage(websocket.BinaryMessage, data); err != nil {
		t.Fatal(err)
	}
	_ = ws.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("runnerReadLoop did not return after client close")
	}
}

func TestMalformedSocksHandshakeDoesNotPanic(t *testing.T) {
	cfg := testConfig()
	srv, err := NewServer(cfg, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	client, serverSide := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.handleSocksConn(context.Background(), serverSide)
	}()
	_, _ = client.Write([]byte{0x04, 0x01, 0x00})
	_ = client.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("SOCKS handler hung on malformed handshake")
	}
}

func TestUnsupportedSocksCommand(t *testing.T) {
	cfg := testConfig()
	srv, err := NewServer(cfg, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	client, serverSide := net.Pipe()
	defer client.Close()
	_ = client.SetDeadline(time.Now().Add(time.Second))
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.handleSocksConn(context.Background(), serverSide)
	}()
	if _, err := client.Write([]byte{0x05, 0x01, 0x00}); err != nil {
		t.Fatal(err)
	}
	method := make([]byte, 2)
	if _, err := io.ReadFull(client, method); err != nil {
		t.Fatal(err)
	}
	req := []byte{0x05, 0x02, 0x00, 0x01, 127, 0, 0, 1, 0, 80}
	writeErr := make(chan error, 1)
	go func() {
		_, err := client.Write(req)
		writeErr <- err
	}()
	reply := make([]byte, 10)
	if _, err := io.ReadFull(client, reply); err != nil {
		t.Fatal(err)
	}
	if err := <-writeErr; err != nil && !strings.Contains(err.Error(), "closed pipe") {
		t.Fatal(err)
	}
	if reply[1] != socksRepCmdUnsupported {
		t.Fatalf("expected cmd unsupported, got %#x", reply[1])
	}
	<-done
}

func TestMaxFrameSize(t *testing.T) {
	data, err := EncodeFrame(Frame{Type: FrameTCPDATA, Payload: bytes.Repeat([]byte("x"), 8)}, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeFrame(data, 4); err == nil {
		t.Fatalf("expected max frame size error")
	}
}

func TestPartialFrameOrBadFrameDoesNotPanic(t *testing.T) {
	if _, err := DecodeFrame([]byte{1, 2, 3}, 1024); err == nil {
		t.Fatalf("expected short frame error")
	}
	data := make([]byte, frameHeaderSize+1)
	data[0] = byte(FrameTCPDATA)
	binary.BigEndian.PutUint32(data[6:10], 2)
	if _, err := DecodeFrame(data, 1024); err == nil {
		t.Fatalf("expected length mismatch error")
	}
}

func TestSlowClientDoesNotOOM(t *testing.T) {
	_, _, client, stream := newTestServerWithRecord(t)
	defer client.Close()
	payload := bytes.Repeat([]byte("x"), streamChunkSize)
	var overflow error
	for i := 0; i < 100; i++ {
		if err := stream.EnqueueData(payload); err != nil {
			overflow = err
			break
		}
	}
	if overflow == nil {
		t.Fatalf("expected bounded stream buffer overflow")
	}
	if !strings.Contains(overflow.Error(), "backpressure") && !strings.Contains(overflow.Error(), "closed") {
		t.Fatalf("unexpected overflow error: %v", overflow)
	}
}

func TestDispatchBackoffNoStorm(t *testing.T) {
	cfg := testConfig()
	cfg.GitHub.Enabled = true
	cfg.GitHub.DispatchCooldown = Duration{10 * time.Millisecond}
	g := NewGitHubClient(cfg, testLogger())
	resp := &http.Response{
		StatusCode: http.StatusTooManyRequests,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(`{"message":"rate limited"}`)),
	}
	resp.Header.Set("Retry-After", "3")
	g.setDispatchBackoff(githubResponseError(resp))
	g.mu.Lock()
	defer g.mu.Unlock()
	if time.Until(g.backoffUntil) < 2*time.Second {
		t.Fatalf("Retry-After was not respected, backoff_until=%s", g.backoffUntil)
	}
}

func TestWorkflowDispatchSuccessStatuses(t *testing.T) {
	if !isWorkflowDispatchSuccess(http.StatusOK) {
		t.Fatalf("current GitHub workflow_dispatch success status 200 must be accepted")
	}
	if !isWorkflowDispatchSuccess(http.StatusNoContent) {
		t.Fatalf("legacy workflow_dispatch success status 204 must stay accepted")
	}
	if isWorkflowDispatchSuccess(http.StatusAccepted) {
		t.Fatalf("unexpected dispatch success status accepted")
	}
}

func TestPublicSocksWithoutAuthForbidden(t *testing.T) {
	cfg := testConfig()
	cfg.Socks.Listen = "0.0.0.0:1080"
	cfg.Socks.AllowPublicBind = true
	if err := cfg.Validate(); err == nil {
		t.Fatalf("expected public unauthenticated SOCKS validation error")
	}
	cfg.Socks.AllowUnauthenticatedPublicBind = true
	if err := cfg.Validate(); err != nil {
		t.Fatalf("dangerous explicit unauthenticated public bind should validate: %v", err)
	}
}

func TestDNSPolicyDialUsesCheckedIP(t *testing.T) {
	cfg := testConfig()
	addr, err := resolveDialAddress(context.Background(), "localhost", 443, cfg.Limits)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(addr, "localhost") {
		t.Fatalf("dial address should be resolved IP, got %q", addr)
	}
}

func TestProtocolVersionRejected(t *testing.T) {
	cfg := testConfig()
	registry := NewRunnerRegistry(cfg, testLogger())
	hello := testHello(cfg.Tunnel.Token)
	hello.ProtocolVersion = 2
	_, code, _ := registry.AcceptHello(hello, nil)
	if code != "unsupported_protocol" {
		t.Fatalf("expected unsupported_protocol, got %q", code)
	}
}

func TestNoRunnerAvailableFastFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := testConfig()
	ports := reservePorts(t, 3)
	cfg.Socks.Listen = "127.0.0.1:" + ports[0]
	cfg.Tunnel.Listen = "127.0.0.1:" + ports[1]
	cfg.Admin.Listen = "127.0.0.1:" + ports[2]
	srv, err := NewServer(cfg, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Run(ctx) }()
	waitTCP(t, cfg.Socks.Listen)

	start := time.Now()
	rep, err := socksConnectRaw(cfg.Socks.Listen, "127.0.0.1", 18080)
	if err != nil {
		t.Fatal(err)
	}
	if rep != socksRepGeneral {
		t.Fatalf("expected SOCKS general failure, got %#x", rep)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("no-runner failure was too slow: %s", elapsed)
	}
}

func TestRunnerConnectedCurlThroughSocksLocalEgress(t *testing.T) {
	ctx, cancel, cfg, _ := startServerForE2E(t)
	defer cancel()
	targetAddr, closeTarget := startEchoServer(t)
	defer closeTarget()
	runnerCtx, runnerCancel := context.WithCancel(ctx)
	defer runnerCancel()
	startRunnerForE2E(t, runnerCtx, cfg, "r-e2e")
	waitReady(t, cfg.Admin.Listen, 1)

	conn, rep, err := socksConnectConn(cfg.Socks.Listen, "127.0.0.1", mustPort(t, targetAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if rep != socksRepSuccess {
		t.Fatalf("expected success, got %#x", rep)
	}
	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "ping" {
		t.Fatalf("unexpected echo: %q", string(buf))
	}
}

func TestGracefulShutdownStopsAcceptingNewSocks(t *testing.T) {
	ctx, cancel, cfg, _ := startServerForE2E(t)
	waitTCP(t, cfg.Socks.Listen)
	cancel()
	waitUntil(t, time.Second, func() bool {
		conn, err := net.DialTimeout("tcp", cfg.Socks.Listen, 50*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return false
		}
		return true
	})
	<-ctx.Done()
}

func TestRunnerDeathDuringActiveStreamDoesNotCrash(t *testing.T) {
	ctx, cancel, cfg, _ := startServerForE2E(t)
	defer cancel()
	targetAddr, closeTarget := startEchoServer(t)
	defer closeTarget()
	runnerCtx, runnerCancel := context.WithCancel(ctx)
	startRunnerForE2E(t, runnerCtx, cfg, "r-dies")
	waitReady(t, cfg.Admin.Listen, 1)

	conn, rep, err := socksConnectConn(cfg.Socks.Listen, "127.0.0.1", mustPort(t, targetAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if rep != socksRepSuccess {
		t.Fatalf("expected success, got %#x", rep)
	}
	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatal(err)
	}
	runnerCancel()
	waitUntil(t, 2*time.Second, func() bool {
		resp, err := http.Get("http://" + cfg.Admin.Listen + "/status")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		var status statusResponse
		if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
			return false
		}
		return status.LostRunners >= 1 || status.ReadyRunners == 0
	})
	_ = conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, err = conn.Read(buf)
	if err == nil {
		t.Fatalf("stream remained readable after runner death")
	}
}

func TestDrainingRunnerWithReplacementDoesNotReceiveNewStreams(t *testing.T) {
	ctx, cancel, cfg, srv := startServerForE2E(t)
	defer cancel()
	targetAddr, closeTarget := startEchoServer(t)
	defer closeTarget()
	runnerCtx1, runnerCancel1 := context.WithCancel(ctx)
	defer runnerCancel1()
	runnerCtx2, runnerCancel2 := context.WithCancel(ctx)
	defer runnerCancel2()
	startRunnerForE2E(t, runnerCtx1, cfg, "r-drain-1")
	startRunnerForE2E(t, runnerCtx2, cfg, "r-drain-2")
	waitReady(t, cfg.Admin.Listen, 2)
	rec1 := srv.registry.Get("r-drain-1")
	rec2 := srv.registry.Get("r-drain-2")
	if rec1 == nil || rec2 == nil {
		t.Fatalf("expected both runners in registry")
	}
	srv.registry.MarkDraining(rec1, "test")

	conn, rep, err := socksConnectConn(cfg.Socks.Listen, "127.0.0.1", mustPort(t, targetAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if rep != socksRepSuccess {
		t.Fatalf("expected success, got %#x", rep)
	}
	waitUntil(t, time.Second, func() bool {
		rec1.mu.Lock()
		active1 := len(rec1.Active)
		rec1.mu.Unlock()
		rec2.mu.Lock()
		active2 := len(rec2.Active)
		rec2.mu.Unlock()
		return active1 == 0 && active2 == 1
	})
}

func startServerForE2E(t *testing.T) (context.Context, context.CancelFunc, Config, *Server) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cfg := testConfig()
	ports := reservePorts(t, 3)
	cfg.Socks.Listen = "127.0.0.1:" + ports[0]
	cfg.Tunnel.Listen = "127.0.0.1:" + ports[1]
	cfg.Admin.Listen = "127.0.0.1:" + ports[2]
	cfg.Server.PublicURL = "ws://" + cfg.Tunnel.Listen + "/runner"
	srv, err := NewServer(cfg, testLogger())
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Run(ctx) }()
	waitTCP(t, cfg.Socks.Listen)
	waitTCP(t, cfg.Tunnel.Listen)
	t.Cleanup(func() {
		cancel()
		select {
		case <-errCh:
		case <-time.After(2 * time.Second):
		}
	})
	return ctx, cancel, cfg, srv
}

func startRunnerForE2E(t *testing.T, ctx context.Context, cfg Config, runnerID string) {
	t.Helper()
	client := &RunnerClient{
		TargetURL:        cfg.Server.PublicURL,
		Token:            cfg.Tunnel.Token,
		RunnerID:         runnerID,
		Generation:       1,
		ServerID:         cfg.Server.ID,
		ExpectedLifetime: 10 * time.Minute,
		DrainBefore:      time.Minute,
		HardStopBefore:   30 * time.Second,
		Heartbeat:        50 * time.Millisecond,
		ConnectTimeout:   200 * time.Millisecond,
		StartupDeadline:  time.Second,
		Logger:           testLogger(),
	}
	go func() { _ = client.Run(ctx) }()
}

func waitReady(t *testing.T, adminAddr string, want int) {
	t.Helper()
	waitUntil(t, 2*time.Second, func() bool {
		resp, err := http.Get("http://" + adminAddr + "/status")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		var status statusResponse
		if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
			return false
		}
		return status.ReadyRunners >= want
	})
}

func reservePorts(t *testing.T, n int) []string {
	t.Helper()
	ports := make([]string, 0, n)
	listeners := make([]net.Listener, 0, n)
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, ln)
		_, port, err := net.SplitHostPort(ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		ports = append(ports, port)
	}
	for _, ln := range listeners {
		_ = ln.Close()
	}
	return ports
}

func waitTCP(t *testing.T, addr string) {
	t.Helper()
	waitUntil(t, 2*time.Second, func() bool {
		conn, err := net.DialTimeout("tcp", addr, 50*time.Millisecond)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return true
	})
}

func waitUntil(t *testing.T, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s", timeout)
}

func socksConnectRaw(socksAddr, host string, port int) (byte, error) {
	conn, rep, err := socksConnectConn(socksAddr, host, port)
	if conn != nil {
		_ = conn.Close()
	}
	return rep, err
}

func socksConnectConn(socksAddr, host string, port int) (net.Conn, byte, error) {
	conn, err := net.DialTimeout("tcp", socksAddr, time.Second)
	if err != nil {
		return nil, 0, err
	}
	if _, err := conn.Write([]byte{0x05, 0x01, 0x00}); err != nil {
		_ = conn.Close()
		return nil, 0, err
	}
	method := make([]byte, 2)
	if _, err := io.ReadFull(conn, method); err != nil {
		_ = conn.Close()
		return nil, 0, err
	}
	req := buildSocksConnectRequest(host, port)
	if _, err := conn.Write(req); err != nil {
		_ = conn.Close()
		return nil, 0, err
	}
	reply := make([]byte, 10)
	if _, err := io.ReadFull(conn, reply); err != nil {
		_ = conn.Close()
		return nil, 0, err
	}
	if reply[1] != socksRepSuccess {
		_ = conn.Close()
		return nil, reply[1], nil
	}
	return conn, reply[1], nil
}

func buildSocksConnectRequest(host string, port int) []byte {
	req := []byte{0x05, 0x01, 0x00}
	if ip := net.ParseIP(host); ip != nil {
		if v4 := ip.To4(); v4 != nil {
			req = append(req, socksATYPIPv4)
			req = append(req, v4...)
		} else {
			req = append(req, socksATYPIPv6)
			req = append(req, ip.To16()...)
		}
	} else {
		req = append(req, socksATYPDomain, byte(len(host)))
		req = append(req, []byte(host)...)
	}
	req = binary.BigEndian.AppendUint16(req, uint16(port))
	return req
}

func startEchoServer(t *testing.T) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}(conn)
		}
	}()
	return ln.Addr().String(), func() {
		cancel()
		_ = ctx
		_ = ln.Close()
	}
}

func mustPort(t *testing.T, addr string) int {
	t.Helper()
	_, portValue, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portValue)
	if err != nil {
		t.Fatal(err)
	}
	return port
}
