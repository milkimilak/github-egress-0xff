package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

type Server struct {
	cfg      Config
	log      *Logger
	registry *RunnerRegistry
	github   *GitHubClient

	streamSeq     atomic.Uint32
	repoHealth    atomic.Value
	repoCheckedAt atomic.Value
	lastError     atomic.Value
	autoDispatch  atomic.Bool
	shuttingDown  atomic.Bool

	upgrader websocket.Upgrader
}

func NewServer(cfg Config, log *Logger) (*Server, error) {
	s := &Server{
		cfg:      cfg,
		log:      log,
		registry: NewRunnerRegistry(cfg, log),
		upgrader: websocket.Upgrader{
			CheckOrigin: func(*http.Request) bool { return true },
		},
	}
	s.repoHealth.Store("disabled")
	s.repoCheckedAt.Store(time.Time{})
	s.lastError.Store("")
	if cfg.GitHub.Enabled {
		s.github = NewGitHubClient(cfg, log)
		s.autoDispatch.Store(true)
		s.repoHealth.Store("unknown")
	}
	return s, nil
}

func (s *Server) Run(ctx context.Context) error {
	if s.github != nil {
		if err := s.github.Preflight(ctx); err != nil {
			s.repoHealth.Store("degraded")
			s.repoCheckedAt.Store(time.Now())
			s.lastError.Store(err.Error())
			s.autoDispatch.Store(false)
			s.log.Error("repo_preflight_failed", "error", err)
			if !s.cfg.GitHub.AllowDegradedStart {
				return fmt.Errorf("repository preflight failed: %w", err)
			}
		} else {
			s.repoHealth.Store("ok")
			s.repoCheckedAt.Store(time.Now())
			s.lastError.Store("")
			s.log.Info("repo_preflight_ok", "repo", s.cfg.GitHub.Owner+"/"+s.cfg.GitHub.Repo, "workflow", s.cfg.GitHub.WorkflowID, "ref", s.cfg.GitHub.Ref)
			if s.cfg.GitHub.CancelStaleRunsOnStart {
				if err := s.github.CancelStaleRuns(ctx); err != nil {
					s.lastError.Store(err.Error())
					s.log.Warn("github_stale_run_cleanup_failed", "message", err)
				}
			}
		}
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	errCh := make(chan error, 3)
	go func() { errCh <- s.serveTunnel(ctx) }()
	go func() { errCh <- s.serveSocks(ctx) }()
	go func() { errCh <- s.serveAdmin(ctx) }()
	go s.lifecycle(ctx)

	s.log.Info("server_started", "socks", s.cfg.Socks.Listen, "tunnel", s.cfg.Tunnel.Listen, "admin", s.cfg.Admin.Listen)

	if s.github != nil && s.autoDispatch.Load() {
		go s.requestDispatch(ctx, "startup")
	}

	select {
	case <-ctx.Done():
		s.shuttingDown.Store(true)
		s.gracefulShutdown()
		return nil
	case err := <-errCh:
		cancel()
		s.shuttingDown.Store(true)
		s.gracefulShutdown()
		if errors.Is(err, http.ErrServerClosed) || errors.Is(err, net.ErrClosed) {
			return nil
		}
		return err
	}
}

func (s *Server) serveTunnel(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/runner", s.handleRunnerWebSocket)
	server := &http.Server{Addr: s.cfg.Tunnel.Listen, Handler: mux}
	ln, err := net.Listen("tcp", s.cfg.Tunnel.Listen)
	if err != nil {
		return fmt.Errorf("listen tunnel %s: %w", s.cfg.Tunnel.Listen, err)
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()
	err = server.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (s *Server) handleRunnerWebSocket(w http.ResponseWriter, r *http.Request) {
	if s.shuttingDown.Load() {
		http.Error(w, "server is shutting down", http.StatusServiceUnavailable)
		return
	}
	ws, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		s.log.Warn("runner_upgrade_failed", "error", err)
		return
	}
	frame, err := s.readInitialRunnerFrame(ws)
	if err != nil {
		s.log.Warn("runner_hello_read_failed", "error", err)
		_ = ws.Close()
		return
	}
	queueFrames := s.cfg.Tunnel.OutboundQueueFrames
	if frame.Type == FrameDATAHELLO {
		queueFrames = s.dataOutboundQueueFrames()
	}
	conn := NewTunnelConn(ws, s.cfg.Tunnel.MaxFrameSize, s.cfg.Tunnel.ReadTimeout.Duration, s.cfg.Tunnel.WriteTimeout.Duration, queueFrames)
	if frame.Type == FrameDATAHELLO {
		s.handleRunnerDataWebSocket(r.Context(), conn, frame)
		return
	}
	if frame.Type != FrameHELLO {
		_ = conn.WriteJSONFrame(FrameHELLOERR, 0, HelloErrPayload{Type: "HELLO_ERR", Code: "expected_hello", Message: "first frame must be HELLO"})
		_ = conn.Close()
		return
	}
	hello, err := decodeJSONFrame[HelloPayload](frame)
	if err != nil {
		_ = conn.WriteJSONFrame(FrameHELLOERR, 0, HelloErrPayload{Type: "HELLO_ERR", Code: "bad_hello", Message: "invalid HELLO JSON"})
		_ = conn.Close()
		return
	}
	if s.cfg.GitHub.Enabled && s.registry.Get(hello.RunnerID) == nil {
		// After a daemon restart, old workflow jobs still retry with runner IDs
		// whose one-time token hashes existed only in the previous process. Reject
		// them locally before strict GitHub run validation to avoid wasting API
		// rate limit on stale jobs that cannot authenticate anyway.
		_ = conn.WriteJSONFrame(FrameHELLOERR, 0, HelloErrPayload{Type: "HELLO_ERR", Code: "unknown_runner", Message: "runner is not registered"})
		_ = conn.Close()
		s.log.Warn("runner_hello_rejected", "runner_id", hello.RunnerID, "code", "unknown_runner", "message", "runner is not registered")
		return
	}
	if s.github != nil && s.cfg.GitHub.StrictRepoCheck {
		if err := s.github.ValidateRun(r.Context(), hello); err != nil {
			_ = conn.WriteJSONFrame(FrameHELLOERR, 0, HelloErrPayload{Type: "HELLO_ERR", Code: "strict_run_check_failed", Message: err.Error()})
			_ = conn.Close()
			s.log.Warn("runner_hello_rejected", "runner_id", hello.RunnerID, "code", "strict_run_check_failed", "message", err)
			return
		}
	}
	result, code, message := s.registry.AcceptHello(hello, conn)
	if code != "" {
		_ = conn.WriteJSONFrame(FrameHELLOERR, 0, HelloErrPayload{Type: "HELLO_ERR", Code: code, Message: message})
		_ = conn.Close()
		s.log.Warn("runner_hello_rejected", "runner_id", hello.RunnerID, "code", code, "message", message)
		return
	}
	conn.SetWriteErrorHandler(func(err error) {
		if s.registry.MarkLostIfConn(result.record, conn, "write_failed") {
			go s.requestDispatch(context.Background(), "runner_lost")
		}
	})

	err = conn.WriteJSONFrame(FrameHELLOOK, 0, HelloOKPayload{
		Type:                 "HELLO_OK",
		ServerTime:           nowRFC3339(),
		HeartbeatIntervalSec: int64(s.cfg.Runner.HeartbeatInterval.Duration.Seconds()),
		HeartbeatTimeoutSec:  int64(s.cfg.Runner.HeartbeatTimeout.Duration.Seconds()),
		MaxStreams:           s.cfg.Runner.MaxStreamsPerRunner,
		SessionToken:         result.sessionToken,
		DataChannelCount:     result.dataChannelCount,
		MinDataChannels:      result.minDataChannels,
	})
	if err != nil {
		s.registry.MarkLostIfConn(result.record, conn, "hello_ok_write_failed")
		return
	}

	s.log.Info("runner_hello", "runner_id", hello.RunnerID, "run_id", hello.RunID, "generation", hello.Generation, "data_channels", result.dataChannelCount)
	if result.reconnected {
		s.log.Info("runner_reconnected", "runner_id", hello.RunnerID)
	} else if result.dataChannelCount == 0 {
		s.log.Info("runner_ready", "runner_id", hello.RunnerID)
	} else {
		s.log.Info("runner_connecting", "runner_id", hello.RunnerID, "min_data_channels", result.minDataChannels)
	}

	reason := s.runnerReadLoop(r.Context(), result.record, conn)
	if reason != "" && s.registry.MarkLostIfConn(result.record, conn, reason) {
		go s.requestDispatch(context.Background(), "runner_lost")
	}
}

func (s *Server) readInitialRunnerFrame(ws *websocket.Conn) (Frame, error) {
	maxFrameSize := s.cfg.Tunnel.MaxFrameSize
	if maxFrameSize <= 0 {
		maxFrameSize = 1 << 20
	}
	ws.SetReadLimit(int64(maxFrameSize + frameHeaderSize))
	if timeout := s.cfg.Tunnel.ReadTimeout.Duration; timeout > 0 {
		_ = ws.SetReadDeadline(time.Now().Add(timeout))
	}
	mt, data, err := ws.ReadMessage()
	if err != nil {
		return Frame{}, err
	}
	if mt != websocket.BinaryMessage {
		return Frame{}, fmt.Errorf("non-binary websocket message")
	}
	return DecodeFrame(data, maxFrameSize)
}

func (s *Server) dataOutboundQueueFrames() int {
	if s.cfg.Tunnel.DataOutboundQueueFrames > 0 {
		return s.cfg.Tunnel.DataOutboundQueueFrames
	}
	return s.cfg.Tunnel.OutboundQueueFrames
}

func (s *Server) handleRunnerDataWebSocket(ctx context.Context, conn *TunnelConn, first Frame) {
	hello, err := decodeJSONFrame[DataHelloPayload](first)
	if err != nil {
		_ = conn.WriteJSONFrame(FrameDATAHELLOERR, 0, DataHelloErrPayload{Type: "DATA_HELLO_ERR", Code: "bad_hello", Message: "invalid DATA_HELLO JSON"})
		_ = conn.Close()
		return
	}
	result, code, message := s.registry.AcceptDataHello(hello, conn)
	if code != "" {
		_ = conn.WriteJSONFrame(FrameDATAHELLOERR, 0, DataHelloErrPayload{Type: "DATA_HELLO_ERR", Code: code, Message: message})
		_ = conn.Close()
		s.log.Warn("data_channel_rejected", "runner_id", hello.RunnerID, "channel_id", hello.ChannelID, "code", code, "message", message)
		return
	}
	conn.SetWriteErrorHandler(func(err error) {
		if s.registry.MarkDataChannelLost(result.record, result.channel, "write_failed") && s.registry.ReadyCount() < s.cfg.Runner.MinReadyRunners {
			go s.requestDispatch(context.Background(), "runner_data_channel_lost")
		}
	})
	if err := conn.WriteJSONFrame(FrameDATAHELLOOK, 0, DataHelloOKPayload{Type: "DATA_HELLO_OK"}); err != nil {
		s.registry.MarkDataChannelLost(result.record, result.channel, "data_hello_ok_write_failed")
		return
	}
	result.record.mu.Lock()
	ready := result.record.State == RunnerREADY
	result.record.mu.Unlock()
	if ready {
		s.log.Info("runner_ready", "runner_id", result.record.ID)
	}
	s.log.Info("data_channel_connected", "runner_id", result.record.ID, "channel_id", result.channel.ID)
	reason := s.runnerDataReadLoop(ctx, result.record, result.channel, conn)
	if reason != "" && s.registry.MarkDataChannelLost(result.record, result.channel, reason) && s.registry.ReadyCount() < s.cfg.Runner.MinReadyRunners {
		go s.requestDispatch(context.Background(), "runner_data_channel_lost")
	}
}

func (s *Server) runnerReadLoop(ctx context.Context, rec *RunnerRecord, conn *TunnelConn) string {
	for {
		frame, err := conn.ReadFrame()
		if err != nil {
			if ctx.Err() != nil || s.shuttingDown.Load() {
				return "server_shutdown"
			}
			return "tunnel_closed"
		}
		switch frame.Type {
		case FramePING:
			s.registry.UpdateHeartbeat(rec)
			_ = conn.WriteJSONFrame(FramePONG, 0, PingPayload{Type: "PONG", Now: nowRFC3339()})
		case FramePONG:
			s.registry.UpdateHeartbeat(rec)
		case FrameDRAINING:
			s.registry.MarkDraining(rec, "runner_reported")
		case FrameSTATS:
			s.registry.UpdateHeartbeat(rec)
		case FrameOPENOK:
			s.handleRunnerDataFrame(rec, frame)
		case FrameOPENERR:
			s.handleRunnerDataFrame(rec, frame)
		case FrameDATA:
			s.handleRunnerDataFrame(rec, frame)
		case FrameCLOSE:
			s.handleRunnerDataFrame(rec, frame)
		case FrameUDPASSOCOK:
			s.handleRunnerDataFrame(rec, frame)
		case FrameUDPERROR:
			s.handleRunnerDataFrame(rec, frame)
		case FrameUDPDATA:
			s.handleRunnerDataFrame(rec, frame)
		case FrameUDPCLOSE:
			s.handleRunnerDataFrame(rec, frame)
		case FrameGOAWAY:
			s.registry.MarkDraining(rec, "goaway")
		default:
			s.log.Warn("runner_protocol_error", "runner_id", rec.ID, "frame_type", frameTypeName(frame.Type))
			return "protocol_error"
		}
	}
}

func (s *Server) runnerDataReadLoop(ctx context.Context, rec *RunnerRecord, channel *RunnerDataChannel, conn *TunnelConn) string {
	for {
		frame, err := conn.ReadFrame()
		if err != nil {
			if ctx.Err() != nil || s.shuttingDown.Load() {
				return "server_shutdown"
			}
			return "data_channel_closed"
		}
		switch frame.Type {
		case FramePING:
			_ = conn.WriteJSONFrame(FramePONG, 0, PingPayload{Type: "PONG", Now: nowRFC3339()})
		case FramePONG:
		case FrameOPENOK, FrameOPENERR, FrameDATA, FrameCLOSE, FrameUDPASSOCOK, FrameUDPERROR, FrameUDPDATA, FrameUDPCLOSE:
			s.handleRunnerDataFrame(rec, frame)
		default:
			s.log.Warn("data_channel_protocol_error", "runner_id", rec.ID, "channel_id", channel.ID, "frame_type", frameTypeName(frame.Type))
			return "protocol_error"
		}
	}
}

func (s *Server) handleRunnerDataFrame(rec *RunnerRecord, frame Frame) {
	switch frame.Type {
	case FrameOPENOK:
		stream := s.registry.FindStream(rec, frame.StreamID)
		if stream != nil {
			stream.OpenOK()
		}
	case FrameOPENERR:
		stream := s.registry.FindStream(rec, frame.StreamID)
		if stream != nil {
			payload, err := decodeJSONFrame[OpenErrPayload](frame)
			if err != nil {
				stream.OpenErr("bad_open_err", "invalid OPEN_ERR payload")
			} else {
				stream.OpenErr(payload.Code, payload.Message)
			}
		}
	case FrameDATA:
		stream := s.registry.FindStream(rec, frame.StreamID)
		if stream == nil {
			s.log.Debug("stream_data_unknown", "stream_id", frame.StreamID, "runner_id", rec.ID)
			return
		}
		if err := stream.EnqueueData(frame.Payload); err != nil {
			s.log.Warn("stream_data_failed", "stream_id", frame.StreamID, "runner_id", rec.ID, "error", err)
		}
	case FrameCLOSE:
		stream := s.registry.FindStream(rec, frame.StreamID)
		if stream != nil {
			reason := "remote_closed"
			if payload, err := decodeJSONFrame[ClosePayload](frame); err == nil && payload.Reason != "" {
				reason = payload.Reason
			}
			stream.Close(reason, false)
		}
	case FrameUDPASSOCOK:
		assoc := s.registry.FindUDPAssociation(rec, frame.StreamID)
		if assoc != nil {
			assoc.OpenOK()
		}
	case FrameUDPERROR:
		assoc := s.registry.FindUDPAssociation(rec, frame.StreamID)
		if assoc != nil {
			payload, err := decodeJSONFrame[UDPErrorPayload](frame)
			if err != nil {
				if !assoc.IsOpen() {
					assoc.OpenErr("bad_udp_error", "invalid UDP_ERROR payload")
				}
			} else if assoc.IsOpen() {
				// After UDP_ASSOC_OK, UDP_ERROR is flow/datagram-level diagnostics.
				// Keep the association alive; one failed send should not drop other flows.
				s.log.Warn("udp_error", "association_id", frame.StreamID, "runner_id", rec.ID, "code", payload.Code, "message", payload.Message)
			} else {
				assoc.OpenErr(payload.Code, payload.Message)
			}
		}
	case FrameUDPDATA:
		assoc := s.registry.FindUDPAssociation(rec, frame.StreamID)
		if assoc == nil {
			s.log.Debug("udp_data_unknown", "association_id", frame.StreamID, "runner_id", rec.ID)
			return
		}
		packet, err := decodeUDPDataPayload(frame.Payload)
		if err != nil {
			s.log.Debug("udp_data_bad", "association_id", frame.StreamID, "runner_id", rec.ID, "error", err)
			return
		}
		if err := assoc.EnqueueRemoteData(packet); err != nil {
			s.log.Warn("udp_data_failed", "association_id", frame.StreamID, "runner_id", rec.ID, "error", err)
		}
	case FrameUDPCLOSE:
		assoc := s.registry.FindUDPAssociation(rec, frame.StreamID)
		if assoc != nil {
			assoc.Close("runner_closed", false)
		}
	}
}

func (s *Server) lifecycle(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	repoTicker := time.NewTicker(60 * time.Second)
	defer repoTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.checkRunners(ctx)
		case <-repoTicker.C:
			s.checkRepoHealth(ctx)
		}
	}
}

func (s *Server) checkRunners(ctx context.Context) {
	now := time.Now()
	needsDispatch := false
	s.registry.ForEach(func(rec *RunnerRecord) {
		rec.mu.Lock()
		state := rec.State
		lastHeartbeat := rec.LastHeartbeat
		startedAt := rec.StartedAt
		lostAt := rec.LostAt
		connectDeadline := rec.ConnectDeadline
		rec.mu.Unlock()

		if state == RunnerREADY || state == RunnerDRAINING {
			if !lastHeartbeat.IsZero() && now.Sub(lastHeartbeat) > s.cfg.Runner.HeartbeatTimeout.Duration {
				// Local heartbeat is the availability source of truth. GitHub run
				// status can lag behind a dead tunnel and must not keep it READY.
				if s.registry.MarkLost(rec, "heartbeat_timeout") {
					needsDispatch = true
				}
				return
			}
			if !startedAt.IsZero() && s.cfg.Runner.ExpectedLifetime.Duration > 0 {
				age := now.Sub(startedAt)
				if age >= s.cfg.Runner.ExpectedLifetime.Duration {
					s.registry.MarkExpired(rec)
					needsDispatch = true
					return
				}
				if state == RunnerREADY && age >= s.cfg.Runner.ExpectedLifetime.Duration-s.cfg.Runner.DrainBefore.Duration {
					s.registry.MarkDraining(rec, "age_threshold")
				}
				if state == RunnerREADY && age >= s.cfg.Runner.ExpectedLifetime.Duration-s.cfg.Runner.PrewarmBefore.Duration {
					if s.registry.ReadyCount()+s.registry.ConnectingCount() < maxPositive(s.cfg.Runner.MaxReadyRunners, 1) {
						needsDispatch = true
					}
				}
			}
		}

		if state == RunnerLOST && !lostAt.IsZero() && now.Sub(lostAt) > s.cfg.Runner.ReconnectGrace.Duration {
			s.registry.MarkDead(rec, "reconnect_grace_expired")
			needsDispatch = true
		}
		if (state == RunnerNEW || state == RunnerCONNECTING) && !connectDeadline.IsZero() && now.After(connectDeadline) {
			s.registry.MarkDead(rec, "connect_deadline_expired")
			needsDispatch = true
		}
	})

	if s.registry.ReadyCount() < s.cfg.Runner.MinReadyRunners {
		needsDispatch = true
	}
	if needsDispatch {
		go s.requestDispatch(ctx, "urgent")
	}
}

func (s *Server) checkRepoHealth(ctx context.Context) {
	if s.github == nil || !s.cfg.GitHub.StrictRepoCheck {
		return
	}
	if err := s.github.Preflight(ctx); err != nil {
		s.repoHealth.Store("degraded")
		s.repoCheckedAt.Store(time.Now())
		s.lastError.Store(err.Error())
		s.autoDispatch.Store(false)
		s.log.Warn("repo_unhealthy", "error", err)
		return
	}
	s.repoHealth.Store("ok")
	s.repoCheckedAt.Store(time.Now())
	s.lastError.Store("")
	s.autoDispatch.Store(true)
}

func (s *Server) requestDispatch(ctx context.Context, reason string) {
	if s.github == nil || !s.autoDispatch.Load() {
		return
	}
	// Dispatch is allowed only behind fresh repository health. This avoids
	// spawning runners from a workflow/ref that became disabled or moved since
	// startup preflight.
	if !s.repoHealthFresh(2 * time.Minute) {
		if err := s.github.Preflight(ctx); err != nil {
			s.repoHealth.Store("degraded")
			s.repoCheckedAt.Store(time.Now())
			s.lastError.Store(err.Error())
			s.autoDispatch.Store(false)
			s.log.Warn("repo_unhealthy", "error", err)
			return
		}
		s.repoHealth.Store("ok")
		s.repoCheckedAt.Store(time.Now())
		s.lastError.Store("")
	}
	if s.registry.ReadyCount()+s.registry.ConnectingCount() >= maxPositive(s.cfg.Runner.MaxReadyRunners, 1) {
		return
	}
	if err := s.github.Dispatch(ctx, s.registry, reason); err != nil {
		s.repoHealth.Store("degraded")
		s.lastError.Store(err.Error())
		if isGitHubAuthError(err) {
			s.autoDispatch.Store(false)
		}
		s.log.Warn("github_api_error", "op", "dispatch", "message", err)
	}
}

func (s *Server) repoHealthFresh(maxAge time.Duration) bool {
	if s.repoHealth.Load().(string) != "ok" {
		return false
	}
	checkedAt, _ := s.repoCheckedAt.Load().(time.Time)
	return !checkedAt.IsZero() && time.Since(checkedAt) <= maxAge
}

func (s *Server) serveAdmin(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/status", s.handleStatus)
	mux.HandleFunc("/runners", s.handleRunners)
	mux.HandleFunc("/spawn", s.handleSpawn)
	mux.HandleFunc("/drain/", s.handleDrain)
	mux.HandleFunc("/revoke/", s.handleRevoke)

	server := &http.Server{Addr: s.cfg.Admin.Listen, Handler: mux}
	ln, err := net.Listen("tcp", s.cfg.Admin.Listen)
	if err != nil {
		return fmt.Errorf("listen admin %s: %w", s.cfg.Admin.Listen, err)
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()
	err = server.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

type statusResponse struct {
	ServerID              string `json:"server_id"`
	SocksListen           string `json:"socks_listen"`
	RepoHealth            string `json:"repo_health"`
	ReadyRunners          int    `json:"ready_runners"`
	DrainingRunners       int    `json:"draining_runners"`
	ConnectingRunners     int    `json:"connecting_runners"`
	ActiveStreams         int    `json:"active_streams"`
	ActiveUDPAssociations int    `json:"active_udp_associations"`
	ActiveUDPFlows        int    `json:"active_udp_flows"`
	DataChannelsReady     int    `json:"data_channels_ready"`
	DataChannelsTotal     int    `json:"data_channels_total"`
	LostRunners           int    `json:"lost_runners"`
	LastDispatch          string `json:"last_dispatch,omitempty"`
	LastError             string `json:"last_error"`
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	dataReady, dataTotal := s.registry.DataChannelCounts()
	resp := statusResponse{
		ServerID:              s.cfg.Server.ID,
		SocksListen:           s.cfg.Socks.Listen,
		RepoHealth:            s.repoHealth.Load().(string),
		ReadyRunners:          s.registry.ReadyCount(),
		DrainingRunners:       s.registry.DrainingCount(),
		ConnectingRunners:     s.registry.ConnectingCount(),
		ActiveStreams:         s.registry.ActiveStreamCount(),
		ActiveUDPAssociations: s.registry.ActiveUDPAssociationCount(),
		ActiveUDPFlows:        s.registry.ActiveUDPFlowCount(),
		DataChannelsReady:     dataReady,
		DataChannelsTotal:     dataTotal,
		LostRunners:           s.registry.LostCount(),
		LastError:             s.lastError.Load().(string),
	}
	if s.github != nil {
		if last := s.github.LastDispatch(); !last.IsZero() {
			resp.LastDispatch = last.UTC().Format(time.RFC3339)
		}
	}
	writeJSON(w, resp)
}

func (s *Server) handleRunners(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, s.registry.Snapshots())
}

func (s *Server) handleSpawn(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.github == nil {
		http.Error(w, "github dispatch is disabled", http.StatusServiceUnavailable)
		return
	}
	if !s.repoHealthFresh(2 * time.Minute) {
		http.Error(w, "repository health is not ok or is stale", http.StatusServiceUnavailable)
		return
	}
	if err := s.github.Dispatch(r.Context(), s.registry, "admin"); err != nil {
		if isGitHubAuthError(err) {
			s.autoDispatch.Store(false)
		}
		s.lastError.Store(err.Error())
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	writeJSON(w, map[string]string{"status": "dispatch_requested"})
}

func (s *Server) handleDrain(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	id := strings.TrimPrefix(r.URL.Path, "/drain/")
	rec := s.registry.Get(id)
	if rec == nil {
		http.NotFound(w, r)
		return
	}
	s.registry.MarkDraining(rec, "admin")
	writeJSON(w, map[string]string{"status": "draining", "runner_id": id})
}

func (s *Server) handleRevoke(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	id := strings.TrimPrefix(r.URL.Path, "/revoke/")
	if !s.registry.Revoke(id) {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, map[string]string{"status": "revoked", "runner_id": id})
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(value)
}

func (s *Server) gracefulShutdown() {
	s.log.Info("server_stopping")
	s.registry.ForEach(func(rec *RunnerRecord) {
		_ = s.registry.SendJSONFrame(rec, FrameGOAWAY, 0, ClosePayload{Type: "GOAWAY", Reason: "server_shutdown"})
	})
	grace := s.cfg.Server.ShutdownGrace.Duration
	if grace <= 0 {
		grace = 10 * time.Second
	}
	time.Sleep(grace)
	s.registry.ForEach(func(rec *RunnerRecord) {
		s.registry.MarkDead(rec, "server_shutdown")
	})
}

func maxPositive(value, fallback int) int {
	if value > 0 {
		return value
	}
	return fallback
}
