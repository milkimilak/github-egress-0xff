package main

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

type RunnerClient struct {
	TargetURL        string
	Token            string
	RunnerID         string
	Generation       int
	ServerID         string
	Repo             string
	Ref              string
	Workflow         string
	RunID            string
	RunAttempt       string
	Job              string
	ExpectedLifetime time.Duration
	DrainBefore      time.Duration
	HardStopBefore   time.Duration
	Heartbeat        time.Duration
	ConnectTimeout   time.Duration
	StartupDeadline  time.Duration
	Logger           *Logger

	sessionMu    sync.Mutex
	sessionToken string
}

func (c *RunnerClient) Run(ctx context.Context) error {
	startedAt := time.Now().UTC()
	if c.Heartbeat <= 0 {
		c.Heartbeat = 5 * time.Second
	}
	if c.ExpectedLifetime <= 0 {
		c.ExpectedLifetime = 355 * time.Minute
	}
	if c.DrainBefore <= 0 {
		c.DrainBefore = 15 * time.Minute
	}
	if c.HardStopBefore <= 0 {
		c.HardStopBefore = 2 * time.Minute
	}
	if c.ConnectTimeout <= 0 {
		c.ConnectTimeout = 15 * time.Second
	}
	if c.StartupDeadline <= 0 {
		c.StartupDeadline = 2 * time.Minute
	}

	connectedOnce := false
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return nil
		}
		if !connectedOnce && time.Since(startedAt) > c.StartupDeadline {
			return fmt.Errorf("startup deadline exceeded before tunnel connected")
		}
		if time.Since(startedAt) >= c.ExpectedLifetime-c.HardStopBefore {
			c.Logger.Info("runner_hard_stop", "runner_id", c.RunnerID)
			return nil
		}

		connected, err := c.runSession(ctx, startedAt)
		if err == nil {
			return nil
		}
		if connected {
			connectedOnce = true
		}
		if ctx.Err() != nil {
			return nil
		}
		c.Logger.Warn("runner_session_lost", "runner_id", c.RunnerID, "error", err)

		sleep := backoff + time.Duration(rand.Int63n(int64(backoff/2+1)))
		if sleep > 30*time.Second {
			sleep = 30 * time.Second
		}
		timer := time.NewTimer(sleep)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
}

func (c *RunnerClient) runSession(ctx context.Context, startedAt time.Time) (bool, error) {
	dialer := websocket.DefaultDialer
	ws, _, err := dialer.DialContext(ctx, c.TargetURL, nil)
	if err != nil {
		return false, err
	}
	tunnel := NewTunnelConn(ws, 1<<20, 60*time.Second, 60*time.Second)
	session := NewRunnerSession(c, tunnel)
	tunnel.SetWriteErrorHandler(func(error) {
		session.CloseAll("write_failed")
	})
	defer session.CloseAll("session_end")

	hello := HelloPayload{
		Type:                "HELLO",
		RunnerID:            c.RunnerID,
		Generation:          c.Generation,
		TokenID:             c.effectiveToken(),
		ServerID:            c.ServerID,
		Repo:                c.Repo,
		Ref:                 c.Ref,
		Workflow:            c.Workflow,
		RunID:               c.RunID,
		RunAttempt:          c.RunAttempt,
		Job:                 c.Job,
		StartedAt:           startedAt.Format(time.RFC3339),
		ExpectedLifetimeSec: int64(c.ExpectedLifetime.Seconds()),
		DrainAfterSec:       int64((c.ExpectedLifetime - c.DrainBefore).Seconds()),
		Version:             version,
		ProtocolVersion:     protocolVersion,
		Features: []string{
			featureTCPConnect,
			featureHeartbeat,
			featureDrain,
			featureUDPAssociate,
			featureUDPData,
			featureUDPFragNone,
		},
	}
	if err := tunnel.WriteJSONFrame(FrameHELLO, 0, hello); err != nil {
		_ = tunnel.Close()
		return false, err
	}
	frame, err := tunnel.ReadFrame()
	if err != nil {
		_ = tunnel.Close()
		return false, err
	}
	switch frame.Type {
	case FrameHELLOOK:
		ok, err := decodeJSONFrame[HelloOKPayload](frame)
		if err != nil {
			_ = tunnel.Close()
			return false, err
		}
		if ok.HeartbeatIntervalSec > 0 {
			c.Heartbeat = time.Duration(ok.HeartbeatIntervalSec) * time.Second
		}
		if ok.SessionToken != "" {
			// The initial token should not be reused. A server-issued session token
			// is what lets the same runner reconnect without reopening dispatch
			// credentials.
			c.setSessionToken(ok.SessionToken)
		}
		c.Logger.Info("runner_connected", "runner_id", c.RunnerID, "max_streams", ok.MaxStreams)
	case FrameHELLOERR:
		payload, _ := decodeJSONFrame[HelloErrPayload](frame)
		_ = tunnel.Close()
		return false, fmt.Errorf("HELLO_ERR %s: %s", payload.Code, payload.Message)
	default:
		_ = tunnel.Close()
		return false, fmt.Errorf("unexpected handshake frame %s", frameTypeName(frame.Type))
	}

	sessionCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	errCh := make(chan error, 2)
	go func() { errCh <- session.readLoop(sessionCtx) }()
	go func() { errCh <- session.heartbeatLoop(sessionCtx, c.Heartbeat) }()
	go session.lifetimeLoop(sessionCtx, startedAt)

	select {
	case <-ctx.Done():
		session.SendDraining("signal")
		_ = tunnel.WriteJSONFrame(FrameGOAWAY, 0, ClosePayload{Type: "GOAWAY", Reason: "signal"})
		_ = tunnel.Close()
		return true, nil
	case err := <-errCh:
		cancel()
		_ = tunnel.Close()
		return true, err
	}
}

func (c *RunnerClient) effectiveToken() string {
	c.sessionMu.Lock()
	defer c.sessionMu.Unlock()
	if c.sessionToken != "" {
		return c.sessionToken
	}
	return c.Token
}

func (c *RunnerClient) setSessionToken(token string) {
	c.sessionMu.Lock()
	c.sessionToken = token
	c.sessionMu.Unlock()
}

type RunnerSession struct {
	client *RunnerClient
	tunnel *TunnelConn

	mu       sync.Mutex
	streams  map[uint32]*RunnerStream
	udp      map[uint32]*RunnerUDPAssociation
	draining atomic.Bool
	closed   atomic.Bool
}

func NewRunnerSession(client *RunnerClient, tunnel *TunnelConn) *RunnerSession {
	return &RunnerSession{
		client:  client,
		tunnel:  tunnel,
		streams: make(map[uint32]*RunnerStream),
		udp:     make(map[uint32]*RunnerUDPAssociation),
	}
}

func (s *RunnerSession) readLoop(ctx context.Context) error {
	for {
		frame, err := s.tunnel.ReadFrame()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		switch frame.Type {
		case FramePING:
			_ = s.tunnel.WriteJSONFrame(FramePONG, 0, PingPayload{Type: "PONG", Now: nowRFC3339()})
		case FramePONG:
		case FrameOPEN:
			payload, err := decodeJSONFrame[OpenPayload](frame)
			if err != nil {
				_ = s.tunnel.WriteJSONFrame(FrameOPENERR, frame.StreamID, OpenErrPayload{Type: "OPEN_ERR", Code: "bad_open", Message: "invalid OPEN payload"})
				continue
			}
			go s.handleOpen(frame.StreamID, payload)
		case FrameDATA:
			stream := s.GetStream(frame.StreamID)
			if stream == nil {
				continue
			}
			if err := stream.Enqueue(frame.Payload); err != nil {
				_ = s.tunnel.WriteJSONFrame(FrameCLOSE, frame.StreamID, ClosePayload{Type: "CLOSE", Reason: "backpressure_overflow"})
				stream.Close("backpressure_overflow", false)
			}
		case FrameCLOSE:
			stream := s.GetStream(frame.StreamID)
			if stream != nil {
				reason := "server_closed"
				if payload, err := decodeJSONFrame[ClosePayload](frame); err == nil && payload.Reason != "" {
					reason = payload.Reason
				}
				stream.Close(reason, false)
			}
		case FrameUDPASSOC:
			payload, err := decodeJSONFrame[UDPAssocPayload](frame)
			if err != nil {
				_ = s.tunnel.WriteJSONFrame(FrameUDPERROR, frame.StreamID, UDPErrorPayload{Type: "UDP_ERROR", Code: "bad_udp_assoc", Message: "invalid UDP_ASSOC payload"})
				continue
			}
			if s.draining.Load() {
				_ = s.tunnel.WriteJSONFrame(FrameUDPERROR, frame.StreamID, UDPErrorPayload{Type: "UDP_ERROR", Code: "draining", Message: "runner is draining"})
				continue
			}
			assoc := NewRunnerUDPAssociation(s, frame.StreamID, payload)
			s.AddUDPAssociation(frame.StreamID, assoc)
			if err := s.tunnel.WriteJSONFrame(FrameUDPASSOCOK, frame.StreamID, UDPAssocOKPayload{Type: "UDP_ASSOC_OK"}); err != nil {
				assoc.Close("udp_assoc_ok_send_failed", false)
			}
		case FrameUDPDATA:
			assoc := s.GetUDPAssociation(frame.StreamID)
			if assoc == nil {
				continue
			}
			packet, err := decodeUDPDataPayload(frame.Payload)
			if err != nil {
				_ = s.tunnel.WriteJSONFrame(FrameUDPERROR, frame.StreamID, UDPErrorPayload{Type: "UDP_ERROR", Code: "bad_udp_data", Message: "invalid UDP_DATA payload"})
				continue
			}
			if err := assoc.Enqueue(packet); err != nil {
				assoc.Close("backpressure_overflow", true)
			}
		case FrameUDPCLOSE:
			assoc := s.GetUDPAssociation(frame.StreamID)
			if assoc != nil {
				assoc.Close("server_closed", false)
			}
		case FrameDRAINING:
			s.draining.Store(true)
		case FrameGOAWAY:
			return nil
		default:
			return fmt.Errorf("unknown frame type %s", frameTypeName(frame.Type))
		}
	}
}

func (s *RunnerSession) heartbeatLoop(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := s.tunnel.WriteJSONFrame(FramePING, 0, PingPayload{Type: "PING", Now: nowRFC3339()}); err != nil {
				return err
			}
		}
	}
}

func (s *RunnerSession) lifetimeLoop(ctx context.Context, startedAt time.Time) {
	drainAt := startedAt.Add(s.client.ExpectedLifetime - s.client.DrainBefore)
	hardStopAt := startedAt.Add(s.client.ExpectedLifetime - s.client.HardStopBefore)
	// Timers are based on the original job start, not reconnect time. Reconnects
	// must not extend a GitHub job past its configured timeout budget.
	drainTimer := time.NewTimer(time.Until(drainAt))
	hardTimer := time.NewTimer(time.Until(hardStopAt))
	defer drainTimer.Stop()
	defer hardTimer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-drainTimer.C:
			s.SendDraining("age_threshold")
		case <-hardTimer.C:
			s.SendDraining("hard_stop")
			_ = s.tunnel.WriteJSONFrame(FrameGOAWAY, 0, ClosePayload{Type: "GOAWAY", Reason: "hard_stop"})
			_ = s.tunnel.Close()
			return
		}
	}
}

func (s *RunnerSession) SendDraining(reason string) {
	if s.draining.Swap(true) {
		return
	}
	s.client.Logger.Info("runner_draining", "runner_id", s.client.RunnerID, "reason", reason)
	_ = s.tunnel.WriteJSONFrame(FrameDRAINING, 0, DrainingPayload{Type: "DRAINING", Reason: reason})
}

func (s *RunnerSession) handleOpen(streamID uint32, payload OpenPayload) {
	if s.draining.Load() {
		_ = s.tunnel.WriteJSONFrame(FrameOPENERR, streamID, OpenErrPayload{Type: "OPEN_ERR", Code: "draining", Message: "runner is draining"})
		return
	}
	if payload.ConnectTimeoutSec <= 0 {
		payload.ConnectTimeoutSec = int64(s.client.ConnectTimeout.Seconds())
	}
	limits := LimitsConfig{
		DenyPrivateIPs:   payload.DenyPrivateIPs,
		DenyLoopbackIPs:  payload.DenyLoopbackIPs,
		DenyLinkLocalIPs: payload.DenyLinkLocalIPs,
	}
	if err := validateDestination(payload.Host, payload.Port, limits); err != nil {
		_ = s.tunnel.WriteJSONFrame(FrameOPENERR, streamID, OpenErrPayload{Type: "OPEN_ERR", Code: "policy_denied", Message: err.Error()})
		return
	}
	dialAddress, err := resolveDialAddress(context.Background(), payload.Host, payload.Port, limits)
	if err != nil {
		_ = s.tunnel.WriteJSONFrame(FrameOPENERR, streamID, OpenErrPayload{Type: "OPEN_ERR", Code: "policy_denied", Message: err.Error()})
		return
	}

	// dialAddress is already policy-checked. Do not dial payload.Host here; that
	// would re-resolve DNS and reopen the private-IP bypass this path prevents.
	dialer := net.Dialer{Timeout: time.Duration(payload.ConnectTimeoutSec) * time.Second}
	conn, err := dialer.Dial("tcp", dialAddress)
	if err != nil {
		_ = s.tunnel.WriteJSONFrame(FrameOPENERR, streamID, OpenErrPayload{Type: "OPEN_ERR", Code: "connect_failed", Message: err.Error()})
		return
	}
	setTCPKeepAlive(conn, time.Duration(payload.TCPKeepAliveSec)*time.Second)
	stream := NewRunnerStream(s, streamID, conn, time.Duration(payload.IdleTimeoutSec)*time.Second)
	s.AddStream(streamID, stream)
	if err := s.tunnel.WriteJSONFrame(FrameOPENOK, streamID, OpenOKPayload{Type: "OPEN_OK"}); err != nil {
		stream.Close("open_ok_send_failed", false)
		return
	}
	s.client.Logger.Info("runner_stream_open", "stream_id", streamID, "dst", hostPort(payload.Host, payload.Port))
	go stream.readTargetLoop()
}

func (s *RunnerSession) AddStream(streamID uint32, stream *RunnerStream) {
	s.mu.Lock()
	s.streams[streamID] = stream
	s.mu.Unlock()
}

func (s *RunnerSession) GetStream(streamID uint32) *RunnerStream {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.streams[streamID]
}

func (s *RunnerSession) RemoveStream(streamID uint32) {
	s.mu.Lock()
	delete(s.streams, streamID)
	s.mu.Unlock()
}

func (s *RunnerSession) AddUDPAssociation(assocID uint32, assoc *RunnerUDPAssociation) {
	var old *RunnerUDPAssociation
	s.mu.Lock()
	old = s.udp[assocID]
	s.udp[assocID] = assoc
	s.mu.Unlock()
	if old != nil {
		old.Close("superseded", false)
	}
}

func (s *RunnerSession) GetUDPAssociation(assocID uint32) *RunnerUDPAssociation {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.udp[assocID]
}

func (s *RunnerSession) RemoveUDPAssociation(assocID uint32) {
	s.mu.Lock()
	delete(s.udp, assocID)
	s.mu.Unlock()
}

func (s *RunnerSession) CloseAll(reason string) {
	if s.closed.Swap(true) {
		return
	}
	s.mu.Lock()
	streams := make([]*RunnerStream, 0, len(s.streams))
	for _, stream := range s.streams {
		streams = append(streams, stream)
	}
	udpAssocs := make([]*RunnerUDPAssociation, 0, len(s.udp))
	for _, assoc := range s.udp {
		udpAssocs = append(udpAssocs, assoc)
	}
	s.streams = make(map[uint32]*RunnerStream)
	s.udp = make(map[uint32]*RunnerUDPAssociation)
	s.mu.Unlock()
	for _, stream := range streams {
		stream.Close(reason, true)
	}
	for _, assoc := range udpAssocs {
		assoc.Close(reason, true)
	}
	_ = s.tunnel.Close()
}

type RunnerStream struct {
	session     *RunnerSession
	id          uint32
	conn        net.Conn
	idleTimeout time.Duration
	toTarget    chan []byte
	done        chan struct{}
	once        sync.Once
}

func NewRunnerStream(session *RunnerSession, id uint32, conn net.Conn, idleTimeout time.Duration) *RunnerStream {
	stream := &RunnerStream{
		session:     session,
		id:          id,
		conn:        conn,
		idleTimeout: idleTimeout,
		toTarget:    make(chan []byte, 32),
		done:        make(chan struct{}),
	}
	go stream.writeTargetLoop()
	return stream
}

func (s *RunnerStream) Enqueue(data []byte) error {
	copied := make([]byte, len(data))
	copy(copied, data)
	select {
	case <-s.done:
		return fmt.Errorf("stream closed")
	case s.toTarget <- copied:
		return nil
	default:
		return fmt.Errorf("runner stream buffer full")
	}
}

func (s *RunnerStream) writeTargetLoop() {
	for {
		select {
		case <-s.done:
			return
		case data := <-s.toTarget:
			if len(data) == 0 {
				continue
			}
			if s.idleTimeout > 0 {
				_ = s.conn.SetWriteDeadline(time.Now().Add(s.idleTimeout))
			}
			if _, err := s.conn.Write(data); err != nil {
				s.Close("target_write_error", true)
				return
			}
		}
	}
}

func (s *RunnerStream) readTargetLoop() {
	buf := make([]byte, streamChunkSize)
	for {
		if s.idleTimeout > 0 {
			_ = s.conn.SetReadDeadline(time.Now().Add(s.idleTimeout))
		}
		n, err := s.conn.Read(buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			if err := s.session.tunnel.WriteFrame(Frame{Type: FrameDATA, StreamID: s.id, Payload: chunk}); err != nil {
				s.Close("server_write_failed", false)
				return
			}
		}
		if err != nil {
			if err == io.EOF {
				s.Close("target_closed", true)
			} else {
				s.Close("target_read_error", true)
			}
			return
		}
	}
}

func (s *RunnerStream) Close(reason string, sendClose bool) {
	s.once.Do(func() {
		close(s.done)
		s.session.RemoveStream(s.id)
		_ = s.conn.Close()
		if sendClose {
			_ = s.session.tunnel.WriteJSONFrame(FrameCLOSE, s.id, ClosePayload{Type: "CLOSE", Reason: reason})
		}
		s.session.client.Logger.Info("runner_stream_close", "stream_id", s.id, "reason", reason)
	})
}
