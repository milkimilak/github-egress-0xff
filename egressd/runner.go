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
			featureMultiDataChannel,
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
	var helloOK HelloOKPayload
	switch frame.Type {
	case FrameHELLOOK:
		ok, err := decodeJSONFrame[HelloOKPayload](frame)
		if err != nil {
			_ = tunnel.Close()
			return false, err
		}
		helloOK = ok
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
	if helloOK.DataChannelCount > 0 {
		for i := 1; i <= helloOK.DataChannelCount; i++ {
			go session.dataChannelLoop(sessionCtx, uint32(i))
		}
	} else {
		session.AddDataSession(&RunnerDataSession{id: 0, session: session, tunnel: tunnel})
	}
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
	client  *RunnerClient
	control *TunnelConn

	mu       sync.Mutex
	streams  map[uint32]*RunnerStream
	udp      map[uint32]*RunnerUDPAssociation
	data     map[uint32]*RunnerDataSession
	draining atomic.Bool
	closed   atomic.Bool
}

type RunnerDataSession struct {
	id      uint32
	session *RunnerSession
	tunnel  *TunnelConn
}

func NewRunnerSession(client *RunnerClient, tunnel *TunnelConn) *RunnerSession {
	return &RunnerSession{
		client:  client,
		control: tunnel,
		streams: make(map[uint32]*RunnerStream),
		udp:     make(map[uint32]*RunnerUDPAssociation),
		data:    make(map[uint32]*RunnerDataSession),
	}
}

func (s *RunnerSession) AddDataSession(data *RunnerDataSession) {
	s.mu.Lock()
	old := s.data[data.id]
	s.data[data.id] = data
	s.mu.Unlock()
	if old != nil && old.tunnel != nil && old.tunnel != data.tunnel {
		_ = old.tunnel.Close()
		s.closeDataSessionStreams(old, "data_channel_superseded")
	}
}

func (s *RunnerSession) RemoveDataSession(data *RunnerDataSession) {
	s.mu.Lock()
	if s.data[data.id] == data {
		delete(s.data, data.id)
	}
	s.mu.Unlock()
}

func (s *RunnerSession) dataChannelLoop(ctx context.Context, channelID uint32) {
	backoff := time.Second
	for {
		if ctx.Err() != nil || s.closed.Load() {
			return
		}
		data, err := s.connectDataChannel(ctx, channelID)
		if err != nil {
			s.client.Logger.Warn("runner_data_channel_connect_failed", "runner_id", s.client.RunnerID, "channel_id", channelID, "error", err)
			sleepWithBackoff(ctx, &backoff)
			continue
		}
		backoff = time.Second
		s.AddDataSession(data)
		s.client.Logger.Info("runner_data_channel_connected", "runner_id", s.client.RunnerID, "channel_id", channelID)
		channelCtx, cancel := context.WithCancel(ctx)
		errCh := make(chan error, 2)
		go func() { errCh <- s.dataReadLoop(channelCtx, data) }()
		go func() { errCh <- s.dataHeartbeatLoop(channelCtx, data, s.client.Heartbeat) }()
		err = <-errCh
		cancel()
		s.RemoveDataSession(data)
		s.closeDataSessionStreams(data, "data_channel_lost")
		_ = data.tunnel.Close()
		if ctx.Err() != nil || s.closed.Load() {
			return
		}
		s.client.Logger.Warn("runner_data_channel_lost", "runner_id", s.client.RunnerID, "channel_id", channelID, "error", err)
		sleepWithBackoff(ctx, &backoff)
	}
}

func sleepWithBackoff(ctx context.Context, backoff *time.Duration) {
	sleep := *backoff + time.Duration(rand.Int63n(int64(*backoff/2+1)))
	if sleep > 30*time.Second {
		sleep = 30 * time.Second
	}
	timer := time.NewTimer(sleep)
	select {
	case <-ctx.Done():
		timer.Stop()
	case <-timer.C:
	}
	if *backoff < 30*time.Second {
		*backoff *= 2
	}
}

func (s *RunnerSession) connectDataChannel(ctx context.Context, channelID uint32) (*RunnerDataSession, error) {
	ws, _, err := websocket.DefaultDialer.DialContext(ctx, s.client.TargetURL, nil)
	if err != nil {
		return nil, err
	}
	tunnel := NewTunnelConn(ws, 1<<20, 60*time.Second, 60*time.Second)
	data := &RunnerDataSession{id: channelID, session: s, tunnel: tunnel}
	tunnel.SetWriteErrorHandler(func(error) {
		s.closeDataSessionStreams(data, "write_failed")
	})
	hello := DataHelloPayload{
		Type:            "DATA_HELLO",
		ProtocolVersion: protocolVersion,
		RunnerID:        s.client.RunnerID,
		Generation:      s.client.Generation,
		ChannelID:       channelID,
		TokenID:         s.client.effectiveToken(),
		ServerID:        s.client.ServerID,
	}
	if err := tunnel.WriteJSONFrame(FrameDATAHELLO, 0, hello); err != nil {
		_ = tunnel.Close()
		return nil, err
	}
	frame, err := tunnel.ReadFrame()
	if err != nil {
		_ = tunnel.Close()
		return nil, err
	}
	switch frame.Type {
	case FrameDATAHELLOOK:
		return data, nil
	case FrameDATAHELLOERR:
		payload, _ := decodeJSONFrame[DataHelloErrPayload](frame)
		_ = tunnel.Close()
		return nil, fmt.Errorf("DATA_HELLO_ERR %s: %s", payload.Code, payload.Message)
	default:
		_ = tunnel.Close()
		return nil, fmt.Errorf("unexpected data handshake frame %s", frameTypeName(frame.Type))
	}
}

func (s *RunnerSession) dataReadLoop(ctx context.Context, data *RunnerDataSession) error {
	for {
		frame, err := data.tunnel.ReadFrame()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		switch frame.Type {
		case FramePING:
			_ = data.WriteJSONFrame(FramePONG, 0, PingPayload{Type: "PONG", Now: nowRFC3339()})
			continue
		case FramePONG:
			continue
		}
		if err := s.handleDataFrame(data, frame); err != nil {
			return err
		}
	}
}

func (s *RunnerSession) dataHeartbeatLoop(ctx context.Context, data *RunnerDataSession, interval time.Duration) error {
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
			if err := data.WriteJSONFrame(FramePING, 0, PingPayload{Type: "PING", Now: nowRFC3339()}); err != nil {
				return err
			}
		}
	}
}

func (s *RunnerSession) closeDataSessionStreams(data *RunnerDataSession, reason string) {
	s.mu.Lock()
	streams := make([]*RunnerStream, 0)
	for _, stream := range s.streams {
		if stream.channel == data {
			streams = append(streams, stream)
		}
	}
	udpAssocs := make([]*RunnerUDPAssociation, 0)
	for _, assoc := range s.udp {
		if assoc.channel == data {
			udpAssocs = append(udpAssocs, assoc)
		}
	}
	s.mu.Unlock()
	for _, stream := range streams {
		stream.Close(reason, false)
	}
	for _, assoc := range udpAssocs {
		assoc.Close(reason, false)
	}
}

func (s *RunnerSession) readLoop(ctx context.Context) error {
	for {
		frame, err := s.control.ReadFrame()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		switch frame.Type {
		case FramePING:
			_ = s.control.WriteJSONFrame(FramePONG, 0, PingPayload{Type: "PONG", Now: nowRFC3339()})
		case FramePONG:
		case FrameOPEN, FrameDATA, FrameCLOSE, FrameUDPASSOC, FrameUDPDATA, FrameUDPCLOSE:
			if err := s.handleDataFrame(s.legacyDataSession(), frame); err != nil {
				return err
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

func (s *RunnerSession) legacyDataSession() *RunnerDataSession {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data[0]
}

func (s *RunnerSession) handleDataFrame(data *RunnerDataSession, frame Frame) error {
	if data == nil {
		return fmt.Errorf("data channel is not available for %s", frameTypeName(frame.Type))
	}
	switch frame.Type {
	case FrameOPEN:
		payload, err := decodeJSONFrame[OpenPayload](frame)
		if err != nil {
			_ = data.WriteJSONFrame(FrameOPENERR, frame.StreamID, OpenErrPayload{Type: "OPEN_ERR", Code: "bad_open", Message: "invalid OPEN payload"})
			return nil
		}
		go s.handleOpen(data, frame.StreamID, payload)
	case FrameDATA:
		stream := s.GetStream(frame.StreamID)
		if stream == nil {
			return nil
		}
		if err := stream.Enqueue(frame.Payload); err != nil {
			_ = data.WriteJSONFrame(FrameCLOSE, frame.StreamID, ClosePayload{Type: "CLOSE", Reason: "backpressure_overflow"})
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
			_ = data.WriteJSONFrame(FrameUDPERROR, frame.StreamID, UDPErrorPayload{Type: "UDP_ERROR", Code: "bad_udp_assoc", Message: "invalid UDP_ASSOC payload"})
			return nil
		}
		if s.draining.Load() {
			_ = data.WriteJSONFrame(FrameUDPERROR, frame.StreamID, UDPErrorPayload{Type: "UDP_ERROR", Code: "draining", Message: "runner is draining"})
			return nil
		}
		assoc := NewRunnerUDPAssociation(s, data, frame.StreamID, payload)
		s.AddUDPAssociation(frame.StreamID, assoc)
		if err := data.WriteJSONFrame(FrameUDPASSOCOK, frame.StreamID, UDPAssocOKPayload{Type: "UDP_ASSOC_OK"}); err != nil {
			assoc.Close("udp_assoc_ok_send_failed", false)
		}
	case FrameUDPDATA:
		assoc := s.GetUDPAssociation(frame.StreamID)
		if assoc == nil {
			return nil
		}
		packet, err := decodeUDPDataPayload(frame.Payload)
		if err != nil {
			_ = data.WriteJSONFrame(FrameUDPERROR, frame.StreamID, UDPErrorPayload{Type: "UDP_ERROR", Code: "bad_udp_data", Message: "invalid UDP_DATA payload"})
			return nil
		}
		if err := assoc.Enqueue(packet); err != nil {
			assoc.Close("backpressure_overflow", true)
		}
	case FrameUDPCLOSE:
		assoc := s.GetUDPAssociation(frame.StreamID)
		if assoc != nil {
			assoc.Close("server_closed", false)
		}
	default:
		return fmt.Errorf("unknown data frame %s", frameTypeName(frame.Type))
	}
	return nil
}

func (d *RunnerDataSession) WriteFrame(frame Frame) error {
	if d == nil || d.tunnel == nil {
		return fmt.Errorf("data channel is closed")
	}
	return d.tunnel.WriteFrame(frame)
}

func (d *RunnerDataSession) WriteJSONFrame(frameType FrameType, streamID uint32, payload any) error {
	if d == nil || d.tunnel == nil {
		return fmt.Errorf("data channel is closed")
	}
	return d.tunnel.WriteJSONFrame(frameType, streamID, payload)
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
			if err := s.control.WriteJSONFrame(FramePING, 0, PingPayload{Type: "PING", Now: nowRFC3339()}); err != nil {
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
			_ = s.control.WriteJSONFrame(FrameGOAWAY, 0, ClosePayload{Type: "GOAWAY", Reason: "hard_stop"})
			_ = s.control.Close()
			return
		}
	}
}

func (s *RunnerSession) SendDraining(reason string) {
	if s.draining.Swap(true) {
		return
	}
	s.client.Logger.Info("runner_draining", "runner_id", s.client.RunnerID, "reason", reason)
	_ = s.control.WriteJSONFrame(FrameDRAINING, 0, DrainingPayload{Type: "DRAINING", Reason: reason})
}

func (s *RunnerSession) handleOpen(data *RunnerDataSession, streamID uint32, payload OpenPayload) {
	if s.draining.Load() {
		_ = data.WriteJSONFrame(FrameOPENERR, streamID, OpenErrPayload{Type: "OPEN_ERR", Code: "draining", Message: "runner is draining"})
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
		_ = data.WriteJSONFrame(FrameOPENERR, streamID, OpenErrPayload{Type: "OPEN_ERR", Code: "policy_denied", Message: err.Error()})
		return
	}
	dialAddress, err := resolveDialAddress(context.Background(), payload.Host, payload.Port, limits)
	if err != nil {
		_ = data.WriteJSONFrame(FrameOPENERR, streamID, OpenErrPayload{Type: "OPEN_ERR", Code: "policy_denied", Message: err.Error()})
		return
	}

	// dialAddress is already policy-checked. Do not dial payload.Host here; that
	// would re-resolve DNS and reopen the private-IP bypass this path prevents.
	dialer := net.Dialer{Timeout: time.Duration(payload.ConnectTimeoutSec) * time.Second}
	conn, err := dialer.Dial("tcp", dialAddress)
	if err != nil {
		_ = data.WriteJSONFrame(FrameOPENERR, streamID, OpenErrPayload{Type: "OPEN_ERR", Code: "connect_failed", Message: err.Error()})
		return
	}
	setTCPKeepAlive(conn, time.Duration(payload.TCPKeepAliveSec)*time.Second)
	stream := NewRunnerStream(s, data, streamID, conn, time.Duration(payload.IdleTimeoutSec)*time.Second)
	s.AddStream(streamID, stream)
	if err := data.WriteJSONFrame(FrameOPENOK, streamID, OpenOKPayload{Type: "OPEN_OK"}); err != nil {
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
	dataSessions := make([]*RunnerDataSession, 0, len(s.data))
	for _, data := range s.data {
		dataSessions = append(dataSessions, data)
	}
	s.streams = make(map[uint32]*RunnerStream)
	s.udp = make(map[uint32]*RunnerUDPAssociation)
	s.data = make(map[uint32]*RunnerDataSession)
	s.mu.Unlock()
	for _, stream := range streams {
		stream.Close(reason, true)
	}
	for _, assoc := range udpAssocs {
		assoc.Close(reason, true)
	}
	for _, data := range dataSessions {
		if data.tunnel != nil && data.tunnel != s.control {
			_ = data.tunnel.Close()
		}
	}
	_ = s.control.Close()
}

type RunnerStream struct {
	session     *RunnerSession
	channel     *RunnerDataSession
	id          uint32
	conn        net.Conn
	idleTimeout time.Duration
	toTarget    chan []byte
	done        chan struct{}
	once        sync.Once
}

func NewRunnerStream(session *RunnerSession, channel *RunnerDataSession, id uint32, conn net.Conn, idleTimeout time.Duration) *RunnerStream {
	stream := &RunnerStream{
		session:     session,
		channel:     channel,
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
			if err := s.channel.WriteFrame(Frame{Type: FrameDATA, StreamID: s.id, Payload: chunk}); err != nil {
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
			_ = s.channel.WriteJSONFrame(FrameCLOSE, s.id, ClosePayload{Type: "CLOSE", Reason: reason})
		}
		s.session.client.Logger.Info("runner_stream_close", "stream_id", s.id, "reason", reason)
	})
}
