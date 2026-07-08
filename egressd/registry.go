package main

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"sync"
	"time"
)

type RunnerState string

const (
	RunnerNEW         RunnerState = "NEW"
	RunnerCONNECTING  RunnerState = "CONNECTING"
	RunnerREADY       RunnerState = "READY"
	RunnerDRAINING    RunnerState = "DRAINING"
	RunnerLOST        RunnerState = "LOST"
	RunnerRECONNECTED RunnerState = "RECONNECTED"
	RunnerDEAD        RunnerState = "DEAD"
	RunnerEXPIRED     RunnerState = "EXPIRED"
	RunnerREVOKED     RunnerState = "REVOKED"
)

type RunnerRecord struct {
	ID                    string
	Generation            int
	TokenHash             string
	TokenExpiresAt        time.Time
	TokenUsed             bool
	SessionTokenHash      string
	SessionTokenExpiresAt time.Time
	DispatchReason        string
	DispatchCreatedAt     time.Time
	ConnectDeadline       time.Time

	mu            sync.Mutex
	State         RunnerState
	Hello         HelloPayload
	Conn          *TunnelConn
	StartedAt     time.Time
	LastHeartbeat time.Time
	LostAt        time.Time
	DrainingAt    time.Time
	Active        map[uint32]*ServerStream
	ActiveUDP     map[uint32]*UDPAssociation
	DataChannels  map[uint32]*RunnerDataChannel
}

type RunnerDataChannel struct {
	ID          uint32
	Conn        *TunnelConn
	ConnectedAt time.Time
	LastError   string
	Active      map[uint32]struct{}
	ActiveUDP   map[uint32]struct{}
}

type RunnerRoute struct {
	Runner  *RunnerRecord
	Channel *RunnerDataChannel
}

type RunnerSnapshot struct {
	ID             string      `json:"runner_id"`
	Generation     int         `json:"generation"`
	State          RunnerState `json:"state"`
	ActiveStreams  int         `json:"active_streams"`
	ActiveUDP      int         `json:"active_udp_associations"`
	LastHeartbeat  string      `json:"last_heartbeat,omitempty"`
	StartedAt      string      `json:"started_at,omitempty"`
	LostAt         string      `json:"lost_at,omitempty"`
	DispatchReason string      `json:"dispatch_reason,omitempty"`
	RunID          string      `json:"run_id,omitempty"`
	RunAttempt     string      `json:"run_attempt,omitempty"`
	DataChannels   int         `json:"data_channels"`
	ReadyChannels  int         `json:"ready_data_channels"`
}

type RunnerRegistry struct {
	cfg             Config
	log             *Logger
	staticTokenHash string

	mu      sync.RWMutex
	runners map[string]*RunnerRecord
}

func NewRunnerRegistry(cfg Config, log *Logger) *RunnerRegistry {
	staticHash := ""
	if cfg.Tunnel.Token != "" {
		staticHash = hashToken(cfg.Tunnel.Token)
	}
	return &RunnerRegistry{
		cfg:             cfg,
		log:             log,
		staticTokenHash: staticHash,
		runners:         make(map[string]*RunnerRecord),
	}
}

func (r *RunnerRegistry) CreatePending(reason string, generation int, lifetime time.Duration) (runnerID, token string, err error) {
	runnerID = "r_" + randomHex(16)
	token = "rt_" + randomHex(32)
	now := time.Now()
	if generation <= 0 {
		generation = int(now.Unix())
	}
	if lifetime <= 0 {
		lifetime = r.cfg.Runner.ExpectedLifetime.Duration
	}
	tokenTTL := r.cfg.Runner.TokenTTL.Duration
	if tokenTTL <= 0 {
		tokenTTL = 10 * time.Minute
	}
	rec := &RunnerRecord{
		ID:                runnerID,
		Generation:        generation,
		TokenHash:         hashToken(token),
		TokenExpiresAt:    now.Add(tokenTTL),
		DispatchReason:    reason,
		DispatchCreatedAt: now,
		ConnectDeadline:   now.Add(r.cfg.Runner.ConnectDeadline.Duration),
		State:             RunnerNEW,
		Active:            make(map[uint32]*ServerStream),
		ActiveUDP:         make(map[uint32]*UDPAssociation),
		DataChannels:      make(map[uint32]*RunnerDataChannel),
	}
	r.mu.Lock()
	r.runners[runnerID] = rec
	r.mu.Unlock()
	return runnerID, token, nil
}

func (r *RunnerRegistry) MarkDispatched(runnerID string) {
	if rec := r.Get(runnerID); rec != nil {
		rec.mu.Lock()
		if rec.State == RunnerNEW {
			rec.State = RunnerCONNECTING
		}
		rec.mu.Unlock()
	}
}

type acceptResult struct {
	record           *RunnerRecord
	reconnected      bool
	superseded       *TunnelConn
	sessionToken     string
	dataChannelCount int
	minDataChannels  int
}

func (r *RunnerRegistry) AcceptHello(hello HelloPayload, conn *TunnelConn) (acceptResult, string, string) {
	if hello.RunnerID == "" {
		return acceptResult{}, "bad_identity", "runner_id is required"
	}
	if hello.ProtocolVersion != protocolVersion {
		return acceptResult{}, "unsupported_protocol", "runner protocol_version is unsupported"
	}
	if hello.ServerID != "" && hello.ServerID != r.cfg.Server.ID {
		return acceptResult{}, "bad_server_id", "runner server_id does not match configured server"
	}
	if r.cfg.GitHub.Owner != "" && r.cfg.GitHub.Repo != "" {
		expectedRepo := r.cfg.GitHub.Owner + "/" + r.cfg.GitHub.Repo
		if hello.Repo != "" && hello.Repo != expectedRepo {
			return acceptResult{}, "bad_repo_ref", "runner repo does not match configured repo"
		}
	}
	if r.cfg.GitHub.Ref != "" && hello.Ref != "" && hello.Ref != r.cfg.GitHub.Ref {
		return acceptResult{}, "bad_repo_ref", "runner ref does not match configured ref"
	}
	if r.cfg.GitHub.WorkflowID != "" && hello.Workflow != "" && hello.Workflow != r.cfg.GitHub.WorkflowID {
		return acceptResult{}, "bad_workflow", "runner workflow does not match configured workflow"
	}
	if hello.Version == "" {
		return acceptResult{}, "bad_version", "runner version is required"
	}
	if !featureEnabled(hello.Features, featureTCPConnect) {
		return acceptResult{}, "missing_feature", "runner must support tcp-connect"
	}
	if featureEnabled(hello.Features, featureUDPAssociate) != featureEnabled(hello.Features, featureUDPData) {
		return acceptResult{}, "missing_feature", "udp-associate and udp-data must be advertised together"
	}
	useDataChannels := r.dataChannelsEnabledForFeatures(hello.Features)

	now := time.Now()
	r.mu.Lock()
	rec := r.runners[hello.RunnerID]
	if rec == nil {
		if r.cfg.GitHub.Enabled {
			// GitHub-dispatched runners must have a pre-created pending record
			// with a one-time token hash. Creating records for unknown HELLOs lets
			// stale jobs from a previous server process fill CONNECTING slots after
			// reboot and block fresh dispatch.
			r.mu.Unlock()
			return acceptResult{}, "unknown_runner", "runner is not registered"
		}
		rec = &RunnerRecord{
			ID:           hello.RunnerID,
			Generation:   hello.Generation,
			State:        RunnerNEW,
			Active:       make(map[uint32]*ServerStream),
			ActiveUDP:    make(map[uint32]*UDPAssociation),
			DataChannels: make(map[uint32]*RunnerDataChannel),
		}
		r.runners[hello.RunnerID] = rec
	}
	r.mu.Unlock()

	rec.mu.Lock()
	defer rec.mu.Unlock()

	// Rejected states are terminal for authentication. A reconnect after DEAD or
	// EXPIRED would let an old GitHub job revive itself after the server already
	// decided to replace it.
	if rec.State == RunnerREVOKED {
		return acceptResult{}, "revoked_runner", "runner is revoked"
	}
	if rec.State == RunnerDEAD || rec.State == RunnerEXPIRED {
		return acceptResult{}, "dead_runner", "runner is no longer accepted"
	}
	if rec.Generation != 0 && hello.Generation != 0 && rec.Generation != hello.Generation {
		return acceptResult{}, "bad_generation", "runner generation does not match"
	}
	tokenKind, sessionToken, ok := r.acceptTokenLocked(rec, hello, now)
	if !ok {
		return acceptResult{}, "bad_token", "runner token is invalid or expired"
	}
	if rec.Hello.RunnerID != "" && !sameRunnerIdentity(rec.Hello, hello) {
		return acceptResult{}, "duplicate_runner_conflict", "runner identity conflicts with existing runner"
	}

	reconnected := rec.State == RunnerLOST
	superseded := rec.Conn
	oldStreams := make([]*ServerStream, 0, len(rec.Active))
	for _, stream := range rec.Active {
		oldStreams = append(oldStreams, stream)
	}
	oldUDP := make([]*UDPAssociation, 0, len(rec.ActiveUDP))
	for _, assoc := range rec.ActiveUDP {
		oldUDP = append(oldUDP, assoc)
	}
	oldChannels := make([]*RunnerDataChannel, 0, len(rec.DataChannels))
	for _, channel := range rec.DataChannels {
		oldChannels = append(oldChannels, channel)
	}
	// Reconnect keeps runner identity but does not migrate live TCP streams or
	// UDP associations; old IDs must not be reused after the tunnel changes.
	rec.Active = make(map[uint32]*ServerStream)
	rec.ActiveUDP = make(map[uint32]*UDPAssociation)
	rec.DataChannels = make(map[uint32]*RunnerDataChannel)

	startedAt := now
	if hello.StartedAt != "" {
		if parsed, err := time.Parse(time.RFC3339, hello.StartedAt); err == nil {
			startedAt = parsed
		}
	}
	rec.Generation = hello.Generation
	rec.Hello = hello
	if tokenKind == "initial" {
		rec.TokenUsed = true
		rec.SessionTokenHash = hashToken(sessionToken)
		sessionTTL := r.cfg.Runner.ExpectedLifetime.Duration + r.cfg.Runner.ReconnectGrace.Duration
		if sessionTTL <= 0 {
			sessionTTL = time.Hour
		}
		rec.SessionTokenExpiresAt = now.Add(sessionTTL)
	}
	rec.Conn = conn
	rec.StartedAt = startedAt
	rec.LastHeartbeat = now
	rec.LostAt = time.Time{}
	dataChannelCount := 0
	minDataChannels := 0
	if useDataChannels {
		dataChannelCount = r.configuredDataChannelCount()
		minDataChannels = r.configuredMinDataChannels()
		rec.State = RunnerCONNECTING
		rec.ConnectDeadline = now.Add(r.connectDeadline())
	} else {
		rec.State = r.readyStateForAgeLocked(rec, now)
	}

	go func() {
		// Close outside rec.mu: stream.Close re-enters the registry and the old
		// websocket close can block briefly on network teardown.
		for _, stream := range oldStreams {
			stream.Close("runner_reconnected", false)
		}
		for _, assoc := range oldUDP {
			assoc.Close("runner_reconnected", false)
		}
		for _, channel := range oldChannels {
			if channel.Conn != nil {
				_ = channel.Conn.Close()
			}
		}
		if superseded != nil {
			_ = superseded.Close()
		}
	}()

	return acceptResult{
		record:           rec,
		reconnected:      reconnected,
		superseded:       superseded,
		sessionToken:     sessionToken,
		dataChannelCount: dataChannelCount,
		minDataChannels:  minDataChannels,
	}, "", ""
}

type acceptDataResult struct {
	record     *RunnerRecord
	channel    *RunnerDataChannel
	superseded *TunnelConn
}

func (r *RunnerRegistry) AcceptDataHello(hello DataHelloPayload, conn *TunnelConn) (acceptDataResult, string, string) {
	if hello.ProtocolVersion != protocolVersion {
		return acceptDataResult{}, "unsupported_protocol", "data channel protocol_version is unsupported"
	}
	if hello.RunnerID == "" || hello.ChannelID == 0 {
		return acceptDataResult{}, "bad_identity", "runner_id and channel_id are required"
	}
	if hello.ServerID != "" && hello.ServerID != r.cfg.Server.ID {
		return acceptDataResult{}, "bad_server_id", "data channel server_id does not match configured server"
	}

	r.mu.RLock()
	rec := r.runners[hello.RunnerID]
	r.mu.RUnlock()
	if rec == nil {
		return acceptDataResult{}, "unknown_runner", "runner is not registered"
	}

	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.State == RunnerREVOKED {
		return acceptDataResult{}, "revoked_runner", "runner is revoked"
	}
	if rec.State == RunnerDEAD || rec.State == RunnerEXPIRED || rec.State == RunnerLOST {
		return acceptDataResult{}, "dead_runner", "runner is not accepting data channels"
	}
	if rec.Conn == nil {
		return acceptDataResult{}, "control_unavailable", "runner control channel is not connected"
	}
	if rec.Generation != 0 && hello.Generation != 0 && rec.Generation != hello.Generation {
		return acceptDataResult{}, "bad_generation", "runner generation does not match"
	}
	if !r.dataChannelsEnabledForFeatures(rec.Hello.Features) {
		return acceptDataResult{}, "unsupported_protocol", "runner did not negotiate data channels"
	}
	if int(hello.ChannelID) > r.configuredDataChannelCount() {
		return acceptDataResult{}, "bad_channel", "channel_id exceeds configured data channel count"
	}
	if !r.acceptSessionTokenLocked(rec, hello.TokenID, time.Now()) {
		return acceptDataResult{}, "bad_token", "data channel token is invalid or expired"
	}
	if rec.DataChannels == nil {
		rec.DataChannels = make(map[uint32]*RunnerDataChannel)
	}
	old := rec.DataChannels[hello.ChannelID]
	channel := &RunnerDataChannel{
		ID:          hello.ChannelID,
		Conn:        conn,
		ConnectedAt: time.Now(),
		Active:      make(map[uint32]struct{}),
		ActiveUDP:   make(map[uint32]struct{}),
	}
	rec.DataChannels[hello.ChannelID] = channel
	if rec.State == RunnerCONNECTING && r.readyDataChannelCountLocked(rec) >= r.configuredMinDataChannels() {
		rec.State = r.readyStateForAgeLocked(rec, time.Now())
	}
	if rec.State == RunnerREADY || rec.State == RunnerDRAINING {
		rec.ConnectDeadline = time.Time{}
	}

	var oldConn *TunnelConn
	oldStreams := make([]*ServerStream, 0)
	oldUDP := make([]*UDPAssociation, 0)
	if old != nil {
		oldConn = old.Conn
		for streamID := range old.Active {
			if stream := rec.Active[streamID]; stream != nil {
				oldStreams = append(oldStreams, stream)
			}
		}
		for assocID := range old.ActiveUDP {
			if assoc := rec.ActiveUDP[assocID]; assoc != nil {
				oldUDP = append(oldUDP, assoc)
			}
		}
	}

	go func() {
		for _, stream := range oldStreams {
			stream.Close("data_channel_superseded", false)
		}
		for _, assoc := range oldUDP {
			assoc.Close("data_channel_superseded", false)
		}
		if oldConn != nil {
			_ = oldConn.Close()
		}
	}()

	return acceptDataResult{record: rec, channel: channel, superseded: oldConn}, "", ""
}

// acceptTokenLocked enforces the two-step credential model:
// initial dispatch/shared token is one-time and short-lived; successful HELLO
// receives a longer session token that is valid only for the same runner record.
func (r *RunnerRegistry) acceptTokenLocked(rec *RunnerRecord, hello HelloPayload, now time.Time) (kind, sessionToken string, ok bool) {
	token := hello.TokenID
	if token == "" {
		return "", "", false
	}
	tokenHash := hashToken(token)
	if rec.SessionTokenHash != "" {
		if !now.After(rec.SessionTokenExpiresAt) && constantTimeStringEqual(tokenHash, rec.SessionTokenHash) {
			return "session", "", true
		}
	}
	if rec.TokenHash != "" {
		if rec.TokenUsed || now.After(rec.TokenExpiresAt) {
			return "", "", false
		}
		if constantTimeStringEqual(tokenHash, rec.TokenHash) {
			return "initial", "st_" + randomHex(32), true
		}
	}
	if !r.cfg.GitHub.Enabled && rec.TokenHash == "" && !rec.TokenUsed && r.staticTokenHash != "" && constantTimeStringEqual(tokenHash, r.staticTokenHash) {
		return "initial", "st_" + randomHex(32), true
	}
	return "", "", false
}

func (r *RunnerRegistry) acceptSessionTokenLocked(rec *RunnerRecord, token string, now time.Time) bool {
	if token == "" || rec.SessionTokenHash == "" || now.After(rec.SessionTokenExpiresAt) {
		return false
	}
	return constantTimeStringEqual(hashToken(token), rec.SessionTokenHash)
}

func (r *RunnerRegistry) dataChannelsEnabledForFeatures(features []string) bool {
	return r.configuredDataChannelCount() > 0 && featureEnabled(features, featureMultiDataChannel)
}

func (r *RunnerRegistry) configuredDataChannelCount() int {
	if r.cfg.Runner.DataChannels < 0 {
		return 0
	}
	return r.cfg.Runner.DataChannels
}

func (r *RunnerRegistry) configuredMinDataChannels() int {
	count := r.configuredDataChannelCount()
	if count == 0 {
		return 0
	}
	min := r.cfg.Runner.MinDataChannels
	if min <= 0 {
		min = 1
	}
	if min > count {
		min = count
	}
	return min
}

func (r *RunnerRegistry) connectDeadline() time.Duration {
	if r.cfg.Runner.ConnectDeadline.Duration > 0 {
		return r.cfg.Runner.ConnectDeadline.Duration
	}
	return 5 * time.Minute
}

func (r *RunnerRegistry) dataChannelQueueFrames() int {
	if r.cfg.Tunnel.DataOutboundQueueFrames > 0 {
		return r.cfg.Tunnel.DataOutboundQueueFrames
	}
	return r.cfg.Tunnel.OutboundQueueFrames
}

func (r *RunnerRegistry) readyStateForAgeLocked(rec *RunnerRecord, now time.Time) RunnerState {
	if rec.StartedAt.IsZero() {
		return RunnerREADY
	}
	if r.cfg.Runner.ExpectedLifetime.Duration > 0 && now.Sub(rec.StartedAt) >= r.cfg.Runner.ExpectedLifetime.Duration {
		return RunnerEXPIRED
	}
	if r.cfg.Runner.DrainBefore.Duration > 0 && r.cfg.Runner.ExpectedLifetime.Duration > 0 {
		if now.Sub(rec.StartedAt) >= r.cfg.Runner.ExpectedLifetime.Duration-r.cfg.Runner.DrainBefore.Duration {
			rec.DrainingAt = now
			return RunnerDRAINING
		}
	}
	return RunnerREADY
}

func (r *RunnerRegistry) SelectRunner() *RunnerRecord {
	return r.SelectRunnerForFeatures()
}

func (r *RunnerRegistry) SelectRunnerForFeatures(features ...string) *RunnerRecord {
	if best := r.SelectRouteForFeatures(features...); best != nil {
		return best.Runner
	}
	return nil
}

func (r *RunnerRegistry) SelectRouteForFeatures(features ...string) *RunnerRoute {
	if best := r.selectRoute(false, features); best != nil {
		return best
	}
	if r.cfg.Runner.EmergencyUseDraining {
		return r.selectRoute(true, features)
	}
	return nil
}

func (r *RunnerRegistry) selectRoute(includeDraining bool, features []string) *RunnerRoute {
	now := time.Now()
	var best *RunnerRoute
	bestActive := 0
	bestBacklog := 0
	var bestStarted time.Time

	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, rec := range r.runners {
		rec.mu.Lock()
		state := rec.State
		heartbeatAlive := now.Sub(rec.LastHeartbeat) <= r.cfg.Runner.HeartbeatTimeout.Duration
		active := len(rec.Active) + len(rec.ActiveUDP)
		started := rec.StartedAt
		conn := rec.Conn
		hasFeatures := featuresEnabled(rec.Hello.Features, features)
		usesDataChannels := r.dataChannelsEnabledForFeatures(rec.Hello.Features)
		tooOld := false
		tooCloseToStop := false
		if !started.IsZero() && r.cfg.Runner.ExpectedLifetime.Duration > 0 && r.cfg.Runner.DrainBefore.Duration > 0 {
			tooOld = now.Sub(started) >= r.cfg.Runner.ExpectedLifetime.Duration-r.cfg.Runner.DrainBefore.Duration
		}
		if !started.IsZero() && r.cfg.Runner.ExpectedLifetime.Duration > 0 && r.cfg.Runner.HardStopBefore.Duration > 0 {
			tooCloseToStop = now.Sub(started) >= r.cfg.Runner.ExpectedLifetime.Duration-r.cfg.Runner.HardStopBefore.Duration
		}
		eligible := hasFeatures && state == RunnerREADY && heartbeatAlive && conn != nil && active < r.cfg.Runner.MaxStreamsPerRunner && !tooOld
		if includeDraining {
			// Emergency draining is a last-resort path only. It must never steal
			// traffic from READY runners and must stop before the runner's own
			// hard-stop window.
			eligible = hasFeatures && state == RunnerDRAINING && heartbeatAlive && conn != nil && active < r.cfg.Runner.MaxStreamsPerRunner && !tooCloseToStop
		}
		var channel *RunnerDataChannel
		channelBacklog := active
		if eligible && usesDataChannels {
			channel = r.bestDataChannelLocked(rec)
			eligible = channel != nil && r.readyDataChannelCountLocked(rec) >= r.configuredMinDataChannels()
			if eligible {
				channelBacklog = len(channel.Active) + len(channel.ActiveUDP)
			}
		}
		rec.mu.Unlock()
		if !eligible {
			continue
		}
		if best == nil ||
			channelBacklog < bestBacklog ||
			(channelBacklog == bestBacklog && active < bestActive) ||
			(channelBacklog == bestBacklog && active == bestActive && started.After(bestStarted)) {
			best = &RunnerRoute{Runner: rec, Channel: channel}
			bestActive = active
			bestBacklog = channelBacklog
			bestStarted = started
		}
	}
	return best
}

func (r *RunnerRegistry) bestDataChannelLocked(rec *RunnerRecord) *RunnerDataChannel {
	var best *RunnerDataChannel
	bestLoad := 0
	for _, channel := range rec.DataChannels {
		if channel == nil || channel.Conn == nil {
			continue
		}
		load := len(channel.Active) + len(channel.ActiveUDP)
		if best == nil || load < bestLoad || (load == bestLoad && channel.ConnectedAt.Before(best.ConnectedAt)) {
			best = channel
			bestLoad = load
		}
	}
	return best
}

func (r *RunnerRegistry) readyDataChannelCountLocked(rec *RunnerRecord) int {
	count := 0
	for _, channel := range rec.DataChannels {
		if channel != nil && channel.Conn != nil {
			count++
		}
	}
	return count
}

func (r *RunnerRegistry) AddStream(rec *RunnerRecord, stream *ServerStream) error {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.Active == nil {
		rec.Active = make(map[uint32]*ServerStream)
	}
	if rec.ActiveUDP == nil {
		rec.ActiveUDP = make(map[uint32]*UDPAssociation)
	}
	if rec.DataChannels == nil {
		rec.DataChannels = make(map[uint32]*RunnerDataChannel)
	}
	now := time.Now()
	if rec.Conn == nil {
		return fmt.Errorf("runner has no tunnel")
	}
	if r.dataChannelsEnabledForFeatures(rec.Hello.Features) {
		if stream.Channel == nil || rec.DataChannels[stream.Channel.ID] != stream.Channel || stream.Channel.Conn == nil {
			return fmt.Errorf("runner data channel is unavailable")
		}
	}
	if rec.State != RunnerREADY {
		if !(r.cfg.Runner.EmergencyUseDraining && rec.State == RunnerDRAINING) {
			return fmt.Errorf("runner state is %s", rec.State)
		}
		if !rec.StartedAt.IsZero() && r.cfg.Runner.ExpectedLifetime.Duration > 0 && r.cfg.Runner.HardStopBefore.Duration > 0 {
			if now.Sub(rec.StartedAt) >= r.cfg.Runner.ExpectedLifetime.Duration-r.cfg.Runner.HardStopBefore.Duration {
				return fmt.Errorf("runner is too close to hard stop")
			}
		}
	}
	if now.Sub(rec.LastHeartbeat) > r.cfg.Runner.HeartbeatTimeout.Duration {
		return fmt.Errorf("runner heartbeat is stale")
	}
	if len(rec.Active)+len(rec.ActiveUDP) >= r.cfg.Runner.MaxStreamsPerRunner {
		return fmt.Errorf("runner max streams reached")
	}
	rec.Active[stream.ID] = stream
	if stream.Channel != nil {
		if stream.Channel.Active == nil {
			stream.Channel.Active = make(map[uint32]struct{})
		}
		stream.Channel.Active[stream.ID] = struct{}{}
	}
	return nil
}

func (r *RunnerRegistry) RemoveStream(rec *RunnerRecord, streamID uint32) {
	rec.mu.Lock()
	stream := rec.Active[streamID]
	delete(rec.Active, streamID)
	if stream != nil && stream.Channel != nil {
		delete(stream.Channel.Active, streamID)
	}
	rec.mu.Unlock()
}

func (r *RunnerRegistry) FindStream(rec *RunnerRecord, streamID uint32) *ServerStream {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return rec.Active[streamID]
}

func (r *RunnerRegistry) AddUDPAssociation(rec *RunnerRecord, assoc *UDPAssociation) error {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.Active == nil {
		rec.Active = make(map[uint32]*ServerStream)
	}
	if rec.ActiveUDP == nil {
		rec.ActiveUDP = make(map[uint32]*UDPAssociation)
	}
	if rec.DataChannels == nil {
		rec.DataChannels = make(map[uint32]*RunnerDataChannel)
	}
	now := time.Now()
	if rec.Conn == nil {
		return fmt.Errorf("runner has no tunnel")
	}
	if r.dataChannelsEnabledForFeatures(rec.Hello.Features) {
		if assoc.Channel == nil || rec.DataChannels[assoc.Channel.ID] != assoc.Channel || assoc.Channel.Conn == nil {
			return fmt.Errorf("runner data channel is unavailable")
		}
	}
	if rec.State != RunnerREADY {
		if !(r.cfg.Runner.EmergencyUseDraining && rec.State == RunnerDRAINING) {
			return fmt.Errorf("runner state is %s", rec.State)
		}
		if !rec.StartedAt.IsZero() && r.cfg.Runner.ExpectedLifetime.Duration > 0 && r.cfg.Runner.HardStopBefore.Duration > 0 {
			if now.Sub(rec.StartedAt) >= r.cfg.Runner.ExpectedLifetime.Duration-r.cfg.Runner.HardStopBefore.Duration {
				return fmt.Errorf("runner is too close to hard stop")
			}
		}
	}
	if now.Sub(rec.LastHeartbeat) > r.cfg.Runner.HeartbeatTimeout.Duration {
		return fmt.Errorf("runner heartbeat is stale")
	}
	if len(rec.Active)+len(rec.ActiveUDP) >= r.cfg.Runner.MaxStreamsPerRunner {
		return fmt.Errorf("runner max streams reached")
	}
	rec.ActiveUDP[assoc.ID] = assoc
	if assoc.Channel != nil {
		if assoc.Channel.ActiveUDP == nil {
			assoc.Channel.ActiveUDP = make(map[uint32]struct{})
		}
		assoc.Channel.ActiveUDP[assoc.ID] = struct{}{}
	}
	return nil
}

func (r *RunnerRegistry) RemoveUDPAssociation(rec *RunnerRecord, assocID uint32) {
	rec.mu.Lock()
	assoc := rec.ActiveUDP[assocID]
	delete(rec.ActiveUDP, assocID)
	if assoc != nil && assoc.Channel != nil {
		delete(assoc.Channel.ActiveUDP, assocID)
	}
	rec.mu.Unlock()
}

func (r *RunnerRegistry) FindUDPAssociation(rec *RunnerRecord, assocID uint32) *UDPAssociation {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return rec.ActiveUDP[assocID]
}

func (r *RunnerRegistry) SendFrame(rec *RunnerRecord, frame Frame) error {
	rec.mu.Lock()
	conn := rec.Conn
	rec.mu.Unlock()
	if conn == nil {
		return fmt.Errorf("runner has no tunnel")
	}
	return conn.WriteFrame(frame)
}

func (r *RunnerRegistry) SendDataFrame(rec *RunnerRecord, channel *RunnerDataChannel, frame Frame) error {
	if channel == nil {
		return r.SendFrame(rec, frame)
	}
	rec.mu.Lock()
	current := rec.DataChannels[channel.ID]
	var conn *TunnelConn
	if current == channel {
		conn = channel.Conn
	}
	rec.mu.Unlock()
	if conn == nil {
		return fmt.Errorf("runner data channel is unavailable")
	}
	return conn.WriteFrame(frame)
}

func (r *RunnerRegistry) SendJSONFrame(rec *RunnerRecord, frameType FrameType, streamID uint32, payload any) error {
	data, err := jsonPayload(payload)
	if err != nil {
		return err
	}
	return r.SendFrame(rec, Frame{Type: frameType, StreamID: streamID, Payload: data})
}

func (r *RunnerRegistry) SendDataJSONFrame(rec *RunnerRecord, channel *RunnerDataChannel, frameType FrameType, streamID uint32, payload any) error {
	data, err := jsonPayload(payload)
	if err != nil {
		return err
	}
	return r.SendDataFrame(rec, channel, Frame{Type: frameType, StreamID: streamID, Payload: data})
}

func (r *RunnerRegistry) UpdateHeartbeat(rec *RunnerRecord) {
	rec.mu.Lock()
	rec.LastHeartbeat = time.Now()
	rec.mu.Unlock()
}

func (r *RunnerRegistry) MarkDraining(rec *RunnerRecord, reason string) {
	rec.mu.Lock()
	changed := rec.State == RunnerREADY || rec.State == RunnerRECONNECTED
	if changed {
		rec.State = RunnerDRAINING
		rec.DrainingAt = time.Now()
	}
	rec.mu.Unlock()
	if changed {
		r.log.Info("runner_draining", "runner_id", rec.ID, "reason", reason)
		_ = r.SendJSONFrame(rec, FrameDRAINING, 0, DrainingPayload{Type: "DRAINING", Reason: reason})
	}
}

func (r *RunnerRegistry) MarkLost(rec *RunnerRecord, reason string) bool {
	return r.markLost(rec, nil, reason)
}

func (r *RunnerRegistry) MarkLostIfConn(rec *RunnerRecord, conn *TunnelConn, reason string) bool {
	return r.markLost(rec, conn, reason)
}

func (r *RunnerRegistry) MarkDataChannelLost(rec *RunnerRecord, channel *RunnerDataChannel, reason string) bool {
	if rec == nil || channel == nil {
		return false
	}
	rec.mu.Lock()
	current := rec.DataChannels[channel.ID]
	if current != channel {
		rec.mu.Unlock()
		return false
	}
	streams := make([]*ServerStream, 0, len(channel.Active))
	for streamID := range channel.Active {
		if stream := rec.Active[streamID]; stream != nil {
			streams = append(streams, stream)
		}
	}
	udpAssocs := make([]*UDPAssociation, 0, len(channel.ActiveUDP))
	for assocID := range channel.ActiveUDP {
		if assoc := rec.ActiveUDP[assocID]; assoc != nil {
			udpAssocs = append(udpAssocs, assoc)
		}
	}
	conn := channel.Conn
	channel.Conn = nil
	channel.LastError = reason
	delete(rec.DataChannels, channel.ID)
	if rec.State == RunnerREADY && r.dataChannelsEnabledForFeatures(rec.Hello.Features) && r.readyDataChannelCountLocked(rec) < r.configuredMinDataChannels() {
		rec.State = RunnerCONNECTING
		rec.ConnectDeadline = time.Now().Add(r.cfg.Runner.ReconnectGrace.Duration)
		if r.cfg.Runner.ReconnectGrace.Duration <= 0 {
			rec.ConnectDeadline = time.Now().Add(r.connectDeadline())
		}
	}
	active := len(streams)
	activeUDP := len(udpAssocs)
	rec.mu.Unlock()

	if conn != nil {
		_ = conn.Close()
	}
	for _, stream := range streams {
		stream.Close("data_channel_lost", false)
	}
	for _, assoc := range udpAssocs {
		assoc.Close("data_channel_lost", false)
	}
	r.log.Warn("data_channel_lost", "runner_id", rec.ID, "channel_id", channel.ID, "reason", reason, "active_streams", active, "active_udp_associations", activeUDP)
	return true
}

func (r *RunnerRegistry) markLost(rec *RunnerRecord, expectedConn *TunnelConn, reason string) bool {
	rec.mu.Lock()
	if rec.State == RunnerDEAD || rec.State == RunnerEXPIRED || rec.State == RunnerREVOKED || rec.State == RunnerLOST {
		rec.mu.Unlock()
		return false
	}
	if expectedConn != nil && rec.Conn != expectedConn {
		// A stale reader goroutine from a superseded websocket must not mark the
		// newly accepted connection LOST.
		rec.mu.Unlock()
		return false
	}
	active := len(rec.Active)
	activeUDP := len(rec.ActiveUDP)
	streams := make([]*ServerStream, 0, len(rec.Active))
	for _, stream := range rec.Active {
		streams = append(streams, stream)
	}
	udpAssocs := make([]*UDPAssociation, 0, len(rec.ActiveUDP))
	for _, assoc := range rec.ActiveUDP {
		udpAssocs = append(udpAssocs, assoc)
	}
	dataChannels := make([]*RunnerDataChannel, 0, len(rec.DataChannels))
	for _, channel := range rec.DataChannels {
		dataChannels = append(dataChannels, channel)
	}
	// Detach all streams under the runner lock, then close them after unlock.
	// That keeps active_streams accounting single-shot and avoids lock recursion.
	rec.Active = make(map[uint32]*ServerStream)
	rec.ActiveUDP = make(map[uint32]*UDPAssociation)
	rec.DataChannels = make(map[uint32]*RunnerDataChannel)
	conn := rec.Conn
	rec.Conn = nil
	rec.State = RunnerLOST
	rec.LostAt = time.Now()
	rec.mu.Unlock()

	if conn != nil {
		_ = conn.Close()
	}
	for _, stream := range streams {
		stream.Close("runner_lost", false)
	}
	for _, assoc := range udpAssocs {
		assoc.Close("runner_lost", false)
	}
	for _, channel := range dataChannels {
		if channel.Conn != nil {
			_ = channel.Conn.Close()
		}
	}
	r.log.Warn("runner_lost", "runner_id", rec.ID, "reason", reason, "active_streams", active, "active_udp_associations", activeUDP)
	return true
}

func (r *RunnerRegistry) MarkDead(rec *RunnerRecord, reason string) {
	rec.mu.Lock()
	if rec.State == RunnerDEAD || rec.State == RunnerREVOKED {
		rec.mu.Unlock()
		return
	}
	streams := make([]*ServerStream, 0, len(rec.Active))
	for _, stream := range rec.Active {
		streams = append(streams, stream)
	}
	udpAssocs := make([]*UDPAssociation, 0, len(rec.ActiveUDP))
	for _, assoc := range rec.ActiveUDP {
		udpAssocs = append(udpAssocs, assoc)
	}
	dataChannels := make([]*RunnerDataChannel, 0, len(rec.DataChannels))
	for _, channel := range rec.DataChannels {
		dataChannels = append(dataChannels, channel)
	}
	rec.Active = make(map[uint32]*ServerStream)
	rec.ActiveUDP = make(map[uint32]*UDPAssociation)
	rec.DataChannels = make(map[uint32]*RunnerDataChannel)
	conn := rec.Conn
	rec.Conn = nil
	rec.State = RunnerDEAD
	rec.mu.Unlock()

	if conn != nil {
		_ = conn.Close()
	}
	for _, stream := range streams {
		stream.Close("runner_dead", false)
	}
	for _, assoc := range udpAssocs {
		assoc.Close("runner_dead", false)
	}
	for _, channel := range dataChannels {
		if channel.Conn != nil {
			_ = channel.Conn.Close()
		}
	}
	r.log.Warn("runner_dead", "runner_id", rec.ID, "reason", reason)
}

func (r *RunnerRegistry) MarkExpired(rec *RunnerRecord) {
	rec.mu.Lock()
	if rec.State == RunnerEXPIRED || rec.State == RunnerDEAD || rec.State == RunnerREVOKED {
		rec.mu.Unlock()
		return
	}
	active := len(rec.Active)
	activeUDP := len(rec.ActiveUDP)
	streams := make([]*ServerStream, 0, len(rec.Active))
	for _, stream := range rec.Active {
		streams = append(streams, stream)
	}
	udpAssocs := make([]*UDPAssociation, 0, len(rec.ActiveUDP))
	for _, assoc := range rec.ActiveUDP {
		udpAssocs = append(udpAssocs, assoc)
	}
	dataChannels := make([]*RunnerDataChannel, 0, len(rec.DataChannels))
	for _, channel := range rec.DataChannels {
		dataChannels = append(dataChannels, channel)
	}
	rec.Active = make(map[uint32]*ServerStream)
	rec.ActiveUDP = make(map[uint32]*UDPAssociation)
	rec.DataChannels = make(map[uint32]*RunnerDataChannel)
	conn := rec.Conn
	rec.Conn = nil
	rec.State = RunnerEXPIRED
	rec.mu.Unlock()

	if conn != nil {
		_ = conn.Close()
	}
	for _, stream := range streams {
		stream.Close("runner_expired", false)
	}
	for _, assoc := range udpAssocs {
		assoc.Close("runner_expired", false)
	}
	for _, channel := range dataChannels {
		if channel.Conn != nil {
			_ = channel.Conn.Close()
		}
	}
	r.log.Warn("runner_expired", "runner_id", rec.ID, "active_streams", active, "active_udp_associations", activeUDP, "replacement_ready", r.ReadyCount() > 0)
}

func (r *RunnerRegistry) Revoke(runnerID string) bool {
	rec := r.Get(runnerID)
	if rec == nil {
		return false
	}
	rec.mu.Lock()
	streams := make([]*ServerStream, 0, len(rec.Active))
	for _, stream := range rec.Active {
		streams = append(streams, stream)
	}
	udpAssocs := make([]*UDPAssociation, 0, len(rec.ActiveUDP))
	for _, assoc := range rec.ActiveUDP {
		udpAssocs = append(udpAssocs, assoc)
	}
	dataChannels := make([]*RunnerDataChannel, 0, len(rec.DataChannels))
	for _, channel := range rec.DataChannels {
		dataChannels = append(dataChannels, channel)
	}
	rec.Active = make(map[uint32]*ServerStream)
	rec.ActiveUDP = make(map[uint32]*UDPAssociation)
	rec.DataChannels = make(map[uint32]*RunnerDataChannel)
	conn := rec.Conn
	rec.Conn = nil
	rec.State = RunnerREVOKED
	rec.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
	for _, stream := range streams {
		stream.Close("runner_revoked", false)
	}
	for _, assoc := range udpAssocs {
		assoc.Close("runner_revoked", false)
	}
	for _, channel := range dataChannels {
		if channel.Conn != nil {
			_ = channel.Conn.Close()
		}
	}
	r.log.Warn("runner_revoked", "runner_id", runnerID)
	return true
}

func (r *RunnerRegistry) Get(runnerID string) *RunnerRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.runners[runnerID]
}

func (r *RunnerRegistry) Snapshots() []RunnerSnapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]RunnerSnapshot, 0, len(r.runners))
	for _, rec := range r.runners {
		rec.mu.Lock()
		s := RunnerSnapshot{
			ID:             rec.ID,
			Generation:     rec.Generation,
			State:          rec.State,
			ActiveStreams:  len(rec.Active),
			ActiveUDP:      len(rec.ActiveUDP),
			DispatchReason: rec.DispatchReason,
			RunID:          rec.Hello.RunID,
			RunAttempt:     rec.Hello.RunAttempt,
			DataChannels:   len(rec.DataChannels),
			ReadyChannels:  r.readyDataChannelCountLocked(rec),
		}
		if !rec.LastHeartbeat.IsZero() {
			s.LastHeartbeat = rec.LastHeartbeat.UTC().Format(time.RFC3339)
		}
		if !rec.StartedAt.IsZero() {
			s.StartedAt = rec.StartedAt.UTC().Format(time.RFC3339)
		}
		if !rec.LostAt.IsZero() {
			s.LostAt = rec.LostAt.UTC().Format(time.RFC3339)
		}
		rec.mu.Unlock()
		out = append(out, s)
	}
	return out
}

func (r *RunnerRegistry) ReadyCount() int {
	count := 0
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, rec := range r.runners {
		rec.mu.Lock()
		if rec.State == RunnerREADY && r.recordHasRequiredDataChannelsLocked(rec) {
			count++
		}
		rec.mu.Unlock()
	}
	return count
}

func (r *RunnerRegistry) DrainingCount() int {
	return r.countState(RunnerDRAINING)
}

func (r *RunnerRegistry) ConnectingCount() int {
	count := 0
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, rec := range r.runners {
		rec.mu.Lock()
		if rec.State == RunnerNEW || rec.State == RunnerCONNECTING {
			count++
		}
		rec.mu.Unlock()
	}
	return count
}

func (r *RunnerRegistry) LostCount() int {
	return r.countState(RunnerLOST)
}

func (r *RunnerRegistry) ActiveStreamCount() int {
	count := 0
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, rec := range r.runners {
		rec.mu.Lock()
		count += len(rec.Active)
		rec.mu.Unlock()
	}
	return count
}

func (r *RunnerRegistry) ActiveUDPAssociationCount() int {
	count := 0
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, rec := range r.runners {
		rec.mu.Lock()
		count += len(rec.ActiveUDP)
		rec.mu.Unlock()
	}
	return count
}

func (r *RunnerRegistry) ActiveUDPFlowCount() int {
	count := 0
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, rec := range r.runners {
		rec.mu.Lock()
		assocs := make([]*UDPAssociation, 0, len(rec.ActiveUDP))
		for _, assoc := range rec.ActiveUDP {
			assocs = append(assocs, assoc)
		}
		rec.mu.Unlock()
		for _, assoc := range assocs {
			count += assoc.FlowCount()
		}
	}
	return count
}

func (r *RunnerRegistry) countState(state RunnerState) int {
	count := 0
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, rec := range r.runners {
		rec.mu.Lock()
		if rec.State == state {
			count++
		}
		rec.mu.Unlock()
	}
	return count
}

func (r *RunnerRegistry) recordHasRequiredDataChannelsLocked(rec *RunnerRecord) bool {
	if !r.dataChannelsEnabledForFeatures(rec.Hello.Features) {
		return true
	}
	return r.readyDataChannelCountLocked(rec) >= r.configuredMinDataChannels()
}

func (r *RunnerRegistry) DataChannelCounts() (ready int, total int) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, rec := range r.runners {
		rec.mu.Lock()
		total += len(rec.DataChannels)
		ready += r.readyDataChannelCountLocked(rec)
		rec.mu.Unlock()
	}
	return ready, total
}

func (r *RunnerRegistry) ForEach(fn func(*RunnerRecord)) {
	r.mu.RLock()
	records := make([]*RunnerRecord, 0, len(r.runners))
	for _, rec := range r.runners {
		records = append(records, rec)
	}
	r.mu.RUnlock()
	for _, rec := range records {
		fn(rec)
	}
}

func sameRunnerIdentity(a, b HelloPayload) bool {
	// TokenID intentionally is not part of identity: after the first HELLO the
	// runner switches from the one-time initial token to a reconnect session token.
	return a.RunnerID == b.RunnerID &&
		a.Generation == b.Generation &&
		a.ServerID == b.ServerID &&
		a.Repo == b.Repo &&
		a.Ref == b.Ref &&
		a.Workflow == b.Workflow &&
		a.RunID == b.RunID &&
		a.RunAttempt == b.RunAttempt
}

func featureEnabled(features []string, name string) bool {
	for _, feature := range features {
		if feature == name {
			return true
		}
	}
	return false
}

func featuresEnabled(features []string, required []string) bool {
	for _, name := range required {
		if !featureEnabled(features, name) {
			return false
		}
	}
	return true
}

func hashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func constantTimeStringEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func randomHex(size int) string {
	buf := make([]byte, size)
	if _, err := rand.Read(buf); err != nil {
		now := time.Now().UnixNano()
		return fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprint(now))))[:size*2]
	}
	return hex.EncodeToString(buf)
}
