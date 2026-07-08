package main

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"time"
)

const frameHeaderSize = 10

// protocolVersion gates incompatible tunnel changes. UDP support must negotiate
// features instead of changing TCP frame semantics under the same version.
const protocolVersion = 1

type FrameType uint8

const (
	FrameHELLO        FrameType = 1
	FrameHELLOOK      FrameType = 2
	FrameHELLOERR     FrameType = 3
	FramePING         FrameType = 4
	FramePONG         FrameType = 5
	FrameTCPOPEN      FrameType = 6
	FrameTCPOPENOK    FrameType = 7
	FrameTCPOPENERR   FrameType = 8
	FrameTCPDATA      FrameType = 9
	FrameTCPCLOSE     FrameType = 10
	FrameDRAINING     FrameType = 11
	FrameSTATS        FrameType = 12
	FrameGOAWAY       FrameType = 13
	FrameDATAHELLO    FrameType = 14
	FrameDATAHELLOOK  FrameType = 15
	FrameDATAHELLOERR FrameType = 16

	// SOCKS5 UDP ASSOCIATE frames. They share the frame header with TCP streams,
	// but StreamID carries a UDP association id, not a TCP stream id.
	FrameUDPASSOC   FrameType = 20
	FrameUDPASSOCOK FrameType = 21
	FrameUDPDATA    FrameType = 22
	FrameUDPCLOSE   FrameType = 23
	FrameUDPERROR   FrameType = 24
)

const (
	// Backward-compatible aliases while the TCP path is still being split from
	// the generic stream code.
	FrameOPEN    = FrameTCPOPEN
	FrameOPENOK  = FrameTCPOPENOK
	FrameOPENERR = FrameTCPOPENERR
	FrameDATA    = FrameTCPDATA
	FrameCLOSE   = FrameTCPCLOSE
)

const (
	featureTCPConnect   = "tcp-connect"
	featureHeartbeat    = "heartbeat"
	featureDrain        = "drain"
	featureUDPAssociate = "udp-associate"
	featureUDPData      = "udp-data"
	// SOCKS FRAG reassembly is handled on the server side; tunnel UDP_DATA
	// always carries complete UDP datagrams.
	featureUDPFragNone = "udp-frag-none"
	// Splits control/heartbeat from high-volume stream DATA. Older runners can
	// keep using the single WebSocket path when this feature is absent.
	featureMultiDataChannel = "multi-data-channel"
)

type Frame struct {
	Type     FrameType
	Flags    uint8
	StreamID uint32
	Payload  []byte
}

func EncodeFrame(frame Frame, maxPayload int) ([]byte, error) {
	if maxPayload > 0 && len(frame.Payload) > maxPayload {
		return nil, fmt.Errorf("frame payload too large: %d > %d", len(frame.Payload), maxPayload)
	}
	data := make([]byte, frameHeaderSize+len(frame.Payload))
	data[0] = byte(frame.Type)
	data[1] = frame.Flags
	binary.BigEndian.PutUint32(data[2:6], frame.StreamID)
	binary.BigEndian.PutUint32(data[6:10], uint32(len(frame.Payload)))
	copy(data[10:], frame.Payload)
	return data, nil
}

func DecodeFrame(data []byte, maxPayload int) (Frame, error) {
	if len(data) < frameHeaderSize {
		return Frame{}, fmt.Errorf("short frame header: %d", len(data))
	}
	length := binary.BigEndian.Uint32(data[6:10])
	if maxPayload > 0 && int(length) > maxPayload {
		return Frame{}, fmt.Errorf("frame payload too large: %d > %d", length, maxPayload)
	}
	if len(data)-frameHeaderSize != int(length) {
		return Frame{}, fmt.Errorf("frame length mismatch: header=%d actual=%d", length, len(data)-frameHeaderSize)
	}
	payload := make([]byte, int(length))
	copy(payload, data[frameHeaderSize:])
	return Frame{
		Type:     FrameType(data[0]),
		Flags:    data[1],
		StreamID: binary.BigEndian.Uint32(data[2:6]),
		Payload:  payload,
	}, nil
}

func jsonPayload(v any) ([]byte, error) {
	return json.Marshal(v)
}

func decodeJSONFrame[T any](frame Frame) (T, error) {
	var out T
	if len(frame.Payload) == 0 {
		return out, fmt.Errorf("empty JSON payload")
	}
	if err := json.Unmarshal(frame.Payload, &out); err != nil {
		return out, err
	}
	return out, nil
}

type HelloPayload struct {
	Type                string   `json:"type"`
	ProtocolVersion     int      `json:"protocol_version"`
	RunnerID            string   `json:"runner_id"`
	Generation          int      `json:"generation"`
	TokenID             string   `json:"token_id"`
	ServerID            string   `json:"server_id"`
	Repo                string   `json:"repo"`
	Ref                 string   `json:"ref"`
	Workflow            string   `json:"workflow"`
	RunID               string   `json:"run_id"`
	RunAttempt          string   `json:"run_attempt"`
	Job                 string   `json:"job,omitempty"`
	StartedAt           string   `json:"started_at"`
	ExpectedLifetimeSec int64    `json:"expected_lifetime_sec"`
	DrainAfterSec       int64    `json:"drain_after_sec"`
	Version             string   `json:"version"`
	Features            []string `json:"features"`
}

type HelloOKPayload struct {
	Type                 string `json:"type"`
	ServerTime           string `json:"server_time"`
	HeartbeatIntervalSec int64  `json:"heartbeat_interval_sec"`
	HeartbeatTimeoutSec  int64  `json:"heartbeat_timeout_sec"`
	MaxStreams           int    `json:"max_streams"`
	SessionToken         string `json:"session_token,omitempty"`
	DataChannelCount     int    `json:"data_channel_count,omitempty"`
	MinDataChannels      int    `json:"min_data_channels,omitempty"`
}

type HelloErrPayload struct {
	Type    string `json:"type"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

type PingPayload struct {
	Type string `json:"type"`
	Now  string `json:"now"`
}

type OpenPayload struct {
	Type              string `json:"type"`
	Host              string `json:"host"`
	Port              int    `json:"port"`
	DenyPrivateIPs    bool   `json:"deny_private_ips"`
	DenyLoopbackIPs   bool   `json:"deny_loopback_ips"`
	DenyLinkLocalIPs  bool   `json:"deny_link_local_ips"`
	ConnectTimeoutSec int64  `json:"connect_timeout_sec"`
	IdleTimeoutSec    int64  `json:"idle_timeout_sec"`
	TCPKeepAliveSec   int64  `json:"tcp_keepalive_sec"`
}

type OpenOKPayload struct {
	Type string `json:"type"`
}

type OpenErrPayload struct {
	Type    string `json:"type"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

type UDPAssocPayload struct {
	Type               string `json:"type"`
	DenyPrivateIPs     bool   `json:"deny_private_ips"`
	DenyLoopbackIPs    bool   `json:"deny_loopback_ips"`
	DenyLinkLocalIPs   bool   `json:"deny_link_local_ips"`
	AllowPorts         []int  `json:"allow_ports"`
	IdleTimeoutSec     int64  `json:"idle_timeout_sec"`
	FragmentTimeoutSec int64  `json:"fragment_timeout_sec"`
	MaxDatagramSize    int    `json:"max_datagram_size"`
}

type UDPAssocOKPayload struct {
	Type string `json:"type"`
}

type UDPErrorPayload struct {
	Type    string `json:"type"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

type ClosePayload struct {
	Type   string `json:"type"`
	Reason string `json:"reason"`
}

type DrainingPayload struct {
	Type   string `json:"type"`
	Reason string `json:"reason"`
}

type StatsPayload struct {
	Type          string `json:"type"`
	ActiveStreams int    `json:"active_streams"`
}

type DataHelloPayload struct {
	Type            string `json:"type"`
	ProtocolVersion int    `json:"protocol_version"`
	RunnerID        string `json:"runner_id"`
	Generation      int    `json:"generation"`
	ChannelID       uint32 `json:"channel_id"`
	TokenID         string `json:"token_id"`
	ServerID        string `json:"server_id"`
}

type DataHelloOKPayload struct {
	Type string `json:"type"`
}

type DataHelloErrPayload struct {
	Type    string `json:"type"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

func nowRFC3339() string {
	return time.Now().UTC().Format(time.RFC3339)
}

func frameTypeName(t FrameType) string {
	switch t {
	case FrameHELLO:
		return "HELLO"
	case FrameHELLOOK:
		return "HELLO_OK"
	case FrameHELLOERR:
		return "HELLO_ERR"
	case FramePING:
		return "PING"
	case FramePONG:
		return "PONG"
	case FrameTCPOPEN:
		return "TCP_OPEN"
	case FrameTCPOPENOK:
		return "TCP_OPEN_OK"
	case FrameTCPOPENERR:
		return "TCP_OPEN_ERR"
	case FrameTCPDATA:
		return "TCP_DATA"
	case FrameTCPCLOSE:
		return "TCP_CLOSE"
	case FrameDRAINING:
		return "DRAINING"
	case FrameSTATS:
		return "STATS"
	case FrameGOAWAY:
		return "GOAWAY"
	case FrameDATAHELLO:
		return "DATA_HELLO"
	case FrameDATAHELLOOK:
		return "DATA_HELLO_OK"
	case FrameDATAHELLOERR:
		return "DATA_HELLO_ERR"
	case FrameUDPASSOC:
		return "UDP_ASSOC"
	case FrameUDPASSOCOK:
		return "UDP_ASSOC_OK"
	case FrameUDPDATA:
		return "UDP_DATA"
	case FrameUDPCLOSE:
		return "UDP_CLOSE"
	case FrameUDPERROR:
		return "UDP_ERROR"
	default:
		return fmt.Sprintf("UNKNOWN_%d", t)
	}
}
