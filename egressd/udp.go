package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const socksUDPHeaderMinSize = 4

type udpPacket struct {
	Host string
	Port int
	Data []byte
}

type udpSocksPacket struct {
	Frag byte
	Host string
	Port int
	Data []byte
}

type udpFragmentKey struct {
	Client string
	Host   string
	Port   int
}

type udpFragmentBuffer struct {
	Next    byte
	Created time.Time
	Updated time.Time
	Parts   [][]byte
	Size    int
}

type udpFlowKey struct {
	Host string
	Port int
}

// UDPAssociation is the server-side SOCKS5 UDP ASSOCIATE state. It is not a
// TCP stream: the TCP socket is only the SOCKS control lifetime, while UDP
// datagrams are relayed through udpConn and multiplexed over the runner tunnel.
type UDPAssociation struct {
	ID      uint32
	server  *Server
	runner  *RunnerRecord
	Channel *RunnerDataChannel
	control net.Conn
	udpConn *net.UDPConn

	openCh chan openResult
	done   chan struct{}
	once   sync.Once

	mu        sync.Mutex
	clientIP  netip.Addr
	clientUDP *net.UDPAddr
	flows     map[udpFlowKey]time.Time
	fragments map[udpFragmentKey]*udpFragmentBuffer
	toClient  chan []byte

	datagramsIn  atomic.Int64
	datagramsOut atomic.Int64
	bytesIn      atomic.Int64
	bytesOut     atomic.Int64
	opened       atomic.Bool
	lastActivity atomic.Int64
}

func NewUDPAssociation(server *Server, runner *RunnerRecord, control net.Conn, assocID uint32, channel ...*RunnerDataChannel) (*UDPAssociation, error) {
	bindAddr, err := udpRelayBindAddress(server.cfg.Socks.Listen)
	if err != nil {
		return nil, err
	}
	udpAddr, err := net.ResolveUDPAddr("udp", bindAddr)
	if err != nil {
		return nil, err
	}
	udpConn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return nil, err
	}
	queueFrames := server.cfg.Limits.UDPPerAssociationBuffer / maxPositive(server.cfg.Limits.UDPMaxDatagramSize, 1)
	if queueFrames < 1 {
		queueFrames = 1
	}
	var dataChannel *RunnerDataChannel
	if len(channel) > 0 {
		dataChannel = channel[0]
	}
	assoc := &UDPAssociation{
		ID:        assocID,
		server:    server,
		runner:    runner,
		Channel:   dataChannel,
		control:   control,
		udpConn:   udpConn,
		openCh:    make(chan openResult, 1),
		done:      make(chan struct{}),
		clientIP:  tcpPeerIP(control),
		flows:     make(map[udpFlowKey]time.Time),
		fragments: make(map[udpFragmentKey]*udpFragmentBuffer),
		toClient:  make(chan []byte, queueFrames),
	}
	assoc.touch()
	return assoc, nil
}

func udpRelayBindAddress(socksListen string) (string, error) {
	host, _, err := net.SplitHostPort(socksListen)
	if err != nil {
		return "", fmt.Errorf("parse socks listen for UDP relay: %w", err)
	}
	if host == "" {
		return ":0", nil
	}
	return net.JoinHostPort(host, "0"), nil
}

func tcpPeerIP(conn net.Conn) netip.Addr {
	if conn == nil || conn.RemoteAddr() == nil {
		return netip.Addr{}
	}
	host := remoteHost(conn.RemoteAddr())
	addr, err := netip.ParseAddr(strings.Trim(host, "[]"))
	if err != nil {
		return netip.Addr{}
	}
	return addr.Unmap()
}

func (a *UDPAssociation) LocalAddr() *net.UDPAddr {
	addr, _ := a.udpConn.LocalAddr().(*net.UDPAddr)
	return addr
}

func (a *UDPAssociation) WaitOpen(timeout time.Duration) openResult {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case result := <-a.openCh:
		return result
	case <-timer.C:
		a.finishBeforeSocksReply("udp_assoc_timeout", true)
		return openResult{ok: false, code: "timeout", message: "runner did not answer UDP_ASSOC before timeout"}
	case <-a.done:
		return openResult{ok: false, code: "closed", message: "udp association closed before open completed"}
	}
}

func (a *UDPAssociation) OpenOK() {
	a.opened.Store(true)
	a.setOpenResult(openResult{ok: true})
}

func (a *UDPAssociation) OpenErr(code, message string) {
	if a.opened.Load() {
		return
	}
	if code == "" {
		code = "udp_assoc_failed"
	}
	a.setOpenResult(openResult{ok: false, code: code, message: message})
	a.finishBeforeSocksReply("udp_assoc_err", false)
}

func (a *UDPAssociation) IsOpen() bool {
	return a.opened.Load()
}

func (a *UDPAssociation) setOpenResult(result openResult) {
	select {
	case a.openCh <- result:
	default:
	}
}

func (a *UDPAssociation) Serve(ctx context.Context) {
	go a.readClientLoop()
	go a.writeClientLoop()
	go a.idleLoop()

	ctxDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			a.Close("server_shutdown", true)
		case <-ctxDone:
		}
	}()
	defer close(ctxDone)
	defer a.Close("control_closed", true)

	// RFC 1928 ties a UDP association to the TCP connection that created it.
	// The control socket carries no application data here; EOF is the lifetime
	// signal that lets us close the UDP relay and tell the runner to drop flows.
	buf := make([]byte, 1)
	for {
		if _, err := a.control.Read(buf); err != nil {
			return
		}
	}
}

func (a *UDPAssociation) idleLoop() {
	timeout := a.server.cfg.Limits.UDPIdleTimeout.Duration
	if timeout <= 0 {
		return
	}
	interval := timeout / 2
	if interval < time.Second {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-a.done:
			return
		case <-ticker.C:
			last := time.Unix(0, a.lastActivity.Load())
			if !last.IsZero() && time.Since(last) > timeout {
				a.Close("udp_idle_timeout", true)
				return
			}
		}
	}
}

func (a *UDPAssociation) readClientLoop() {
	maxDatagram := maxPositive(a.server.cfg.Limits.UDPMaxDatagramSize, 65507)
	buf := make([]byte, maxDatagram+512)
	for {
		n, addr, err := a.udpConn.ReadFromUDP(buf)
		if err != nil {
			if !a.isClosed() {
				a.Close("udp_read_error", true)
			}
			return
		}
		if n == 0 {
			continue
		}
		packet := make([]byte, n)
		copy(packet, buf[:n])
		a.handleClientDatagram(addr, packet)
	}
}

func (a *UDPAssociation) writeClientLoop() {
	for {
		select {
		case <-a.done:
			return
		case packet := <-a.toClient:
			if len(packet) == 0 {
				continue
			}
			client := a.currentClient()
			if client == nil {
				continue
			}
			if timeout := a.server.cfg.Limits.UDPIdleTimeout.Duration; timeout > 0 {
				_ = a.udpConn.SetWriteDeadline(time.Now().Add(timeout))
			}
			n, err := a.udpConn.WriteToUDP(packet, client)
			a.bytesOut.Add(int64(n))
			if err != nil {
				a.Close("udp_client_write_error", true)
				return
			}
			a.datagramsOut.Add(1)
		}
	}
}

func (a *UDPAssociation) handleClientDatagram(addr *net.UDPAddr, data []byte) {
	a.touch()
	if !a.acceptClient(addr) {
		a.server.log.Debug("udp_client_source_rejected", "association_id", a.ID, "client", addr.String())
		return
	}
	packet, err := parseSocksUDPDatagram(data)
	if err != nil {
		a.server.log.Debug("udp_packet_rejected", "association_id", a.ID, "reason", err)
		return
	}
	if len(packet.Data) > maxPositive(a.server.cfg.Limits.UDPMaxDatagramSize, 65507) {
		a.server.log.Debug("udp_packet_rejected", "association_id", a.ID, "reason", "datagram_too_large")
		return
	}
	if packet.Frag != 0 {
		// Fragmentation is terminated at the server edge. Runner-side UDP_DATA
		// always carries a complete datagram, which keeps the tunnel protocol
		// independent from SOCKS-specific FRAG numbering.
		reassembled, ok := a.reassemble(addr, packet)
		if !ok {
			return
		}
		packet.Frag = 0
		packet.Data = reassembled
	}
	if err := validateUDPDestination(packet.Host, packet.Port, a.server.cfg.Limits); err != nil {
		a.server.log.Warn("udp_datagram_rejected", "association_id", a.ID, "dst", hostPort(packet.Host, packet.Port), "reason", err)
		return
	}
	payload, err := encodeUDPDataPayload(udpPacket{Host: packet.Host, Port: packet.Port, Data: packet.Data})
	if err != nil {
		a.server.log.Debug("udp_packet_rejected", "association_id", a.ID, "reason", err)
		return
	}
	a.recordFlow(packet.Host, packet.Port)
	a.bytesIn.Add(int64(len(packet.Data)))
	a.datagramsIn.Add(1)
	if err := a.server.registry.SendDataFrame(a.runner, a.Channel, Frame{Type: FrameUDPDATA, StreamID: a.ID, Payload: payload}); err != nil {
		a.Close("runner_write_failed", false)
		return
	}
}

func (a *UDPAssociation) acceptClient(addr *net.UDPAddr) bool {
	if addr == nil {
		return false
	}
	addrPort := addr.AddrPort()
	packetIP := addrPort.Addr().Unmap()
	if a.clientIP.IsValid() && packetIP != a.clientIP {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.clientUDP == nil {
		// Pin the first UDP source port. Without this, another local process on
		// the same host could inject datagrams into an existing association.
		copied := *addr
		a.clientUDP = &copied
		return true
	}
	return a.clientUDP.IP.Equal(addr.IP) && a.clientUDP.Port == addr.Port
}

func (a *UDPAssociation) currentClient() *net.UDPAddr {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.clientUDP == nil {
		return nil
	}
	copied := *a.clientUDP
	return &copied
}

func (a *UDPAssociation) reassemble(addr *net.UDPAddr, packet udpSocksPacket) ([]byte, bool) {
	// SOCKS FRAG uses a 1-based sequence; the high bit marks the final fragment.
	// We only accept strict in-order fragments per client+destination. Dropping
	// ambiguous/out-of-order fragments is safer than attempting loose recovery.
	fragNumber := packet.Frag & 0x7f
	final := packet.Frag&0x80 != 0
	if fragNumber == 0 {
		a.server.log.Debug("udp_fragment_rejected", "association_id", a.ID, "reason", "invalid_fragment_number")
		return nil, false
	}
	now := time.Now()
	timeout := a.server.cfg.Limits.UDPFragmentTimeout.Duration
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	maxDatagram := maxPositive(a.server.cfg.Limits.UDPMaxDatagramSize, 65507)
	key := udpFragmentKey{Client: addr.String(), Host: strings.ToLower(packet.Host), Port: packet.Port}

	a.mu.Lock()
	defer a.mu.Unlock()
	a.cleanupFragmentsLocked(now, timeout)
	buf := a.fragments[key]
	if buf == nil {
		if fragNumber != 1 {
			a.server.log.Debug("udp_fragment_rejected", "association_id", a.ID, "reason", "out_of_order_first_fragment")
			return nil, false
		}
		buf = &udpFragmentBuffer{Next: 1, Created: now, Updated: now}
		a.fragments[key] = buf
	}
	if now.Sub(buf.Updated) > timeout || fragNumber != buf.Next {
		delete(a.fragments, key)
		a.server.log.Debug("udp_fragment_rejected", "association_id", a.ID, "reason", "out_of_order_fragment")
		return nil, false
	}
	copied := make([]byte, len(packet.Data))
	copy(copied, packet.Data)
	buf.Parts = append(buf.Parts, copied)
	buf.Size += len(copied)
	buf.Next++
	buf.Updated = now
	if buf.Size > maxDatagram {
		delete(a.fragments, key)
		a.server.log.Debug("udp_fragment_rejected", "association_id", a.ID, "reason", "reassembled_datagram_too_large")
		return nil, false
	}
	if !final {
		return nil, false
	}
	out := make([]byte, 0, buf.Size)
	for _, part := range buf.Parts {
		out = append(out, part...)
	}
	delete(a.fragments, key)
	return out, true
}

func (a *UDPAssociation) cleanupFragmentsLocked(now time.Time, timeout time.Duration) {
	for key, buf := range a.fragments {
		if now.Sub(buf.Updated) > timeout {
			delete(a.fragments, key)
		}
	}
}

func (a *UDPAssociation) recordFlow(host string, port int) {
	a.mu.Lock()
	a.flows[udpFlowKey{Host: strings.ToLower(host), Port: port}] = time.Now()
	a.mu.Unlock()
}

func (a *UDPAssociation) FlowCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.flows)
}

func (a *UDPAssociation) EnqueueRemoteData(packet udpPacket) error {
	encoded, err := buildSocksUDPDatagram(packet)
	if err != nil {
		return err
	}
	a.touch()
	select {
	case <-a.done:
		return fmt.Errorf("udp association closed")
	case a.toClient <- encoded:
		return nil
	default:
		a.Close("backpressure_overflow", true)
		return fmt.Errorf("udp association backpressure overflow")
	}
}

func (a *UDPAssociation) touch() {
	a.lastActivity.Store(time.Now().UnixNano())
}

func (a *UDPAssociation) Close(reason string, sendClose bool) {
	a.once.Do(func() {
		close(a.done)
		a.server.registry.RemoveUDPAssociation(a.runner, a.ID)
		if sendClose {
			_ = a.server.registry.SendDataJSONFrame(a.runner, a.Channel, FrameUDPCLOSE, a.ID, ClosePayload{Type: "UDP_CLOSE", Reason: reason})
		}
		_ = a.udpConn.Close()
		_ = a.control.Close()
		a.setOpenResult(openResult{ok: false, code: "closed", message: reason})
		a.server.log.Info("udp_association_close",
			"association_id", a.ID,
			"runner_id", a.runner.ID,
			"datagrams_in", a.datagramsIn.Load(),
			"datagrams_out", a.datagramsOut.Load(),
			"bytes_in", a.bytesIn.Load(),
			"bytes_out", a.bytesOut.Load(),
			"reason", reason,
		)
	})
}

func (a *UDPAssociation) finishBeforeSocksReply(reason string, sendClose bool) {
	a.once.Do(func() {
		close(a.done)
		a.server.registry.RemoveUDPAssociation(a.runner, a.ID)
		if sendClose {
			_ = a.server.registry.SendDataJSONFrame(a.runner, a.Channel, FrameUDPCLOSE, a.ID, ClosePayload{Type: "UDP_CLOSE", Reason: reason})
		}
		_ = a.udpConn.Close()
		a.setOpenResult(openResult{ok: false, code: "closed", message: reason})
		a.server.log.Info("udp_association_close", "association_id", a.ID, "runner_id", a.runner.ID, "reason", reason)
	})
}

func (a *UDPAssociation) isClosed() bool {
	select {
	case <-a.done:
		return true
	default:
		return false
	}
}

func parseSocksUDPDatagram(data []byte) (udpSocksPacket, error) {
	if len(data) < socksUDPHeaderMinSize {
		return udpSocksPacket{}, fmt.Errorf("short socks UDP datagram")
	}
	if data[0] != 0 || data[1] != 0 {
		return udpSocksPacket{}, fmt.Errorf("invalid socks UDP reserved bytes")
	}
	frag := data[2]
	host, port, payload, err := parseAddressPayload(data[3:])
	if err != nil {
		return udpSocksPacket{}, err
	}
	return udpSocksPacket{Frag: frag, Host: host, Port: port, Data: payload}, nil
}

func buildSocksUDPDatagram(packet udpPacket) ([]byte, error) {
	out := []byte{0, 0, 0}
	out, err := appendAddressPayload(out, packet.Host, packet.Port, packet.Data)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// UDP_DATA payloads use the same address encoder as SOCKS UDP without the
// SOCKS RSV/FRAG prefix: ATYP | ADDR | PORT | DATAGRAM.
func encodeUDPDataPayload(packet udpPacket) ([]byte, error) {
	return appendAddressPayload(nil, packet.Host, packet.Port, packet.Data)
}

func decodeUDPDataPayload(payload []byte) (udpPacket, error) {
	host, port, data, err := parseAddressPayload(payload)
	if err != nil {
		return udpPacket{}, err
	}
	return udpPacket{Host: host, Port: port, Data: data}, nil
}

func parseAddressPayload(data []byte) (string, int, []byte, error) {
	if len(data) < 1 {
		return "", 0, nil, fmt.Errorf("missing address type")
	}
	atyp := data[0]
	offset := 1
	var host string
	switch atyp {
	case socksATYPIPv4:
		if len(data) < offset+4+2 {
			return "", 0, nil, fmt.Errorf("short IPv4 address")
		}
		host = net.IP(data[offset : offset+4]).String()
		offset += 4
	case socksATYPIPv6:
		if len(data) < offset+16+2 {
			return "", 0, nil, fmt.Errorf("short IPv6 address")
		}
		host = net.IP(data[offset : offset+16]).String()
		offset += 16
	case socksATYPDomain:
		if len(data) < offset+1 {
			return "", 0, nil, fmt.Errorf("short domain length")
		}
		size := int(data[offset])
		offset++
		if size == 0 {
			return "", 0, nil, fmt.Errorf("empty domain")
		}
		if len(data) < offset+size+2 {
			return "", 0, nil, fmt.Errorf("short domain address")
		}
		host = string(data[offset : offset+size])
		offset += size
	default:
		return "", 0, nil, fmt.Errorf("unsupported address type %d", atyp)
	}
	port := int(binary.BigEndian.Uint16(data[offset : offset+2]))
	offset += 2
	payload := make([]byte, len(data)-offset)
	copy(payload, data[offset:])
	return host, port, payload, nil
}

func appendAddressPayload(out []byte, host string, port int, payload []byte) ([]byte, error) {
	if port <= 0 || port > 65535 {
		return nil, fmt.Errorf("invalid UDP port %d", port)
	}
	if ip := net.ParseIP(strings.Trim(host, "[]")); ip != nil {
		if v4 := ip.To4(); v4 != nil {
			out = append(out, socksATYPIPv4)
			out = append(out, v4...)
		} else {
			v6 := ip.To16()
			if v6 == nil {
				return nil, fmt.Errorf("invalid IPv6 host %q", host)
			}
			out = append(out, socksATYPIPv6)
			out = append(out, v6...)
		}
	} else {
		if host == "" || len(host) > 255 {
			return nil, fmt.Errorf("invalid domain length")
		}
		out = append(out, socksATYPDomain, byte(len(host)))
		out = append(out, []byte(host)...)
	}
	out = binary.BigEndian.AppendUint16(out, uint16(port))
	out = append(out, payload...)
	return out, nil
}

func udpLimitsFromPayload(payload UDPAssocPayload) LimitsConfig {
	return LimitsConfig{
		DenyPrivateIPs:   payload.DenyPrivateIPs,
		DenyLoopbackIPs:  payload.DenyLoopbackIPs,
		DenyLinkLocalIPs: payload.DenyLinkLocalIPs,
		UDPAllowPorts:    payload.AllowPorts,
	}
}

func udpFlowKeyFor(host string, port int) udpFlowKey {
	return udpFlowKey{Host: strings.ToLower(host), Port: port}
}
