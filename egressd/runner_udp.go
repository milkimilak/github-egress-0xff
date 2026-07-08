package main

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"
)

type RunnerUDPAssociation struct {
	session         *RunnerSession
	channel         *RunnerDataSession
	id              uint32
	limits          LimitsConfig
	idleTimeout     time.Duration
	maxDatagramSize int

	toRemote chan udpPacket
	done     chan struct{}
	once     sync.Once

	mu    sync.Mutex
	flows map[udpFlowKey]*RunnerUDPFlow
}

// RunnerUDPAssociation receives complete UDP datagrams from the server. It keeps
// one UDP socket per destination flow so replies can be attributed to the source
// address that the SOCKS client originally targeted.
func NewRunnerUDPAssociation(session *RunnerSession, channel *RunnerDataSession, id uint32, payload UDPAssocPayload) *RunnerUDPAssociation {
	maxDatagram := payload.MaxDatagramSize
	if maxDatagram <= 0 {
		maxDatagram = 65507
	}
	queueFrames := session.clientUDPQueueFrames(maxDatagram)
	assoc := &RunnerUDPAssociation{
		session:         session,
		channel:         channel,
		id:              id,
		limits:          udpLimitsFromPayload(payload),
		idleTimeout:     time.Duration(payload.IdleTimeoutSec) * time.Second,
		maxDatagramSize: maxDatagram,
		toRemote:        make(chan udpPacket, queueFrames),
		done:            make(chan struct{}),
		flows:           make(map[udpFlowKey]*RunnerUDPFlow),
	}
	go assoc.outboundLoop()
	return assoc
}

func (s *RunnerSession) clientUDPQueueFrames(maxDatagram int) int {
	if maxDatagram <= 0 {
		maxDatagram = 65507
	}
	// The runner receives already reassembled datagrams. Keep a bounded queue so
	// a slow DNS lookup or remote UDP target cannot accumulate unbounded DATA.
	queue := 1 << 20 / maxDatagram
	if queue < 1 {
		queue = 1
	}
	return queue
}

func (a *RunnerUDPAssociation) Enqueue(packet udpPacket) error {
	if len(packet.Data) > a.maxDatagramSize {
		return fmt.Errorf("udp datagram too large")
	}
	copied := udpPacket{Host: packet.Host, Port: packet.Port, Data: make([]byte, len(packet.Data))}
	copy(copied.Data, packet.Data)
	select {
	case <-a.done:
		return fmt.Errorf("udp association closed")
	case a.toRemote <- copied:
		return nil
	default:
		return fmt.Errorf("udp association outbound queue full")
	}
}

func (a *RunnerUDPAssociation) outboundLoop() {
	for {
		select {
		case <-a.done:
			return
		case packet := <-a.toRemote:
			if len(packet.Data) == 0 {
				continue
			}
			flow, err := a.getFlow(packet.Host, packet.Port)
			if err != nil {
				_ = a.channel.WriteJSONFrame(FrameUDPERROR, a.id, UDPErrorPayload{Type: "UDP_ERROR", Code: "policy_denied", Message: err.Error()})
				continue
			}
			if err := flow.Write(packet.Data); err != nil {
				flow.Close("udp_write_error", false)
			}
		}
	}
}

func (a *RunnerUDPAssociation) getFlow(host string, port int) (*RunnerUDPFlow, error) {
	key := udpFlowKeyFor(host, port)
	a.mu.Lock()
	if flow := a.flows[key]; flow != nil {
		a.mu.Unlock()
		return flow, nil
	}
	a.mu.Unlock()

	remoteAddr, err := resolveUDPAddr(context.Background(), host, port, a.limits)
	if err != nil {
		return nil, err
	}
	// resolveUDPAddr resolves domains once, policy-checks every returned IP, and
	// returns a concrete UDPAddr. Do not switch this back to Dial("udp", host);
	// that would reintroduce DNS TOCTOU for domain targets.
	conn, err := net.DialUDP("udp", nil, remoteAddr)
	if err != nil {
		return nil, err
	}
	flow := NewRunnerUDPFlow(a, key, conn, remoteAddr)

	a.mu.Lock()
	if existing := a.flows[key]; existing != nil {
		a.mu.Unlock()
		_ = conn.Close()
		return existing, nil
	}
	a.flows[key] = flow
	a.mu.Unlock()
	go flow.readLoop()
	return flow, nil
}

func (a *RunnerUDPAssociation) removeFlow(key udpFlowKey) {
	a.mu.Lock()
	delete(a.flows, key)
	a.mu.Unlock()
}

func (a *RunnerUDPAssociation) Close(reason string, sendClose bool) {
	a.once.Do(func() {
		close(a.done)
		a.session.RemoveUDPAssociation(a.id)
		a.mu.Lock()
		flows := make([]*RunnerUDPFlow, 0, len(a.flows))
		for _, flow := range a.flows {
			flows = append(flows, flow)
		}
		a.flows = make(map[udpFlowKey]*RunnerUDPFlow)
		a.mu.Unlock()
		for _, flow := range flows {
			flow.Close(reason, false)
		}
		if sendClose {
			_ = a.channel.WriteJSONFrame(FrameUDPCLOSE, a.id, ClosePayload{Type: "UDP_CLOSE", Reason: reason})
		}
	})
}

type RunnerUDPFlow struct {
	assoc  *RunnerUDPAssociation
	key    udpFlowKey
	conn   *net.UDPConn
	remote *net.UDPAddr
	done   chan struct{}
	once   sync.Once
}

func NewRunnerUDPFlow(assoc *RunnerUDPAssociation, key udpFlowKey, conn *net.UDPConn, remote *net.UDPAddr) *RunnerUDPFlow {
	return &RunnerUDPFlow{
		assoc:  assoc,
		key:    key,
		conn:   conn,
		remote: remote,
		done:   make(chan struct{}),
	}
}

func (f *RunnerUDPFlow) Write(data []byte) error {
	if f.assoc.idleTimeout > 0 {
		_ = f.conn.SetWriteDeadline(time.Now().Add(f.assoc.idleTimeout))
	}
	_, err := f.conn.Write(data)
	return err
}

func (f *RunnerUDPFlow) readLoop() {
	buf := make([]byte, f.assoc.maxDatagramSize)
	for {
		if f.assoc.idleTimeout > 0 {
			_ = f.conn.SetReadDeadline(time.Now().Add(f.assoc.idleTimeout))
		}
		n, err := f.conn.Read(buf)
		if n > 0 {
			// Report the checked remote IP back to the server. The SOCKS client
			// only needs a source address for the UDP response packet; TLS/SNI, if
			// any, remains inside the client payload and is not affected here.
			packet := udpPacket{
				Host: f.remote.IP.String(),
				Port: f.remote.Port,
				Data: make([]byte, n),
			}
			copy(packet.Data, buf[:n])
			payload, encodeErr := encodeUDPDataPayload(packet)
			if encodeErr != nil {
				continue
			}
			if writeErr := f.assoc.channel.WriteFrame(Frame{Type: FrameUDPDATA, StreamID: f.assoc.id, Payload: payload}); writeErr != nil {
				f.assoc.Close("server_write_failed", false)
				return
			}
		}
		if err != nil {
			f.Close("udp_read_closed", false)
			return
		}
	}
}

func (f *RunnerUDPFlow) Close(reason string, sendClose bool) {
	f.once.Do(func() {
		close(f.done)
		f.assoc.removeFlow(f.key)
		_ = f.conn.Close()
		if sendClose {
			_ = f.assoc.channel.WriteJSONFrame(FrameUDPERROR, f.assoc.id, UDPErrorPayload{Type: "UDP_ERROR", Code: "flow_closed", Message: reason})
		}
	})
}
