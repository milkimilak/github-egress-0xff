package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"time"
)

const (
	socksVersion            = 0x05
	socksAuthNone           = 0x00
	socksAuthPassword       = 0x02
	socksAuthNoAccept       = 0xff
	socksCmdConnect         = 0x01
	socksCmdUDPAssociate    = 0x03
	socksATYPIPv4           = 0x01
	socksATYPDomain         = 0x03
	socksATYPIPv6           = 0x04
	socksRepSuccess         = 0x00
	socksRepGeneral         = 0x01
	socksRepNotAllowed      = 0x02
	socksRepCmdUnsupported  = 0x07
	socksRepAddrUnsupported = 0x08
)

type socksRequest struct {
	Command byte
	Host    string
	Port    int
}

func (s *Server) serveSocks(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.cfg.Socks.Listen)
	if err != nil {
		return fmt.Errorf("listen socks %s: %w", s.cfg.Socks.Listen, err)
	}
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	var mu sync.Mutex
	clientCounts := make(map[string]int)
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		host := remoteHost(conn.RemoteAddr())
		mu.Lock()
		if s.cfg.Limits.MaxConnPerClient > 0 && clientCounts[host] >= s.cfg.Limits.MaxConnPerClient {
			mu.Unlock()
			s.log.Warn("socks_client_rejected", "client", host, "reason", "max_conn_per_client")
			_ = conn.Close()
			continue
		}
		clientCounts[host]++
		mu.Unlock()

		go func() {
			defer func() {
				mu.Lock()
				clientCounts[host]--
				if clientCounts[host] <= 0 {
					delete(clientCounts, host)
				}
				mu.Unlock()
			}()
			s.handleSocksConn(ctx, conn)
		}()
	}
}

func (s *Server) handleSocksConn(ctx context.Context, conn net.Conn) {
	setTCPKeepAlive(conn, s.cfg.Limits.TCPKeepAlive.Duration)
	req, err := s.readSocksRequest(conn)
	if err != nil {
		s.log.Debug("socks_handshake_failed", "client", conn.RemoteAddr(), "error", err)
		_ = conn.Close()
		return
	}
	switch req.Command {
	case socksCmdConnect:
		s.handleSocksConnect(ctx, conn, req.Host, req.Port)
	case socksCmdUDPAssociate:
		s.handleSocksUDPAssociate(ctx, conn, req.Host, req.Port)
	default:
		_ = writeSocksReply(conn, socksRepCmdUnsupported)
		_ = conn.Close()
	}
}

func (s *Server) handleSocksConnect(ctx context.Context, conn net.Conn, host string, port int) {
	if s.registry.ActiveStreamCount() >= s.cfg.Limits.MaxTotalStreams {
		_ = writeSocksReply(conn, socksRepGeneral)
		_ = conn.Close()
		s.log.Warn("socks_connect_rejected", "dst", hostPort(host, port), "reason", "max_total_streams")
		return
	}
	if err := validateDestination(host, port, s.cfg.Limits); err != nil {
		_ = writeSocksReply(conn, socksRepNotAllowed)
		_ = conn.Close()
		s.log.Warn("socks_connect_rejected", "dst", hostPort(host, port), "reason", err)
		return
	}

	route := s.selectRouteWithWait(ctx)
	if route == nil {
		go s.requestDispatch(context.Background(), "no_ready_runner")
		_ = writeSocksReply(conn, socksRepGeneral)
		_ = conn.Close()
		s.log.Warn("socks_connect_rejected", "dst", hostPort(host, port), "reason", "no_ready_runner")
		return
	}
	runner := route.Runner

	streamID := s.nextStreamID()
	stream := NewServerStream(s, runner, conn, streamID, route.Channel)
	if err := s.registry.AddStream(runner, stream); err != nil {
		stream.finishBeforeSocksReply("runner_unavailable", false)
		_ = writeSocksReply(conn, socksRepGeneral)
		_ = conn.Close()
		s.log.Warn("socks_connect_rejected", "dst", hostPort(host, port), "runner_id", runner.ID, "reason", err)
		return
	}

	open := OpenPayload{
		Type:              "OPEN",
		Host:              host,
		Port:              port,
		DenyPrivateIPs:    s.cfg.Limits.DenyPrivateIPs,
		DenyLoopbackIPs:   s.cfg.Limits.DenyLoopbackIPs,
		DenyLinkLocalIPs:  s.cfg.Limits.DenyLinkLocalIPs,
		ConnectTimeoutSec: int64(s.cfg.Limits.ConnectTimeout.Duration.Seconds()),
		IdleTimeoutSec:    int64(s.cfg.Limits.IdleStreamTimeout.Duration.Seconds()),
		TCPKeepAliveSec:   int64(s.cfg.Limits.TCPKeepAlive.Duration.Seconds()),
	}
	// Do not resolve DOMAIN locally here. The runner must perform DNS resolution
	// so the observed egress path and policy checks match the remote environment.
	if err := s.registry.SendDataJSONFrame(runner, route.Channel, FrameOPEN, streamID, open); err != nil {
		stream.finishBeforeSocksReply("open_send_failed", false)
		_ = writeSocksReply(conn, socksRepGeneral)
		_ = conn.Close()
		s.log.Warn("socks_connect_rejected", "dst", hostPort(host, port), "runner_id", runner.ID, "reason", err)
		return
	}
	s.log.Info("stream_open", "stream_id", streamID, "runner_id", runner.ID, "dst", hostPort(host, port))

	result := stream.WaitOpen(s.cfg.Limits.ConnectTimeout.Duration)
	if !result.ok {
		_ = writeSocksReply(conn, socksRepGeneral)
		_ = conn.Close()
		s.log.Warn("socks_connect_failed", "stream_id", streamID, "runner_id", runner.ID, "dst", hostPort(host, port), "code", result.code, "message", result.message)
		return
	}
	// SOCKS success is sent only after the runner actually connected. Sending it
	// earlier would make failed remote dials look like established TCP sessions.
	if err := writeSocksReply(conn, socksRepSuccess); err != nil {
		stream.Close("socks_reply_failed", true)
		return
	}
	stream.PumpClientToRunner()
}

func (s *Server) handleSocksUDPAssociate(ctx context.Context, conn net.Conn, host string, port int) {
	// SOCKS5 UDP ASSOCIATE is anchored by this TCP control connection. The
	// server replies with a local UDP relay address and keeps the association
	// alive only while the control socket and selected runner remain alive.
	route := s.selectRouteWithWaitForFeatures(ctx, featureUDPAssociate, featureUDPData)
	if route == nil {
		go s.requestDispatch(context.Background(), "no_udp_runner")
		_ = writeSocksReply(conn, socksRepGeneral)
		_ = conn.Close()
		s.log.Warn("udp_associate_rejected", "client", conn.RemoteAddr(), "reason", "no_ready_udp_runner")
		return
	}
	runner := route.Runner
	assocID := s.nextStreamID()
	assoc, err := NewUDPAssociation(s, runner, conn, assocID, route.Channel)
	if err != nil {
		_ = writeSocksReply(conn, socksRepGeneral)
		_ = conn.Close()
		s.log.Warn("udp_associate_rejected", "client", conn.RemoteAddr(), "reason", err)
		return
	}
	if err := s.registry.AddUDPAssociation(runner, assoc); err != nil {
		assoc.finishBeforeSocksReply("runner_unavailable", false)
		_ = writeSocksReply(conn, socksRepGeneral)
		_ = conn.Close()
		s.log.Warn("udp_associate_rejected", "client", conn.RemoteAddr(), "runner_id", runner.ID, "reason", err)
		return
	}
	payload := UDPAssocPayload{
		Type:               "UDP_ASSOC",
		DenyPrivateIPs:     s.cfg.Limits.DenyPrivateIPs,
		DenyLoopbackIPs:    s.cfg.Limits.DenyLoopbackIPs,
		DenyLinkLocalIPs:   s.cfg.Limits.DenyLinkLocalIPs,
		AllowPorts:         s.cfg.Limits.UDPAllowPorts,
		IdleTimeoutSec:     int64(s.cfg.Limits.UDPIdleTimeout.Duration.Seconds()),
		FragmentTimeoutSec: int64(s.cfg.Limits.UDPFragmentTimeout.Duration.Seconds()),
		MaxDatagramSize:    s.cfg.Limits.UDPMaxDatagramSize,
	}
	if err := s.registry.SendDataJSONFrame(runner, route.Channel, FrameUDPASSOC, assocID, payload); err != nil {
		assoc.finishBeforeSocksReply("udp_assoc_send_failed", false)
		_ = writeSocksReply(conn, socksRepGeneral)
		_ = conn.Close()
		s.log.Warn("udp_associate_rejected", "client", conn.RemoteAddr(), "runner_id", runner.ID, "reason", err)
		return
	}
	result := assoc.WaitOpen(s.cfg.Limits.ConnectTimeout.Duration)
	if !result.ok {
		_ = writeSocksReply(conn, socksRepGeneral)
		_ = conn.Close()
		s.log.Warn("udp_associate_failed", "association_id", assocID, "runner_id", runner.ID, "code", result.code, "message", result.message)
		return
	}
	if err := writeSocksReplyAddr(conn, socksRepSuccess, assoc.LocalAddr()); err != nil {
		assoc.Close("socks_reply_failed", true)
		return
	}
	s.log.Info("udp_association_open", "association_id", assocID, "runner_id", runner.ID, "client_requested", hostPort(host, port), "relay", assoc.LocalAddr().String())
	assoc.Serve(ctx)
}

func (s *Server) selectRunnerWithWait(ctx context.Context) *RunnerRecord {
	route := s.selectRouteWithWaitForFeatures(ctx)
	if route == nil {
		return nil
	}
	return route.Runner
}

func (s *Server) selectRunnerWithWaitForFeatures(ctx context.Context, features ...string) *RunnerRecord {
	route := s.selectRouteWithWaitForFeatures(ctx, features...)
	if route == nil {
		return nil
	}
	return route.Runner
}

func (s *Server) selectRouteWithWait(ctx context.Context) *RunnerRoute {
	return s.selectRouteWithWaitForFeatures(ctx)
}

func (s *Server) selectRouteWithWaitForFeatures(ctx context.Context, features ...string) *RunnerRoute {
	route := s.registry.SelectRouteForFeatures(features...)
	if route != nil || s.cfg.Limits.WaitRunnerTimeout.Duration <= 0 {
		return route
	}
	deadline := time.NewTimer(s.cfg.Limits.WaitRunnerTimeout.Duration)
	defer deadline.Stop()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-deadline.C:
			return nil
		case <-ticker.C:
			if route := s.registry.SelectRouteForFeatures(features...); route != nil {
				return route
			}
		}
	}
}

func (s *Server) nextStreamID() uint32 {
	for {
		id := s.streamSeq.Add(1)
		if id != 0 {
			return id
		}
	}
}

func (s *Server) readSocksRequest(conn net.Conn) (socksRequest, error) {
	header := make([]byte, 2)
	if _, err := io.ReadFull(conn, header); err != nil {
		return socksRequest{}, err
	}
	if header[0] != socksVersion {
		return socksRequest{}, fmt.Errorf("unsupported socks version %d", header[0])
	}
	methods := make([]byte, int(header[1]))
	if _, err := io.ReadFull(conn, methods); err != nil {
		return socksRequest{}, err
	}
	method := s.chooseAuthMethod(methods)
	if _, err := conn.Write([]byte{socksVersion, method}); err != nil {
		return socksRequest{}, err
	}
	if method == socksAuthNoAccept {
		return socksRequest{}, fmt.Errorf("no acceptable auth method")
	}
	if method == socksAuthPassword {
		if err := s.readPasswordAuth(conn); err != nil {
			return socksRequest{}, err
		}
	}

	req := make([]byte, 4)
	if _, err := io.ReadFull(conn, req); err != nil {
		return socksRequest{}, err
	}
	if req[0] != socksVersion {
		return socksRequest{}, fmt.Errorf("unsupported request version %d", req[0])
	}

	host, err := readSocksHost(conn, req[3])
	if err != nil {
		_ = writeSocksReply(conn, socksRepAddrUnsupported)
		return socksRequest{}, err
	}
	portBytes := make([]byte, 2)
	if _, err := io.ReadFull(conn, portBytes); err != nil {
		return socksRequest{}, err
	}
	port := int(binary.BigEndian.Uint16(portBytes))
	// The SOCKS request includes an address for every command. Read it before
	// rejecting unsupported commands so malformed clients cannot desynchronize
	// the parser or leave unread bytes behind this request.
	if req[1] != socksCmdConnect && req[1] != socksCmdUDPAssociate {
		_ = writeSocksReply(conn, socksRepCmdUnsupported)
		return socksRequest{}, fmt.Errorf("unsupported socks command %d", req[1])
	}
	return socksRequest{Command: req[1], Host: host, Port: port}, nil
}

func (s *Server) chooseAuthMethod(methods []byte) byte {
	requirePassword := s.cfg.Socks.Username != "" || s.cfg.Socks.Password != ""
	preferred := byte(socksAuthNone)
	if requirePassword {
		preferred = socksAuthPassword
	}
	for _, method := range methods {
		if method == preferred {
			return preferred
		}
	}
	return socksAuthNoAccept
}

func (s *Server) readPasswordAuth(conn net.Conn) error {
	header := make([]byte, 2)
	if _, err := io.ReadFull(conn, header); err != nil {
		return err
	}
	if header[0] != 0x01 {
		return fmt.Errorf("unsupported username/password auth version %d", header[0])
	}
	username := make([]byte, int(header[1]))
	if _, err := io.ReadFull(conn, username); err != nil {
		return err
	}
	plen := make([]byte, 1)
	if _, err := io.ReadFull(conn, plen); err != nil {
		return err
	}
	password := make([]byte, int(plen[0]))
	if _, err := io.ReadFull(conn, password); err != nil {
		return err
	}
	ok := string(username) == s.cfg.Socks.Username && string(password) == s.cfg.Socks.Password
	status := byte(0x00)
	if !ok {
		status = 0x01
	}
	_, _ = conn.Write([]byte{0x01, status})
	if !ok {
		return fmt.Errorf("invalid username/password")
	}
	return nil
}

func readSocksHost(conn net.Conn, atyp byte) (string, error) {
	switch atyp {
	case socksATYPIPv4:
		buf := make([]byte, 4)
		if _, err := io.ReadFull(conn, buf); err != nil {
			return "", err
		}
		return net.IP(buf).String(), nil
	case socksATYPIPv6:
		buf := make([]byte, 16)
		if _, err := io.ReadFull(conn, buf); err != nil {
			return "", err
		}
		return net.IP(buf).String(), nil
	case socksATYPDomain:
		lenBuf := make([]byte, 1)
		if _, err := io.ReadFull(conn, lenBuf); err != nil {
			return "", err
		}
		if lenBuf[0] == 0 {
			return "", fmt.Errorf("empty domain")
		}
		buf := make([]byte, int(lenBuf[0]))
		if _, err := io.ReadFull(conn, buf); err != nil {
			return "", err
		}
		return string(buf), nil
	default:
		return "", fmt.Errorf("unsupported address type %d", atyp)
	}
}

func writeSocksReply(conn net.Conn, rep byte) error {
	resp := []byte{socksVersion, rep, 0x00, socksATYPIPv4, 0, 0, 0, 0, 0, 0}
	return writeAll(conn, resp)
}

func writeSocksReplyAddr(conn net.Conn, rep byte, addr *net.UDPAddr) error {
	if addr == nil {
		return writeSocksReply(conn, rep)
	}
	resp := []byte{socksVersion, rep, 0x00}
	ip := addr.IP
	if ip == nil || ip.IsUnspecified() {
		ip = net.IPv4zero
	}
	if v4 := ip.To4(); v4 != nil {
		resp = append(resp, socksATYPIPv4)
		resp = append(resp, v4...)
	} else {
		resp = append(resp, socksATYPIPv6)
		resp = append(resp, ip.To16()...)
	}
	resp = binary.BigEndian.AppendUint16(resp, uint16(addr.Port))
	return writeAll(conn, resp)
}

func writeAll(conn net.Conn, data []byte) error {
	for len(data) > 0 {
		n, err := conn.Write(data)
		if err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

func remoteHost(addr net.Addr) string {
	host, _, err := net.SplitHostPort(addr.String())
	if err != nil {
		return addr.String()
	}
	return host
}

func parsePort(value string) (int, error) {
	port, err := strconv.Atoi(value)
	if err != nil {
		return 0, err
	}
	if port < 1 || port > 65535 {
		return 0, fmt.Errorf("invalid port %d", port)
	}
	return port, nil
}

func setTCPKeepAlive(conn net.Conn, interval time.Duration) {
	if interval <= 0 {
		return
	}
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		return
	}
	_ = tcp.SetKeepAlive(true)
	_ = tcp.SetKeepAlivePeriod(interval)
}
