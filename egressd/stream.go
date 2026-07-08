package main

import (
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const streamChunkSize = 32 * 1024

type openResult struct {
	ok      bool
	code    string
	message string
}

type ServerStream struct {
	ID      uint32
	server  *Server
	runner  *RunnerRecord
	Channel *RunnerDataChannel
	client  net.Conn

	openCh    chan openResult
	toClient  chan []byte
	done      chan struct{}
	closeOnce sync.Once

	bytesIn  atomic.Int64
	bytesOut atomic.Int64
	opened   atomic.Bool
}

func NewServerStream(server *Server, runner *RunnerRecord, client net.Conn, streamID uint32, channel ...*RunnerDataChannel) *ServerStream {
	bufferChunks := server.cfg.Limits.PerStreamBuffer / streamChunkSize
	if bufferChunks < 1 {
		bufferChunks = 1
	}
	var dataChannel *RunnerDataChannel
	if len(channel) > 0 {
		dataChannel = channel[0]
	}
	s := &ServerStream{
		ID:       streamID,
		server:   server,
		runner:   runner,
		Channel:  dataChannel,
		client:   client,
		openCh:   make(chan openResult, 1),
		toClient: make(chan []byte, bufferChunks),
		done:     make(chan struct{}),
	}
	go s.remoteWriter()
	return s
}

func (s *ServerStream) WaitOpen(timeout time.Duration) openResult {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case result := <-s.openCh:
		return result
	case <-timer.C:
		s.finishBeforeSocksReply("open_timeout", true)
		return openResult{ok: false, code: "timeout", message: "runner did not answer OPEN before timeout"}
	case <-s.done:
		return openResult{ok: false, code: "closed", message: "stream closed before OPEN completed"}
	}
}

func (s *ServerStream) OpenOK() {
	s.opened.Store(true)
	s.setOpenResult(openResult{ok: true})
}

func (s *ServerStream) OpenErr(code, message string) {
	if code == "" {
		code = "open_failed"
	}
	s.setOpenResult(openResult{ok: false, code: code, message: message})
	s.finishBeforeSocksReply("open_err", false)
}

func (s *ServerStream) setOpenResult(result openResult) {
	// Multiple failures may race during OPENING: runner disconnect, OPEN_ERR,
	// timeout, or local close. The first result wins; later reports only close
	// already-detached resources.
	select {
	case s.openCh <- result:
	default:
	}
}

func (s *ServerStream) EnqueueData(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	copied := make([]byte, len(data))
	copy(copied, data)
	select {
	case <-s.done:
		return fmt.Errorf("stream closed")
	case s.toClient <- copied:
		return nil
	default:
	}

	timeout := s.server.cfg.Limits.BackpressureTimeout.Duration
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-s.done:
		return fmt.Errorf("stream closed")
	case s.toClient <- copied:
		return nil
	case <-timer.C:
		s.Close("backpressure_overflow", true)
		return fmt.Errorf("stream backpressure overflow")
	}
}

func (s *ServerStream) remoteWriter() {
	for {
		select {
		case <-s.done:
			return
		case data := <-s.toClient:
			if len(data) == 0 {
				continue
			}
			if timeout := s.server.cfg.Limits.IdleStreamTimeout.Duration; timeout > 0 {
				_ = s.client.SetWriteDeadline(time.Now().Add(timeout))
			}
			n, err := s.client.Write(data)
			s.bytesOut.Add(int64(n))
			if err != nil {
				s.Close("client_write_error", true)
				return
			}
		}
	}
}

func (s *ServerStream) PumpClientToRunner() {
	buf := make([]byte, streamChunkSize)
	for {
		if timeout := s.server.cfg.Limits.IdleStreamTimeout.Duration; timeout > 0 {
			_ = s.client.SetReadDeadline(time.Now().Add(timeout))
		}
		n, err := s.client.Read(buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			s.bytesIn.Add(int64(n))
			if err := s.server.registry.SendDataFrame(s.runner, s.Channel, Frame{Type: FrameDATA, StreamID: s.ID, Payload: chunk}); err != nil {
				s.Close("runner_write_failed", false)
				return
			}
		}
		if err != nil {
			if err == io.EOF {
				s.Close("local_closed", true)
			} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
				s.Close("idle_timeout", true)
			} else {
				s.Close("client_read_error", true)
			}
			return
		}
	}
}

func (s *ServerStream) Close(reason string, sendClose bool) {
	s.closeOnce.Do(func() {
		// Close is the normal post-SOCKS-reply path: it owns the client socket and
		// can close it immediately after removing the stream from registry.
		close(s.done)
		s.server.registry.RemoveStream(s.runner, s.ID)
		if sendClose {
			_ = s.server.registry.SendDataJSONFrame(s.runner, s.Channel, FrameCLOSE, s.ID, ClosePayload{Type: "CLOSE", Reason: reason})
		}
		_ = s.client.Close()
		s.setOpenResult(openResult{ok: false, code: "closed", message: reason})
		s.server.log.Info("stream_close",
			"stream_id", s.ID,
			"runner_id", s.runner.ID,
			"bytes_in", s.bytesIn.Load(),
			"bytes_out", s.bytesOut.Load(),
			"reason", reason,
		)
	})
}

func (s *ServerStream) finishBeforeSocksReply(reason string, sendClose bool) {
	s.closeOnce.Do(func() {
		// During OPENING the SOCKS client still needs a failure reply. Detach the
		// stream but leave the socket open so handleSocksConn can write REP=0x01.
		close(s.done)
		s.server.registry.RemoveStream(s.runner, s.ID)
		if sendClose {
			_ = s.server.registry.SendDataJSONFrame(s.runner, s.Channel, FrameCLOSE, s.ID, ClosePayload{Type: "CLOSE", Reason: reason})
		}
		s.setOpenResult(openResult{ok: false, code: "closed", message: reason})
		s.server.log.Info("stream_close",
			"stream_id", s.ID,
			"runner_id", s.runner.ID,
			"bytes_in", s.bytesIn.Load(),
			"bytes_out", s.bytesOut.Load(),
			"reason", reason,
		)
	})
}
