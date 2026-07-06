package main

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

var ErrTunnelBackpressure = errors.New("tunnel outbound queue full")

type TunnelConn struct {
	ws           *websocket.Conn
	maxFrameSize int
	readTimeout  time.Duration
	writeTimeout time.Duration
	writeCh      chan []byte
	done         chan struct{}
	closeOnce    sync.Once
	errOnce      sync.Once
	handlerMu    sync.Mutex
	onWriteError func(error)
}

func NewTunnelConn(ws *websocket.Conn, maxFrameSize int, readTimeout, writeTimeout time.Duration, outboundQueueFrames ...int) *TunnelConn {
	if maxFrameSize <= 0 {
		maxFrameSize = 1 << 20
	}
	if readTimeout <= 0 {
		readTimeout = 60 * time.Second
	}
	if writeTimeout <= 0 {
		writeTimeout = 60 * time.Second
	}
	queueSize := 1024
	if len(outboundQueueFrames) > 0 && outboundQueueFrames[0] > 0 {
		queueSize = outboundQueueFrames[0]
	}
	ws.SetReadLimit(int64(maxFrameSize + frameHeaderSize))
	t := &TunnelConn{
		ws:           ws,
		maxFrameSize: maxFrameSize,
		readTimeout:  readTimeout,
		writeTimeout: writeTimeout,
		writeCh:      make(chan []byte, queueSize),
		done:         make(chan struct{}),
	}
	go t.writeLoop()
	return t
}

func (t *TunnelConn) SetWriteErrorHandler(fn func(error)) {
	t.handlerMu.Lock()
	t.onWriteError = fn
	t.handlerMu.Unlock()
}

func (t *TunnelConn) ReadFrame() (Frame, error) {
	if t.readTimeout > 0 {
		_ = t.ws.SetReadDeadline(time.Now().Add(t.readTimeout))
	}
	mt, data, err := t.ws.ReadMessage()
	if err != nil {
		return Frame{}, err
	}
	if mt != websocket.BinaryMessage {
		return Frame{}, errors.New("non-binary websocket message")
	}
	return DecodeFrame(data, t.maxFrameSize)
}

func (t *TunnelConn) WriteFrame(frame Frame) error {
	data, err := EncodeFrame(frame, t.maxFrameSize)
	if err != nil {
		return err
	}
	// Writes are queued to keep callers from blocking forever on a broken
	// WebSocket. The queue is intentionally bounded; overflow is a protocol-level
	// backpressure failure, not something to buffer in memory.
	select {
	case <-t.done:
		return fmt.Errorf("tunnel closed")
	case t.writeCh <- data:
		return nil
	default:
		return ErrTunnelBackpressure
	}
}

func (t *TunnelConn) WriteJSONFrame(frameType FrameType, streamID uint32, payload any) error {
	data, err := jsonPayload(payload)
	if err != nil {
		return err
	}
	return t.WriteFrame(Frame{Type: frameType, StreamID: streamID, Payload: data})
}

func (t *TunnelConn) Close() error {
	var err error
	t.closeOnce.Do(func() {
		if t.done != nil {
			close(t.done)
		}
		if t.ws != nil {
			err = t.ws.Close()
		}
	})
	return err
}

func (t *TunnelConn) writeLoop() {
	for {
		select {
		case <-t.done:
			return
		case data := <-t.writeCh:
			// Gorilla requires a single writer per connection. This goroutine is
			// that writer and applies the configured deadline before every frame.
			if t.writeTimeout > 0 {
				_ = t.ws.SetWriteDeadline(time.Now().Add(t.writeTimeout))
			}
			if err := t.ws.WriteMessage(websocket.BinaryMessage, data); err != nil {
				t.handleWriteError(err)
				return
			}
		}
	}
}

func (t *TunnelConn) handleWriteError(err error) {
	t.errOnce.Do(func() {
		_ = t.Close()
		t.handlerMu.Lock()
		fn := t.onWriteError
		t.handlerMu.Unlock()
		if fn != nil {
			fn(err)
		}
	})
}
