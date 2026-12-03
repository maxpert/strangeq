package mqtt

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

	wsOpContinuation byte = 0x0
	wsOpText         byte = 0x1
	wsOpBinary       byte = 0x2
	wsOpClose        byte = 0x8
	wsOpPing         byte = 0x9
	wsOpPong         byte = 0xA

	wsCloseNormal        uint16 = 1000
	wsCloseProtocolErr   uint16 = 1002
	wsCloseMessageTooBig uint16 = 1009

	wsPongWriteTimeout  = 5 * time.Second
	wsCloseWriteTimeout = 250 * time.Millisecond

	// DefaultMaxWSFrameSize is the default maximum WebSocket frame/message size.
	DefaultMaxWSFrameSize = DefaultMaxPacketSize
)

var (
	// ErrWSFrameTooLarge is returned when an inbound WebSocket frame or
	// fragmented message exceeds the configured max frame size.
	ErrWSFrameTooLarge = errors.New("mqtt: websocket frame exceeds max frame size")

	// ErrWSProtocol is returned when an inbound WebSocket frame violates RFC 6455.
	ErrWSProtocol = errors.New("mqtt: websocket protocol error")
)

// WebSocketOptions configures the MQTT-over-WebSockets HTTP upgrade handler.
type WebSocketOptions struct {
	// MaxFrameSize caps an inbound WebSocket frame or fragmented message in
	// bytes. Zero defaults to the MQTT server's MaxPacketSize.
	MaxFrameSize int
}

// WebSocketHandler returns an http.Handler that upgrades incoming HTTP
// connections to RFC 6455 WebSockets (negotiating "mqtt" or "mqttv3.1"
// subprotocols) and feeds the upgraded stream directly into (*Server).ServeConn.
func (s *Server) WebSocketHandler(opts ...WebSocketOptions) http.Handler {
	maxFrame := s.cfg.MaxPacketSize
	if len(opts) > 0 && opts[0].MaxFrameSize > 0 {
		maxFrame = opts[0].MaxFrameSize
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := UpgradeWebSocketWithLimit(w, r, maxFrame)
		if err != nil {
			return
		}
		s.ServeConn(conn)
	})
}

// UpgradeWebSocket performs an RFC 6455 server-side WebSocket handshake and
// returns a net.Conn that frames writes as unmasked binary frames and decodes
// masked client frames (handling fragmentation, Ping/Pong, Close, and
// DefaultMaxWSFrameSize enforcement).
func UpgradeWebSocket(w http.ResponseWriter, r *http.Request) (net.Conn, error) {
	return UpgradeWebSocketWithLimit(w, r, DefaultMaxWSFrameSize)
}

// UpgradeWebSocketWithLimit is like UpgradeWebSocket with an explicit maximum
// frame/message payload size in bytes.
func UpgradeWebSocketWithLimit(w http.ResponseWriter, r *http.Request, maxFrameSize int) (net.Conn, error) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return nil, errors.New("mqtt: websocket upgrade requires GET")
	}
	if !headerContainsToken(r.Header, "Connection", "upgrade") {
		http.Error(w, "missing Connection: Upgrade header", http.StatusBadRequest)
		return nil, errors.New("mqtt: missing Connection: Upgrade header")
	}
	if !headerContainsToken(r.Header, "Upgrade", "websocket") {
		http.Error(w, "missing Upgrade: websocket header", http.StatusBadRequest)
		return nil, errors.New("mqtt: missing Upgrade: websocket header")
	}
	if strings.TrimSpace(r.Header.Get("Sec-WebSocket-Version")) != "13" {
		w.Header().Set("Sec-WebSocket-Version", "13")
		http.Error(w, "unsupported Sec-WebSocket-Version", http.StatusUpgradeRequired)
		return nil, errors.New("mqtt: unsupported Sec-WebSocket-Version")
	}
	key := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key"))
	if key == "" {
		http.Error(w, "missing Sec-WebSocket-Key header", http.StatusBadRequest)
		return nil, errors.New("mqtt: missing Sec-WebSocket-Key")
	}
	decodedKey, err := base64.StdEncoding.DecodeString(key)
	if err != nil || len(decodedKey) != 16 {
		http.Error(w, "invalid Sec-WebSocket-Key header", http.StatusBadRequest)
		return nil, errors.New("mqtt: invalid Sec-WebSocket-Key")
	}

	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "websocket hijack unsupported", http.StatusInternalServerError)
		return nil, errors.New("mqtt: response writer does not implement http.Hijacker")
	}

	subproto := negotiateWSSubprotocol(r.Header.Values("Sec-WebSocket-Protocol"))
	accept := computeWSAccept(key)

	rawConn, bufrw, err := hj.Hijack()
	if err != nil {
		return nil, fmt.Errorf("mqtt: websocket hijack: %w", err)
	}

	// Clear any deadlines inherited from http.Server before writing 101.
	_ = rawConn.SetDeadline(time.Time{})

	var resp strings.Builder
	resp.Grow(192)
	resp.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	resp.WriteString("Upgrade: websocket\r\n")
	resp.WriteString("Connection: Upgrade\r\n")
	resp.WriteString("Sec-WebSocket-Accept: ")
	resp.WriteString(accept)
	resp.WriteString("\r\n")
	if subproto != "" {
		resp.WriteString("Sec-WebSocket-Protocol: ")
		resp.WriteString(subproto)
		resp.WriteString("\r\n")
	}
	resp.WriteString("\r\n")

	if _, err := bufrw.WriteString(resp.String()); err != nil {
		_ = rawConn.Close()
		return nil, fmt.Errorf("mqtt: write websocket handshake: %w", err)
	}
	if err := bufrw.Flush(); err != nil {
		_ = rawConn.Close()
		return nil, fmt.Errorf("mqtt: flush websocket handshake: %w", err)
	}

	return newWSConn(rawConn, bufrw.Reader, maxFrameSize), nil
}

func computeWSAccept(key string) string {
	h := sha1.New()
	_, _ = io.WriteString(h, key)
	_, _ = io.WriteString(h, wsGUID)
	var sum [sha1.Size]byte
	return base64.StdEncoding.EncodeToString(h.Sum(sum[:0]))
}

func headerContainsToken(h http.Header, name, target string) bool {
	for _, val := range h.Values(name) {
		for _, tok := range strings.Split(val, ",") {
			if strings.EqualFold(strings.TrimSpace(tok), target) {
				return true
			}
		}
	}
	return false
}

func negotiateWSSubprotocol(values []string) string {
	hasV31 := false
	for _, val := range values {
		for _, tok := range strings.Split(val, ",") {
			p := strings.TrimSpace(tok)
			if strings.EqualFold(p, "mqtt") {
				return "mqtt"
			}
			if strings.EqualFold(p, "mqttv3.1") {
				hasV31 = true
			}
		}
	}
	if hasV31 {
		return "mqttv3.1"
	}
	return ""
}

// wsConn wraps a hijacked net.Conn as a server-side RFC 6455 WebSocket stream.
// Read is single-goroutine owned (standard net.Conn contract); Write and Close
// are concurrency-safe via writeMu/closeOnce.
type wsConn struct {
	conn         net.Conn
	br           *bufio.Reader
	maxFrameSize int

	// Read state (single-reader owned).
	remPayload int64
	maskKey    [4]byte
	maskPos    int
	inFragment bool
	fragLen    uint64
	hdrBuf     [14]byte

	writeMu   sync.Mutex
	closeOnce sync.Once
	closed    atomic.Bool
}

func newWSConn(conn net.Conn, br *bufio.Reader, maxFrameSize int) *wsConn {
	if br == nil {
		br = bufio.NewReaderSize(conn, 4096)
	}
	if maxFrameSize <= 0 {
		maxFrameSize = DefaultMaxWSFrameSize
	}
	return &wsConn{
		conn:         conn,
		br:           br,
		maxFrameSize: maxFrameSize,
	}
}

func (c *wsConn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for c.remPayload == 0 {
		if err := c.nextDataFrame(); err != nil {
			return 0, err
		}
	}

	toRead := len(p)
	if int64(toRead) > c.remPayload {
		toRead = int(c.remPayload)
	}
	n, err := c.br.Read(p[:toRead])
	if n > 0 {
		unmaskBytes(p[:n], c.maskKey, &c.maskPos)
		c.remPayload -= int64(n)
	}
	return n, err
}

func (c *wsConn) nextDataFrame() error {
	for {
		if _, err := io.ReadFull(c.br, c.hdrBuf[:2]); err != nil {
			return err
		}
		b0 := c.hdrBuf[0]
		b1 := c.hdrBuf[1]

		fin := b0&0x80 != 0
		rsv := b0 & 0x70
		opcode := b0 & 0x0f
		masked := b1&0x80 != 0
		length := uint64(b1 & 0x7f)

		if rsv != 0 {
			c.sendClose(wsCloseProtocolErr)
			_ = c.conn.Close()
			return ErrWSProtocol
		}
		// RFC 6455 §5.1: client-to-server frames MUST be masked.
		if !masked {
			c.sendClose(wsCloseProtocolErr)
			_ = c.conn.Close()
			return ErrWSProtocol
		}

		switch length {
		case 126:
			if _, err := io.ReadFull(c.br, c.hdrBuf[2:4]); err != nil {
				return err
			}
			length = uint64(binary.BigEndian.Uint16(c.hdrBuf[2:4]))
		case 127:
			if _, err := io.ReadFull(c.br, c.hdrBuf[2:10]); err != nil {
				return err
			}
			length = binary.BigEndian.Uint64(c.hdrBuf[2:10])
			// RFC 6455 §5.2: most significant bit MUST be 0.
			if length&(1<<63) != 0 {
				c.sendClose(wsCloseProtocolErr)
				_ = c.conn.Close()
				return ErrWSProtocol
			}
		}

		if _, err := io.ReadFull(c.br, c.maskKey[:]); err != nil {
			return err
		}

		// Control frames (opcode >= 0x8): MUST NOT be fragmented and payload <= 125.
		if opcode >= 0x8 {
			if !fin || length > 125 {
				c.sendClose(wsCloseProtocolErr)
				_ = c.conn.Close()
				return ErrWSProtocol
			}
			var ctrl [125]byte
			payload := ctrl[:length]
			if length > 0 {
				if _, err := io.ReadFull(c.br, payload); err != nil {
					return err
				}
				pos := 0
				unmaskBytes(payload, c.maskKey, &pos)
			}
			switch opcode {
			case wsOpPing:
				if err := c.writeFrameWithDeadline(wsOpPong, payload, wsPongWriteTimeout); err != nil {
					return err
				}
			case wsOpPong:
				// Ignore unsolicited or solicited Pong frames.
			case wsOpClose:
				code := wsCloseNormal
				if len(payload) >= 2 {
					code = binary.BigEndian.Uint16(payload[:2])
				}
				c.sendClose(code)
				_ = c.conn.Close()
				return io.EOF
			default:
				c.sendClose(wsCloseProtocolErr)
				_ = c.conn.Close()
				return ErrWSProtocol
			}
			continue
		}

		// Data frames.
		if length > uint64(c.maxFrameSize) {
			c.sendClose(wsCloseMessageTooBig)
			_ = c.conn.Close()
			return ErrWSFrameTooLarge
		}

		switch opcode {
		case wsOpBinary:
			if c.inFragment {
				c.sendClose(wsCloseProtocolErr)
				_ = c.conn.Close()
				return ErrWSProtocol
			}
			c.fragLen = length
			c.inFragment = !fin
		case wsOpContinuation:
			if !c.inFragment {
				c.sendClose(wsCloseProtocolErr)
				_ = c.conn.Close()
				return ErrWSProtocol
			}
			c.fragLen += length
			if c.fragLen > uint64(c.maxFrameSize) {
				c.sendClose(wsCloseMessageTooBig)
				_ = c.conn.Close()
				return ErrWSFrameTooLarge
			}
			if fin {
				c.inFragment = false
				c.fragLen = 0
			}
		default:
			c.sendClose(wsCloseProtocolErr)
			_ = c.conn.Close()
			return ErrWSProtocol
		}

		if length == 0 {
			continue
		}
		c.remPayload = int64(length)
		c.maskPos = 0
		return nil
	}
}

func (c *wsConn) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if err := c.writeFrame(wsOpBinary, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (c *wsConn) writeFrame(opcode byte, payload []byte) error {
	return c.writeFrameWithDeadline(opcode, payload, 0)
}

func (c *wsConn) writeFrameWithDeadline(opcode byte, payload []byte, timeout time.Duration) error {
	var hdr [10]byte
	hdr[0] = 0x80 | (opcode & 0x0f) // FIN=1, RSV=0
	n := len(payload)
	var hdrLen int
	switch {
	case n < 126:
		hdr[1] = byte(n)
		hdrLen = 2
	case n <= 0xFFFF:
		hdr[1] = 126
		binary.BigEndian.PutUint16(hdr[2:4], uint16(n))
		hdrLen = 4
	default:
		hdr[1] = 127
		binary.BigEndian.PutUint64(hdr[2:10], uint64(n))
		hdrLen = 10
	}

	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() {
		return net.ErrClosed
	}
	if timeout > 0 {
		_ = c.conn.SetWriteDeadline(time.Now().Add(timeout))
		defer func() {
			if !c.closed.Load() {
				_ = c.conn.SetWriteDeadline(time.Time{})
			}
		}()
	}
	if n == 0 {
		_, err := c.conn.Write(hdr[:hdrLen])
		return err
	}
	// TCP uses writev, so the header and MQTT packet share a syscall without
	// copying the payload. Other connection types use net.Buffers' fallback.
	frame := net.Buffers{hdr[:hdrLen], payload}
	_, err := frame.WriteTo(c.conn)
	return err
}

func (c *wsConn) sendClose(code uint16) {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		// Immediately unblock any goroutine stuck inside c.conn.Write holding c.writeMu.
		_ = c.conn.SetWriteDeadline(time.Now())

		if !c.writeMu.TryLock() {
			return
		}
		defer c.writeMu.Unlock()

		var frame [4]byte
		frame[0] = 0x80 | wsOpClose
		frame[1] = 2
		binary.BigEndian.PutUint16(frame[2:4], code)

		_ = c.conn.SetWriteDeadline(time.Now().Add(wsCloseWriteTimeout))
		_, _ = c.conn.Write(frame[:])
	})
}

func (c *wsConn) Close() error {
	c.sendClose(wsCloseNormal)
	return c.conn.Close()
}

func (c *wsConn) LocalAddr() net.Addr                { return c.conn.LocalAddr() }
func (c *wsConn) RemoteAddr() net.Addr               { return c.conn.RemoteAddr() }
func (c *wsConn) SetDeadline(t time.Time) error      { return c.conn.SetDeadline(t) }
func (c *wsConn) SetReadDeadline(t time.Time) error  { return c.conn.SetReadDeadline(t) }
func (c *wsConn) SetWriteDeadline(t time.Time) error { return c.conn.SetWriteDeadline(t) }

// unmaskBytes XORs b with the masking key in place (RFC 6455 §5.3). *pos is
// the key phase (payload offset mod 4) of b[0]; it is advanced past b so a
// frame payload split across calls keeps its phase. The bulk runs 8 bytes at
// a time against the key rotated to the phase; 8 is a multiple of 4, so the
// phase is the same at every word and at the tail.
func unmaskBytes(b []byte, key [4]byte, pos *int) {
	p := *pos & 3
	i := 0
	if len(b) >= 8 {
		var k [8]byte
		for j := range k {
			k[j] = key[(p+j)&3]
		}
		kw := binary.LittleEndian.Uint64(k[:])
		for ; i+8 <= len(b); i += 8 {
			binary.LittleEndian.PutUint64(b[i:], binary.LittleEndian.Uint64(b[i:])^kw)
		}
	}
	for ; i < len(b); i++ {
		b[i] ^= key[(p+i)&3]
	}
	*pos = (p + len(b)) & 3
}
