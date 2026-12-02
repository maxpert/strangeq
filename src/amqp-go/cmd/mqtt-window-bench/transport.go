package main

import (
	"bufio"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	mrand "math/rand/v2"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/maxpert/amqp-go/mqtt"
)

const (
	wsOpContinuation  byte = 0x0
	wsOpBinary        byte = 0x2
	wsOpClose         byte = 0x8
	wsOpPing          byte = 0x9
	wsOpPong          byte = 0xA
	wsGUID                 = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	dialTimeout            = 8 * time.Second
	closeWriteTimeout      = 250 * time.Millisecond
)

var errWSProtocol = errors.New("websocket protocol error")

// client is one MQTT 5 connection over TCP or over a WebSocket. Batches are
// built with appendPacket and sent with one flush: on TCP the packets are
// concatenated, on WebSocket each packet is its own masked binary frame, as
// browser clients send them.
type client struct {
	conn           net.Conn // the TCP connection, or the *wsConn wrapping it
	ws             *wsConn  // nil on TCP
	reader         *bufio.Reader
	receiveMaximum uint16
}

func (c *client) appendPacket(wire []byte, p mqtt.Packet) ([]byte, error) {
	frame, err := mqtt.EncodePacket(p, protocol)
	if err != nil {
		return wire, err
	}
	if c.ws != nil {
		return appendWSFrame(wire, wsOpBinary, frame), nil
	}
	return append(wire, frame...), nil
}

func (c *client) flush(wire []byte) error {
	if c.ws != nil {
		return c.ws.writeRaw(wire)
	}
	return writeAll(c.conn, wire)
}

// writePacket sends one packet with one Write: on WebSocket, one frame.
func (c *client) writePacket(p mqtt.Packet) error {
	return mqtt.WritePacket(c.conn, p, protocol)
}

func (c *client) read() (mqtt.Packet, error) {
	return mqtt.ReadPacket(c.reader, protocol, maxPacketBytes)
}

func (c *client) Close() error { return c.conn.Close() }

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

// newClient wraps an established transport connection (TCP or *wsConn).
func newClient(conn net.Conn) *client {
	c := &client{conn: conn, receiveMaximum: ^uint16(0)}
	if ws, ok := conn.(*wsConn); ok {
		c.ws = ws
	}
	c.reader = bufio.NewReaderSize(conn, 64<<10)
	return c
}

func dialTransport(transport, endpoint, wsPath string) (net.Conn, error) {
	if transport == "ws" {
		return dialWebSocket(endpoint, wsPath)
	}
	return net.DialTimeout("tcp", endpoint, dialTimeout)
}

// dialClient connects and completes CONNECT/CONNACK with the given Session
// Expiry Interval (0 for publishers; >0 for subscribers so RabbitMQ gives the
// session a durable queue).
func dialClient(transport, endpoint, wsPath, id string, expiry uint32) (*client, error) {
	conn, err := dialTransport(transport, endpoint, wsPath)
	if err != nil {
		return nil, err
	}
	c := newClient(conn)
	if err := c.connect(id, expiry); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return c, nil
}

func (c *client) connect(id string, expiry uint32) error {
	if err := c.conn.SetDeadline(time.Now().Add(dialTimeout)); err != nil {
		return err
	}
	username, password := os.Getenv("MQTT_BENCH_USERNAME"), os.Getenv("MQTT_BENCH_PASSWORD")
	if err := c.writePacket(&mqtt.ConnectPacket{
		ProtocolName: "MQTT", ProtocolLevel: protocol, CleanStart: true,
		ClientID: id, KeepAlive: 60, Properties: mqtt.Properties{SessionExpiryInterval: &expiry},
		UsernameFlag: username != "" || password != "", Username: username,
		PasswordFlag: password != "", Password: []byte(password),
	}); err != nil {
		return err
	}
	reply, err := c.read()
	if err != nil {
		return err
	}
	ack, ok := reply.(*mqtt.ConnAckPacket)
	if !ok || ack.ReasonCode != mqtt.ReasonSuccess {
		return fmt.Errorf("CONNACK: %T reason %#x", reply, reasonCode(reply))
	}
	if ack.Properties.ReceiveMaximum != nil {
		c.receiveMaximum = *ack.Properties.ReceiveMaximum
	}
	return c.conn.SetDeadline(time.Time{})
}

func reasonCode(p mqtt.Packet) byte {
	switch p := p.(type) {
	case *mqtt.ConnAckPacket:
		return p.ReasonCode
	case *mqtt.PubAckPacket:
		return p.ReasonCode
	default:
		return 0xff
	}
}

// wsConn is a client-side RFC 6455 WebSocket carrying the "mqtt" subprotocol.
// Write sends one masked binary frame; Read returns the payload bytes of the
// server's unmasked data frames (fragments joined), answers Ping with Pong and
// Close with Close.
type wsConn struct {
	net.Conn
	br         *bufio.Reader
	wmu        sync.Mutex
	remaining  uint64 // unread payload bytes of the current data frame
	fragmented bool   // a data message is open and continuation frames follow
}

func wsAccept(key string) string {
	h := sha1.New()
	_, _ = io.WriteString(h, key+wsGUID)
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func dialWebSocket(endpoint, path string) (*wsConn, error) {
	conn, err := net.DialTimeout("tcp", endpoint, dialTimeout)
	if err != nil {
		return nil, err
	}
	ws, err := upgradeWebSocket(conn, endpoint, path)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return ws, nil
}

func upgradeWebSocket(conn net.Conn, host, path string) (*wsConn, error) {
	if err := conn.SetDeadline(time.Now().Add(dialTimeout)); err != nil {
		return nil, err
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	key := base64.StdEncoding.EncodeToString(nonce[:])
	request := "GET " + path + " HTTP/1.1\r\nHost: " + host +
		"\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: " + key +
		"\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: mqtt\r\n\r\n"
	if err := writeAll(conn, []byte(request)); err != nil {
		return nil, err
	}
	br := bufio.NewReaderSize(conn, 64<<10)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		return nil, fmt.Errorf("websocket upgrade: %w", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols ||
		!strings.EqualFold(resp.Header.Get("Upgrade"), "websocket") ||
		resp.Header.Get("Sec-WebSocket-Accept") != wsAccept(key) ||
		resp.Header.Get("Sec-WebSocket-Protocol") != "mqtt" {
		return nil, fmt.Errorf("websocket upgrade refused: %s accept=%q protocol=%q",
			resp.Status, resp.Header.Get("Sec-WebSocket-Accept"), resp.Header.Get("Sec-WebSocket-Protocol"))
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return nil, err
	}
	return &wsConn{Conn: conn, br: br}, nil
}

// appendWSFrame appends one final, masked client frame (RFC 6455 5.2-5.3).
func appendWSFrame(dst []byte, opcode byte, payload []byte) []byte {
	n := len(payload)
	dst = append(dst, 0x80|opcode)
	switch {
	case n < 126:
		dst = append(dst, 0x80|byte(n))
	case n <= 0xFFFF:
		dst = append(dst, 0x80|126, byte(n>>8), byte(n))
	default:
		dst = binary.BigEndian.AppendUint64(append(dst, 0x80|127), uint64(n))
	}
	var mask [4]byte
	binary.LittleEndian.PutUint32(mask[:], mrand.Uint32())
	dst = append(dst, mask[:]...)
	start := len(dst)
	dst = append(dst, payload...)
	maskBytes(dst[start:], mask)
	return dst
}

func maskBytes(b []byte, mask [4]byte) {
	key := uint64(binary.LittleEndian.Uint32(mask[:]))
	key |= key << 32
	i := 0
	for ; i+8 <= len(b); i += 8 {
		binary.LittleEndian.PutUint64(b[i:], binary.LittleEndian.Uint64(b[i:])^key)
	}
	for ; i < len(b); i++ {
		b[i] ^= mask[i&3]
	}
}

func (c *wsConn) writeRaw(wire []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	return writeAll(c.Conn, wire)
}

func (c *wsConn) Write(p []byte) (int, error) {
	if err := c.writeRaw(appendWSFrame(nil, wsOpBinary, p)); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (c *wsConn) Read(p []byte) (int, error) {
	for c.remaining == 0 {
		if err := c.nextDataFrame(); err != nil {
			return 0, err
		}
	}
	if uint64(len(p)) > c.remaining {
		p = p[:c.remaining]
	}
	n, err := c.br.Read(p)
	c.remaining -= uint64(n)
	return n, err
}

// nextDataFrame consumes control frames until a data frame header is read.
func (c *wsConn) nextDataFrame() error {
	for {
		var hdr [2]byte
		if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
			return err
		}
		fin, opcode := hdr[0]&0x80 != 0, hdr[0]&0x0f
		if hdr[0]&0x70 != 0 || hdr[1]&0x80 != 0 {
			return fmt.Errorf("%w: reserved bits or masked server frame", errWSProtocol)
		}
		length := uint64(hdr[1] & 0x7f)
		switch length {
		case 126:
			var ext [2]byte
			if _, err := io.ReadFull(c.br, ext[:]); err != nil {
				return err
			}
			length = uint64(binary.BigEndian.Uint16(ext[:]))
		case 127:
			var ext [8]byte
			if _, err := io.ReadFull(c.br, ext[:]); err != nil {
				return err
			}
			length = binary.BigEndian.Uint64(ext[:])
		}
		if opcode >= wsOpClose {
			if !fin || length > 125 {
				return fmt.Errorf("%w: fragmented or oversized control frame", errWSProtocol)
			}
			payload := make([]byte, length)
			if _, err := io.ReadFull(c.br, payload); err != nil {
				return err
			}
			switch opcode {
			case wsOpPing:
				if err := c.writeRaw(appendWSFrame(nil, wsOpPong, payload)); err != nil {
					return err
				}
			case wsOpPong:
			case wsOpClose:
				reply := payload
				if len(reply) > 2 {
					reply = reply[:2]
				}
				_ = c.Conn.SetWriteDeadline(time.Now().Add(closeWriteTimeout))
				_ = c.writeRaw(appendWSFrame(nil, wsOpClose, reply))
				return io.EOF
			default:
				return fmt.Errorf("%w: control opcode %#x", errWSProtocol, opcode)
			}
			continue
		}
		switch {
		case opcode == wsOpBinary && !c.fragmented, opcode == wsOpContinuation && c.fragmented:
		default:
			return fmt.Errorf("%w: data opcode %#x (fragmented=%v)", errWSProtocol, opcode, c.fragmented)
		}
		c.fragmented = !fin
		c.remaining = length
		if length > 0 {
			return nil
		}
	}
}

// Close sends a normal-closure Close frame, as a browser does, and closes TCP.
func (c *wsConn) Close() error {
	_ = c.Conn.SetWriteDeadline(time.Now().Add(closeWriteTimeout))
	_ = c.writeRaw(appendWSFrame(nil, wsOpClose, []byte{0x03, 0xE8}))
	return c.Conn.Close()
}
