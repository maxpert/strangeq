package clusterwire

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// A Raft stream is one persistent, one-way connection per (sender, receiver,
// lane). It opens with one authenticated POST on the peer listener, which
// both sides sign (auth.go), and the socket is then taken over: the dialer
// writes a proof, a MAC over the acceptor's fresh nonce, and from then on
// data frames flow from the dialer to the acceptor and only ACK frames flow
// back. The receiver's messages to the sender travel on the receiver's own
// streams.
//
// The hello is sender, receiver, lane and a dial generation, 24 bytes. The
// generation orders one sender's dials on a lane: the acceptor replaces a
// lane's stream only with a newer one, so a handshake that arrives late does
// not end the stream that was dialed after it. The proof is what makes a
// handshake unrepeatable: the request alone can be recorded on loopback and
// replayed to an acceptor that restarted and forgot its nonce, and the
// replayer cannot sign a nonce it has never seen.
//
// Nothing after the handshake is authenticated per frame. On TLS the record
// layer protects every byte. Cleartext exists on numeric loopback only
// (validateAddress, on the listener and on every dial), where changing an
// established connection takes root or the broker's own user. The header
// checksum finds framing bugs; it is not integrity.
//
// Data frame, 32-byte header then payload:
//
//	u8 type (1) | u8 flags | u16 count | u32 payload bytes | u64 group |
//	u32 epoch | u64 seq | u32 CRC-32C of the 28 bytes before it
//
// The payload is count length-delimited raftpb.Message protobufs. Flag 1
// says one of them is a MsgApp with entries. seq counts
// the frames of a connection from 0. epoch is the number of NACKs the sender
// had read on this connection when it wrote the frame: see discard in
// acceptedStream.read.
//
// ACK frame, 40 bytes:
//
//	u8 type (2 ACK, 3 NACK) | u8 status bytes | u16 0 | u64 cursor |
//	u64 refused seq | 16 status bytes | u32 CRC-32C of the 36 bytes before it
//
// cursor is the number of frames the acceptor has consumed: handled, refused
// or discarded. status is the handler's pressure status as of the write, so
// it answers every frame below the cursor.
const (
	raftStreamPath    = "/strangeq/peer/v1/raft-stream"
	raftStreamUpgrade = "strangeq-raft-stream"
	headerStreamNonce = "X-Strangeq-Stream-Nonce"

	streamHelloBytes  = 24
	streamHeaderBytes = 32
	streamAckBytes    = 40
	streamProofBytes  = 32
	// MaxRaftStreamStatus bounds the status an ACK carries.
	MaxRaftStreamStatus = 16
	// RaftStreamLanes is the number of data lanes a peer has: a group's
	// messages travel on lane group % RaftStreamLanes.
	RaftStreamLanes = 8

	// streamFlagAppends marks a frame that carries a MsgApp with entries.
	streamFlagAppends byte = 1

	streamFrameData byte = 1
	streamFrameAck  byte = 2
	streamFrameNack byte = 3

	// streamSocketBytes is SO_SNDBUF on the dialer and SO_RCVBUF on the
	// acceptor: a 1 MiB batch leaves in one write without parking the writer
	// on a full 128 KiB default buffer.
	streamSocketBytes = 4 << 20
	// streamKeepBytes is the largest encode or payload buffer a connection
	// keeps between frames.
	streamKeepBytes = 2 << 20
)

var (
	streamCRC = crc32.MakeTable(crc32.Castagnoli)
	// ErrRaftStreamClosed is a RaftStreamHandler's answer that ends the
	// stream instead of refusing one frame.
	ErrRaftStreamClosed = errors.New("peer Raft stream closed")
	errStreamFrame      = errors.New("invalid peer Raft stream frame")
)

// RaftStreamCounters counts the work of the streams that share it. The
// sending side counts frames, payload bytes, writes on the socket and the
// ACKs and NACKs it read; the accepting side counts frames, payload bytes,
// reads on its connection and the ACKs and NACKs it wrote. Opens counts
// streams established.
type RaftStreamCounters struct {
	Frames, Bytes, IO, Acks, Nacks, Opens atomic.Uint64
}

// RaftStreamStats is one reading of RaftStreamCounters.
type RaftStreamStats struct {
	Frames, Bytes, IO, Acks, Nacks, Opens uint64
}

func (c *RaftStreamCounters) Snapshot() RaftStreamStats {
	return RaftStreamStats{Frames: c.Frames.Load(), Bytes: c.Bytes.Load(), IO: c.IO.Load(),
		Acks: c.Acks.Load(), Nacks: c.Nacks.Load(), Opens: c.Opens.Load()}
}

// RaftStreamAck is one ACK frame. Cursor frames are consumed; with Nack the
// frame NackSeq was refused. Status is empty when the peer sent none.
type RaftStreamAck struct {
	Cursor, NackSeq uint64
	Nack            bool
	status          [MaxRaftStreamStatus]byte
	statusBytes     int
}

func (a *RaftStreamAck) Status() []byte { return a.status[:a.statusBytes] }

func encodeStreamAck(dst *[streamAckBytes]byte, cursor, nackSeq uint64, nack bool, status []byte) {
	*dst = [streamAckBytes]byte{streamFrameAck, byte(len(status))} //nolint:gosec // callers cap status at MaxRaftStreamStatus
	if nack {
		dst[0] = streamFrameNack
	}
	binary.BigEndian.PutUint64(dst[4:12], cursor)
	binary.BigEndian.PutUint64(dst[12:20], nackSeq)
	copy(dst[20:36], status)
	binary.BigEndian.PutUint32(dst[36:40], crc32.Checksum(dst[:36], streamCRC))
}

func decodeStreamAck(src *[streamAckBytes]byte) (RaftStreamAck, error) {
	if binary.BigEndian.Uint32(src[36:40]) != crc32.Checksum(src[:36], streamCRC) ||
		(src[0] != streamFrameAck && src[0] != streamFrameNack) || src[1] > MaxRaftStreamStatus {
		return RaftStreamAck{}, errStreamFrame
	}
	ack := RaftStreamAck{Cursor: binary.BigEndian.Uint64(src[4:12]), NackSeq: binary.BigEndian.Uint64(src[12:20]),
		Nack: src[0] == streamFrameNack, statusBytes: int(src[1])}
	copy(ack.status[:], src[20:36])
	if ack.Nack && ack.NackSeq >= ack.Cursor {
		return RaftStreamAck{}, errStreamFrame
	}
	return ack, nil
}

type streamFrameHeader struct {
	appends    bool
	count      int
	length     int64
	group, seq uint64
	epoch      uint32
}

func decodeStreamHeader(src *[streamHeaderBytes]byte) (streamFrameHeader, error) {
	h := streamFrameHeader{
		appends: src[1] == streamFlagAppends,
		count:   int(binary.BigEndian.Uint16(src[2:4])), length: int64(binary.BigEndian.Uint32(src[4:8])),
		group: binary.BigEndian.Uint64(src[8:16]), epoch: binary.BigEndian.Uint32(src[16:20]),
		seq: binary.BigEndian.Uint64(src[20:28]),
	}
	if binary.BigEndian.Uint32(src[28:32]) != crc32.Checksum(src[:28], streamCRC) || src[0] != streamFrameData ||
		src[1] > streamFlagAppends || h.group == 0 || h.count < 1 || h.count > maxBatch || h.length < 5*int64(h.count) {
		return streamFrameHeader{}, errStreamFrame
	}
	return h, nil
}

// appendStreamFrame encodes one data frame after dst[:0] with the stock
// protobuf encoder. limit bounds the payload.
func appendStreamFrame(dst []byte, seq uint64, epoch uint32, group uint64, messages []*raftpb.Message, limit int64) ([]byte, error) {
	if group == 0 || len(messages) == 0 || len(messages) > maxBatch {
		return dst, errBatch
	}
	out := dst[:0]
	out = append(out, make([]byte, streamHeaderBytes)...)
	var flags byte
	for _, msg := range messages {
		if msg == nil {
			return dst, errBatch
		}
		if msg.GetType() == raftpb.MsgApp && len(msg.GetEntries()) != 0 {
			flags = streamFlagAppends
		}
		at := len(out)
		out = append(out, 0, 0, 0, 0)
		var err error
		if out, err = (proto.MarshalOptions{}).MarshalAppend(out, msg); err != nil {
			return dst, err
		}
		size := len(out) - at - 4
		if size == 0 {
			return dst, errBatch
		}
		if int64(len(out)-streamHeaderBytes) > limit {
			return dst, ErrTooLarge
		}
		binary.BigEndian.PutUint32(out[at:], uint32(size)) //nolint:gosec // size <= limit, MaxBodyBytes <= 1 GiB
	}
	out[0], out[1] = streamFrameData, flags
	binary.BigEndian.PutUint16(out[2:4], uint16(len(messages)))              //nolint:gosec // len(messages) <= maxBatch
	binary.BigEndian.PutUint32(out[4:8], uint32(len(out)-streamHeaderBytes)) //nolint:gosec // payload <= limit, MaxBodyBytes <= 1 GiB
	binary.BigEndian.PutUint64(out[8:16], group)
	binary.BigEndian.PutUint32(out[16:20], epoch)
	binary.BigEndian.PutUint64(out[20:28], seq)
	binary.BigEndian.PutUint32(out[28:32], crc32.Checksum(out[:28], streamCRC))
	return out, nil
}

func encodeStreamHello(sender, receiver uint64, lane uint8, generation uint32) []byte {
	hello := make([]byte, streamHelloBytes)
	binary.BigEndian.PutUint64(hello[0:8], sender)
	binary.BigEndian.PutUint64(hello[8:16], receiver)
	binary.BigEndian.PutUint32(hello[16:20], uint32(lane))
	binary.BigEndian.PutUint32(hello[20:24], generation)
	return hello
}

// streamGenerationNewer orders dial generations in serial-number arithmetic,
// so the 32 bits may wrap.
func streamGenerationNewer(generation, than uint32) bool {
	return int32(generation-than) > 0 //nolint:gosec // serial-number arithmetic wraps on purpose
}

// NextRaftStreamGeneration is the generation of a lane's next dial after
// previous (0 before the first). It follows the clock in milliseconds, so a
// restarted sender's dials are newer than the ones of its last life, and it
// never repeats within a life.
func NextRaftStreamGeneration(previous uint32) uint32 {
	generation := uint32(time.Now().UnixMilli()) //nolint:gosec // the 32-bit generation wraps on purpose
	if previous != 0 && !streamGenerationNewer(generation, previous) {
		generation = previous + 1
	}
	if generation == 0 {
		generation = 1
	}
	return generation
}

// streamProof is the dialer's MAC over the acceptor's nonce, under the
// handshake's own credentials.
func (a authenticator) streamProof(auth credentials, hello, nonce []byte) []byte {
	auth.digest = bodyPartsDigest(hello, nonce)
	return a.mac("stream-proof", raftStreamPath, auth)
}

// streamSocket is the dialer's TCP connection. It counts the writes that
// reach the socket and, while held, gathers them: crypto/tls writes one
// 16 KiB record per Write to its connection, and holding turns the records
// of one frame into one write.
type streamSocket struct {
	net.Conn
	counters *RaftStreamCounters
	mu       sync.Mutex
	held     bool
	pending  []byte
}

func (c *streamSocket) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.held {
		c.pending = append(c.pending, p...)
		return len(p), nil
	}
	c.counters.IO.Add(1)
	return c.Conn.Write(p)
}

func (c *streamSocket) hold() {
	c.mu.Lock()
	c.held = true
	c.mu.Unlock()
}

func (c *streamSocket) release() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.held = false
	if len(c.pending) == 0 {
		return nil
	}
	c.counters.IO.Add(1)
	_, err := c.Conn.Write(c.pending)
	if cap(c.pending) > streamKeepBytes {
		c.pending = nil
	}
	c.pending = c.pending[:0]
	return err
}

func setStreamSocketBuffers(conn net.Conn, send, receive bool) {
	if secured, ok := conn.(*tls.Conn); ok {
		conn = secured.NetConn()
	}
	if socket, ok := conn.(*streamSocket); ok {
		conn = socket.Conn
	}
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		return
	}
	// A kernel that caps socket buffers below this keeps its own size.
	if send {
		_ = tcp.SetWriteBuffer(streamSocketBytes)
	}
	if receive {
		_ = tcp.SetReadBuffer(streamSocketBytes)
	}
}

// RaftStream is the sending end of one stream. Send has one caller at a
// time; ReadAck has one caller at a time, which may be another goroutine.
type RaftStream struct {
	conn     net.Conn
	socket   *streamSocket
	secured  bool
	acks     *bufio.Reader
	limit    int64
	buffer   []byte
	counters *RaftStreamCounters
}

// OpenRaftStream dials address and opens lane's stream from node sender to
// node receiver. generation must be newer than that of the lane's last dial
// (NextRaftStreamGeneration). The peer proved the cluster token before it
// returns.
func (c *Client) OpenRaftStream(
	ctx context.Context, address string, sender, receiver uint64, lane uint8, generation uint32, counters *RaftStreamCounters,
) (*RaftStream, error) {
	candidates := c.protocolCandidates(address)
	for i, version := range candidates {
		hello := encodeStreamHello(sender, receiver, lane, generation)
		stream, err, retryAuth := c.openRaftStream(ctx, address, hello, version, i+1 < len(candidates), counters)
		if retryAuth {
			continue
		}
		if err == nil {
			c.rememberProtocol(address, version)
		}
		return stream, err
	}
	return nil, &HTTPStatusError{StatusCode: http.StatusUnauthorized}
}

//nolint:gocyclo // The dial, TLS, upgrade and proof steps share one connection that every failure must close.
func (c *Client) openRaftStream(
	ctx context.Context, address string, hello []byte, version uint8, canFallback bool, counters *RaftStreamCounters,
) (_ *RaftStream, err error, retryAuth bool) {
	cleartext := c.config.AllowInsecure && c.config.TLS == nil
	if err := validateAddress(address, false, cleartext); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnsent, err), false
	}
	connectTimeout := min(500*time.Millisecond, c.config.Timeout)
	dialCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	raw, err := (&net.Dialer{KeepAlive: 30 * time.Second}).DialContext(dialCtx, "tcp", address)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnsent, err), false
	}
	socket := &streamSocket{Conn: raw, counters: counters}
	setStreamSocketBuffers(socket, true, false)
	stream := &RaftStream{conn: socket, socket: socket, limit: c.config.MaxBodyBytes, counters: counters}
	defer func() {
		if err != nil || retryAuth {
			_ = stream.conn.Close()
		}
	}()
	stop := context.AfterFunc(ctx, func() { _ = raw.Close() })
	defer stop()
	scheme := schemeHTTP
	if !cleartext {
		scheme = schemeHTTPS
		config := c.config.TLS.Clone()
		// A hijacked stream needs HTTP/1.1: HTTP/2 has no connection to take.
		config.NextProtos = []string{"http/1.1"}
		// Full records from the first frame: the socket gathers them anyway.
		config.DynamicRecordSizingDisabled = true
		if config.ServerName == "" {
			config.ServerName, _, _ = net.SplitHostPort(address)
		}
		secured := tls.Client(socket, config)
		stream.conn, stream.secured = secured, true
		if err := secured.HandshakeContext(ctx); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrUnsent, err), false
		}
	}
	target := url.URL{Scheme: scheme, Host: address, Path: raftStreamPath}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), http.NoBody)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnsent, err), false
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", raftStreamUpgrade)
	auth, err := c.auth.signRequestPartsForVersion(req, nil, hello, version)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnsent, err), false
	}
	_ = stream.conn.SetDeadline(time.Now().Add(c.config.Timeout))
	var request []byte
	request = fmt.Appendf(request, "POST %s HTTP/1.1\r\nHost: %s\r\nContent-Length: %d\r\n", raftStreamPath, address, len(hello))
	for name, values := range req.Header {
		request = fmt.Appendf(request, "%s: %s\r\n", name, values[0])
	}
	request = append(append(request, "\r\n"...), hello...)
	if _, err := stream.conn.Write(request); err != nil {
		return nil, err, false
	}
	stream.acks = bufio.NewReaderSize(stream.conn, 4<<10)
	// A 101's body is http.NoBody; any other reads from the socket that the deferred
	// stream.conn.Close tears down. Closing it here would drain an error body first.
	response, err := http.ReadResponse(stream.acks, req) //nolint:bodyclose // released by the conn close
	if err != nil {
		return nil, err, false
	}
	if response.StatusCode != http.StatusSwitchingProtocols {
		if response.StatusCode == http.StatusUnauthorized && canFallback {
			return nil, nil, true
		}
		return nil, &HTTPStatusError{StatusCode: response.StatusCode}, false
	}
	var nonce [16]byte
	if !decodeHex(nonce[:], response.Header.Get(headerStreamNonce)) {
		return nil, errors.New("invalid peer response authentication"), false
	}
	// The peer signs our request nonce, our hello and its own nonce: a
	// listener without the token can't produce this, whatever it replays.
	if err := c.auth.verifyResponseDigest(response.Header, raftStreamPath, auth, bodyPartsDigest(hello, nonce[:])); err != nil {
		return nil, err, false
	}
	// The proof is the first thing on the stream. The acceptor registers the
	// stream, and ends the one it replaces, only once it has verified it.
	if _, err := stream.conn.Write(c.auth.streamProof(auth, hello, nonce[:])); err != nil {
		return nil, err, false
	}
	_ = stream.conn.SetDeadline(time.Time{})
	counters.Opens.Add(1)
	return stream, nil, false
}

// Send writes one frame with a single write to the socket and returns once
// the kernel took it or the deadline passed. ErrTooLarge and an encoding
// error mean nothing was written and the stream is intact; after any other
// error the stream is dead.
func (s *RaftStream) Send(seq uint64, epoch uint32, group uint64, messages []*raftpb.Message, deadline time.Time) error {
	frame, err := appendStreamFrame(s.buffer, seq, epoch, group, messages, s.limit)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrUnsent, err)
	}
	if s.buffer = frame; cap(frame) > streamKeepBytes {
		s.buffer = nil
	}
	if err := s.conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	if s.secured {
		s.socket.hold()
		_, err = s.conn.Write(frame)
		if flushErr := s.socket.release(); err == nil {
			err = flushErr
		}
	} else {
		_, err = s.conn.Write(frame)
	}
	if err != nil {
		return err
	}
	s.counters.Frames.Add(1)
	s.counters.Bytes.Add(uint64(len(frame) - streamHeaderBytes)) //nolint:gosec // a frame holds at least its header
	return nil
}

// ReadAck blocks until the peer's next ACK frame. An error means the stream
// is dead.
func (s *RaftStream) ReadAck() (RaftStreamAck, error) {
	var frame [streamAckBytes]byte
	if _, err := io.ReadFull(s.acks, frame[:]); err != nil {
		return RaftStreamAck{}, err
	}
	ack, err := decodeStreamAck(&frame)
	if err != nil {
		return RaftStreamAck{}, err
	}
	if ack.Nack {
		s.counters.Nacks.Add(1)
	} else {
		s.counters.Acks.Add(1)
	}
	return ack, nil
}

// Close ends the stream. It unblocks Send and ReadAck. It closes the socket
// itself: a TLS close first writes its alert, and a peer that stopped reading
// would hold that write, and the lane behind it, for seconds.
func (s *RaftStream) Close() { _ = s.socket.Close() }

func newStreamNonce() (nonce [16]byte, encoded string, err error) {
	_, err = rand.Read(nonce[:])
	return nonce, hex.EncodeToString(nonce[:]), err
}
