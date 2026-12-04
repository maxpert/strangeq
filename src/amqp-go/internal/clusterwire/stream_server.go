package clusterwire

import (
	"bufio"
	"context"
	"crypto/hmac"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"go.etcd.io/raft/v3/raftpb"
)

const (
	// streamAckBytesDue and streamAckDelay are the ACK policy: the acceptor
	// writes an ACK once 1 MiB is consumed and unacknowledged, or 5 ms after
	// the first unacknowledged frame, or at once for a refusal. An ACK
	// releases the sender's budget and 4 MiB window, proves liveness against
	// a 1.5 s rule and carries the pressure status that peers refresh every
	// 250 ms: nothing that reads it needs it sooner than 5 ms, and each ACK
	// is a small write that wakes a parked reader on the other side. The
	// byte trigger is a quarter of the window, so the window never waits on
	// the timer.
	streamAckBytesDue = 1 << 20
	streamAckDelay    = 5 * time.Millisecond
	// streamAckWriteTimeout bounds an ACK write, so a sender that stopped
	// reading can't hold the acceptor.
	streamAckWriteTimeout = 1500 * time.Millisecond
	// streamReadIdle ends a stream with no frame for this long. The dialer
	// closes an idle stream after 30 s, so only an orphan reaches it.
	streamReadIdle = 45 * time.Second
	// streamDiscardGroups bounds the groups one stream may have in discard.
	streamDiscardGroups = 1024
	// raftStreams caps the streams a server holds. One stream lives per
	// (enrolled sender, lane), so only a very large membership reaches it.
	raftStreams = 4096
)

// A RaftStreamHandler receives the Raft frames of peer streams. Without one
// the server offers no streams.
type RaftStreamHandler interface {
	// RaftStreamOpen admits a stream at its handshake: receiver must be this
	// node and sender an enrolled peer.
	RaftStreamOpen(sender, receiver uint64) error
	// RaftStream is Handler.Raft for one frame of sender's stream. It must
	// not block. ErrRaftStreamClosed ends the stream; any other error
	// refuses the frame.
	RaftStream(ctx context.Context, sender, group uint64, messages []*raftpb.Message) error
}

// A raft stream room handler says whether a frame for group could be admitted
// now, before its payload is read. A false answer refuses the frame and its
// payload is skipped without being held or decoded.
type raftStreamRoomHandler interface {
	RaftStreamRoom(group uint64, bytes int64) bool
}

type raftStreamKey struct {
	sender uint64
	lane   uint8
}

type acceptedStream struct {
	server     *Server
	done       chan struct{}
	counters   *RaftStreamCounters
	conn       net.Conn
	generation uint32

	mu     sync.Mutex
	closed bool

	// ackMu orders ACK writes and guards the fields below. It is the
	// connection's write lock and nothing else takes it.
	ackMu         sync.Mutex
	cursor, acked uint64
	unacked       int64
	armed         bool
	timer         *time.Timer
	status        func() []byte
}

func (st *acceptedStream) close() {
	st.mu.Lock()
	st.closed = true
	st.mu.Unlock()
	_ = st.conn.Close()
}

func (st *acceptedStream) superseded() bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.closed
}

// RaftStreamStats reads the counters of the streams this server accepted on
// lane.
func (s *Server) RaftStreamStats(lane int) RaftStreamStats { return s.streamCounters[lane].Snapshot() }

// supersede registers st as the stream of key and returns the stream it
// replaces. ok is false once the server is closing, and for a stream whose
// dial is not newer than the registered one's: that handshake arrived late,
// after the sender had already dialed again.
func (s *Server) supersede(key raftStreamKey, st *acceptedStream) (previous *acceptedStream, ok bool) {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	if s.streamsClosed {
		return nil, false
	}
	if s.streams == nil {
		s.streams = make(map[raftStreamKey]*acceptedStream)
	}
	previous = s.streams[key]
	if previous != nil && !streamGenerationNewer(st.generation, previous.generation) {
		return nil, false
	}
	s.streams[key] = st
	return previous, true
}

func (s *Server) forget(key raftStreamKey, st *acceptedStream) {
	s.streamMu.Lock()
	if s.streams[key] == st {
		delete(s.streams, key)
	}
	s.streamMu.Unlock()
}

// closeStreams ends every stream and waits for their readers. net/http knows
// nothing of a hijacked connection, so Shutdown would leave them.
func (s *Server) closeStreams(ctx context.Context) error {
	s.streamMu.Lock()
	s.streamsClosed = true
	streams := make([]*acceptedStream, 0, len(s.streams))
	for _, st := range s.streams {
		streams = append(streams, st)
	}
	s.streamMu.Unlock()
	for _, st := range streams {
		st.close()
	}
	for _, st := range streams {
		select {
		case <-st.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// serveRaftStream answers a verified stream handshake and then reads the
// stream's frames until it ends. It holds its admission slot for life.
func (s *Server) serveRaftStream(w http.ResponseWriter, req *http.Request, auth credentials, hello []byte) {
	handler, ok := s.handler.(RaftStreamHandler)
	if !ok {
		http.NotFound(w, req)
		return
	}
	if len(hello) != streamHelloBytes || req.Header.Get("Upgrade") != raftStreamUpgrade {
		http.Error(w, "invalid Raft stream request", http.StatusBadRequest)
		return
	}
	sender, receiver := binary.BigEndian.Uint64(hello[0:8]), binary.BigEndian.Uint64(hello[8:16])
	lane, generation := binary.BigEndian.Uint32(hello[16:20]), binary.BigEndian.Uint32(hello[20:24])
	if lane >= RaftStreamLanes {
		http.Error(w, "invalid Raft stream request", http.StatusBadRequest)
		return
	}
	if err := handler.RaftStreamOpen(sender, receiver); err != nil {
		http.Error(w, "peer Raft stream refused", http.StatusForbidden)
		return
	}
	nonce, nonceHex, err := newStreamNonce()
	if err != nil {
		http.Error(w, "peer operation failed", http.StatusServiceUnavailable)
		return
	}
	conn, buffered, err := http.NewResponseController(w).Hijack()
	if err != nil {
		http.Error(w, "peer Raft stream unsupported", http.StatusHTTPVersionNotSupported)
		return
	}
	defer conn.Close()
	// net/http no longer knows the connection, so the server's end must close
	// it, also while the proof is awaited.
	stop := context.AfterFunc(s.ctx, func() { _ = conn.Close() })
	defer stop()
	// The dialer sends nothing until it verified the answer, so bytes
	// already read here are not a frame of this protocol.
	if buffered.Reader.Buffered() != 0 {
		return
	}
	// Whatever deadline net/http left on the connection is moot: every read
	// and every write below sets its own first.
	setStreamSocketBuffers(conn, false, true)
	if !s.answerRaftStream(conn, auth, hello, nonce, nonceHex) {
		return
	}
	key := raftStreamKey{sender: sender, lane: uint8(lane)}
	st := &acceptedStream{server: s, done: make(chan struct{}), counters: &s.streamCounters[lane], conn: conn, generation: generation}
	if status, ok := s.handler.(pressureHandler); ok {
		st.status = status.PressureStatus
	}
	previous, ok := s.supersede(key, st)
	if !ok {
		return
	}
	defer close(st.done)
	defer s.forget(key, st)
	if previous != nil {
		// A sender has one stream per lane. Its new one replaces the old, and
		// the old reader is gone before the new one reads its first frame, so
		// no frame of the old connection is handled after a frame of the new.
		previous.close()
		s.awaitReader(previous)
	}
	st.counters.Opens.Add(1)
	st.timer = time.AfterFunc(time.Hour, st.ackDue)
	st.timer.Stop()
	defer st.timer.Stop()
	st.read(handler, sender)
}

// answerRaftStream writes the 101 answer to a verified hello and reads the
// dialer's proof. It reports whether the proof is the one the token signs.
//
// The request proves the token but not that it is fresh: the replay cache
// that says so is lost with a restart. Only a dialer that holds the token
// now can sign the nonce of this answer, so nothing of the stream exists,
// and the lane's current stream stands, until the proof is in.
func (s *Server) answerRaftStream(conn net.Conn, auth credentials, hello []byte, nonce [16]byte, nonceHex string) bool {
	header := http.Header{}
	s.auth.signResponseDigest(header, raftStreamPath, auth, bodyPartsDigest(hello, nonce[:]))
	answer := "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: " + raftStreamUpgrade +
		"\r\n" + headerStreamNonce + ": " + nonceHex + "\r\n" + headerMAC + ": " + header.Get(headerMAC) + "\r\n\r\n"
	if conn.SetWriteDeadline(time.Now().Add(streamAckWriteTimeout)) != nil {
		return false
	}
	if _, err := io.WriteString(conn, answer); err != nil {
		return false
	}
	var proof [streamProofBytes]byte
	if conn.SetReadDeadline(time.Now().Add(streamAckWriteTimeout)) != nil {
		return false
	}
	_, err := io.ReadFull(conn, proof[:])
	return err == nil && hmac.Equal(proof[:], s.auth.streamProof(auth, hello, nonce[:]))
}

// awaitReader returns once the reader of a superseded stream has exited.
func (s *Server) awaitReader(previous *acceptedStream) {
	if s.awaitSuperseded != nil {
		s.awaitSuperseded(previous.done)
		return
	}
	<-previous.done
}

type countedReader struct {
	conn     net.Conn
	counters *RaftStreamCounters
}

func (r countedReader) Read(p []byte) (int, error) {
	r.counters.IO.Add(1)
	return r.conn.Read(p)
}

// read is the stream's one reader: frames reach the handler in the order
// the sender wrote them.
//
//nolint:gocyclo // Stream read loop: admission, refusal, skip and ack state advance together per frame.
func (st *acceptedStream) read(handler RaftStreamHandler, sender uint64) {
	s := st.server
	room, _ := s.handler.(raftStreamRoomHandler)
	reader := bufio.NewReaderSize(countedReader{st.conn, st.counters}, 64<<10)
	// A frame's epoch is the number of NACKs its sender had read when it
	// wrote the frame. discard holds, per refused group, the number of NACKs
	// written up to and including its refusal: a frame of the group with a
	// lower epoch was written before the sender learned of the refusal, and
	// handling it would put a later frame behind a lost one, so it is skipped.
	// Only appends are ordered that way. A frame without one (an append's
	// answer, a heartbeat, a vote, a leadership hand-over) stands alone: it is
	// handled whatever was refused before it, because Raft would hear of its
	// loss from nobody.
	discard := make(map[uint64]uint32)
	var nacks uint32
	var payload []byte
	var raw [streamHeaderBytes]byte
	for seq := uint64(0); ; seq++ {
		// A superseded stream stops here even with frames left in its buffer.
		if st.superseded() || st.conn.SetReadDeadline(time.Now().Add(s.streamIdle)) != nil {
			return
		}
		if _, err := io.ReadFull(reader, raw[:]); err != nil {
			return
		}
		frame, err := decodeStreamHeader(&raw)
		if err != nil || frame.seq != seq || frame.length > s.config.MaxBodyBytes {
			return
		}
		st.counters.Frames.Add(1)
		st.counters.Bytes.Add(uint64(frame.length)) //nolint:gosec // length is a decoded uint32
		if need, refused := discard[frame.group]; refused && frame.appends {
			if frame.epoch < need {
				if !skipStreamPayload(reader, frame.length) {
					return
				}
				st.consumed(frame.length, false, 0)
				continue
			}
			delete(discard, frame.group)
		}
		admitted := s.raftAdmission.reserve(frame.length)
		if admitted && room != nil && !room.RaftStreamRoom(frame.group, frame.length) {
			s.raftAdmission.release(frame.length)
			admitted = false
		}
		if !admitted {
			if !skipStreamPayload(reader, frame.length) {
				return
			}
			nacks++
			if !st.refuse(discard, frame, nacks) {
				return
			}
			st.consumed(frame.length, true, seq)
			continue
		}
		if int64(cap(payload)) < frame.length {
			payload = make([]byte, frame.length)
		}
		payload = payload[:frame.length]
		_, err = io.ReadFull(reader, payload)
		var messages []*raftpb.Message
		if err == nil {
			// The decoder copies what it keeps, so the next frame reuses payload.
			messages, err = decodeMessages(payload, frame.count)
		}
		if cap(payload) > streamKeepBytes {
			payload = nil
		}
		if err == nil && hasSnapshotMessage(messages) {
			err = errStreamFrame
		}
		if err == nil {
			err = handler.RaftStream(s.ctx, sender, frame.group, messages)
			if errors.Is(err, ErrRaftStreamClosed) {
				s.raftAdmission.release(frame.length)
				return
			}
			if err != nil {
				nacks++
				if !st.refuse(discard, frame, nacks) {
					s.raftAdmission.release(frame.length)
					return
				}
				st.consumed(frame.length, true, seq)
				err = nil
			} else {
				st.consumed(frame.length, false, 0)
			}
		}
		s.raftAdmission.release(frame.length)
		if err != nil {
			return
		}
	}
}

// refuse notes a refused frame. A refused append puts its group's later
// appends in discard until one says the sender read this NACK. It reports
// false for a sender that has more groups refused at once than a lane can
// carry, which ends the stream: the groups it names are not ours.
func (st *acceptedStream) refuse(discard map[uint64]uint32, frame streamFrameHeader, nacks uint32) bool {
	if !frame.appends {
		return true
	}
	if _, known := discard[frame.group]; !known && len(discard) == streamDiscardGroups {
		return false
	}
	discard[frame.group] = nacks
	return true
}

// skipStreamPayload reads a refused frame's payload through the reader's own
// buffer: nothing is allocated for it.
func skipStreamPayload(reader *bufio.Reader, length int64) bool {
	_, err := reader.Discard(int(length))
	return err == nil
}

// consumed moves the cursor past one frame and writes the ACK the policy
// asks for: at once for a refusal or a full megabyte, otherwise by timer.
func (st *acceptedStream) consumed(bytes int64, refused bool, seq uint64) {
	st.ackMu.Lock()
	defer st.ackMu.Unlock()
	st.cursor++
	st.unacked += bytes
	switch {
	case refused:
		st.writeAck(true, seq)
	case st.unacked >= streamAckBytesDue:
		st.writeAck(false, 0)
	case !st.armed:
		st.armed = true
		st.timer.Reset(st.server.ackDelay)
	}
}

func (st *acceptedStream) ackDue() {
	st.ackMu.Lock()
	defer st.ackMu.Unlock()
	st.armed = false
	if st.cursor != st.acked {
		st.writeAck(false, 0)
	}
}

// writeAck runs under ackMu. A failed or late write ends the stream: the
// reader's next read fails.
func (st *acceptedStream) writeAck(nack bool, seq uint64) {
	var status []byte
	if st.status != nil {
		// Read after the frames below the cursor were handed over, so the
		// sender may pair it with any of them.
		if status = st.status(); len(status) > MaxRaftStreamStatus {
			status = nil
		}
	}
	var frame [streamAckBytes]byte
	encodeStreamAck(&frame, st.cursor, seq, nack, status)
	st.acked, st.unacked = st.cursor, 0
	err := st.conn.SetWriteDeadline(time.Now().Add(streamAckWriteTimeout))
	if err == nil {
		_, err = st.conn.Write(frame[:])
	}
	if err != nil {
		_ = st.conn.Close()
		return
	}
	if nack {
		st.counters.Nacks.Add(1)
	} else {
		st.counters.Acks.Add(1)
	}
}
