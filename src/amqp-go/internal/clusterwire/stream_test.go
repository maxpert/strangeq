package clusterwire

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

type streamHandler struct {
	handlerFunc
	open   func(sender, receiver uint64) error
	frame  func(sender, group uint64, messages []*raftpb.Message) error
	room   func(group uint64, bytes int64) bool
	status func() []byte
}

func (h *streamHandler) RaftStreamOpen(sender, receiver uint64) error {
	if h.open != nil {
		return h.open(sender, receiver)
	}
	return nil
}

func (h *streamHandler) RaftStream(_ context.Context, sender, group uint64, messages []*raftpb.Message) error {
	return h.frame(sender, group, messages)
}

func (h *streamHandler) RaftStreamRoom(group uint64, size int64) bool {
	return h.room == nil || h.room(group, size)
}

func (h *streamHandler) PressureStatus() []byte {
	if h.status == nil {
		return nil
	}
	return h.status()
}

func streamConfig() Config {
	return Config{Listen: "127.0.0.1:0", ClusterID: testCluster, Token: token(3), AllowInsecure: true}
}

func streamTLSConfig(t testing.TB) Config {
	donor := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(donor.Close)
	roots := x509.NewCertPool()
	roots.AddCert(donor.Certificate())
	return Config{Listen: "127.0.0.1:0", ClusterID: testCluster, Token: token(3),
		TLS: &tls.Config{Certificates: donor.TLS.Certificates, RootCAs: roots}}
}

func startStreamPeer(t testing.TB, cfg *Config, handler Handler, adjust func(*Server)) (*Server, *Client, string) {
	t.Helper()
	server, err := NewServer(*cfg, handler)
	require.NoError(t, err)
	if adjust != nil {
		adjust(server)
	}
	require.NoError(t, server.Start())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Close(ctx)
	})
	client, err := NewClient(*cfg)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return server, client, server.Addr().String()
}

// openStream opens a stream from sender to receiver 2, the receiver every
// stream test serves.
func openStream(t testing.TB, client *Client, address string, sender uint64, lane uint8) (*RaftStream, *RaftStreamCounters) {
	t.Helper()
	counters := new(RaftStreamCounters)
	stream, err := client.OpenRaftStream(context.Background(), address, sender, 2, lane, nextGeneration(), counters)
	require.NoError(t, err)
	t.Cleanup(stream.Close)
	return stream, counters
}

func streamAppend(index uint64, size int) []*raftpb.Message {
	kind, to, from, term := raftpb.MsgApp, uint64(2), uint64(1), uint64(1)
	return []*raftpb.Message{{Type: &kind, To: &to, From: &from, Term: &term, Index: &index,
		Entries: []*raftpb.Entry{{Term: &term, Index: &index, Data: bytes.Repeat([]byte{byte(index)}, size)}}}}
}

func soon() time.Time { return time.Now().Add(10 * time.Second) }

var lastGeneration atomic.Uint32

// nextGeneration is a dial generation newer than every one handed out before.
func nextGeneration() uint32 { return lastGeneration.Add(1) }

// awaitCursor reads ACKs until the cursor reaches want and returns them.
func awaitCursor(t testing.TB, stream *RaftStream, want uint64) []RaftStreamAck {
	t.Helper()
	var acks []RaftStreamAck
	for {
		ack, err := stream.ReadAck()
		require.NoError(t, err)
		acks = append(acks, ack)
		if ack.Cursor >= want {
			require.Equal(t, want, ack.Cursor, "the peer acknowledged frames that were never sent")
			return acks
		}
	}
}

// Frames of mixed sizes reach the handler in send order and exactly once
// each, although the handler stalls at random; one write reaches the socket
// per frame and the ACKs are few: with the ACK timer held, only the byte
// trigger writes one, at most one per MiB consumed.
func TestRaftStreamDeliversEveryFrameOnceInOrder(t *testing.T) {
	t.Parallel()
	const frames = 3000
	var got []uint64
	var mu sync.Mutex
	random := mathrand.New(mathrand.NewPCG(1, 2))
	handler := &streamHandler{frame: func(sender, group uint64, messages []*raftpb.Message) error {
		mu.Lock()
		defer mu.Unlock()
		if sender != 1 || group != 7 || len(messages) != 1 {
			return ErrRaftStreamClosed
		}
		got = append(got, messages[0].GetIndex())
		if random.IntN(200) == 0 {
			time.Sleep(time.Millisecond)
		}
		return nil
	}}
	_, client, address := startStreamPeer(t, new(streamConfig()), handler, func(s *Server) { s.ackDelay = time.Hour })
	stream, counters := openStream(t, client, address, 1, 0)
	// The last frame is a MiB, so the byte trigger acknowledges everything.
	sizes := []int{0, 100, 4 << 10, 70 << 10, 300 << 10}
	size := func(i uint64) int {
		if i == frames-1 {
			return 1 << 20
		}
		return sizes[i%uint64(len(sizes))]
	}
	done := make(chan []RaftStreamAck, 1)
	go func() { done <- awaitCursor(t, stream, frames) }()
	for i := range uint64(frames) {
		require.NoError(t, stream.Send(i, 0, 7, streamAppend(i, size(i)), soon()))
	}
	acks := <-done
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, got, frames)
	for i, index := range got {
		require.Equal(t, uint64(i), index, "frame out of order")
	}
	stats := counters.Snapshot()
	payload := stats.Bytes
	require.Equal(t, uint64(frames), stats.Frames)
	require.Equal(t, uint64(frames+2), stats.IO, "one write per frame, plus the request and the proof of the handshake")
	// Each ACK follows at least a MiB consumed. An ACK per frame would be 3000.
	require.LessOrEqual(t, len(acks), int(payload>>20), "ACKs must be coalesced")
}

// A refused frame is a loss for its group only: the group's frames written
// before the sender read the NACK are skipped, another group's are handled,
// and the group resumes with the first frame that says the NACK was read.
func TestRaftStreamRefusalSkipsItsGroupUntilTheNackIsRead(t *testing.T) {
	t.Parallel()
	type seen struct{ group, index uint64 }
	var got []seen
	var mu sync.Mutex
	handler := &streamHandler{frame: func(_, group uint64, messages []*raftpb.Message) error {
		mu.Lock()
		defer mu.Unlock()
		if messages[0].GetIndex() == 1 {
			return errors.New("busy")
		}
		got = append(got, seen{group, messages[0].GetIndex()})
		return nil
	}}
	_, client, address := startStreamPeer(t, new(streamConfig()), handler, nil)
	stream, counters := openStream(t, client, address, 1, 0)
	send := func(seq uint64, epoch uint32, group, index uint64) {
		require.NoError(t, stream.Send(seq, epoch, group, streamAppend(index, 10), soon()))
	}
	send(0, 0, 7, 0)
	send(1, 0, 7, 1) // refused
	send(2, 0, 7, 2) // written before the NACK was read: skipped
	send(3, 0, 9, 3) // another group: handled
	send(4, 0, 7, 4) // skipped
	var nack RaftStreamAck
	for !nack.Nack {
		var err error
		nack, err = stream.ReadAck()
		require.NoError(t, err)
	}
	require.Equal(t, uint64(1), nack.NackSeq)
	send(5, 1, 7, 5) // says the NACK was read
	awaitCursor(t, stream, 6)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []seen{{7, 0}, {9, 3}, {7, 5}}, got)
	require.Equal(t, uint64(1), counters.Nacks.Load())
}

// Only appends are ordered behind a refusal. A frame without one, written
// before the sender read the NACK, is handled all the same: Raft hears of a
// lost answer, heartbeat or vote from nobody. An append of the same group
// and the same epoch next to it is still skipped, and a refused frame
// without an append puts nothing in discard.
func TestRaftStreamHandlesAFrameWithoutAnAppendBehindARefusal(t *testing.T) {
	t.Parallel()
	type seen struct {
		group, index uint64
		kind         raftpb.MessageType
	}
	var got []seen
	var mu sync.Mutex
	handler := &streamHandler{frame: func(_, group uint64, messages []*raftpb.Message) error {
		mu.Lock()
		defer mu.Unlock()
		if messages[0].GetIndex() == 1 {
			return errors.New("busy")
		}
		got = append(got, seen{group, messages[0].GetIndex(), messages[0].GetType()})
		return nil
	}}
	_, client, address := startStreamPeer(t, new(streamConfig()), handler, nil)
	stream, counters := openStream(t, client, address, 1, 0)
	plain := func(kind raftpb.MessageType, index uint64) []*raftpb.Message {
		to, from, term := uint64(2), uint64(1), uint64(1)
		return []*raftpb.Message{{Type: &kind, To: &to, From: &from, Term: &term, Index: &index}}
	}
	send := func(seq uint64, epoch uint32, messages []*raftpb.Message) {
		require.NoError(t, stream.Send(seq, epoch, 7, messages, soon()))
	}
	send(0, 0, streamAppend(1, 10))                // refused: the group's appends are skipped from here
	send(1, 0, plain(raftpb.MsgAppResp, 20))       // handled
	send(2, 0, streamAppend(3, 10))                // skipped
	send(3, 0, plain(raftpb.MsgHeartbeat, 21))     // handled
	send(4, 0, plain(raftpb.MsgVote, 22))          // handled
	send(5, 0, plain(raftpb.MsgTimeoutNow, 23))    // handled
	send(6, 0, plain(raftpb.MsgApp, 24))           // an empty append carries no entries: handled
	send(7, 0, plain(raftpb.MsgHeartbeatResp, 1))  // refused, and nothing is skipped for it
	send(8, 0, plain(raftpb.MsgHeartbeatResp, 25)) // handled
	send(9, 0, streamAppend(4, 10))                // still skipped: the first NACK is unread
	var nacks []uint64
	for len(nacks) < 2 {
		ack, err := stream.ReadAck()
		require.NoError(t, err)
		if ack.Nack {
			nacks = append(nacks, ack.NackSeq)
		}
	}
	require.Equal(t, []uint64{0, 7}, nacks, "every refusal is reported, with or without an append")
	send(10, 2, streamAppend(5, 10)) // says both NACKs were read
	awaitCursor(t, stream, 11)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []seen{
		{7, 20, raftpb.MsgAppResp}, {7, 21, raftpb.MsgHeartbeat}, {7, 22, raftpb.MsgVote}, {7, 23, raftpb.MsgTimeoutNow},
		{7, 24, raftpb.MsgApp}, {7, 25, raftpb.MsgHeartbeatResp}, {7, 5, raftpb.MsgApp},
	}, got)
	require.Equal(t, uint64(2), counters.Nacks.Load())
}

// A frame the room check refuses is never read into memory or decoded.
func TestRaftStreamRefusedPayloadIsNotAllocated(t *testing.T) {
	var handled atomic.Int64
	handler := &streamHandler{
		frame: func(uint64, uint64, []*raftpb.Message) error { handled.Add(1); return nil },
		room:  func(group uint64, _ int64) bool { return group != 7 },
	}
	_, client, address := startStreamPeer(t, new(streamConfig()), handler, nil)
	stream, counters := openStream(t, client, address, 1, 0)
	const frames, size = 64, 1 << 20
	message := streamAppend(1, size)
	require.NoError(t, stream.Send(0, 0, 9, streamAppend(0, 10), soon()))
	awaitCursor(t, stream, 1)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := range uint64(frames) {
		// Every frame claims its NACK was read, so each is refused afresh.
		require.NoError(t, stream.Send(1+i, uint32(i), 7, message, soon()))
	}
	awaitCursor(t, stream, 1+frames)
	runtime.ReadMemStats(&after)
	require.Equal(t, int64(1), handled.Load())
	require.Equal(t, uint64(frames), counters.Nacks.Load())
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(frames*size/4),
		"64 MiB of refused payload must not be allocated")
}

// A new stream of a (sender, lane) replaces the old one: its first frame
// waits until the old reader is out of its handler, and no frame of the old
// connection is handled after it, even when the old reader still holds
// buffered frames. Abandoned connections cost nothing.
func TestRaftStreamSupersedesTheOldConnection(t *testing.T) {
	t.Parallel()
	var got []uint64
	var mu sync.Mutex
	entered, release := make(chan struct{}, 16), make(chan struct{})
	handler := &streamHandler{frame: func(_, _ uint64, messages []*raftpb.Message) error {
		index := messages[0].GetIndex()
		if index == 100 {
			entered <- struct{}{}
			<-release
		}
		mu.Lock()
		got = append(got, index)
		mu.Unlock()
		return nil
	}}
	// The new stream reports when it waits for the reader it superseded.
	waiting := make(chan struct{}, 16)
	server, client, address := startStreamPeer(t, new(streamConfig()), handler, func(s *Server) {
		s.awaitSuperseded = func(done <-chan struct{}) {
			waiting <- struct{}{}
			<-done
		}
	})
	// Registered after the server's own cleanup, so it runs first: a failed
	// assertion must not leave Close waiting for the held handler.
	free := sync.OnceFunc(func() { close(release) })
	t.Cleanup(free)
	old, _ := openStream(t, client, address, 1, 3)
	for i := range uint64(4) {
		require.NoError(t, old.Send(i, 0, 7, streamAppend(100+i, 10), soon()))
	}
	<-entered // frame 100 is in the handler; 101..103 wait in the old reader's buffer
	fresh, _ := openStream(t, client, address, 1, 3)
	require.NoError(t, fresh.Send(0, 0, 7, streamAppend(200, 10), soon()))
	select {
	case <-waiting:
	case <-time.After(10 * time.Second):
		t.Fatal("the new stream did not wait for the reader it superseded")
	}
	mu.Lock()
	require.Empty(t, got, "a frame of the new stream was handled while the old reader was still in a frame")
	mu.Unlock()
	free()
	awaitCursor(t, fresh, 1)
	mu.Lock()
	require.Equal(t, []uint64{100, 200}, got, "a frame of the old connection was handled after one of the new stream")
	mu.Unlock()
	_, err := old.ReadAck()
	require.Error(t, err, "the old stream must be closed")

	// Five more streams whose dialer never closes: each replaces the last.
	base := runtime.NumGoroutine()
	for range 5 {
		stream, err := client.OpenRaftStream(context.Background(), address, 1, 2, 3, nextGeneration(), new(RaftStreamCounters))
		require.NoError(t, err)
		t.Cleanup(stream.Close)
	}
	server.streamMu.Lock()
	live := len(server.streams)
	server.streamMu.Unlock()
	require.Equal(t, 1, live, "abandoned connections must not hold a stream")
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= base+2 }, 10*time.Second, 10*time.Millisecond,
		"superseded readers must exit")
}

// An orphaned stream ends by the acceptor's own read-idle deadline.
func TestRaftStreamAcceptorClosesAnIdleOrphan(t *testing.T) {
	t.Parallel()
	handler := &streamHandler{frame: func(uint64, uint64, []*raftpb.Message) error { return nil }}
	server, client, address := startStreamPeer(t, new(streamConfig()), handler, func(s *Server) { s.streamIdle = 200 * time.Millisecond })
	stream, _ := openStream(t, client, address, 1, 0)
	closed := make(chan error, 1)
	go func() {
		_, err := stream.ReadAck()
		closed <- err
	}()
	select {
	case err := <-closed:
		require.Error(t, err, "the acceptor must close a stream that carries nothing")
	case <-time.After(10 * time.Second): // a hang guard; the 200 ms read deadline ends it
		require.FailNow(t, "the acceptor kept a stream that carried nothing")
	}
	server.streamMu.Lock()
	defer server.streamMu.Unlock()
	require.Empty(t, server.streams)
}

// The server's request timeouts and the dialer's handshake deadline end with
// the handshake. A stream that idles past all of them must still deliver and
// be acknowledged, on cleartext and on TLS, where the server also offers
// HTTP/2 and the dialer must not take it.
func TestRaftStreamOutlivesServerTimeouts(t *testing.T) {
	for name, cfg := range map[string]Config{"cleartext": streamConfig(), "tls": streamTLSConfig(t)} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg.Timeout = 150 * time.Millisecond
			var handled atomic.Int64
			handler := &streamHandler{frame: func(uint64, uint64, []*raftpb.Message) error { handled.Add(1); return nil }}
			_, client, address := startStreamPeer(t, &cfg, handler, nil)
			stream, _ := openStream(t, client, address, 1, 0)
			// Past the server's read (1x), write (2x) and handshake
			// deadlines, and the dialer's (1x), by five of the server's own
			// cfg.Timeout cuts of an idle connection.
			for range 5 {
				outlast(t, address)
			}
			require.NoError(t, stream.Send(0, 0, 7, streamAppend(1, 10), soon()))
			awaitCursor(t, stream, 1)
			require.Equal(t, int64(1), handled.Load())
		})
	}
}

// On TLS a frame still reaches the socket in one write: crypto/tls would
// otherwise issue one write per 16 KiB record.
func TestRaftStreamTLSWritesOncePerFrame(t *testing.T) {
	t.Parallel()
	var bytesSeen atomic.Int64
	handler := &streamHandler{frame: func(_, _ uint64, messages []*raftpb.Message) error {
		bytesSeen.Add(int64(len(messages[0].GetEntries()[0].GetData())))
		return nil
	}}
	_, client, address := startStreamPeer(t, new(streamTLSConfig(t)), handler, nil)
	stream, counters := openStream(t, client, address, 1, 0)
	require.True(t, stream.secured)
	start := counters.IO.Load()
	const frames, size = 16, 1 << 20
	for i := range uint64(frames) {
		require.NoError(t, stream.Send(i, 0, 7, streamAppend(i, size), soon()))
	}
	awaitCursor(t, stream, frames)
	require.Equal(t, int64(frames*size), bytesSeen.Load())
	require.LessOrEqual(t, counters.IO.Load()-start, uint64(2*frames), "socket writes per TLS frame")
}

func TestRaftStreamHandshakeRefusals(t *testing.T) {
	t.Parallel()
	var handled atomic.Int64
	handler := &streamHandler{
		open: func(sender, receiver uint64) error {
			if receiver != 2 || sender != 1 {
				return errors.New("not for this node")
			}
			return nil
		},
		frame: func(uint64, uint64, []*raftpb.Message) error { handled.Add(1); return nil },
	}
	cfg := streamConfig()
	_, client, address := startStreamPeer(t, &cfg, handler, nil)
	open := func(c *Client, target string, sender, receiver uint64, lane uint8) error {
		stream, err := c.OpenRaftStream(context.Background(), target, sender, receiver, lane, nextGeneration(), new(RaftStreamCounters))
		if err == nil {
			stream.Close()
		}
		return err
	}
	status := func(err error) int {
		var failed *HTTPStatusError
		if errors.As(err, &failed) {
			return failed.StatusCode
		}
		return 0
	}
	require.NoError(t, open(client, address, 1, 2, 0))
	require.Equal(t, http.StatusForbidden, status(open(client, address, 1, 3, 0)), "wrong receiver")
	require.Equal(t, http.StatusForbidden, status(open(client, address, 4, 2, 0)), "sender not enrolled")
	require.Equal(t, http.StatusBadRequest, status(open(client, address, 1, 2, RaftStreamLanes)), "lane out of range")
	require.ErrorIs(t, open(client, "192.0.2.1:1", 1, 2, 0), ErrUnsent, "cleartext beyond loopback")

	wrong := cfg
	wrong.Token = token(4)
	stranger, err := NewClient(wrong)
	require.NoError(t, err)
	defer stranger.Close()
	require.Equal(t, http.StatusUnauthorized, status(open(stranger, address, 1, 2, 0)), "wrong token")

	// A listener without the token answers 101: the dialer must not take it.
	squatter, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer squatter.Close()
	go func() {
		for {
			conn, err := squatter.Accept()
			if err != nil {
				return
			}
			_, _ = conn.Read(make([]byte, 4096))
			_, _ = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: "+raftStreamUpgrade+
				"\r\n"+headerStreamNonce+": 00000000000000000000000000000000\r\n"+headerMAC+": "+
				"0000000000000000000000000000000000000000000000000000000000000000\r\n\r\n")
			conn.Close()
		}
	}()
	require.ErrorContains(t, open(client, squatter.Addr().String(), 1, 2, 0), "authentication")

	// A recorded handshake replayed, and a frame sent before the answer.
	relayTo := func(extra []byte) (string, chan []byte) {
		relay, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { relay.Close() })
		recorded := make(chan []byte, 1)
		go func() {
			conn, err := relay.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
			request := make([]byte, 4096)
			n, _ := conn.Read(request)
			recorded <- request[:n]
			upstream, err := net.Dial("tcp", address)
			if err != nil {
				return
			}
			defer upstream.Close()
			_, _ = upstream.Write(append(bytes.Clone(request[:n]), extra...))
			_, _ = io.Copy(conn, upstream)
		}()
		return relay.Addr().String(), recorded
	}
	through, recorded := relayTo(nil)
	stream, err := client.OpenRaftStream(context.Background(), through, 1, 2, 5, nextGeneration(), new(RaftStreamCounters))
	require.NoError(t, err)
	stream.Close()
	replay, err := net.Dial("tcp", address)
	require.NoError(t, err)
	defer replay.Close()
	_, err = replay.Write(<-recorded)
	require.NoError(t, err)
	answer := make([]byte, 12)
	_, err = io.ReadFull(replay, answer)
	require.NoError(t, err)
	require.Equal(t, "HTTP/1.1 401", string(answer), "a replayed handshake")

	before := handled.Load()
	frame, err := appendStreamFrame(nil, 0, 0, 7, streamAppend(1, 10), 1<<20)
	require.NoError(t, err)
	through, _ = relayTo(frame)
	require.Error(t, open(client, through, 1, 2, 6), "a frame sent with the handshake must end the connection")
	require.Equal(t, before, handled.Load(), "bytes sent before the answer must never be handled")
}

// The handler ends a stream whose sender left or lied about its identity,
// and no later frame of it is handled.
func TestRaftStreamClosesOnIdentityRefusal(t *testing.T) {
	t.Parallel()
	var handled atomic.Int64
	handler := &streamHandler{frame: func(sender, _ uint64, messages []*raftpb.Message) error {
		if messages[0].GetFrom() != sender || messages[0].GetIndex() == 5 {
			return ErrRaftStreamClosed
		}
		handled.Add(1)
		return nil
	}}
	_, client, address := startStreamPeer(t, new(streamConfig()), handler, nil)
	for _, sender := range []uint64{1, 9} { // 9: From (1) is not the handshake sender
		stream, _ := openStream(t, client, address, sender, 0)
		before := handled.Load()
		require.NoError(t, stream.Send(0, 0, 7, streamAppend(5, 10), soon()))
		_ = stream.Send(1, 0, 7, streamAppend(6, 10), soon())
		var err error
		for err == nil {
			_, err = stream.ReadAck()
		}
		require.Equal(t, before, handled.Load())
	}
}

// The status of an ACK was read after every frame below its cursor was
// handed over, so the sender may pair it with the newest of them.
func TestRaftStreamAckStatusIsNotOlderThanItsCursor(t *testing.T) {
	t.Parallel()
	var handled atomic.Uint64
	handler := &streamHandler{
		frame:  func(uint64, uint64, []*raftpb.Message) error { handled.Add(1); return nil },
		status: func() []byte { return binary.BigEndian.AppendUint64(nil, handled.Load()) },
	}
	_, client, address := startStreamPeer(t, new(streamConfig()), handler, nil)
	stream, _ := openStream(t, client, address, 1, 0)
	const frames = 400
	go func() {
		for i := range uint64(frames) {
			if stream.Send(i, 0, 7, streamAppend(i, 40<<10), soon()) != nil {
				return
			}
		}
	}()
	for _, ack := range awaitCursor(t, stream, frames) {
		require.Len(t, ack.Status(), 8)
		require.GreaterOrEqual(t, binary.BigEndian.Uint64(ack.Status()), ack.Cursor)
	}
}

// Close refuses the port first, then ends live and abandoned streams inside
// its deadline.
func TestServerCloseEndsRaftStreams(t *testing.T) {
	t.Parallel()
	handler := &streamHandler{frame: func(uint64, uint64, []*raftpb.Message) error { return nil }}
	server, client, address := startStreamPeer(t, new(streamConfig()), handler, nil)
	live, _ := openStream(t, client, address, 1, 0)
	openStream(t, client, address, 1, 1) // never used
	require.NoError(t, live.Send(0, 0, 7, streamAppend(1, 10), soon()))
	awaitCursor(t, live, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, server.Close(ctx))
	// Close itself ended them: left alone, a stream would last until its
	// 45 s idle deadline, long after Close returned.
	server.streamMu.Lock()
	left := len(server.streams)
	server.streamMu.Unlock()
	require.Zero(t, left, "Close returned with a stream reader still running")
	_, err := live.ReadAck()
	require.Error(t, err)
	_, err = net.DialTimeout("tcp", address, 10*time.Second)
	require.Error(t, err, "the port must refuse")
	_, err = client.OpenRaftStream(context.Background(), address, 1, 2, 0, nextGeneration(), new(RaftStreamCounters))
	require.Error(t, err)
}

// Every Raft message but a snapshot has one way in: the stream.
func TestRaftRequestPathCarriesSnapshotsOnly(t *testing.T) {
	t.Parallel()
	var handled atomic.Int64
	handler := &streamHandler{handlerFunc: handlerFunc{raft: func(context.Context, uint64, []*raftpb.Message) error {
		handled.Add(1)
		return nil
	}}}
	_, client, address := startStreamPeer(t, new(streamConfig()), handler, nil)
	var failed *HTTPStatusError
	require.ErrorAs(t, client.Raft(context.Background(), address, 7, streamAppend(1, 10)), &failed)
	require.Equal(t, http.StatusBadRequest, failed.StatusCode)
	snapshot := streamAppend(1, 0)
	kind := raftpb.MsgSnap
	snapshot[0].Type, snapshot[0].Entries = &kind, nil
	require.NoError(t, client.Raft(context.Background(), address, 7, snapshot))
	require.Equal(t, int64(1), handled.Load())
}

// Streams begin a new protocol generation: no configuration spans the old
// one, and a binary of the old generation told to use a new number still
// fails authentication.
func TestRaftStreamVersionFence(t *testing.T) {
	t.Parallel()
	const lastRequestVersion = 181
	require.Error(t, ValidateRaftProtocolBounds(lastRequestVersion, 0, 0), "an old version")
	require.Error(t, ValidateRaftProtocolBounds(ProtocolVersionBase, lastRequestVersion, ProtocolVersionBase),
		"an interval that spans both generations")
	require.NoError(t, ValidateRaftProtocolBounds(ProtocolVersionBase, 0, ProtocolVersionSmallCompressedBodies))

	cfg := streamConfig()
	cfg.ProtocolVersion = ProtocolVersionBase
	handler := &streamHandler{frame: func(uint64, uint64, []*raftpb.Message) error { return nil }}
	_, _, address := startStreamPeer(t, &cfg, handler, nil)
	old, err := NewClient(cfg)
	require.NoError(t, err)
	defer old.Close()
	secret, err := base64.RawURLEncoding.DecodeString(cfg.Token)
	require.NoError(t, err)
	scope := hmac.New(sha256.New, secret)
	_, _ = scope.Write([]byte("StrangeQ peer protocol io8d"))
	_, _ = scope.Write([]byte{ProtocolVersionBase})
	old.auth.keys[0] = scope.Sum(nil)
	var failed *HTTPStatusError
	_, err = old.OpenRaftStream(context.Background(), address, 1, 2, 0, nextGeneration(), new(RaftStreamCounters))
	require.ErrorAs(t, err, &failed)
	require.Equal(t, http.StatusUnauthorized, failed.StatusCode)
	_, err = old.Status(context.Background(), address)
	require.ErrorAs(t, err, &failed, "the old generation must fail on every path, not only the stream")
	require.Equal(t, http.StatusUnauthorized, failed.StatusCode)
}

func FuzzRaftStreamFrames(f *testing.F) {
	frame, _ := appendStreamFrame(nil, 3, 1, 7, streamAppend(9, 100), 1<<20)
	f.Add(frame)
	f.Add(frame[:streamHeaderBytes])
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < streamHeaderBytes {
			return
		}
		header, err := decodeStreamHeader((*[streamHeaderBytes]byte)(data))
		if err != nil || header.length != int64(len(data)-streamHeaderBytes) {
			return
		}
		messages, err := decodeMessages(data[streamHeaderBytes:], header.count)
		if err != nil {
			return
		}
		again, err := appendStreamFrame(nil, header.seq, header.epoch, header.group, messages, 1<<30)
		require.NoError(t, err)
		back, err := decodeMessages(again[streamHeaderBytes:], header.count)
		require.NoError(t, err)
		require.Len(t, back, len(messages))
	})
}

// BenchmarkRaftStreamLink sends 64 KiB appends in batches of 16 over one
// stream. It reports the socket writes per frame and ACKs per frame, the
// claims the transport is built on.
func BenchmarkRaftStreamLink(b *testing.B) {
	for name, cfg := range map[string]Config{"cleartext": streamConfig(), "tls": streamTLSConfig(b)} {
		b.Run(name, func(b *testing.B) {
			handler := &streamHandler{frame: func(uint64, uint64, []*raftpb.Message) error { return nil }}
			_, client, address := startStreamPeer(b, &cfg, handler, nil)
			stream, counters := openStream(b, client, address, 1, 0)
			batch := make([]*raftpb.Message, 16)
			for i := range batch {
				batch[i] = streamAppend(uint64(i), 64<<10)[0]
			}
			start := counters.Snapshot()
			done := make(chan struct{})
			go func() {
				defer close(done)
				awaitCursor(b, stream, uint64(b.N))
			}()
			b.SetBytes(16 * 64 << 10)
			b.ResetTimer()
			for i := range b.N {
				if err := stream.Send(uint64(i), 0, 7, batch, soon()); err != nil {
					b.Fatal(err)
				}
			}
			<-done
			b.StopTimer()
			end := counters.Snapshot()
			b.ReportMetric(float64(end.IO-start.IO)/float64(b.N), "writes/frame")
			b.ReportMetric(float64(end.Acks-start.Acks)/float64(b.N), "acks/frame")
		})
	}
}

// A handshake recorded on loopback and replayed to an acceptor that
// restarted, and so forgot the request's nonce, opens nothing: the replayer
// cannot sign the acceptor's fresh nonce, so no frame it sends is handled,
// with the proof it recorded or with none.
func TestRaftStreamReplayedHandshakeOpensNothing(t *testing.T) {
	t.Parallel()
	cfg := streamConfig()
	quiet := &streamHandler{frame: func(uint64, uint64, []*raftpb.Message) error { return nil }}
	_, client, address := startStreamPeer(t, &cfg, quiet, nil)

	// Record what the dialer writes: its request, then its proof.
	tap, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer tap.Close()
	var mu sync.Mutex
	var recorded []byte
	go func() {
		in, err := tap.Accept()
		if err != nil {
			return
		}
		defer in.Close()
		out, err := net.Dial("tcp", address)
		if err != nil {
			return
		}
		defer out.Close()
		go func() { _, _ = io.Copy(in, out) }()
		chunk := make([]byte, 4096)
		for {
			n, err := in.Read(chunk)
			mu.Lock()
			recorded = append(recorded, chunk[:n]...)
			mu.Unlock()
			if _, werr := out.Write(chunk[:n]); err != nil || werr != nil {
				return
			}
		}
	}()
	stream, err := client.OpenRaftStream(context.Background(), tap.Addr().String(), 1, 2, 0, nextGeneration(), new(RaftStreamCounters))
	require.NoError(t, err)
	var request, proof []byte
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		end := bytes.Index(recorded, []byte("\r\n\r\n")) + 4 + streamHelloBytes
		if end < 4+streamHelloBytes || len(recorded) < end+streamProofBytes {
			return false
		}
		request, proof = bytes.Clone(recorded[:end]), bytes.Clone(recorded[end:end+streamProofBytes])
		return true
	}, 10*time.Second, time.Millisecond)
	stream.Close()

	frame, err := appendStreamFrame(nil, 0, 0, 7, streamAppend(1, 10), 1<<20)
	require.NoError(t, err)
	for name, opening := range map[string][]byte{"no proof": nil, "the recorded proof": proof} {
		var handled atomic.Int64
		restarted, _, target := startStreamPeer(t, &cfg, &streamHandler{
			frame: func(uint64, uint64, []*raftpb.Message) error { handled.Add(1); return nil }}, nil)
		conn, err := net.Dial("tcp", target)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		require.NoError(t, conn.SetDeadline(soon()))
		_, err = conn.Write(request)
		require.NoError(t, err)
		answer := bufio.NewReader(conn)
		response, err := http.ReadResponse(answer, nil)
		require.NoError(t, err)
		require.Equal(t, http.StatusSwitchingProtocols, response.StatusCode, "the restarted acceptor no longer knows the request's nonce")
		require.NoError(t, response.Body.Close()) // a 101 has no body; the stream follows on conn
		_, err = conn.Write(append(bytes.Clone(opening), frame...))
		require.NoError(t, err)
		_, err = answer.ReadByte()
		var timeout net.Error
		require.Error(t, err, "%s: the acceptor answered a stream whose dialer proved nothing", name)
		require.False(t, errors.As(err, &timeout) && timeout.Timeout(), "%s: the acceptor must close the stream, not keep it: %v", name, err)
		require.Zero(t, handled.Load(), "%s: a frame of a replayed handshake was handled", name)
		restarted.streamMu.Lock()
		live := len(restarted.streams)
		restarted.streamMu.Unlock()
		require.Zero(t, live, "%s: a replayed handshake registered a stream", name)
	}
}

// A handshake that arrives after the sender has dialed again does not end
// the newer stream: the acceptor keeps the stream of the newest dial.
func TestRaftStreamLateHandshakeDoesNotSupersede(t *testing.T) {
	t.Parallel()
	var handled atomic.Int64
	server, client, address := startStreamPeer(t, new(streamConfig()), &streamHandler{
		frame: func(uint64, uint64, []*raftpb.Message) error { handled.Add(1); return nil }}, nil)
	early, live := nextGeneration(), nextGeneration()
	current, err := client.OpenRaftStream(context.Background(), address, 1, 2, 3, live, new(RaftStreamCounters))
	require.NoError(t, err)
	defer current.Close()
	require.NoError(t, current.Send(0, 0, 7, streamAppend(1, 10), soon()))
	awaitCursor(t, current, 1)
	for _, generation := range []uint32{early, live} {
		late, err := client.OpenRaftStream(context.Background(), address, 1, 2, 3, generation, new(RaftStreamCounters))
		require.NoError(t, err) // the dialer learns of the refusal from the stream's end
		t.Cleanup(late.Close)
		_, err = late.ReadAck()
		require.Error(t, err, "a dial that is not newer than the live stream's must be closed")
	}
	require.NoError(t, current.Send(1, 0, 7, streamAppend(2, 10), soon()))
	awaitCursor(t, current, 2)
	require.EqualValues(t, 2, handled.Load())
	server.streamMu.Lock()
	registered := server.streams[raftStreamKey{sender: 1, lane: 3}].generation
	server.streamMu.Unlock()
	require.Equal(t, live, registered)
}
