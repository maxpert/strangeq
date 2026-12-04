package clusterwire

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

type statusFunc struct {
	handlerFunc
	status func(context.Context) ([]byte, error)
}

func (h statusFunc) PeerStatus(ctx context.Context) ([]byte, error) { return h.status(ctx) }

// watchTransports runs a test over cleartext HTTP/1.1 and TLS (HTTP/2).
func watchTransports(t *testing.T, timeout time.Duration, run func(t *testing.T, cfg Config)) {
	donor := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(donor.Close)
	roots := x509.NewCertPool()
	roots.AddCert(donor.Certificate())
	for name, tlsConfig := range map[string]*tls.Config{
		"cleartext": nil,
		"tls":       {Certificates: donor.TLS.Certificates, RootCAs: roots},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run(t, Config{Listen: "127.0.0.1:0", ClusterID: testCluster, Token: token(1), TLS: tlsConfig,
				AllowInsecure: tlsConfig == nil, Timeout: timeout})
		})
	}
}

// startWatchPeer starts a server whose status is status, with adjust applied
// before it serves, and a client of it.
func startWatchPeer(t *testing.T, cfg *Config, status string, adjust ...func(*Server)) (*Server, *Client) {
	t.Helper()
	server, err := NewServer(*cfg, statusFunc{status: func(context.Context) ([]byte, error) { return []byte(status), nil }})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range adjust {
		f(server)
	}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Close(ctx)
	})
	client, err := NewClient(*cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return server, client
}

// heldBeats is a heartbeat clock the test ticks: each watch the server serves
// registers its own unbuffered tick, so a tick sent is a tick its watch took.
type heldBeats struct {
	served chan chan time.Time
}

// holdBeats returns a held clock and the adjustment that installs it. The
// server must ask for watchHeartbeat: a heartbeat a quarter second.
func holdBeats(t *testing.T) (b *heldBeats, install func(*Server)) {
	b = &heldBeats{served: make(chan chan time.Time, watchStreams)}
	return b, func(s *Server) {
		s.watchBeats = func(period time.Duration) (<-chan time.Time, func()) {
			if period != watchHeartbeat || watchHeartbeat != 250*time.Millisecond {
				t.Errorf("heartbeat period %v, want a quarter second", period)
			}
			tick := make(chan time.Time)
			b.served <- tick
			return tick, func() {}
		}
	}
}

// await returns the ticks of the next n watches the server serves.
func (b *heldBeats) await(t *testing.T, n int) []chan time.Time {
	t.Helper()
	ticks := make([]chan time.Time, n)
	for i := range ticks {
		select {
		case ticks[i] = <-b.served:
		case <-time.After(10 * time.Second):
			t.Fatalf("%d of %d watches reached their heartbeat loop", i, n)
		}
	}
	return ticks
}

// tick sends one heartbeat tick, which the watch's loop takes.
func tick(t *testing.T, beat chan<- time.Time) {
	t.Helper()
	select {
	case beat <- time.Time{}:
	case <-time.After(10 * time.Second):
		t.Fatal("a watch's heartbeat loop did not take its tick")
	}
}

// ownBeats takes stream's heartbeats from the test: the silence deadline,
// which TestWatchSilenceIsOwnClose covers, is stopped so a held clock cannot
// trip it, and the test reads the stream's bytes itself (readBeat).
func ownBeats(stream *WatchStream) { stream.silence.Stop() }

// readBeat reads one heartbeat byte from stream.
func readBeat(t *testing.T, stream *WatchStream) {
	t.Helper()
	read := make(chan error, 1)
	go func() {
		var b [1]byte
		_, err := io.ReadFull(stream.body, b[:])
		if err == nil && b[0] != 0 {
			err = fmt.Errorf("heartbeat byte %d", b[0])
		}
		read <- err
	}()
	select {
	case err := <-read:
		if err != nil {
			t.Fatalf("heartbeat: %v", err)
		}
	case <-time.After(10 * time.Second):
		stream.Close()
		t.Fatal("no heartbeat reached the watcher")
	}
}

// outlast returns once the server at address has cut a fresh connection by
// its own read deadline, which is at least min(cfg.Timeout, 2 s) long (the
// TLS handshake or header deadline): every deadline of that length set before
// the call has passed. It orders the test after the deadline without reading
// a clock.
func outlast(t *testing.T, address string) {
	t.Helper()
	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// A hang guard only: the server's deadline ends the read first.
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, err = io.Copy(io.Discard, conn)
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		t.Fatal("the server never cut an idle connection")
	}
}

// A watch lives as long as both processes do: the server's handler timeout,
// read timeout and write timeout, and the client's request timeout, none of
// which may cut it.
func TestWatchStreamOutlivesServerTimeouts(t *testing.T) {
	t.Parallel()
	watchTransports(t, 200*time.Millisecond, func(t *testing.T, cfg Config) {
		beats, hold := holdBeats(t)
		server, client := startWatchPeer(t, &cfg, `{"node_id":2}`, hold)
		stream, err := client.Watch(context.Background(), server.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		if string(stream.Status) != `{"node_id":2}` || stream.Remote != server.Addr().String() {
			t.Fatalf("frame 0 %q from %q", stream.Status, stream.Remote)
		}
		ownBeats(stream)
		beat := beats.await(t, 1)[0]
		// Past every server timeout (the longest is twice cfg.Timeout) and
		// past frame 0's write deadline, with a heartbeat every cfg.Timeout
		// as the clock gives one every quarter second: a deadline set once,
		// not per frame, fails a heartbeat inside this.
		for range int(watchWriteDeadline/cfg.Timeout) + 1 {
			outlast(t, server.Addr().String())
			tick(t, beat)
			readBeat(t, stream)
		}
		ended := make(chan error, 1)
		go func() {
			lost, err := stream.Wait()
			if lost || err == nil || errors.Is(err, ErrWatchSilent) {
				err = fmt.Errorf("lost %v, %w", lost, err)
			} else {
				err = nil
			}
			ended <- err
		}()
		stream.Close()
		if err := <-ended; err != nil {
			t.Fatalf("own close: %v", err)
		}
	})
}

// Close ends every open watch at once, and the port refuses before the
// watchers see their streams end: the order a killed process gives.
func TestServerCloseWithOpenWatches(t *testing.T) {
	t.Parallel()
	watchTransports(t, 5*time.Second, func(t *testing.T, cfg Config) {
		server, client := startWatchPeer(t, &cfg, `{}`)
		address := server.Addr().String()
		stream, err := client.Watch(context.Background(), address)
		if err != nil {
			t.Fatal(err)
		}
		dial := make(chan error, 1)
		go func() {
			lost, _ := stream.Wait()
			if !lost {
				dial <- errors.New("not lost")
				return
			}
			conn, err := net.Dial("tcp", address)
			if err == nil {
				conn.Close()
			}
			dial <- err
		}()
		// Close ends the watch itself: a Close that waited for its handler
		// to end would wait forever, as nothing else ends it.
		closed := make(chan error, 1)
		go func() { closed <- server.Close(context.Background()) }()
		select {
		case err := <-closed:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Close waited on an open watch")
		}
		if err := <-dial; !errors.Is(err, syscall.ECONNREFUSED) {
			t.Fatalf("dial after the stream ended: %v", err)
		}
	})
}

// The stream's silence deadline is this side's: it ends the stream as an own
// close, never as a loss.
func TestWatchSilenceIsOwnClose(t *testing.T) {
	t.Parallel()
	cfg := Config{Listen: "127.0.0.1:0", ClusterID: testCluster, Token: token(1), AllowInsecure: true}
	// A peer that sends frame 0 and no heartbeat: its clock is held and
	// never ticked.
	_, hold := holdBeats(t)
	server, client := startWatchPeer(t, &cfg, `{}`, hold)
	stream, err := client.Watch(context.Background(), server.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	lost, err := stream.Wait()
	if lost || !errors.Is(err, ErrWatchSilent) {
		t.Fatalf("silent stream: lost %v, %v", lost, err)
	}
}

// Frame 0 binds the stream to a node and boot only with the peer's MAC: an
// answer that is not signed is no stream.
func TestWatchRejectsAnUnsignedFrame0(t *testing.T) {
	t.Parallel()
	forged := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		frame := []byte(`{"node_id":2,"boot":1}`)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(append([]byte{0, 0, 0, byte(len(frame))}, frame...))
		w.(http.Flusher).Flush()
		<-r.Context().Done() // until the watcher refuses the frame and leaves
	}))
	defer forged.Close()
	client, err := NewClient(Config{Listen: "127.0.0.1:0", ClusterID: testCluster, Token: token(1), AllowInsecure: true})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if stream, err := client.Watch(context.Background(), forged.Listener.Addr().String()); err == nil {
		stream.Close()
		t.Fatal("an unsigned frame 0 opened a stream")
	}
}

// countingRelay forwards connections to target and counts what the server
// sends: bytes, and reads that returned data (its writes, near enough).
type countingRelay struct {
	listener      net.Listener
	bytes, writes atomic.Int64
	up            atomic.Int64 // bytes the watchers send
}

func startCountingRelay(t *testing.T, target string) *countingRelay {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r := &countingRelay{listener: listener}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			in, err := listener.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", target)
			if err != nil {
				in.Close()
				continue
			}
			go func() {
				defer out.Close()
				buf := make([]byte, 4096)
				for {
					n, err := in.Read(buf)
					r.up.Add(int64(n))
					if n > 0 {
						if _, err := out.Write(buf[:n]); err != nil {
							return
						}
					}
					if err != nil {
						return
					}
				}
			}()
			go func() {
				defer in.Close()
				buf := make([]byte, 4096)
				for {
					n, err := out.Read(buf)
					if n > 0 {
						r.bytes.Add(int64(n))
						r.writes.Add(1)
						if _, err := in.Write(buf[:n]); err != nil {
							return
						}
					}
					if err != nil {
						return
					}
				}
			}()
		}
	}()
	return r
}

// An idle watch costs a heartbeat a quarter second, at 3 and 9 nodes: per
// stream and heartbeat, bounded wire bytes both ways and server writes. A
// watch holds its admission slot for life, so a node of nine serving twice
// its eight watchers (a redial overlapping its predecessor) still answers a
// status request.
func TestGatewayWatchIdleCost(t *testing.T) {
	t.Parallel()
	watchTransports(t, 5*time.Second, func(t *testing.T, cfg Config) {
		for _, nodes := range []int{3, 9} {
			beats, hold := holdBeats(t)
			server, client := startWatchPeer(t, &cfg, `{}`, hold)
			relay := startCountingRelay(t, server.Addr().String())
			streams := 2 * (nodes - 1)
			watches := make([]*WatchStream, streams)
			for i := range watches {
				stream, err := client.Watch(context.Background(), relay.listener.Addr().String())
				if err != nil {
					t.Fatalf("%d nodes: watch refused: %v", nodes, err)
				}
				t.Cleanup(stream.Close)
				ownBeats(stream)
				watches[i] = stream
			}
			ticks := beats.await(t, streams)
			if _, err := client.Status(context.Background(), server.Addr().String()); err != nil {
				t.Fatalf("%d nodes, %d watches open: status refused: %v", nodes, streams, err)
			}
			// One round is one heartbeat on every watch, read by its watcher.
			round := func() {
				for _, beat := range ticks {
					tick(t, beat)
				}
				for _, stream := range watches {
					readBeat(t, stream)
				}
			}
			// The window opens and closes at the same point of a heartbeat,
			// so it holds rounds heartbeats per watch, give or take one
			// heartbeat's write split across its edge.
			const rounds = 8
			round()
			bytes, writes, up := relay.bytes.Load(), relay.writes.Load(), relay.up.Load()
			for range rounds {
				round()
			}
			b, w, u := relay.bytes.Load()-bytes, relay.writes.Load()-writes, relay.up.Load()-up
			t.Logf("%d nodes, %d heartbeats on each of %d watches: %d bytes down in %d writes, %d bytes up",
				nodes, rounds, streams, b, w, u)
			beatsSent := int64(rounds * streams)
			edge := int64(streams)
			if w > beatsSent+edge || b > 64*(beatsSent+edge) || u > 64*(beatsSent+edge) {
				t.Fatalf("%d nodes: %d heartbeats cost %d writes, %d bytes down, %d up; want <= one write and 64 bytes each way per heartbeat",
					nodes, beatsSent, w, b, u)
			}
		}
	})
}
