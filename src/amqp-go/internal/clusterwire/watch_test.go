package clusterwire

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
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

func startWatchPeer(t *testing.T, cfg Config, status string) (*Server, *Client) {
	t.Helper()
	server, err := NewServer(cfg, statusFunc{status: func(context.Context) ([]byte, error) { return []byte(status), nil }})
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = server.Close(ctx)
	})
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return server, client
}

// A watch lives as long as both processes do: the server's handler timeout,
// read timeout and write timeout, and the client's request timeout, none of
// which may cut it.
func TestWatchStreamOutlivesServerTimeouts(t *testing.T) {
	t.Parallel()
	watchTransports(t, 200*time.Millisecond, func(t *testing.T, cfg Config) {
		server, client := startWatchPeer(t, cfg, `{"node_id":2}`)
		stream, err := client.Watch(context.Background(), server.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		if string(stream.Status) != `{"node_id":2}` || stream.Remote != server.Addr().String() {
			t.Fatalf("frame 0 %q from %q", stream.Status, stream.Remote)
		}
		type end struct {
			lost bool
			err  error
		}
		ended := make(chan end, 1)
		go func() {
			lost, err := stream.Wait()
			ended <- end{lost, err}
		}()
		// Past ten server timeouts and past one frame's write deadline: a
		// deadline set once, not per frame, cuts the stream inside this.
		select {
		case e := <-ended:
			t.Fatalf("the stream ended early: lost %v, %v", e.lost, e.err)
		case <-time.After(10*cfg.Timeout + watchWriteDeadline):
		}
		stream.Close()
		if e := <-ended; e.lost || e.err == nil || errors.Is(e.err, ErrWatchSilent) {
			t.Fatalf("own close: lost %v, %v", e.lost, e.err)
		}
	})
}

// Close ends every open watch at once, and the port refuses before the
// watchers see their streams end: the order a killed process gives.
func TestServerCloseWithOpenWatches(t *testing.T) {
	t.Parallel()
	watchTransports(t, 5*time.Second, func(t *testing.T, cfg Config) {
		server, client := startWatchPeer(t, cfg, `{}`)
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
		ctx, cancel := context.WithTimeout(context.Background(), cfg.Timeout)
		defer cancel()
		start := time.Now()
		if err := server.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if waited := time.Since(start); waited > cfg.Timeout/2 {
			t.Fatalf("Close waited %v with a watch open", waited)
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
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	cfg := Config{Listen: "127.0.0.1:0", ClusterID: testCluster, Token: token(1), AllowInsecure: true}
	server, client := startWatchPeer(t, cfg, `{}`)
	// A relay that forwards frame 0 and nothing after: a peer that paused.
	go func() {
		in, err := listener.Accept()
		if err != nil {
			return
		}
		defer in.Close()
		out, err := net.Dial("tcp", server.Addr().String())
		if err != nil {
			return
		}
		defer out.Close()
		go func() { _, _ = copyN(out, in) }()
		// Frame 0 leaves at once; the first heartbeat a beat later.
		_ = out.SetReadDeadline(time.Now().Add(watchHeartbeat / 2))
		_, _ = copyN(in, out)
		time.Sleep(3 * watchSilence)
	}()
	stream, err := client.Watch(context.Background(), listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if lost, err := stream.Wait(); lost || !errors.Is(err, ErrWatchSilent) {
		t.Fatalf("silent stream: lost %v, %v", lost, err)
	}
}

// Frame 0 binds the stream to a node and boot only with the peer's MAC: an
// answer that is not signed is no stream.
func TestWatchRejectsAnUnsignedFrame0(t *testing.T) {
	t.Parallel()
	forged := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		frame := []byte(`{"node_id":2,"boot":1}`)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(append([]byte{0, 0, 0, byte(len(frame))}, frame...))
		w.(http.Flusher).Flush()
		<-time.After(watchSilence)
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
// stream and idle second, bounded wire bytes both ways and server writes. A
// watch holds its admission slot for life, so a node of nine serving twice
// its eight watchers (a redial overlapping its predecessor) still answers a
// status request.
func TestGatewayWatchIdleCost(t *testing.T) {
	t.Parallel()
	watchTransports(t, 5*time.Second, func(t *testing.T, cfg Config) {
		for _, nodes := range []int{3, 9} {
			server, client := startWatchPeer(t, cfg, `{}`)
			relay := startCountingRelay(t, server.Addr().String())
			streams := 2 * (nodes - 1)
			ended := make(chan error, streams)
			for range streams {
				stream, err := client.Watch(context.Background(), relay.listener.Addr().String())
				if err != nil {
					t.Fatalf("%d nodes: watch refused: %v", nodes, err)
				}
				t.Cleanup(stream.Close)
				go func() {
					_, err := stream.Wait()
					ended <- err
				}()
			}
			if _, err := client.Status(context.Background(), server.Addr().String()); err != nil {
				t.Fatalf("%d nodes, %d watches open: status refused: %v", nodes, streams, err)
			}
			const idle = 2 * time.Second
			bytes, writes, up := relay.bytes.Load(), relay.writes.Load(), relay.up.Load()
			time.Sleep(idle)
			select {
			case err := <-ended:
				t.Fatalf("%d nodes: a watch ended while idle: %v", nodes, err)
			default:
			}
			perStream := func(total int64) float64 { return float64(total) / float64(streams) / idle.Seconds() }
			b, w, u := perStream(relay.bytes.Load()-bytes), perStream(relay.writes.Load()-writes), perStream(relay.up.Load()-up)
			t.Logf("%d nodes, per stream and idle second: %.0f bytes down in %.1f writes, %.0f bytes up", nodes, b, w, u)
			const beats = 4.0 // the spec: a heartbeat a quarter second
			if w > beats+1 || b > 64*(beats+1) || u > 64*(beats+1) {
				t.Fatalf("%d nodes: idle cost %.1f writes, %.0f bytes down, %.0f up per stream-second; want <= %.0f writes, %.0f bytes",
					nodes, w, b, u, beats+1, 64*(beats+1))
			}
		}
	})
}

func copyN(dst, src net.Conn) (int64, error) {
	buf := make([]byte, 4096)
	var total int64
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return total, werr
			}
			total += int64(n)
		}
		if err != nil {
			return total, err
		}
	}
}
