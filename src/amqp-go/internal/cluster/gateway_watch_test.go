package cluster

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

// watchedPeer is a peer status server for node 2 behind a relay the test can
// break: drop its connections with the listener open (a peer process that
// lives), or close the listener and then the connections (a killed process).
type watchedPeer struct {
	listener net.Listener
	target   string
	mu       sync.Mutex
	conns    []*net.TCPConn
	frozen   chan struct{}
}

type statusOnly struct {
	boot     uint64
	notReady bool
}

func (statusOnly) Raft(context.Context, uint64, []*raftpb.Message) error { return nil }
func (statusOnly) Command(context.Context, []byte) ([]byte, error)       { return nil, nil }
func (statusOnly) Membership(context.Context, []byte) ([]byte, error)    { return nil, nil }
func (s statusOnly) PeerStatus(context.Context) ([]byte, error) {
	return answer(2, s.boot, !s.notReady), nil
}

func watchTransports(t *testing.T, run func(t *testing.T, cfg clusterwire.Config)) {
	donor := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(donor.Close)
	roots := x509.NewCertPool()
	roots.AddCert(donor.Certificate())
	token := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	for name, tlsConfig := range map[string]*tls.Config{
		"cleartext": nil,
		"tls":       {Certificates: donor.TLS.Certificates, RootCAs: roots},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run(t, clusterwire.Config{Listen: "127.0.0.1:0", ClusterID: "watch", Token: token, TLS: tlsConfig,
				AllowInsecure: tlsConfig == nil, Timeout: 5 * time.Second})
		})
	}
}

// startWatchedPeer serves node 2, boot 100, behind a relay the test can
// freeze, retarget and drop.
func startWatchedPeer(t *testing.T, cfg *clusterwire.Config) *watchedPeer {
	t.Helper()
	server, err := clusterwire.NewServer(*cfg, statusOnly{boot: 100})
	require.NoError(t, err)
	require.NoError(t, server.Start())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Close(ctx)
	})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &watchedPeer{listener: listener, target: server.Addr().String(), frozen: make(chan struct{})}
	close(p.frozen)
	t.Cleanup(p.kill)
	go p.serve()
	return p
}

func (p *watchedPeer) serve() {
	for {
		in, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		target := p.target
		p.mu.Unlock()
		out, err := net.Dial("tcp", target)
		if err != nil {
			in.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, in.(*net.TCPConn), out.(*net.TCPConn))
		p.mu.Unlock()
		relay := func(dst, src net.Conn) {
			buf := make([]byte, 4096)
			for {
				n, err := src.Read(buf)
				p.mu.Lock()
				frozen := p.frozen
				p.mu.Unlock()
				<-frozen
				if n > 0 {
					if _, err := dst.Write(buf[:n]); err != nil {
						return
					}
				}
				if err != nil {
					_ = dst.(*net.TCPConn).CloseWrite()
					return
				}
			}
		}
		go relay(out, in)
		go relay(in, out)
	}
}

func (p *watchedPeer) address() string { return p.listener.Addr().String() }

// retarget sends the relay's next connections to another server: a process
// restarted on the same endpoint.
func (p *watchedPeer) retarget(target string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.target = target
}

// drop ends every relayed connection, the listener open; reset sends RST.
func (p *watchedPeer) drop(reset bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		if reset {
			_ = c.SetLinger(0)
		}
		_ = c.Close()
	}
	p.conns = nil
}

func (p *watchedPeer) kill() {
	_ = p.listener.Close()
	p.drop(false)
}

// freeze stops every relayed byte, both ways, until thaw is called.
func (p *watchedPeer) freeze() (thaw func()) {
	p.mu.Lock()
	gate := make(chan struct{})
	p.frozen = gate
	p.mu.Unlock()
	return func() { close(gate) }
}

// startWatcher runs one watcher of node 2 at address and returns its outcomes.
func startWatcher(t *testing.T, cfg *clusterwire.Config, address string) (watcher *Node, seen <-chan probeOutcome) {
	t.Helper()
	client, err := clusterwire.NewClient(*cfg)
	require.NoError(t, err)
	n := &Node{}
	ctx, cancel := context.WithCancel(context.Background())
	outcomes := make(chan probeOutcome, 64)
	n.wg.Add(1)
	go n.watchPeer(ctx, client, Peer{ID: 2, Address: address}, outcomes)
	t.Cleanup(func() {
		cancel()
		n.wg.Wait()
		client.Close()
	})
	return n, outcomes
}

// nextOutcome waits for the watcher's next outcome. The wait is a hang
// guard: which outcome comes, and in what order, is the proof, never how
// soon. {refused, lost} in particular has one source, a refused burst dial
// of the endpoint of a stream the peer's side ended; a refusal reached any
// other way, a redial on the pause, carries no lost.
func nextOutcome(t *testing.T, outcomes <-chan probeOutcome) probeOutcome {
	t.Helper()
	select {
	case o := <-outcomes:
		return o
	case <-time.After(10 * time.Second):
		t.Fatal("no outcome within the 10 s hang guard")
		return probeOutcome{}
	}
}

// A killed peer's stream ends and its port refuses: the verdict on its boot
// comes from that one stream end and one refused dial, with no tick and no
// second refusal sample. The outcome {refused, lost} is the proof: only a
// burst dial after the peer's side ended the stream yields it, and one such
// outcome is a verdict.
func TestWatchKillIsProof(t *testing.T) {
	t.Parallel()
	watchTransports(t, func(t *testing.T, cfg clusterwire.Config) {
		peer := startWatchedPeer(t, &cfg)
		_, outcomes := startWatcher(t, &cfg, peer.address())
		require.Equal(t, probeOutcome{node: 2, boot: 100}, nextOutcome(t, outcomes))
		peer.kill()
		require.Equal(t, probeOutcome{node: 2, refused: true, lost: true}, nextOutcome(t, outcomes))
		h := gatewayHealth{self: clusterqueue.Gateway{Node: 1, Boot: 1}}
		h.record(probeOutcome{node: 2, boot: 100})
		require.True(t, h.record(probeOutcome{node: 2, refused: true, lost: true}), "the verdict changes")
		require.True(t, h.dead(clusterqueue.Gateway{Node: 2, Boot: 100}))
		require.False(t, h.dead(clusterqueue.Gateway{Node: 2, Boot: 101}), "a newer boot is never judged")
	})
}

// A stream that ends from the peer's side while its process lives (a handler
// that returned or panicked, a missed write deadline, a reset) is no verdict:
// the endpoint accepts, and the redial verifies the same boot again.
func TestWatchLossWithListenerAliveIsNoVerdict(t *testing.T) {
	t.Parallel()
	for name, reset := range map[string]bool{"connection closed": false, "connection reset": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			watchTransports(t, func(t *testing.T, cfg clusterwire.Config) {
				peer := startWatchedPeer(t, &cfg)
				n, outcomes := startWatcher(t, &cfg, peer.address())
				require.Equal(t, probeOutcome{node: 2, boot: 100}, nextOutcome(t, outcomes))
				peer.drop(reset)
				require.Equal(t, probeOutcome{node: 2, boot: 100}, nextOutcome(t, outcomes),
					"re-verified, no refusal")
				require.EqualValues(t, 1, n.watchLostAlive.Load())
			})
		})
	}
}

// A peer that stops sending (paused, or a partition) produces no FIN and no
// refusal: the watcher's own deadline ends the stream, its dials time out,
// and nothing is evidence.
func TestWatchPauseIsNoEvidence(t *testing.T) {
	t.Parallel()
	watchTransports(t, func(t *testing.T, cfg clusterwire.Config) {
		peer := startWatchedPeer(t, &cfg)
		n, outcomes := startWatcher(t, &cfg, peer.address())
		require.Equal(t, probeOutcome{node: 2, boot: 100}, nextOutcome(t, outcomes))
		thaw := peer.freeze()
		// The stream falls silent and ends by the watcher's own deadline; the
		// redial reaches the frozen relay and times out. That dial's outcome
		// is the first the pause produces, and it is no evidence.
		o := nextOutcome(t, outcomes)
		require.Equal(t, probeOutcome{node: 2}, o, "outcome during a pause")
		require.Zero(t, n.watchLostAlive.Load(), "an own close is no loss")
		thaw()
		for o := nextOutcome(t, outcomes); o.boot == 0; o = nextOutcome(t, outcomes) {
			require.False(t, o.refused, "outcome %+v after a pause", o)
		}
		require.Zero(t, n.watchLostAlive.Load(), "re-verified after the pause, and the silence was no loss")
	})
}

// A dial can reach a listener that is about to close and be reset before
// any answer; the burst's next dial meets the refusal.
func TestWatchBurstCoversAClosingListener(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	accepted := make(chan struct{})
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			_ = conn.(*net.TCPConn).SetLinger(0)
			_ = conn.Close()
		}
		_ = listener.Close()
		close(accepted)
	}()
	require.True(t, refusedBurst(context.Background(), listener.Addr().String()))
	<-accepted
	alive, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer alive.Close()
	go func() {
		for {
			conn, err := alive.Accept()
			if err != nil {
				return
			}
			_, _ = io.Copy(io.Discard, conn)
		}
	}()
	require.False(t, refusedBurst(context.Background(), alive.Addr().String()), "a listening port")
}

// startStatusServer serves status as node 2 and returns its address.
func startStatusServer(t *testing.T, cfg *clusterwire.Config, status statusOnly) string {
	t.Helper()
	server, err := clusterwire.NewServer(*cfg, status)
	require.NoError(t, err)
	require.NoError(t, server.Start())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Close(ctx)
	})
	return server.Addr().String()
}

// A process that restarts on the same endpoint answers the redial with its
// new boot, before it is ready: the old boot is judged dead (E1), the new one
// never is.
func TestWatchRestartJudgesOnlyOldBoot(t *testing.T) {
	t.Parallel()
	watchTransports(t, func(t *testing.T, cfg clusterwire.Config) {
		peer := startWatchedPeer(t, &cfg)
		_, outcomes := startWatcher(t, &cfg, peer.address())
		require.Equal(t, probeOutcome{node: 2, boot: 100}, nextOutcome(t, outcomes))
		peer.retarget(startStatusServer(t, &cfg, statusOnly{boot: 200, notReady: true}))
		peer.drop(false)
		require.Equal(t, probeOutcome{node: 2, boot: 200}, nextOutcome(t, outcomes),
			"the new boot answers the redial before it is ready")
		h := gatewayHealth{self: clusterqueue.Gateway{Node: 1, Boot: 1}}
		h.record(probeOutcome{node: 2, boot: 100})
		require.True(t, h.record(probeOutcome{node: 2, boot: 200}), "the verdict changes")
		require.True(t, h.dead(clusterqueue.Gateway{Node: 2, Boot: 100}), "the old boot is dead")
		require.False(t, h.dead(clusterqueue.Gateway{Node: 2, Boot: 200}), "the new boot lives")
	})
}

const lostEndpointChild = "STRANGEQ_WATCH_LOST_ENDPOINT_CHILD"

// The catalog names the peer, and the name stops resolving when its process
// dies (a withdrawn record). The check dials the stream's own endpoint, so
// the verdict still comes, with no lookup on the fast path.
func TestWatchDialsTheLostEndpoint(t *testing.T) {
	if os.Getenv(lostEndpointChild) == "" {
		// The resolver is process-wide: the name is served in a child
		// process that runs this test alone.
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestWatchDialsTheLostEndpoint$", "-test.v",
			"-test.count=1", "-test.timeout=30s")
		cmd.Env = append(os.Environ(), lostEndpointChild+"=1")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		require.Contains(t, string(out), "--- PASS: TestWatchDialsTheLostEndpoint", "%s", out)
		return
	}
	var resolvable atomic.Bool
	resolvable.Store(true)
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go serveTestName(server, "example.com", &resolvable)
		return client, nil
	}}
	// A cleartext peer address must be a loopback IP; the TLS test
	// certificate names example.com.
	donor := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(donor.Close)
	roots := x509.NewCertPool()
	roots.AddCert(donor.Certificate())
	cfg := clusterwire.Config{Listen: "127.0.0.1:0", ClusterID: "watch", Timeout: 5 * time.Second,
		Token: base64.RawURLEncoding.EncodeToString(make([]byte, 32)),
		TLS:   &tls.Config{Certificates: donor.TLS.Certificates, RootCAs: roots}}
	peer := startWatchedPeer(t, &cfg)
	_, port, err := net.SplitHostPort(peer.address())
	require.NoError(t, err)
	_, outcomes := startWatcher(t, &cfg, net.JoinHostPort("example.com", port))
	require.Equal(t, probeOutcome{node: 2, boot: 100}, nextOutcome(t, outcomes))
	resolvable.Store(false)
	peer.kill()
	require.Equal(t, probeOutcome{node: 2, refused: true, lost: true}, nextOutcome(t, outcomes))
}

// serveTestName answers DNS over a stream for name: A 127.0.0.1 while
// resolvable, NXDOMAIN otherwise and for any other name; AAAA is empty.
func serveTestName(conn net.Conn, name string, resolvable *atomic.Bool) {
	defer conn.Close()
	var want []byte
	for _, label := range strings.Split(name, ".") {
		want = append(append(want, byte(len(label))), label...)
	}
	want = append(want, 0)
	for {
		var size [2]byte
		if _, err := io.ReadFull(conn, size[:]); err != nil {
			return
		}
		query := make([]byte, binary.BigEndian.Uint16(size[:]))
		if _, err := io.ReadFull(conn, query); err != nil {
			return
		}
		end := 12
		for end < len(query) && query[end] != 0 {
			end += int(query[end]) + 1
		}
		end += 5 // the root label, then type and class
		if end > len(query) {
			return
		}
		reply := append([]byte(nil), query[:end]...)
		reply[2] |= 0x84 // a response, authoritative
		reply[3] = 0x80  // recursion available, no error
		clear(reply[6:12])
		switch {
		case !resolvable.Load() || !bytes.EqualFold(query[12:end-4], want):
			reply[3] |= 3 // NXDOMAIN
		case binary.BigEndian.Uint16(query[end-4:]) == 1:
			reply[7] = 1
			reply = append(reply, 0xc0, 12, 0, 1, 0, 1, 0, 0, 0, 0, 0, 4, 127, 0, 0, 1)
		}
		if _, err := conn.Write(append(binary.BigEndian.AppendUint16(nil, uint16(len(reply))), reply...)); err != nil {
			return
		}
	}
}

// Both handlers a peer server runs serve the watch: a cluster node's, and an
// activated local node's behind its activation gate.
func TestWatchServedByBothHandlers(t *testing.T) {
	node, err := OpenLocal(localTestConfig(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close() })
	clusterID, id := node.Identity()
	token := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	cfg := peerWireConfig(Config{Listen: "127.0.0.1:0", ClusterID: clusterID, Token: token, AllowInsecure: true})
	client, err := clusterwire.NewClient(cfg)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	verify := func(address string) {
		t.Helper()
		stream, err := client.Watch(t.Context(), address)
		require.NoError(t, err)
		defer stream.Close()
		require.Equal(t, probeOutcome{node: id, boot: node.boot}, classifyProbe(id, stream.Status, nil))
	}

	server, err := clusterwire.NewServer(cfg, node)
	require.NoError(t, err)
	require.NoError(t, server.Start())
	t.Cleanup(func() { _ = server.Close(context.Background()) })
	verify(server.Addr().String())

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	require.NoError(t, node.ActivatePeers(Config{Peer: Peer{Address: address}, Token: token, AllowInsecure: true}))
	verify(address)
}
