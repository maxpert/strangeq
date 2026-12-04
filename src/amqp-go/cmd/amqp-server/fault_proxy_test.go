//go:build unix

package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

const (
	peerCommandPath = "/strangeq/peer/v1/command"
	// peerCommandAsyncPath is the streamed two-phase command: an accepted tag
	// byte once the leader has the entry in its log, then the reply frame.
	peerCommandAsyncPath = "/strangeq/peer/v1/command-async"
	peerReadPath         = "/strangeq/peer/v1/read"
	peerRaftPath         = "/strangeq/peer/v1/raft"
)

// replyDropProxy sits in front of a peer listener and decides per HTTP/1.1
// request, because the peer client pools /command and /read on the same
// keep-alive connections. It only ever touches command requests:
//
//   - dropBefore > 0: read the request, close both sockets, forward nothing
//     (the command never reaches the leader: not stored).
//   - drop > 0, or every = k and this is the k-th command reply: forward the
//     request, read the reply, close both sockets without writing it (the
//     command was applied but the caller never hears: stored, outcome unknown).
//
// The streamed /command-async path takes the same knobs and is never buffered:
// the proxy forwards the tag byte as soon as it arrives, then faults it.
//
//   - dropBefore: the request is dropped before forwarding, as for /command.
//   - drop (and every = k, on every second hit): the tag byte reaches the
//     client, then both sockets close before the reply frame is read (accepted,
//     outcome unknown).
//   - drop (and every = k, on the other hits): the reply frame is read in full
//     from the leader and discarded with its MAC trailer, then both sockets
//     close (committed or not, the caller never hears).
//
// A drop armed with drop (or dropAsync, which skips /command) always takes the
// frame-discard form, so the command is known to have been applied by the
// leader when its reply is lost.
//
// Raft, read, wait and every other request pass untouched.
type replyDropProxy struct {
	ln     net.Listener
	target string

	drop       atomic.Int64
	dropAsync  atomic.Int64 // like drop, but only a streamed command's frame can take it
	dropBefore atomic.Int64
	// dropBeforeAsync is dropBefore for publish-sized streamed requests only, so
	// a fence or a poll cannot take the drop meant for a burst.
	dropBeforeAsync atomic.Int64
	every           atomic.Int64

	accepted         atomic.Int64
	commands         atomic.Int64 // command requests received
	forwarded        atomic.Int64 // command requests sent upstream
	droppedReplies   atomic.Int64
	droppedRequests  atomic.Int64
	passedOtherPaths atomic.Int64
	publishesPassed  atomic.Int64 // publish-sized commands whose reply is passed on

	// Streamed command counters. Their drops are also in droppedRequests and
	// droppedReplies, so a proof counts one fault however it was injected.
	asyncCommands        atomic.Int64 // streamed command requests received
	asyncDroppedRequests atomic.Int64 // dropped before forwarding
	asyncDroppedAccepted atomic.Int64 // killed after the tag byte, before the reply frame
	asyncDroppedFrames   atomic.Int64 // reply frame discarded after it arrived
	asyncAlternate       atomic.Int64

	mu    sync.Mutex
	conns map[net.Conn]struct{}
}

func newReplyDropProxy(t *testing.T, target string) *replyDropProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &replyDropProxy{ln: ln, target: target, conns: map[net.Conn]struct{}{}}
	t.Cleanup(func() { _ = ln.Close(); p.sever() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.serve(c)
		}
	}()
	return p
}

func (p *replyDropProxy) address() string { return p.ln.Addr().String() }

// setTarget points the proxy at its upstream. A cluster test creates the
// proxies first, because the nodes must advertise them, and learns each
// node's listen address only afterwards.
func (p *replyDropProxy) setTarget(target string) {
	p.mu.Lock()
	p.target = target
	p.mu.Unlock()
}

func (p *replyDropProxy) track(c net.Conn) {
	p.mu.Lock()
	p.conns[c] = struct{}{}
	p.mu.Unlock()
}

func (p *replyDropProxy) sever() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for c := range p.conns {
		_ = c.Close()
		delete(p.conns, c)
	}
}

// take decrements counter if it is positive and reports whether it did.
func take(counter *atomic.Int64) bool {
	for {
		n := counter.Load()
		if n <= 0 {
			return false
		}
		if counter.CompareAndSwap(n, n-1) {
			return true
		}
	}
}

func (p *replyDropProxy) serve(client net.Conn) {
	p.accepted.Add(1)
	p.mu.Lock()
	target := p.target
	p.mu.Unlock()
	upstream, err := net.DialTimeout("tcp", target, 2*time.Second)
	if err != nil {
		_ = client.Close()
		return
	}
	p.track(client)
	p.track(upstream)
	defer func() {
		_ = client.Close()
		_ = upstream.Close()
	}()
	clientReader := bufio.NewReader(client)
	upstreamReader := bufio.NewReader(upstream)
	for {
		req, err := http.ReadRequest(clientReader)
		if err != nil {
			return
		}
		if req.URL.Path == peerCommandAsyncPath {
			if !p.serveAsync(client, upstream, upstreamReader, req) {
				return
			}
			continue
		}
		command := req.URL.Path == peerCommandPath
		if command {
			// Commands are small and the proxy needs the whole request before
			// it may drop it; everything else streams.
			body, err := io.ReadAll(req.Body)
			if err != nil {
				return
			}
			req.Body = io.NopCloser(bytes.NewReader(body))
			n := p.commands.Add(1)
			if take(&p.dropBefore) {
				p.droppedRequests.Add(1)
				return
			}
			if err := req.Write(upstream); err != nil {
				return
			}
			p.forwarded.Add(1)
			resp, err := http.ReadResponse(upstreamReader, req)
			if err != nil {
				return
			}
			every := p.every.Load()
			if take(&p.drop) || (every > 0 && n%every == 0) {
				p.droppedReplies.Add(1)
				_ = resp.Body.Close()
				return
			}
			// Fences, reads, polls and maintenance are all far smaller than one
			// PD message. Counted before the write, so the caller can't send its
			// next command first.
			if len(body) >= pdBodySize {
				p.publishesPassed.Add(1)
			}
			err = resp.Write(client)
			_ = resp.Body.Close()
			if err != nil || resp.Close || req.Close {
				return
			}
			continue
		}
		p.passedOtherPaths.Add(1)
		if err := req.Write(upstream); err != nil {
			return
		}
		resp, err := http.ReadResponse(upstreamReader, req)
		if err != nil {
			return
		}
		err = resp.Write(client)
		_ = resp.Body.Close()
		if err != nil || resp.Close || req.Close {
			return
		}
		if resp.StatusCode == http.StatusSwitchingProtocols {
			// A Raft stream took the connection over: it carries frames one
			// way and ACKs the other until either side ends it.
			go func() {
				_, _ = io.Copy(client, upstreamReader)
				_ = client.Close()
			}()
			_, _ = io.Copy(upstream, clientReader)
			return
		}
	}
}

// serveAsync relays one streamed command and reports whether the connection
// may serve another request.
func (p *replyDropProxy) serveAsync(client, upstream net.Conn, upstreamReader *bufio.Reader, req *http.Request) bool {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return false
	}
	req.Body = io.NopCloser(bytes.NewReader(body))
	n := p.commands.Add(1)
	p.asyncCommands.Add(1)
	if take(&p.dropBefore) || (len(body) >= pdBodySize && take(&p.dropBeforeAsync)) {
		p.droppedRequests.Add(1)
		p.asyncDroppedRequests.Add(1)
		return false
	}
	if err := req.Write(upstream); err != nil {
		return false
	}
	p.forwarded.Add(1)
	resp, err := http.ReadResponse(upstreamReader, req)
	if err != nil {
		return false
	}
	stream := &asyncStream{proxy: p, body: resp.Body, publishSized: len(body) >= pdBodySize}
	switch every := p.every.Load(); {
	case take(&p.drop), take(&p.dropAsync):
		stream.fault = asyncDiscardFrame
	case every > 0 && n%every == 0:
		stream.fault = asyncKillAfterTag
		if p.asyncAlternate.Add(1)%2 == 0 {
			stream.fault = asyncDiscardFrame
		}
	}
	resp.Body = stream
	err = resp.Write(client)
	return err == nil && !stream.faulted && !resp.Close && !req.Close
}

type asyncFault int

const (
	asyncPass asyncFault = iota
	asyncKillAfterTag
	asyncDiscardFrame
)

var errAsyncFault = errors.New("fault proxy dropped the streamed reply")

// asyncStream passes a streamed reply through as it arrives. The first byte is
// the tag and always goes out alone, so the client sees "accepted" before the
// proxy touches the frame.
type asyncStream struct {
	proxy        *replyDropProxy
	body         io.ReadCloser
	fault        asyncFault
	publishSized bool
	tagSent      bool
	counted      bool
	faulted      bool
}

func (s *asyncStream) Read(b []byte) (int, error) {
	if !s.tagSent {
		n, err := s.body.Read(b[:1])
		s.tagSent = n > 0
		return n, err
	}
	switch s.fault {
	case asyncKillAfterTag:
		s.faulted = true
		s.proxy.droppedReplies.Add(1)
		s.proxy.asyncDroppedAccepted.Add(1)
		return 0, errAsyncFault
	case asyncDiscardFrame:
		_, _ = io.Copy(io.Discard, s.body)
		s.faulted = true
		s.proxy.droppedReplies.Add(1)
		s.proxy.asyncDroppedFrames.Add(1)
		return 0, errAsyncFault
	}
	// Counted before the frame is written, so the caller cannot send its next
	// command first.
	if !s.counted && s.publishSized {
		s.counted = true
		s.proxy.publishesPassed.Add(1)
	}
	return s.body.Read(b)
}

// Close leaves a faulted stream alone: closing the body would drain the leader's
// unfinished reply. The caller closes both sockets instead.
func (s *asyncStream) Close() error {
	if s.faulted {
		return nil
	}
	return s.body.Close()
}

// post sends one body on client and returns the reply, or the transport error.
func post(client *http.Client, url string, body string) (string, error) {
	resp, err := client.Post(url, "application/octet-stream", strings.NewReader(body))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	return string(data), err
}

func newEchoPeer(t *testing.T) (*httptest.Server, *sync.Map) {
	t.Helper()
	seen := &sync.Map{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		n, _ := seen.LoadOrStore(r.URL.Path, new(atomic.Int64))
		n.(*atomic.Int64).Add(1)
		_, _ = w.Write(append([]byte("echo:"), body...))
	}))
	t.Cleanup(srv.Close)
	return srv, seen
}

func seenCount(seen *sync.Map, path string) int64 {
	n, ok := seen.Load(path)
	if !ok {
		return 0
	}
	return n.(*atomic.Int64).Load()
}

func newPooledClient(t *testing.T) *http.Client {
	t.Helper()
	tr := &http.Transport{MaxIdleConnsPerHost: 8}
	t.Cleanup(tr.CloseIdleConnections)
	return &http.Client{Transport: tr, Timeout: 5 * time.Second}
}

func TestReplyDropProxyDropsOnlyCommandRepliesPerRequest(t *testing.T) {
	upstream, seen := newEchoPeer(t)
	proxy := newReplyDropProxy(t, strings.TrimPrefix(upstream.URL, "http://"))
	base := "http://" + proxy.address()
	client := newPooledClient(t)

	got, err := post(client, base+peerReadPath, "r1")
	require.NoError(t, err)
	require.Equal(t, "echo:r1", got)
	require.EqualValues(t, 1, proxy.accepted.Load())

	proxy.drop.Store(1)
	got, err = post(client, base+peerReadPath, "r2")
	require.NoError(t, err, "a read on the pooled connection passes while a drop is armed")
	require.Equal(t, "echo:r2", got)
	got, err = post(client, base+peerRaftPath, "raft")
	require.NoError(t, err, "raft passes while a drop is armed")
	require.Equal(t, "echo:raft", got)
	require.EqualValues(t, 1, proxy.accepted.Load(), "reads and raft shared one keep-alive connection")

	_, err = post(client, base+peerCommandPath, "c1")
	require.Error(t, err, "the command reply is dropped")
	require.EqualValues(t, 1, proxy.droppedReplies.Load())
	require.EqualValues(t, 1, seenCount(seen, peerCommandPath), "a dropped reply was still applied upstream")
	require.EqualValues(t, 1, proxy.forwarded.Load())

	got, err = post(client, base+peerCommandPath, "c2")
	require.NoError(t, err, "the drop budget is spent")
	require.Equal(t, "echo:c2", got)
	require.EqualValues(t, 1, proxy.droppedReplies.Load())
	require.EqualValues(t, 2, seenCount(seen, peerCommandPath))
	require.EqualValues(t, 3, proxy.passedOtherPaths.Load())
}

func TestReplyDropProxyDropBeforeForwardNeverReachesUpstream(t *testing.T) {
	upstream, seen := newEchoPeer(t)
	proxy := newReplyDropProxy(t, strings.TrimPrefix(upstream.URL, "http://"))
	base := "http://" + proxy.address()
	client := newPooledClient(t)

	_, err := post(client, base+peerReadPath, "warm")
	require.NoError(t, err)
	proxy.dropBefore.Store(1)
	_, err = post(client, base+peerCommandPath, "lost")
	require.Error(t, err)
	require.Zero(t, seenCount(seen, peerCommandPath), "the command was never forwarded")
	require.Zero(t, proxy.forwarded.Load())
	require.EqualValues(t, 1, proxy.droppedRequests.Load())
	require.Zero(t, proxy.droppedReplies.Load())

	got, err := post(client, base+peerCommandPath, "kept")
	require.NoError(t, err)
	require.Equal(t, "echo:kept", got)
	require.EqualValues(t, 1, seenCount(seen, peerCommandPath))
}

func TestReplyDropProxyEveryKthCommandReply(t *testing.T) {
	upstream, seen := newEchoPeer(t)
	proxy := newReplyDropProxy(t, strings.TrimPrefix(upstream.URL, "http://"))
	base := "http://" + proxy.address()
	client := newPooledClient(t)
	proxy.every.Store(3)

	failed := 0
	for i := 1; i <= 9; i++ {
		_, err := post(client, base+peerCommandPath, "c")
		if err != nil {
			failed++
			require.Zero(t, i%3, "only every third reply is dropped, got call %d", i)
		} else {
			require.NotZero(t, i%3, "call %d should have been dropped", i)
		}
	}
	require.Equal(t, 3, failed)
	require.EqualValues(t, 3, proxy.droppedReplies.Load())
	require.EqualValues(t, 9, seenCount(seen, peerCommandPath))
}

// The PD proofs allow 3 fences per burst. Small commands between a dropped
// burst and its resubmission (the burst's fence, another node's depth poll)
// must not re-arm the drop, or each attempt of one burst can be lost until the
// cap trips and the burst goes unresolved.
func TestDropBeforeTickerSparesTheResubmission(t *testing.T) {
	upstream, seen := newEchoPeer(t)
	proxy := newReplyDropProxy(t, strings.TrimPrefix(upstream.URL, "http://"))
	base := "http://" + proxy.address()
	client := newPooledClient(t)
	burst := strings.Repeat("b", pdBodySize)
	ticker := startDropBefore(proxy)
	defer ticker.halt(proxy)

	dropped := func() bool { return proxy.droppedRequests.Load() > 0 }
	deadline := time.Now().Add(5 * time.Second)
	for !dropped() {
		require.True(t, time.Now().Before(deadline), "the ticker never dropped a command")
		_, _ = post(client, base+peerCommandPath, "poll")
		if dropped() {
			break
		}
		_, _ = post(client, base+peerCommandPath, burst)
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(10 * time.Millisecond)

	for _, small := range []string{"fence", "poll"} {
		got, err := post(client, base+peerCommandPath, small)
		require.NoError(t, err, "%s after the drop", small)
		require.Equal(t, "echo:"+small, got)
	}
	time.Sleep(20 * time.Millisecond)
	forwarded := seenCount(seen, peerCommandPath)
	_, err := post(client, base+peerCommandPath, burst)
	require.NoError(t, err, "the resubmission after the drop was dropped too")
	require.Equal(t, forwarded+1, seenCount(seen, peerCommandPath))
	require.EqualValues(t, 1, proxy.droppedRequests.Load())

	require.Eventually(t, func() bool { return proxy.dropBefore.Load() == 1 }, 2*time.Second, time.Millisecond,
		"the ticker arms again once a publish got through")
	_, err = post(client, base+peerCommandPath, burst)
	require.Error(t, err, "the next burst is dropped")
	require.EqualValues(t, 2, proxy.droppedRequests.Load())
}

// A dropped command reply reaches the caller of Node.Submit as ErrUncertain,
// while Raft traffic through the same proxies keeps the cluster healthy. Both
// nodes advertise a proxy so the test does not depend on who wins the election.
func TestReplyDropProxySurfacesErrUncertainFromNodeSubmit(t *testing.T) {
	const queue = "fault-proxy"
	proxies := make([]*replyDropProxy, 2)
	advertise := map[int]string{}
	for i := range proxies {
		proxies[i] = newReplyDropProxy(t, "")
		advertise[i] = proxies[i].address()
	}
	nodes := newTestClusterWith(t, 2, 2, 1, testClusterOptions{advertise: advertise})
	for i := range nodes {
		proxies[i].setTarget(nodes[i].config.Cluster.PeerListen)
	}
	for i := range nodes {
		_, err := openCluster(nodes[i].config, true)
		require.NoError(t, err)
	}
	for i := range nodes {
		nodes[i].start(t, false)
	}
	leader := waitShardLeader(t, nodes, queue, -1, false)
	follower := 1 - leader
	for i := range nodes {
		waitClusterBroker(t, &nodes[i])
	}
	describe, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: queue})
	require.NoError(t, err)
	submit := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		_, err := nodes[follower].node.Submit(ctx, queue, describe)
		return err
	}

	require.NoError(t, submit())
	before := proxies[leader].commands.Load()
	require.Positive(t, before, "the follower's command went through the leader's proxy")

	proxies[leader].drop.Store(1)
	err = submit()
	require.Error(t, err)
	require.True(t, errors.Is(err, cluster.ErrUncertain), "dropped reply must be ErrUncertain, got %v", err)
	require.EqualValues(t, 1, proxies[leader].droppedReplies.Load())
	require.EqualValues(t, 1, proxies[leader].forwarded.Load()-before, "the dropped command reached the leader")

	proxies[leader].dropBefore.Store(1)
	forwarded := proxies[leader].forwarded.Load()
	err = submit()
	require.True(t, errors.Is(err, cluster.ErrUncertain), "a request dropped before forwarding is also uncertain, got %v", err)
	require.EqualValues(t, 1, proxies[leader].droppedRequests.Load())
	require.Equal(t, forwarded, proxies[leader].forwarded.Load(), "the command never reached the leader")

	require.Positive(t, proxies[leader].passedOtherPaths.Load(), "raft traffic passed through the proxy")
	require.NoError(t, submit(), "the cluster still serves after the drops")
}

// newStreamPeer serves the streamed command shape: the tag byte is flushed at
// once, the frame follows when frames releases it, and the "MAC" rides in a
// trailer.
func newStreamPeer(t *testing.T) (srv *httptest.Server, frames chan struct{}, seen *atomic.Int64) {
	t.Helper()
	frames = make(chan struct{}, 8)
	seen = new(atomic.Int64)
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		seen.Add(1)
		w.Header().Set("Trailer", "X-Mac")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte{1})
		_ = http.NewResponseController(w).Flush()
		select {
		case <-frames:
		case <-r.Context().Done():
			return
		}
		_, _ = w.Write([]byte("frame"))
		w.Header().Set("X-Mac", "mac")
	}))
	t.Cleanup(srv.Close)
	return srv, frames, seen
}

// startStream posts a command and returns once the response headers arrived.
func startStream(t *testing.T, client *http.Client, url string) (*http.Response, error) {
	t.Helper()
	return client.Post(url+peerCommandAsyncPath, "application/octet-stream", strings.NewReader(strings.Repeat("c", pdBodySize)))
}

func TestReplyDropProxyStreamsTheTagBeforeTheFrame(t *testing.T) {
	upstream, frames, seen := newStreamPeer(t)
	proxy := newReplyDropProxy(t, strings.TrimPrefix(upstream.URL, "http://"))
	client := newPooledClient(t)
	client.Timeout = 10 * time.Second

	resp, err := startStream(t, client, "http://"+proxy.address())
	require.NoError(t, err)
	defer resp.Body.Close()
	tag := make([]byte, 1)
	_, err = io.ReadFull(resp.Body, tag)
	require.NoError(t, err, "the tag reaches the client while the leader holds the frame")
	require.Equal(t, byte(1), tag[0])
	frames <- struct{}{}
	rest, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, "frame", string(rest))
	require.Equal(t, "mac", resp.Trailer.Get("X-Mac"), "the trailer is relayed")
	require.EqualValues(t, 1, proxy.asyncCommands.Load())
	require.EqualValues(t, 1, proxy.publishesPassed.Load())
	require.EqualValues(t, 1, seen.Load())
}

func TestReplyDropProxyKillsAfterTagOrDiscardsTheFrame(t *testing.T) {
	upstream, frames, seen := newStreamPeer(t)
	proxy := newReplyDropProxy(t, strings.TrimPrefix(upstream.URL, "http://"))
	client := newPooledClient(t)
	client.Timeout = 10 * time.Second
	base := "http://" + proxy.address()
	proxy.every.Store(1)

	// First hit: the tag arrives, the connection dies before the frame exists.
	resp, err := startStream(t, client, base)
	require.NoError(t, err)
	tag := make([]byte, 1)
	_, err = io.ReadFull(resp.Body, tag)
	require.NoError(t, err)
	_, err = io.ReadAll(resp.Body)
	require.Error(t, err, "the stream is cut after the tag")
	resp.Body.Close()
	require.EqualValues(t, 1, proxy.asyncDroppedAccepted.Load())
	require.Zero(t, proxy.asyncDroppedFrames.Load())

	// Second hit: the frame reaches the proxy and is discarded with its trailer.
	// Two tokens, because the first hit's handler may still be waiting for one.
	frames <- struct{}{}
	frames <- struct{}{}
	resp, err = startStream(t, client, base)
	require.NoError(t, err)
	_, err = io.ReadFull(resp.Body, tag)
	require.NoError(t, err)
	_, err = io.ReadAll(resp.Body)
	require.Error(t, err, "the frame is dropped")
	resp.Body.Close()
	require.EqualValues(t, 1, proxy.asyncDroppedFrames.Load())
	require.EqualValues(t, 2, proxy.droppedReplies.Load())
	require.EqualValues(t, 2, seen.Load(), "both commands reached the leader")
	require.Zero(t, proxy.publishesPassed.Load(), "no dropped reply counts as a publish that got through")
}

func TestReplyDropProxyDropArmedDiscardsTheFrame(t *testing.T) {
	upstream, frames, _ := newStreamPeer(t)
	proxy := newReplyDropProxy(t, strings.TrimPrefix(upstream.URL, "http://"))
	client := newPooledClient(t)
	client.Timeout = 10 * time.Second
	proxy.drop.Store(1)
	frames <- struct{}{}

	resp, err := startStream(t, client, "http://"+proxy.address())
	require.NoError(t, err)
	defer resp.Body.Close()
	_, err = io.ReadAll(resp.Body)
	require.Error(t, err)
	require.EqualValues(t, 1, proxy.asyncDroppedFrames.Load(), "an armed drop always lets the leader finish first")
	require.Zero(t, proxy.asyncDroppedAccepted.Load())
}

func TestReplyDropProxyDropAsyncSparesCommands(t *testing.T) {
	upstream, frames, _ := newStreamPeer(t)
	proxy := newReplyDropProxy(t, strings.TrimPrefix(upstream.URL, "http://"))
	client := newPooledClient(t)
	base := "http://" + proxy.address()
	proxy.dropAsync.Store(1)

	frames <- struct{}{}
	frames <- struct{}{}
	got, err := post(client, base+peerCommandPath, "poll")
	require.NoError(t, err)
	require.Equal(t, "\x01frame", got, "a sync command does not take the streamed drop")
	require.Zero(t, proxy.droppedReplies.Load())

	resp, err := startStream(t, client, base)
	require.NoError(t, err)
	defer resp.Body.Close()
	_, err = io.ReadAll(resp.Body)
	require.Error(t, err)
	require.EqualValues(t, 1, proxy.asyncDroppedFrames.Load())
}

func TestReplyDropProxyDropsAStreamedRequestBeforeForwarding(t *testing.T) {
	upstream, frames, seen := newStreamPeer(t)
	proxy := newReplyDropProxy(t, strings.TrimPrefix(upstream.URL, "http://"))
	client := newPooledClient(t)
	client.Timeout = 10 * time.Second
	base := "http://" + proxy.address()
	proxy.dropBefore.Store(1)

	_, err := startStream(t, client, base)
	require.Error(t, err)
	require.Zero(t, seen.Load(), "nothing reached the leader")
	require.EqualValues(t, 1, proxy.asyncDroppedRequests.Load())
	require.EqualValues(t, 1, proxy.droppedRequests.Load())

	frames <- struct{}{}
	resp, err := startStream(t, client, base)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, "\x01frame", string(body))
}
