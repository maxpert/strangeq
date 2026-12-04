package clusterwire

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"sync/atomic"
	"time"
)

// A watch is one long-lived stream per peer that ends when the peer's
// process does: frame 0 is the signed status payload (with the boot ID), then
// one heartbeat byte every watchHeartbeat. The watcher learns of a kill when
// the stream fails, not at the next poll, as a RabbitMQ node learns of
// nodedown from its distribution connection. Design: nodedown-fast.md and
// nodedown-fast-review.md.
const (
	watchHeartbeat = 250 * time.Millisecond
	// watchSilence is the watcher's read deadline: four heartbeats.
	watchSilence = 4 * watchHeartbeat
	// watchWriteDeadline bounds one frame's write; longer than watchSilence,
	// so a stalled reader is cut by its own deadline first.
	watchWriteDeadline = 2 * watchSilence
	// watchStreams caps the watches served at once: each holds its slot for
	// life, and a redial can overlap its predecessor's teardown.
	watchStreams = 64
)

// serveWatch streams frame 0 and heartbeats until the watcher leaves or the
// server closes. It runs under the request's own context, never the generic
// handler timeout, and extends its write deadline on every frame so the
// server's WriteTimeout never cuts it. Frame 0 is the status payload whatever
// the node's readiness: readiness is a field of it.
func (s *Server) serveWatch(w http.ResponseWriter, req *http.Request, auth credentials) {
	status, ok := s.handler.(statusHandler)
	if !ok {
		http.NotFound(w, req)
		return
	}
	ctx := req.Context()
	frame, err := status.PeerStatus(ctx)
	if err != nil || len(frame) > maxStatusBodyBytes {
		http.Error(w, "peer operation failed", http.StatusServiceUnavailable)
		return
	}
	control := http.NewResponseController(w)
	write := func(data ...[]byte) bool {
		if control.SetWriteDeadline(time.Now().Add(watchWriteDeadline)) != nil {
			return false
		}
		for _, d := range data {
			if _, err := w.Write(d); err != nil {
				return false
			}
		}
		return control.Flush() == nil
	}
	// The MAC covers frame 0 and rides in the header: a trailer never
	// arrives on an endless stream.
	s.auth.signResponse(w.Header(), watchPath, auth, nil, frame)
	w.Header().Set("Content-Type", "application/octet-stream")
	if control.SetWriteDeadline(time.Now().Add(watchWriteDeadline)) != nil {
		return
	}
	w.WriteHeader(http.StatusOK)
	if !write(binary.BigEndian.AppendUint32(nil, uint32(len(frame))), frame) { //nolint:gosec // frame <= maxStatusBodyBytes
		return
	}
	beats, stop := s.watchBeats(watchHeartbeat)
	defer stop()
	heartbeat := []byte{0}
	for {
		select {
		case <-ctx.Done():
			return
		case <-beats:
		}
		if !write(heartbeat) {
			return
		}
	}
}

// watchTicker is a watch's heartbeat clock: a tick every period.
func watchTicker(period time.Duration) (ticks <-chan time.Time, stop func()) {
	ticker := time.NewTicker(period)
	return ticker.C, ticker.Stop
}

// newWatchHTTPClient gives each watch its own connection: no pooling, so a
// stream's end is its connection's end, and no client-wide timeout, so the
// stream outlives cfg.Timeout. The response header timeout bounds the wait
// for frame 0.
//
//nolint:gocritic // cfg by value, as newHTTPClient and its siblings take it; built once per Client.
func newWatchHTTPClient(cfg Config) *http.Client {
	client := newHTTPClient(cfg)
	client.Timeout = 0
	transport := client.Transport.(*http.Transport)
	transport.DisableKeepAlives = true
	transport.ResponseHeaderTimeout = min(cfg.Timeout, watchSilence)
	return client
}

// WatchStream is an open, verified watch of one peer.
type WatchStream struct {
	// Status is frame 0, the peer's status payload, verified by its MAC.
	Status []byte
	// Remote is the IP and port the stream connected to: a check of the
	// peer's death dials it, not the catalog name, which may resolve
	// slowly or no more.
	Remote string

	body    io.ReadCloser
	ctx     context.Context
	cancel  context.CancelFunc
	silence *time.Timer
	silent  atomic.Bool
}

// Watch opens a watch of the peer at address and returns once frame 0 is
// verified. The stream ends when ctx ends, when Close is called, or when it
// fails; Wait reports which.
func (c *Client) Watch(ctx context.Context, address string) (*WatchStream, error) {
	candidates := c.protocolCandidates(address)
	for i, version := range candidates {
		stream, err, retryAuth := c.watchVersion(ctx, address, version, i+1 < len(candidates))
		if retryAuth {
			continue
		}
		if err == nil {
			c.rememberProtocol(address, version)
		}
		return stream, err
	}
	return nil, fmt.Errorf("peer operation HTTP status %d", http.StatusUnauthorized)
}

func (c *Client) watchVersion(ctx context.Context, address string, version uint8, canFallback bool) (*WatchStream, error, bool) {
	cleartext := c.config.AllowInsecure && c.config.TLS == nil
	if err := validateAddress(address, false, cleartext); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnsent, err), false
	}
	scheme := schemeHTTPS
	if cleartext {
		scheme = schemeHTTP
	}
	target := url.URL{Scheme: scheme, Host: address, Path: watchPath}
	streamCtx, cancel := context.WithCancel(ctx)
	stream := &WatchStream{ctx: streamCtx, cancel: cancel}
	stream.silence = time.AfterFunc(watchSilence, func() {
		stream.silent.Store(true)
		cancel()
	})
	fail := func(err error) (*WatchStream, error, bool) {
		stream.Close()
		return nil, err, false
	}
	req, err := http.NewRequestWithContext(streamCtx, http.MethodPost, target.String(), http.NoBody)
	if err != nil {
		return fail(fmt.Errorf("%w: %w", ErrUnsent, err))
	}
	req.ContentLength = 0
	auth, err := c.auth.signRequestPartsForVersion(req, nil, nil, version)
	if err != nil {
		return fail(fmt.Errorf("%w: %w", ErrUnsent, err))
	}
	trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
		stream.Remote = info.Conn.RemoteAddr().String()
	}}
	// The body becomes stream.body, which WatchStream.Close closes on every path.
	response, err := c.watch.Do(req.WithContext(httptrace.WithClientTrace(streamCtx, trace))) //nolint:bodyclose // closed by WatchStream.Close
	if err != nil {
		return fail(err)
	}
	stream.body = response.Body
	if response.StatusCode != http.StatusOK {
		if response.StatusCode == http.StatusUnauthorized && canFallback {
			stream.Close()
			return nil, nil, true
		}
		return fail(&HTTPStatusError{StatusCode: response.StatusCode})
	}
	var length [4]byte
	if _, err := io.ReadFull(response.Body, length[:]); err != nil {
		return fail(err)
	}
	size := binary.BigEndian.Uint32(length[:])
	if size > maxStatusBodyBytes {
		return fail(ErrTooLarge)
	}
	frame := make([]byte, size)
	if _, err := io.ReadFull(response.Body, frame); err != nil {
		return fail(err)
	}
	if err := c.auth.verifyResponse(response.Header, watchPath, auth, frame); err != nil {
		return fail(err)
	}
	stream.Status = frame
	stream.silence.Reset(watchSilence)
	return stream, nil, false
}

// ErrWatchSilent ends a stream that carried no heartbeat for watchSilence:
// this side's own deadline, which proves nothing about the peer.
var ErrWatchSilent = errors.New("peer watch fell silent")

// Wait blocks until the stream ends. lost reports an end this side did not
// cause: the peer's side failed it (EOF, reset, TLS or HTTP/2 error alike).
// Own ends, a canceled ctx, Close, or the silence deadline, are not losses.
func (w *WatchStream) Wait() (lost bool, err error) {
	defer w.Close()
	var buf [64]byte
	for {
		if _, err = w.body.Read(buf[:]); err != nil {
			switch {
			case w.silent.Load():
				return false, ErrWatchSilent
			case w.ctx.Err() != nil:
				return false, w.ctx.Err()
			}
			return true, err
		}
		w.silence.Reset(watchSilence)
	}
}

// Close ends the stream from this side.
func (w *WatchStream) Close() {
	w.silence.Stop()
	w.cancel()
	if w.body != nil {
		_ = w.body.Close()
	}
}
