package clusterwire

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3/raftpb"
)

type admission struct {
	slots chan struct{}
	bytes atomic.Int64
	limit int64
}

func newAdmission(parallel int, maxBody int64) *admission {
	return &admission{slots: make(chan struct{}, parallel), limit: 2*maxBody + (4 << 20)}
}

func (a *admission) reserve(size int64) bool {
	select {
	case a.slots <- struct{}{}:
	default:
		return false
	}
	if a.bytes.Add(size) > a.limit {
		a.release(size)
		return false
	}
	return true
}

func (a *admission) release(size int64) {
	a.bytes.Add(-size)
	<-a.slots
}

type Server struct {
	config     Config
	handler    Handler
	auth       authenticator
	replay     replayCache
	waitReplay replayCache
	mqttReplay replayCache
	server     *http.Server
	cancel     context.CancelFunc

	raftAdmission, commandAdmission, waitAdmission, membershipAdmission, snapshotAdmission *admission
	asyncAdmission, statusAdmission, mqttAdmission, watchAdmission                         *admission
	streamAdmission                                                                        *admission
	ctx                                                                                    context.Context
	streamCounters                                                                         [RaftStreamLanes]RaftStreamCounters

	streamIdle time.Duration
	// ackDelay is how long an accepted stream holds an ACK for frames under
	// streamAckBytesDue (streamAckDelay); tests replace it.
	ackDelay time.Duration
	// watchBeats is a watch's heartbeat clock (watchTicker); tests replace it
	// to drive heartbeats one at a time.
	watchBeats func(period time.Duration) (<-chan time.Time, func())
	// awaitSuperseded replaces a new stream's wait for the reader it
	// superseded (awaitReader).
	awaitSuperseded func(done <-chan struct{})
	streamMu        sync.Mutex
	streams         map[raftStreamKey]*acceptedStream
	streamsClosed   bool

	mu       sync.Mutex
	listener net.Listener
	closed   bool
	done     chan struct{}
	serveErr error
}

func NewServer(cfg Config, handler Handler) (*Server, error) {
	cfg, auth, err := normalize(cfg)
	if err != nil {
		return nil, err
	}
	if handler == nil {
		return nil, errors.New("missing peer handler")
	}
	cleartext := cfg.TLS == nil && cfg.AllowInsecure
	if !cleartext && (cfg.TLS == nil || (len(cfg.TLS.Certificates) == 0 && cfg.TLS.GetCertificate == nil && cfg.TLS.GetConfigForClient == nil)) {
		return nil, errors.New("peer listener requires a TLS server certificate")
	}
	if err := validateAddress(cfg.Listen, true, cleartext); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		config: cfg, handler: handler, auth: auth, ctx: ctx, cancel: cancel, done: make(chan struct{}),
		raftAdmission: newAdmission(raftRequests, cfg.MaxBodyBytes), commandAdmission: newAdmission(32, cfg.MaxBodyBytes),
		waitAdmission:       newAdmission(256, maxWaitBodyBytes),
		membershipAdmission: newAdmission(8, cfg.MaxBodyBytes),
		snapshotAdmission:   newAdmission(4, maxSnapshotBodyBytes),
		asyncAdmission:      newAdmission(asyncStreams, cfg.MaxBodyBytes),
		statusAdmission:     newAdmission(16, maxStatusBodyBytes),
		mqttAdmission:       newAdmission(16, cfg.MaxBodyBytes),
		watchAdmission:      newAdmission(watchStreams, 0),
		streamAdmission:     newAdmission(raftStreams, streamHelloBytes),
		streamIdle:          streamReadIdle,
		ackDelay:            streamAckDelay,
		watchBeats:          watchTicker,
	}
	s.server = &http.Server{
		Handler:           http.HandlerFunc(s.handle),
		TLSConfig:         cfg.TLS,
		ReadHeaderTimeout: min(2*time.Second, cfg.Timeout),
		ReadTimeout:       cfg.Timeout,
		WriteTimeout:      2 * cfg.Timeout,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    16 << 10,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	return s, nil
}

func (s *Server) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.listener != nil {
		return errors.New("peer listener already started or closed")
	}
	listener, err := net.Listen("tcp", s.config.Listen)
	if err != nil {
		return err
	}
	s.listener = listener
	go func() {
		defer close(s.done)
		if s.config.TLS == nil {
			s.serveErr = s.server.Serve(listener)
		} else {
			s.serveErr = s.server.ServeTLS(listener, "", "")
		}
	}()
	return nil
}

func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return nil
	}
	return s.listener.Addr()
}

func (s *Server) Close(ctx context.Context) error {
	s.mu.Lock()
	s.closed = true
	listener := s.listener
	if listener != nil {
		// The port refuses before the handlers end: a watcher that sees its
		// stream end then finds nothing listening, the proof of a closed
		// process. Closing here also covers Serve racing Shutdown before it
		// registers the listening socket.
		_ = listener.Close()
	}
	s.cancel()
	s.mu.Unlock()
	if listener == nil {
		return nil
	}
	// The streams end after the port refuses and before the handlers drain.
	streamErr := s.closeStreams(ctx)
	err := s.server.Shutdown(ctx)
	if err == nil {
		err = streamErr
	}
	if errors.Is(err, net.ErrClosed) {
		// Shutdown closes the listener again.
		err = nil
	}
	if err != nil {
		_ = s.server.Close()
		return err
	}
	select {
	case <-s.done:
		if !errors.Is(s.serveErr, http.ErrServerClosed) &&
			!errors.Is(s.serveErr, net.ErrClosed) {
			return s.serveErr
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Server) handle(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if req.URL.RawQuery != "" || req.URL.RawPath != "" {
		http.Error(w, "invalid peer path", http.StatusBadRequest)
		return
	}

	var quota *admission
	maxBody := s.config.MaxBodyBytes
	maxReply := maxBody // a wait reply is an assignment page, larger than its request
	replay := &s.replay
	switch req.URL.Path {
	case raftPath:
		quota = s.raftAdmission
	case raftStreamPath:
		quota = s.streamAdmission
		maxBody = streamHelloBytes
	case commandPath, readPath:
		quota = s.commandAdmission
	case commandAsyncPath:
		quota = s.asyncAdmission
	case waitPath:
		quota = s.waitAdmission
		maxBody = min(maxBody, maxWaitBodyBytes)
		replay = &s.waitReplay
	case membershipPath:
		quota = s.membershipAdmission
	case statusPath:
		quota = s.statusAdmission
		maxBody = min(maxBody, maxStatusBodyBytes)
		maxReply = maxBody
	case watchPath:
		quota = s.watchAdmission
		maxBody = 0
	case mqttForwardPath:
		quota = s.mqttAdmission
		maxReply = 4 * MaxMQTTForwardBatch
		replay = &s.mqttReplay
	case snapshotPath:
		quota = s.snapshotAdmission
		maxBody = min(maxBody, maxSnapshotBodyBytes)
		maxReply = maxBody
	default:
		http.NotFound(w, req)
		return
	}
	size := req.ContentLength
	if size < 0 {
		http.Error(w, "content length required", http.StatusLengthRequired)
		return
	}
	if size > maxBody {
		http.Error(w, "peer payload too large", http.StatusRequestEntityTooLarge)
		return
	}
	auth, ok := s.auth.verifyRequest(req, replay)
	if !ok {
		http.Error(w, "peer authorization failed", http.StatusUnauthorized)
		return
	}
	if !quota.reserve(size) {
		http.Error(w, "peer busy", http.StatusTooManyRequests)
		return
	}
	defer quota.release(size)
	body := make([]byte, size)
	if _, err := io.ReadFull(req.Body, body); err != nil || bodyDigest(body) != auth.digest {
		http.Error(w, "peer payload rejected", http.StatusBadRequest)
		return
	}
	switch req.URL.Path {
	case watchPath:
		s.serveWatch(w, req, auth)
		return
	case raftStreamPath:
		s.serveRaftStream(w, req, auth, body)
		return
	}
	timeout := s.config.Timeout
	if req.URL.Path == snapshotPath {
		timeout = extendHandlerDeadline(w, timeout)
	}
	ctx, cancel := context.WithTimeout(req.Context(), timeout)
	defer cancel()
	var prefix, output []byte
	var err error
	switch req.URL.Path {
	case commandPath:
		if parts, ok := s.handler.(commandPartsHandler); ok {
			prefix, output, err = parts.CommandParts(ctx, body)
		} else {
			output, err = s.handler.Command(ctx, body)
		}
	case commandAsyncPath:
		s.serveAsyncCommand(ctx, w, req, auth, body)
		return
	case readPath:
		switch reader := s.handler.(type) {
		case readPartsHandler:
			prefix, output, err = reader.ReadCommandParts(ctx, body)
		case readHandler:
			output, err = reader.ReadCommand(ctx, body)
		default:
			http.NotFound(w, req)
			return
		}
	case waitPath:
		waiter, ok := s.handler.(waitHandler)
		if !ok {
			http.NotFound(w, req)
			return
		}
		output, err = waiter.WaitCommand(ctx, body)
	case membershipPath:
		output, err = s.handler.Membership(ctx, body)
	case statusPath:
		statuser, ok := s.handler.(statusHandler)
		if !ok {
			http.NotFound(w, req)
			return
		}
		output, err = statuser.PeerStatus(ctx)
	case mqttForwardPath:
		receiver, ok := s.handler.(mqttForwardHandler)
		if !ok {
			http.NotFound(w, req)
			return
		}
		output, err = receiver.ReceiveMQTTForward(ctx, body)
	case snapshotPath:
		receiver, ok := s.handler.(snapshotChunkHandler)
		if !ok {
			http.Error(w, "snapshot chunks unsupported", http.StatusNotImplemented)
			return
		}
		chunk, decodeErr := decodeSnapshotChunk(body)
		if decodeErr != nil {
			http.Error(w, "invalid snapshot chunk", http.StatusBadRequest)
			return
		}
		var next uint64
		if next, err = receiver.SnapshotChunk(ctx, chunk); err == nil {
			output = binary.BigEndian.AppendUint64(nil, next)
		}
	case raftPath:
		// Only a snapshot message travels as a request: every other Raft
		// message has one way in, its sender's stream.
		group, messages, decodeErr := decodeBatch(body)
		if decodeErr != nil || !hasSnapshotMessage(messages) {
			http.Error(w, "invalid Raft batch", http.StatusBadRequest)
			return
		}
		longCtx, longCancel := context.WithTimeout(req.Context(), extendHandlerDeadline(w, s.config.Timeout))
		defer longCancel()
		if err = s.handler.Raft(longCtx, group, messages); err == nil {
			if status, ok := s.handler.(pressureHandler); ok {
				output = status.PressureStatus()
			}
		}
	}
	if err != nil {
		http.Error(w, "peer operation failed", http.StatusServiceUnavailable)
		return
	}
	prefixBytes, outputBytes := int64(len(prefix)), int64(len(output))
	if prefixBytes > maxReply || outputBytes > maxReply-prefixBytes {
		http.Error(w, "peer response too large", http.StatusServiceUnavailable)
		return
	}
	s.auth.signResponse(w.Header(), req.URL.Path, auth, prefix, output)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(prefixBytes+outputBytes, 10))
	w.WriteHeader(http.StatusOK)
	if len(prefix) != 0 {
		n, err := w.Write(prefix)
		if err != nil || n != len(prefix) || len(output) == 0 {
			return
		}
	}
	_, _ = w.Write(output)
}

// raftRequests caps the Raft frames and snapshot requests a server reads and
// admits at once; their bytes stay under the admission byte limit.
const raftRequests = 128

const (
	// asyncStreams caps the two-phase commands in flight per server and per
	// client pool: each holds its slot and connection until the commit.
	asyncStreams = 128

	asyncRefused  byte = 0
	asyncAccepted byte = 1
)

// serveAsyncCommand answers a command in two phases. The stream starts with a
// tag byte: asyncAccepted, flushed as soon as the handler reports the entry in
// the log, then the reply frame when it commits; or asyncRefused and the reply
// frame at once. The MAC covers the tag and the frame and rides in a trailer,
// because the first byte leaves before the frame exists. A failed wait ends the
// stream without a MAC, which the client reads as an uncertain outcome.
func (s *Server) serveAsyncCommand(ctx context.Context, w http.ResponseWriter, req *http.Request, auth credentials, body []byte) {
	handler, ok := s.handler.(asyncCommandHandler)
	if !ok {
		http.NotFound(w, req)
		return
	}
	started, err := handler.CommandAsync(ctx, body)
	if errors.Is(err, ErrAsyncUnsupported) {
		http.NotFound(w, req)
		return
	}
	if err != nil {
		http.Error(w, "peer operation failed", http.StatusServiceUnavailable)
		return
	}
	maxBody := s.config.MaxBodyBytes
	tag := asyncRefused
	if started.Wait != nil {
		tag = asyncAccepted
	} else if int64(len(started.Prefix)) > maxBody-1 || int64(len(started.Output)) > maxBody-1-int64(len(started.Prefix)) {
		http.Error(w, "peer response too large", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Trailer", headerMAC)
	w.WriteHeader(http.StatusOK)
	digest := sha256.New()
	write := func(data []byte) bool {
		_, _ = digest.Write(data)
		_, err := w.Write(data)
		return err == nil
	}
	if !write([]byte{tag}) {
		return
	}
	prefix, output := started.Prefix, started.Output
	if started.Wait != nil {
		_ = http.NewResponseController(w).Flush()
		if prefix, output, err = started.Wait(ctx); err != nil ||
			int64(len(prefix)) > maxBody-1 || int64(len(output)) > maxBody-1-int64(len(prefix)) {
			return
		}
	}
	if !write(prefix) || !write(output) {
		return
	}
	s.auth.signResponseDigest(w.Header(), req.URL.Path, auth, hex.EncodeToString(digest.Sum(nil)))
}

// snapshotHandlerTimeout covers the sender's 60 s final-token deadline, the
// longest snapshot call. A chunk or token install can outlast the ordinary
// peer timeout, so these handlers get their own context and write deadline.
const snapshotHandlerTimeout = 65 * time.Second

func extendHandlerDeadline(w http.ResponseWriter, timeout time.Duration) time.Duration {
	timeout = max(timeout, snapshotHandlerTimeout)
	// The server's own WriteTimeout would cut the reply of a slow handler.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(timeout + 5*time.Second))
	return timeout
}

func hasSnapshotMessage(messages []*raftpb.Message) bool {
	for _, m := range messages {
		if m.GetType() == raftpb.MsgSnap {
			return true
		}
	}
	return false
}
