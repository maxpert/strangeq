package clusterwire

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3/raftpb"
)

type Client struct {
	config                    Config
	auth                      authenticator
	rpc, raft, wait, snapshot *http.Client
	ordered                   *http.Client
}

func NewClient(cfg Config) (*Client, error) {
	cfg, auth, err := normalize(cfg)
	if err != nil {
		return nil, err
	}
	return &Client{config: cfg, auth: auth, rpc: newHTTPClient(cfg), raft: newRaftHTTPClient(cfg), wait: newHTTPClient(cfg), snapshot: newSnapshotHTTPClient(cfg), ordered: newOrderedHTTPClient(cfg)}, nil
}

// raftPeerConns is the idle and total connection cap per peer for the Raft
// client. It matches the replication lanes (8 data plus the snapshot lane)
// with headroom, and keeping every connection idle avoids re-dialing each
// request.
const raftPeerConns = 48

// newRaftHTTPClient keeps raftPeerConns connections warm per peer; the default
// idle cap of 8 closed and re-dialed connections under concurrent lanes.
func newRaftHTTPClient(cfg Config) *http.Client {
	client := newHTTPClient(cfg)
	transport := client.Transport.(*http.Transport)
	transport.MaxIdleConnsPerHost = raftPeerConns
	transport.MaxConnsPerHost = raftPeerConns
	return client
}

// newOrderedHTTPClient gives streamed commands their own pool: each in-flight
// command holds a connection until its commit, so a window of them must not
// starve the ordinary command pool. Like newSnapshotHTTPClient, it leaves
// http.Client.Timeout at 0 so wait(waitCtx) can outlive cfg.Timeout; waiting
// for response headers before acceptance remains bounded by ResponseHeaderTimeout
// and the submit context.
func newOrderedHTTPClient(cfg Config) *http.Client {
	client := newHTTPClient(cfg)
	client.Timeout = 0
	transport := client.Transport.(*http.Transport)
	transport.MaxIdleConnsPerHost = asyncStreams
	transport.MaxConnsPerHost = asyncStreams
	transport.ResponseHeaderTimeout = cfg.Timeout
	return client
}

func newHTTPClient(cfg Config) *http.Client {
	connectTimeout := min(500*time.Millisecond, cfg.Timeout)
	dialer := &net.Dialer{Timeout: connectTimeout, KeepAlive: 30 * time.Second}
	return &http.Client{
		Transport: &http.Transport{
			DialContext:            dialer.DialContext,
			TLSClientConfig:        cfg.TLS.Clone(),
			TLSHandshakeTimeout:    connectTimeout,
			ForceAttemptHTTP2:      true,
			IdleConnTimeout:        30 * time.Second,
			MaxIdleConns:           128,
			MaxIdleConnsPerHost:    8,
			MaxConnsPerHost:        48,
			MaxResponseHeaderBytes: 16 << 10,
			DisableCompression:     true,
		},
		Timeout: cfg.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// newSnapshotHTTPClient has no client-wide timeout: snapshot callers bound each
// call with its own context (30 s chunks, 60 s final token), longer than the
// ordinary peer timeout.
func newSnapshotHTTPClient(cfg Config) *http.Client {
	client := newHTTPClient(cfg)
	client.Timeout = 0
	return client
}

func (c *Client) Raft(ctx context.Context, address string, group uint64, messages []*raftpb.Message) error {
	_, err := c.RaftStatus(ctx, address, group, messages)
	return err
}

// RaftStatus is Raft that also returns the receiver's response body: the peer
// pressure status when its handler provides one, otherwise empty.
func (c *Client) RaftStatus(ctx context.Context, address string, group uint64, messages []*raftpb.Message) ([]byte, error) {
	body, err := encodeBatch(group, messages, c.config.MaxBodyBytes)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnsent, err)
	}
	client := c.raft
	if hasSnapshotMessage(messages) {
		client = c.snapshot
	}
	return c.request(ctx, client, address, raftPath, body)
}

func (c *Client) Command(ctx context.Context, address string, body []byte) ([]byte, error) {
	return c.request(ctx, c.rpc, address, commandPath, body)
}

// CommandForGroup sends the group prefix and the caller's command as one
// request. The caller keeps body immutable until the call returns.
func (c *Client) CommandForGroup(ctx context.Context, address string, group uint64, body []byte) ([]byte, error) {
	var prefix [8]byte
	binary.BigEndian.PutUint64(prefix[:], group)
	return c.requestWithPrefix(ctx, c.rpc, address, commandPath, prefix[:], body)
}

// CommandForGroupAsync sends a group command on the two-phase path and returns
// once the leader accepted the entry into its log, before the commit.
//
// With a non-nil wait the entry was accepted. wait returns the reply frame
// (routing prefix and body) when the command commits; it must be called at most
// once, and any error from it leaves the outcome uncertain. The stream outlives
// ctx once the entry is accepted, so ctx may be cancelled before wait is called.
//
// With a nil wait and nil error the leader refused before its log and refusal is
// the verified reply frame. An error wrapping ErrUnsent or ErrAsyncUnsupported
// means nothing was proposed; any other error leaves the outcome uncertain. The
// caller keeps body immutable until the call returns.
func (c *Client) CommandForGroupAsync(ctx context.Context, address string, group uint64, body []byte) (wait func(context.Context) ([]byte, error), refusal []byte, err error) {
	cleartext := c.config.AllowInsecure && c.config.TLS == nil
	if err := validateAddress(address, false, cleartext); err != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrUnsent, err)
	}
	var prefix [8]byte
	binary.BigEndian.PutUint64(prefix[:], group)
	maxBody := c.config.MaxBodyBytes
	if int64(len(prefix)) > maxBody || int64(len(body)) > maxBody-int64(len(prefix)) {
		return nil, nil, fmt.Errorf("%w: %w", ErrUnsent, ErrTooLarge)
	}
	scheme := "https"
	if cleartext {
		scheme = "http"
	}
	target := url.URL{Scheme: scheme, Host: address, Path: commandAsyncPath}
	command := newCommandBody(prefix[:], body)
	defer command.Close()
	// The caller's ctx (bounded by c.config.Timeout) governs only the phase
	// before acceptance; after it the stream runs until its reply or waitCtx.
	acceptCtx := ctx
	var acceptCancel context.CancelFunc = func() {}
	if c.config.Timeout > 0 {
		acceptCtx, acceptCancel = context.WithTimeout(ctx, c.config.Timeout)
	}
	streamCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(acceptCtx, cancel)
	stopAccept := func() {
		stop()
		acceptCancel()
	}
	abandon := func(err error) (func(context.Context) ([]byte, error), []byte, error) {
		stopAccept()
		cancel()
		return nil, nil, err
	}
	req, err := http.NewRequestWithContext(streamCtx, http.MethodPost, target.String(), command)
	if err != nil {
		return abandon(fmt.Errorf("%w: %w", ErrUnsent, err))
	}
	req.ContentLength = int64(len(prefix) + len(body))
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/octet-stream")
	auth, err := c.auth.signRequestParts(req, prefix[:], body)
	if err != nil {
		return abandon(fmt.Errorf("%w: %w", ErrUnsent, err))
	}
	var connected atomic.Bool
	trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { connected.Store(true) }}
	response, err := c.ordered.Do(req.WithContext(httptrace.WithClientTrace(req.Context(), trace)))
	if err != nil {
		if !connected.Load() {
			err = fmt.Errorf("%w: %w", ErrUnsent, err)
		}
		return abandon(err)
	}
	if response.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
		response.Body.Close()
		switch response.StatusCode {
		case http.StatusTooManyRequests:
			err = fmt.Errorf("%w: peer operation HTTP status %d", ErrUnsent, response.StatusCode)
		case http.StatusNotFound:
			err = fmt.Errorf("%w: peer operation HTTP status %d", ErrAsyncUnsupported, response.StatusCode)
		default:
			err = fmt.Errorf("peer operation HTTP status %d", response.StatusCode)
		}
		return abandon(err)
	}
	var tag [1]byte
	if _, err := io.ReadFull(response.Body, tag[:]); err != nil {
		response.Body.Close()
		return abandon(err)
	}
	readFrame := func() ([]byte, error) {
		frame, err := io.ReadAll(io.LimitReader(response.Body, maxBody+1))
		response.Body.Close()
		if err != nil {
			return nil, err
		}
		if int64(len(frame)) > maxBody {
			return nil, ErrTooLarge
		}
		digest := sha256.New()
		_, _ = digest.Write(tag[:])
		_, _ = digest.Write(frame)
		if err := c.auth.verifyResponseDigest(response.Trailer, commandAsyncPath, auth, hex.EncodeToString(digest.Sum(nil))); err != nil {
			return nil, err
		}
		return frame, nil
	}
	switch tag[0] {
	case asyncRefused:
		defer stopAccept()
		defer cancel()
		frame, err := readFrame()
		if err != nil {
			return nil, nil, err
		}
		return nil, frame, nil
	case asyncAccepted:
		stopAccept()
		var once sync.Once
		var frame []byte
		var waitErr error
		return func(waitCtx context.Context) ([]byte, error) {
			once.Do(func() {
				defer cancel()
				defer context.AfterFunc(waitCtx, cancel)()
				frame, waitErr = readFrame()
				if waitErr != nil && waitCtx.Err() != nil {
					waitErr = waitCtx.Err()
				}
			})
			return frame, waitErr
		}, nil, nil
	default:
		response.Body.Close()
		return abandon(fmt.Errorf("invalid streamed command tag %d", tag[0]))
	}
}

func (c *Client) Read(ctx context.Context, address string, body []byte) ([]byte, error) {
	return c.request(ctx, c.rpc, address, readPath, body)
}

func (c *Client) Wait(ctx context.Context, address string, body []byte) ([]byte, error) {
	return c.request(ctx, c.wait, address, waitPath, body)
}

func (c *Client) Membership(ctx context.Context, address string, body []byte) ([]byte, error) {
	return c.request(ctx, c.rpc, address, membershipPath, body)
}

func (c *Client) Close() {
	c.rpc.CloseIdleConnections()
	c.raft.CloseIdleConnections()
	c.wait.CloseIdleConnections()
	c.snapshot.CloseIdleConnections()
	c.ordered.CloseIdleConnections()
}

func (c *Client) request(ctx context.Context, client *http.Client, address, path string, data []byte) ([]byte, error) {
	return c.requestWithPrefix(ctx, client, address, path, nil, data)
}

func (c *Client) requestWithPrefix(ctx context.Context, client *http.Client, address, path string, prefix, data []byte) ([]byte, error) {
	cleartext := c.config.AllowInsecure && c.config.TLS == nil
	if err := validateAddress(address, false, cleartext); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnsent, err)
	}
	maxBody := c.config.MaxBodyBytes
	maxReply := maxBody // a wait reply is an assignment page, larger than its request
	switch path {
	case waitPath:
		maxBody = min(maxBody, maxWaitBodyBytes)
	case snapshotPath:
		maxBody = min(maxBody, maxSnapshotBodyBytes)
		maxReply = maxBody
	}
	prefixBytes, dataBytes := int64(len(prefix)), int64(len(data))
	if prefixBytes > maxBody || dataBytes > maxBody-prefixBytes {
		return nil, fmt.Errorf("%w: %w", ErrUnsent, ErrTooLarge)
	}
	scheme := "https"
	if cleartext {
		scheme = "http"
	}
	target := url.URL{Scheme: scheme, Host: address, Path: path}
	var reader io.Reader
	if len(prefix) == 0 {
		reader = bytes.NewReader(data)
	} else {
		command := newCommandBody(prefix, data)
		defer command.Close()
		reader = command
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), reader)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnsent, err)
	}
	if len(prefix) != 0 {
		req.ContentLength = prefixBytes + dataBytes
	}
	// Leave replay decisions to the shard caller, which knows command identity.
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/octet-stream")
	auth, err := c.auth.signRequestParts(req, prefix, data)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnsent, err)
	}

	var connected atomic.Bool
	trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { connected.Store(true) }}
	response, err := client.Do(req.WithContext(httptrace.WithClientTrace(req.Context(), trace)))
	if err != nil {
		if !connected.Load() {
			return nil, fmt.Errorf("%w: %w", ErrUnsent, err)
		}
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
		if response.StatusCode == http.StatusTooManyRequests {
			// Admission refuses before the peer runs anything.
			return nil, fmt.Errorf("%w: peer operation HTTP status %d", ErrUnsent, response.StatusCode)
		}
		return nil, fmt.Errorf("peer operation HTTP status %d", response.StatusCode)
	}
	body, err := readPeerResponseBody(response, maxReply)
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > maxReply {
		return nil, ErrTooLarge
	}
	if err := c.auth.verifyResponse(response.Header, path, auth, body); err != nil {
		return nil, err
	}
	return body, nil
}

func readPeerResponseBody(response *http.Response, limit int64) ([]byte, error) {
	length := response.ContentLength
	if length > limit {
		return nil, ErrTooLarge
	}
	if length < 0 {
		return io.ReadAll(io.LimitReader(response.Body, limit+1))
	}
	body := make([]byte, int(length))
	if length == 0 && response.Body == http.NoBody {
		return body, nil
	}
	for offset := 0; offset < len(body); {
		n, err := response.Body.Read(body[offset:])
		offset += n
		if err == io.EOF {
			if offset != len(body) {
				return nil, io.ErrUnexpectedEOF
			}
			return body, nil
		}
		if err != nil {
			return nil, err
		}
	}
	// HTTP/2 can deliver the last payload bytes before the stream's end.
	// Let the transport finish checking framing and surface read errors.
	var extra [1]byte
	n, err := io.ReadFull(response.Body, extra[:])
	if n != 0 {
		if length == limit {
			return nil, ErrTooLarge
		}
		return nil, fmt.Errorf("peer response exceeds declared Content-Length %d", length)
	}
	if err != io.EOF {
		return nil, err
	}
	return body, nil
}
