// Package clusterwire carries authenticated Raft replication and forwarded
// broker operations over a single peer listener.
package clusterwire

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"go.etcd.io/raft/v3/raftpb"
)

const (
	raftPath       = "/strangeq/peer/v1/raft"
	commandPath    = "/strangeq/peer/v1/command"
	readPath       = "/strangeq/peer/v1/read"
	waitPath       = "/strangeq/peer/v1/wait"
	membershipPath = "/strangeq/peer/v1/membership"
	snapshotPath   = "/strangeq/peer/v1/snapshot"

	defaultTimeout      = 5 * time.Second
	defaultMaxBodyBytes = 32 << 20
	MaxWaitQueueBytes   = 1024
	// An assignment poll adds one tag byte to the 16-byte routing prefix and the request.
	maxWaitBodyBytes = 17 + (8 << 10)
)

// commandAsyncPath answers a group command in two phases on one stream: one
// byte once the leader's log accepted the entry, then the reply frame.
const commandAsyncPath = "/strangeq/peer/v1/command-async"

var (
	// ErrUnsent indicates the peer could not have executed the request. Other
	// transport errors leave the command outcome uncertain.
	ErrUnsent   = errors.New("peer request was not sent")
	ErrTooLarge = errors.New("cluster peer message exceeds its size limit")
	// ErrAsyncUnsupported means the peer authenticated but does not serve the
	// two-phase command path. Nothing was proposed.
	ErrAsyncUnsupported = errors.New("peer does not support streamed commands")
)

type Handler interface {
	Raft(context.Context, uint64, []*raftpb.Message) error
	Command(context.Context, []byte) ([]byte, error)
	Membership(context.Context, []byte) ([]byte, error)
}

// A pressure handler reports its journal pressure after a successful Raft
// batch. The status rides in the response body; nil sends nothing.
type pressureHandler interface {
	PressureStatus() []byte
}

// A command parts handler returns the consecutive, owned slices of one reply.
// The slices must remain immutable while the server signs and writes them.
type commandPartsHandler interface {
	CommandParts(context.Context, []byte) ([]byte, []byte, error)
}

// AsyncCommand is a leader's answer to a two-phase command. Wait is set once the
// entry was accepted into the log; it returns the reply frame (prefix, output)
// when the command commits, and an error only when the stream must be dropped.
// Without Wait the command was refused before the log and Prefix and Output hold
// the final reply frame.
type AsyncCommand struct {
	Wait           func(context.Context) (prefix, output []byte, err error)
	Prefix, Output []byte
}

// An async command handler starts a group command and returns once the leader
// accepted it or refused it, without waiting for the commit. The body carries
// the same group prefix as Command. ErrAsyncUnsupported answers 404.
type asyncCommandHandler interface {
	CommandAsync(context.Context, []byte) (AsyncCommand, error)
}

type readHandler interface {
	ReadCommand(context.Context, []byte) ([]byte, error)
}

// A read parts handler owns its consecutive reply slices until writing ends.
type readPartsHandler interface {
	ReadCommandParts(context.Context, []byte) ([]byte, []byte, error)
}

type waitHandler interface {
	WaitCommand(context.Context, []byte) ([]byte, error)
}

type Config struct {
	Listen          string
	ClusterID       string
	Token           string // 32 random bytes encoded as unpadded base64url.
	TLS             *tls.Config
	AllowInsecure   bool // Enable cleartext on numeric loopback when TLS is nil.
	Timeout         time.Duration
	MaxBodyBytes    int64
	ProtocolVersion uint8 // Zero retains the original peer authentication domain.
}

func normalize(cfg Config) (Config, authenticator, error) {
	if cfg.ClusterID == "" || len(cfg.ClusterID) > 128 || strings.ContainsAny(cfg.ClusterID, "\t\r\n") {
		return cfg, authenticator{}, errors.New("invalid peer cluster ID")
	}
	key, err := base64.RawURLEncoding.Strict().DecodeString(cfg.Token)
	if err != nil || len(key) != 32 {
		return cfg, authenticator{}, errors.New("peer token must encode 32 bytes as unpadded base64url")
	}
	if cfg.ProtocolVersion != 0 {
		scope := hmac.New(sha256.New, key)
		_, _ = scope.Write([]byte("StrangeQ peer protocol"))
		_, _ = scope.Write([]byte{cfg.ProtocolVersion})
		key = scope.Sum(nil)
	}
	if cfg.Timeout < 0 || cfg.MaxBodyBytes < 0 || cfg.MaxBodyBytes > 1<<30 {
		return cfg, authenticator{}, errors.New("invalid peer timeout or body limit")
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = defaultTimeout
	}
	if cfg.MaxBodyBytes == 0 {
		cfg.MaxBodyBytes = defaultMaxBodyBytes
	}
	if cfg.TLS != nil {
		cfg.TLS = cfg.TLS.Clone()
		if cfg.TLS.InsecureSkipVerify {
			return cfg, authenticator{}, errors.New("peer TLS requires certificate verification")
		}
		cfg.TLS.MinVersion = max(tls.VersionTLS12, cfg.TLS.MinVersion)
		if cfg.TLS.MaxVersion != 0 && cfg.TLS.MaxVersion < cfg.TLS.MinVersion {
			return cfg, authenticator{}, errors.New("invalid peer TLS version interval")
		}
	}
	return cfg, authenticator{cluster: cfg.ClusterID, key: key}, nil
}

func validateAddress(address string, listener, cleartext bool) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("peer address must be host:port: %w", err)
	}
	numericPort, err := strconv.ParseUint(port, 10, 16)
	if err != nil || (!listener && (numericPort == 0 || host == "")) ||
		strings.ContainsAny(host, " /?#@\r\n\t") {
		return errors.New("invalid peer address")
	}
	if cleartext && !net.ParseIP(host).IsLoopback() {
		return errors.New("cleartext peer address must be numeric loopback")
	}
	return nil
}
