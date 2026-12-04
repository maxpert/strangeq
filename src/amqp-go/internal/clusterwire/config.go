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
	// raftPath carries snapshot messages only; see stream.go for the rest.
	raftPath       = "/strangeq/peer/v1/raft"
	commandPath    = "/strangeq/peer/v1/command"
	readPath       = "/strangeq/peer/v1/read"
	waitPath       = "/strangeq/peer/v1/wait"
	membershipPath = "/strangeq/peer/v1/membership"
	snapshotPath   = "/strangeq/peer/v1/snapshot"
	statusPath     = "/strangeq/peer/v1/status"
	// watchPath streams the status payload, then heartbeats, until the
	// serving process closes: see watch.go.
	watchPath = "/strangeq/peer/v1/watch"
	// mqttForwardPath carries a batch of MQTT publications for the receiver's
	// live deliveries only. It replaced the broadcast endpoints mqtt-live and
	// mqtt-live-shared, whose receivers also enqueued for persistent sessions:
	// old and new nodes reach no MQTT endpoint of each other.
	mqttForwardPath = "/strangeq/peer/v1/mqtt-forward"
	// MaxMQTTForwardBatch bounds the publications in one forward request.
	MaxMQTTForwardBatch = 256

	defaultTimeout      = 5 * time.Second
	defaultMaxBodyBytes = 32 << 20
	MaxWaitQueueBytes   = 1024
	// An assignment poll adds one tag byte to the 16-byte routing prefix and the request.
	maxWaitBodyBytes   = 17 + (8 << 10)
	maxStatusBodyBytes = 64 << 10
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

// HTTPStatusError reports a definitive peer HTTP response. Callers may use
// errors.As to distinguish a route-level 404 from ambiguous transport errors.
type HTTPStatusError struct {
	StatusCode int
}

func (e *HTTPStatusError) Error() string {
	return fmt.Sprintf("peer operation HTTP status %d", e.StatusCode)
}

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

type statusHandler interface {
	PeerStatus(context.Context) ([]byte, error)
}

type mqttForwardHandler interface {
	ReceiveMQTTForward(context.Context, []byte) ([]byte, error)
}

type Config struct {
	Listen             string
	ClusterID          string
	Token              string // 32 random bytes encoded as unpadded base64url.
	TLS                *tls.Config
	AllowInsecure      bool // Enable cleartext on numeric loopback when TLS is nil.
	Timeout            time.Duration
	MaxBodyBytes       int64
	ProtocolVersion    uint8 // Zero retains the original peer authentication domain.
	MinProtocolVersion uint8 // Minimum accepted peer protocol version; defaults to ProtocolVersion when unset.
	MaxProtocolVersion uint8 // Maximum accepted peer protocol version; defaults to ProtocolVersion when unset.
}

const (
	// ProtocolVersionBase is the first version whose Raft messages travel on
	// streams (stream.go). Versions 177 to 181 sent them as requests, which
	// no server accepts any more, so the two generations share no version.
	ProtocolVersionBase                  = 182
	ProtocolVersionAckAndClaim           = 183
	ProtocolVersionAssignments           = 184
	ProtocolVersionCompressedBodies      = 185
	ProtocolVersionSmallCompressedBodies = 186
)

// ValidateRaftProtocolBounds fences older replicas that could acknowledge
// new consensus commands without applying them. Generic transport tests can
// still use NormalizeProtocolVersionBounds without imposing a Raft epoch.
func ValidateRaftProtocolBounds(current, minimum, maximum uint8) error {
	minimum, _, err := NormalizeProtocolVersionBounds(current, minimum, maximum)
	if err != nil {
		return err
	}
	if minimum < ProtocolVersionBase {
		return fmt.Errorf("peer protocol minimum %d predates Raft streams (minimum %d)", minimum, ProtocolVersionBase)
	}
	return nil
}

// NormalizeProtocolVersionBounds resolves optional inclusive peer protocol
// bounds and verifies that the running protocol is inside them. Zero on both
// bounds keeps the historical strict-current behavior; a single zero makes
// that side default to the current version.
func NormalizeProtocolVersionBounds(current, minimum, maximum uint8) (minVersion, maxVersion uint8, err error) {
	if minimum == 0 && maximum == 0 {
		minimum, maximum = current, current
	} else {
		if minimum == 0 {
			minimum = current
		}
		if maximum == 0 {
			maximum = max(current, minimum)
		}
	}
	if minimum > maximum {
		return 0, 0, errors.New("invalid peer protocol version interval")
	}
	if current < minimum || current > maximum {
		return 0, 0, errors.New("peer protocol version outside accepted interval")
	}
	return minimum, maximum, nil
}

func deriveProtocolKey(baseKey []byte, version uint8) []byte {
	if version == 0 {
		return baseKey
	}
	scope := hmac.New(sha256.New, baseKey)
	label := "StrangeQ peer protocol"
	if version >= ProtocolVersionBase {
		// A previous binary can be configured to negotiate a future number.
		// It must still fail authentication if it lacks Raft streams.
		label = "StrangeQ peer protocol stream1"
	}
	_, _ = scope.Write([]byte(label))
	_, _ = scope.Write([]byte{version})
	return scope.Sum(nil)
}

func normalize(cfg Config) (Config, authenticator, error) {
	if cfg.ClusterID == "" || len(cfg.ClusterID) > 128 || strings.ContainsAny(cfg.ClusterID, "\t\r\n") {
		return cfg, authenticator{}, errors.New("invalid peer cluster ID")
	}
	key, err := base64.RawURLEncoding.Strict().DecodeString(cfg.Token)
	if err != nil || len(key) != 32 {
		return cfg, authenticator{}, errors.New("peer token must encode 32 bytes as unpadded base64url")
	}
	minProto, maxProto, err := NormalizeProtocolVersionBounds(cfg.ProtocolVersion, cfg.MinProtocolVersion, cfg.MaxProtocolVersion)
	if err != nil {
		return cfg, authenticator{}, err
	}
	cfg.MinProtocolVersion = minProto
	cfg.MaxProtocolVersion = maxProto
	keys := make([][]byte, int(maxProto)-int(minProto)+1)
	for v := int(minProto); v <= int(maxProto); v++ {
		keys[v-int(minProto)] = deriveProtocolKey(key, uint8(v))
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
	return cfg, authenticator{
		cluster:         cfg.ClusterID,
		protocolVersion: cfg.ProtocolVersion,
		minVersion:      minProto,
		maxVersion:      maxProto,
		keys:            keys,
	}, nil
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
