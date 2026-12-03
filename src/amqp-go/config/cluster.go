package config

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterwire"
)

// The journal quota bounds how many bytes the Raft journal may retain on disk.
// 0 selects the default, which is also the upper bound.
const (
	DefaultJournalQuotaBytes int64 = 8 << 30
	MinJournalQuotaBytes     int64 = 1 << 30
)

// clusterEnvelopeOverheadBytes is the largest envelope prefix around the properties header:
// 1 type + 1 exchange len + 1 key len + 4 header len, then exchange and key (255 each), per server/cluster_message.go.
const clusterEnvelopeOverheadBytes = 7 + 255 + 255

type ClusterConfig struct {
	Local                     bool     `json:"local"`
	ID                        string   `json:"id"`
	NodeID                    uint64   `json:"node_id"`
	PeerAddress               string   `json:"peer_address"`
	PeerListen                string   `json:"peer_listen"`
	Seeds                     []string `json:"seeds"`
	Discovery                 []string `json:"discovery"`
	Shards                    uint64   `json:"shards"`
	JournalQuotaBytes         int64    `json:"journal_quota_bytes"`
	TokenFile                 string   `json:"token_file"`
	PeerCertFile              string   `json:"peer_cert_file"`
	PeerKeyFile               string   `json:"peer_key_file"`
	PeerCAFile                string   `json:"peer_ca_file"`
	AllowLoopbackPlaintext    bool     `json:"allow_loopback_plaintext"`
	MinPeerProtocolVersion    uint8    `json:"min_peer_protocol_version"`
	MaxPeerProtocolVersion    uint8    `json:"max_peer_protocol_version"`
	ExperimentalRaftRangeSync bool     `json:"experimental_raft_range_sync"`
	// RaftJournalSyncDepth is the number of fdatasync calls the strict raft
	// journal keeps in flight. Zero means 2; 1 syncs one frame at a time.
	RaftJournalSyncDepth                    int  `json:"raft_journal_sync_depth"`
	ExperimentalAckAndClaim                 bool `json:"experimental_ack_and_claim"`
	ExperimentalAssignments                 bool `json:"experimental_assignments"`
	ExperimentalReplicaBodies               bool `json:"experimental_replica_bodies"`
	ExperimentalRaftJournalDualStream       bool `json:"experimental_raft_journal_dual_stream"`
	ExperimentalJournalBodyCompression      bool `json:"experimental_journal_body_compression"`
	ExperimentalJournalSmallBodyCompression bool `json:"experimental_journal_small_body_compression"`
}

func (c *ClusterConfig) peerProtocolVersion() uint8 {
	version := uint8(clusterwire.ProtocolVersionBase)
	if c.ExperimentalAckAndClaim {
		version = clusterwire.ProtocolVersionAckAndClaim
	}
	if c.ExperimentalAssignments {
		version = clusterwire.ProtocolVersionAssignments
	}
	if c.ExperimentalJournalBodyCompression {
		version = clusterwire.ProtocolVersionCompressedBodies
	}
	if c.ExperimentalJournalSmallBodyCompression {
		version = clusterwire.ProtocolVersionSmallCompressedBodies
	}
	return version
}

// MultiNode reports whether this configuration joins a multi-node cluster
// with explicit cluster.id, seeds, and peer transport. When false, the
// broker runs the unified Raft journal in single-node local mode.
func (c ClusterConfig) MultiNode() bool { return c.ID != "" }

func (c ClusterConfig) Enabled() bool { return c.Local || c.ID != "" }

// JournalQuota resolves JournalQuotaBytes, mapping 0 to the default.
func (c ClusterConfig) JournalQuota() int64 {
	if c.JournalQuotaBytes == 0 {
		return DefaultJournalQuotaBytes
	}
	return c.JournalQuotaBytes
}

func (c ClusterConfig) validateJournalQuota() error {
	if q := c.JournalQuota(); q < MinJournalQuotaBytes || q > DefaultJournalQuotaBytes {
		return fmt.Errorf("cluster.journal_quota_bytes must be 0 (default %d) or between %d and %d, got %d",
			DefaultJournalQuotaBytes, MinJournalQuotaBytes, DefaultJournalQuotaBytes, c.JournalQuotaBytes)
	}
	return nil
}

// validateClusterMessageSize keeps server.max_message_size below what a queue can admit once the
// cluster header (bounded by the AMQP frame max) is added, so oversize publishes get the 406 before routing.
func (c *AMQPConfig) validateClusterMessageSize() error {
	limit := int64(clusterqueue.MaxPublishEnvelopeBytes) - int64(c.Server.MaxFrameSize) - clusterEnvelopeOverheadBytes
	if c.Server.MaxMessageSize > limit {
		return fmt.Errorf("server.max_message_size must be at most %d in unified Raft mode (queue envelope limit %d minus server.max_frame_size %d minus envelope overhead %d), got %d",
			limit, clusterqueue.MaxPublishEnvelopeBytes, c.Server.MaxFrameSize, clusterEnvelopeOverheadBytes, c.Server.MaxMessageSize)
	}
	return nil
}

func (c *AMQPConfig) validateCluster() error {
	cfg := c.Cluster
	protocol := cfg.peerProtocolVersion()
	if err := clusterwire.ValidateRaftProtocolBounds(protocol, cfg.MinPeerProtocolVersion, cfg.MaxPeerProtocolVersion); err != nil {
		return fmt.Errorf("cluster peer protocol bounds: %w", err)
	}
	if err := cfg.validateJournalQuota(); err != nil {
		return err
	}
	if err := c.validateClusterMessageSize(); err != nil {
		return err
	}
	if cfg.Shards > 1024 {
		return errors.New("cluster permits at most 1024 shards")
	}
	if cfg.RaftJournalSyncDepth < 0 || cfg.RaftJournalSyncDepth > 8 {
		return errors.New("raft_journal_sync_depth must be between 0 and 8")
	}
	if cfg.ExperimentalRaftJournalDualStream && !cfg.ExperimentalRaftRangeSync {
		return errors.New("experimental_raft_journal_dual_stream requires experimental_raft_range_sync")
	}
	if cfg.ExperimentalAssignments && cfg.ExperimentalAckAndClaim {
		return errors.New("experimental_assignments requires its own storage mode")
	}
	if cfg.ExperimentalReplicaBodies && !cfg.ExperimentalAssignments {
		return errors.New("experimental_replica_bodies requires experimental_assignments")
	}
	if cfg.ExperimentalJournalBodyCompression && !cfg.ExperimentalAssignments {
		return errors.New("experimental_journal_body_compression requires experimental_assignments")
	}
	if cfg.ExperimentalJournalSmallBodyCompression && !cfg.ExperimentalJournalBodyCompression {
		return errors.New("experimental_journal_small_body_compression requires experimental_journal_body_compression")
	}
	if !cfg.MultiNode() {
		if len(cfg.Seeds) != 0 || len(cfg.Discovery) != 0 {
			return errors.New("local cluster cannot configure seeds or discovery")
		}
		if cfg.PeerAddress == "" {
			if cfg.NodeID != 0 {
				return errors.New("cluster.id is required with cluster.node_id")
			}
			if cfg.PeerListen != "" || cfg.TokenFile != "" || cfg.PeerCertFile != "" || cfg.PeerKeyFile != "" || cfg.PeerCAFile != "" || cfg.AllowLoopbackPlaintext {
				return errors.New("local peer activation requires peer_address with transport settings")
			}
			return nil
		}
	}
	if (cfg.MultiNode() && cfg.NodeID == 0) || cfg.PeerAddress == "" || cfg.TokenFile == "" {
		return errors.New("cluster requires node_id, peer_address, token_file, and at most 1024 shards")
	}
	if cfg.MultiNode() && (len(cfg.Seeds) < 1 || len(cfg.Seeds) > 3) {
		return errors.New("cluster requires one to three original voters in seeds")
	}
	if !validAdvertisedAddress(cfg.PeerAddress) {
		return errors.New("cluster peer_address must be host:port")
	}
	if cfg.PeerCertFile == "" || cfg.PeerKeyFile == "" {
		if !cfg.AllowLoopbackPlaintext || cfg.PeerCertFile != "" || cfg.PeerKeyFile != "" || cfg.PeerCAFile != "" {
			return errors.New("peer TLS requires both peer_cert_file and peer_key_file")
		}
		if !isLoopback(cfg.PeerAddress) || (cfg.PeerListen != "" && !isLoopback(cfg.PeerListen)) {
			return errors.New("plaintext cluster addresses require numeric loopback")
		}
	}
	for _, entry := range cfg.Seeds {
		_, addr, err := ParseClusterSeed(entry)
		if err != nil {
			return err
		}
		if cfg.PeerCertFile == "" && !isLoopback(addr) {
			return errors.New("plaintext cluster seeds require numeric loopback")
		}
	}
	for _, addr := range cfg.Discovery {
		if !validAdvertisedAddress(addr) {
			return errors.New("cluster discovery addresses must be host:port")
		}
		if cfg.PeerCertFile == "" && !isLoopback(addr) {
			return errors.New("plaintext cluster discovery requires numeric loopback")
		}
	}
	return nil
}

func isLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	return err == nil && net.ParseIP(host).IsLoopback()
}

func ParseClusterSeed(seed string) (uint64, string, error) {
	number, addr, found := strings.Cut(seed, "@")
	id, err := strconv.ParseUint(number, 10, 64)
	if !found || err != nil || id == 0 || !validAdvertisedAddress(addr) {
		return 0, "", errors.New("cluster seed must be a positive node ID followed by @host:port")
	}
	return id, addr, nil
}

func validAdvertisedAddress(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" || strings.ContainsAny(host, " /?#@\t\r\n") {
		return false
	}
	n, err := strconv.ParseUint(port, 10, 16)
	return err == nil && n != 0
}
