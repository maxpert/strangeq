package cluster

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	pb "go.etcd.io/raft/v3/raftpb"
)

const peerActivationFile = "peer-activation-v2.msgp"

// peerProtocolBase excludes replicas that lack the current Raft commands.
const peerProtocolBase = clusterwire.ProtocolVersionBase

type peerTransport struct {
	client     *clusterwire.Client
	server     *clusterwire.Server
	activation peerActivation
	ready      atomic.Bool
}

// OpenLocal opens a generated, durable one-voter lineage on the ordinary Raft
// journal. No peer socket or client exists until ActivatePeers succeeds.
func OpenLocal(cfg Config) (*Node, error) {
	activation := cfg
	cfg.local = true
	cfg.localPeerEndpointConfigured = activation.Peer.Address != ""
	if cfg.Directory == "" || cfg.NewMachine == nil {
		return nil, errors.New("local node requires storage directory and machine")
	}
	if err := refuseOlderFormat(cfg.Directory); err != nil {
		return nil, err
	}
	if cfg.Shards > 1024 {
		return nil, errors.New("local node permits at most 1024 shards")
	}
	name := journalIdentityFile
	if cfg.ExperimentalJournalSmallBodyCompression {
		name = smallBodyJournalIdentityFile
	}
	raw, err := os.ReadFile(filepath.Join(cfg.Directory, name))
	reopened := err == nil
	if err == nil {
		var prior identity
		if decodeWire(raw, &prior) != nil || !prior.Local || !clusterraft.ValidMemberID(prior.Peer.ID) || prior.Peer.Address != "" || prior.Cluster == "" || prior.Shards == 0 || prior.Shards > 1024 || len(prior.Seeds) != 1 || prior.Seeds[0] != prior.Peer || prior.Nonce != "" {
			return nil, errors.New("invalid persistent local identity")
		}
		if (cfg.ClusterID != "" && cfg.ClusterID != prior.Cluster) || (cfg.Peer.ID != 0 && cfg.Peer.ID != prior.Peer.ID) || (cfg.Shards != 0 && cfg.Shards != prior.Shards) {
			return nil, errors.New("persistent local identity does not match configuration")
		}
		cfg.ClusterID, cfg.Peer, cfg.Shards = prior.Cluster, prior.Peer, prior.Shards
	} else if errors.Is(err, os.ErrNotExist) {
		entries, readErr := os.ReadDir(cfg.Directory)
		if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
			return nil, readErr
		}
		if !freshStorageDirectory(entries) {
			return nil, errors.New("local directory exists without its persistent identity")
		}
		// A caller may verify identity on reopen, but cannot choose a new lineage.
		if cfg.ClusterID != "" || cfg.Peer.ID != 0 {
			return nil, errors.New("fresh local identity must be generated")
		}
		var entropy [24]byte
		if _, err := rand.Read(entropy[:]); err != nil {
			return nil, err
		}
		cfg.ClusterID = hex.EncodeToString(entropy[:16])
		cfg.Peer = Peer{ID: binary.BigEndian.Uint64(entropy[16:]) & ((1 << 63) - 1)}
		if !clusterraft.ValidMemberID(cfg.Peer.ID) {
			cfg.Peer.ID = 1
		}
		if cfg.Shards == 0 {
			cfg.Shards = defaultShards
		}
	} else {
		return nil, err
	}
	intentPath := filepath.Join(cfg.Directory, peerActivationFile)
	priorPeerActivation := false
	if cfg.localPeerEndpointConfigured {
		// The endpoint requires strict recovery even if activation is new.
		cfg.ProcessDurability = false
		intent, err := os.ReadFile(intentPath)
		if err == nil {
			priorPeerActivation = true
			var want peerActivation
			if decodeWire(intent, &want) != nil || want.Peer.ID != cfg.Peer.ID || !validAddress(want.Peer.Address) || want.Listen == "" {
				return nil, errors.New("invalid persistent peer activation")
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	} else if err := requireNoPeerActivation(intentPath); err != nil {
		return nil, err
	}
	cfg.Seeds = []Peer{{ID: cfg.Peer.ID}}
	cfg.Listen, cfg.Token, cfg.TLS = "", "", nil
	cfg.Discovery = nil
	n, err := open(cfg, false)
	if err != nil {
		return nil, err
	}
	if reopened && !priorPeerActivation && cfg.RecoverStandaloneMessages {
		if err := n.discardStandaloneTransientMessages(); err != nil {
			_ = n.Close()
			return nil, fmt.Errorf("recover standalone AMQP messages: %w", err)
		}
		if err := n.deleteStandaloneTransientQueues(); err != nil {
			_ = n.Close()
			return nil, fmt.Errorf("delete standalone transient AMQP queues: %w", err)
		}
	}
	if cfg.localPeerEndpointConfigured {
		if err := n.ActivatePeers(activation); err != nil {
			_ = n.Close()
			return nil, err
		}
	}
	return n, nil
}

func (n *Node) discardStandaloneTransientMessages() error {
	command, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DiscardTransientMessages})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(n.ctx, time.Minute)
	defer cancel()
	_, err = submitEachShard(ctx, n.cfg.Shards, func(ctx context.Context, shard uint64) ([]byte, error) {
		group := n.group(shard)
		if group == nil {
			return nil, fmt.Errorf("shard %d is unavailable", shard)
		}
		ticker := time.NewTicker(40 * time.Millisecond)
		defer ticker.Stop()
		for group.Leader() != n.cfg.Peer.ID {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-ticker.C:
			}
		}
		reply, err := group.Propose(ctx, command)
		if err != nil {
			return nil, err
		}
		result, err := clusterqueue.DecodeResponse(reply)
		if err != nil {
			return nil, err
		}
		return nil, result.Err()
	})
	return err
}

// deleteStandaloneTransientQueues deletes the queues a restart does not keep:
// non-durable queues and exclusive ones, whose owning connections ended with
// the previous process. RabbitMQ deletes a node's transient classic queues
// when its metadata store starts (rabbit_khepri.erl init/1 calls
// rabbit_amqqueue:delete_transient_queues_on_node/1).
func (n *Node) deleteStandaloneTransientQueues() error {
	list, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.ListQueues})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(n.ctx, time.Minute)
	defer cancel()
	_, err = submitEachShard(ctx, n.cfg.Shards, func(ctx context.Context, shard uint64) ([]byte, error) {
		group := n.group(shard)
		if group == nil {
			return nil, fmt.Errorf("shard %d is unavailable", shard)
		}
		reply, err := group.Propose(ctx, list)
		if err != nil {
			return nil, err
		}
		listed, err := clusterqueue.DecodeResponse(reply)
		if err != nil {
			return nil, err
		}
		if err := listed.Err(); err != nil {
			return nil, err
		}
		for _, queue := range listed.Queues {
			if queue.QueueSpec.Durable && !queue.QueueSpec.Exclusive {
				continue
			}
			command, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{
				Kind: clusterqueue.DeleteQueue, Queue: queue.Name, Incarnation: queue.Incarnation,
			})
			if err != nil {
				return nil, err
			}
			reply, err := group.Propose(ctx, command)
			if err != nil {
				return nil, err
			}
			deleted, err := clusterqueue.DecodeResponse(reply)
			if err != nil {
				return nil, err
			}
			if err := deleted.Err(); err != nil {
				return nil, err
			}
		}
		return nil, nil
	})
	return err
}

func requireNoPeerActivation(path string) error {
	// A dangling link still occupies the intent path.
	_, err := os.Lstat(path)
	if err == nil {
		return errors.New("persistent peer activation requires peer credentials and matching endpoint configuration")
	}
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return fmt.Errorf("check persistent peer activation: %w", err)
}

// Identity returns the immutable lineage and node ID for peer enrollment.
func (n *Node) Identity() (string, uint64) { return n.cfg.ClusterID, n.cfg.Peer.ID }

func peerWireConfig(cfg Config) clusterwire.Config {
	w := clusterwire.Config{
		ProtocolVersion:    peerProtocolBase,
		MinProtocolVersion: cfg.MinProtocolVersion,
		MaxProtocolVersion: cfg.MaxProtocolVersion,
		Listen:             cfg.Listen,
		ClusterID:          cfg.ClusterID,
		Token:              cfg.Token,
		TLS:                cfg.TLS,
		AllowInsecure:      cfg.AllowInsecure,
		Timeout:            cmp.Or(cfg.peerTimeout, requestTimeout+time.Second),
		MaxBodyBytes:       maxWireBytes,
	}
	if cfg.ExperimentalAckAndClaim {
		w.ProtocolVersion = clusterwire.ProtocolVersionAckAndClaim
	}
	if cfg.ExperimentalAssignments {
		w.ProtocolVersion = clusterwire.ProtocolVersionAssignments
	}
	if cfg.ExperimentalJournalBodyCompression {
		w.ProtocolVersion = clusterwire.ProtocolVersionCompressedBodies
	}
	if cfg.ExperimentalJournalSmallBodyCompression {
		w.ProtocolVersion = clusterwire.ProtocolVersionSmallCompressedBodies
	}
	return w
}

func (n *Node) peerClient() *clusterwire.Client {
	if transport := n.transport.Load(); transport != nil {
		return transport.client
	}
	return n.client
}
func (n *Node) peerAddress() string {
	if transport := n.transport.Load(); transport != nil {
		return transport.activation.Peer.Address
	}
	return n.cfg.Peer.Address
}

// ActivatePeers activates authenticated transport on an existing local lineage.
// The durable intent precedes exposure; enrollment stays closed until the seed
// endpoint commits. Failed binds and interrupted commits can retry the same intent.
func (n *Node) ActivatePeers(options Config) error {
	n.activationMu.Lock()
	defer n.activationMu.Unlock()
	if !n.cfg.local {
		return errors.New("peer activation requires a local node")
	}
	if n.ctx.Err() != nil {
		return ErrUnavailable
	}
	if !validAddress(options.Peer.Address) {
		return errors.New("peer activation requires a valid advertised address")
	}
	if options.ClusterID != "" && options.ClusterID != n.cfg.ClusterID || options.Peer.ID != 0 && options.Peer.ID != n.cfg.Peer.ID {
		return errors.New("peer activation cannot change persistent identity")
	}
	if options.Listen == "" {
		options.Listen = options.Peer.Address
	}
	want := peerActivation{Peer: Peer{ID: n.cfg.Peer.ID, Address: options.Peer.Address}, Listen: options.Listen}
	if active := n.transport.Load(); active != nil {
		if active.activation != want {
			return errors.New("peer activation cannot change endpoint")
		}
		return nil
	}
	options.ClusterID = n.cfg.ClusterID
	options.ExperimentalAckAndClaim = n.cfg.ExperimentalAckAndClaim
	options.ExperimentalAssignments = n.cfg.ExperimentalAssignments
	options.ExperimentalJournalBodyCompression = n.cfg.ExperimentalJournalBodyCompression
	options.ExperimentalJournalSmallBodyCompression = n.cfg.ExperimentalJournalSmallBodyCompression
	if options.MinProtocolVersion == 0 {
		options.MinProtocolVersion = n.cfg.MinProtocolVersion
	}
	if options.MaxProtocolVersion == 0 {
		options.MaxProtocolVersion = n.cfg.MaxProtocolVersion
	}
	wcfg := peerWireConfig(options)
	if err := clusterwire.ValidateRaftProtocolBounds(wcfg.ProtocolVersion, wcfg.MinProtocolVersion, wcfg.MaxProtocolVersion); err != nil {
		return err
	}
	client, err := clusterwire.NewClient(wcfg)
	if err != nil {
		return err
	}
	transport := &peerTransport{client: client, activation: want}
	server, err := clusterwire.NewServer(wcfg, &activationHandler{node: n, transport: transport})
	if err != nil {
		client.Close()
		return err
	}
	transport.server = server
	failed := true
	defer func() {
		if failed {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = server.Close(ctx)
			client.Close()
			n.transport.Store(nil)
		}
	}()
	if err := preparePeerActivationIntent(n.path(peerActivationFile), want, syncStorageDirectory); err != nil {
		return err
	}
	// The intent is durable before the one-way policy upgrade. A failed
	// upgrade, bind or endpoint commit cannot restore relaxed journal writes.
	if err := n.journal.RequireFullDurability(); err != nil {
		return fmt.Errorf("activate peer durability: %w", err)
	}
	if err := server.Start(); err != nil {
		return fmt.Errorf("activate peer listener: %w", err)
	}
	n.transport.Store(transport)
	// Group open replays the durable committed catalog before returning. An
	// established endpoint needs no new quorum operation on cold restart.
	recovered := n.catalog.view()
	if endpoint := address(recovered, n.cfg.Peer.ID); endpoint != "" {
		if endpoint != want.Peer.Address {
			return errors.New("committed peer endpoint does not match activation")
		}
		n.install(recovered)
		if address(n.view(), n.cfg.Peer.ID) != want.Peer.Address {
			return errors.New("committed peer endpoint could not be installed")
		}
		transport.ready.Store(true)
		failed = false
		return nil
	}
	ctx, cancel := context.WithTimeout(n.ctx, requestTimeout)
	defer cancel()
	raw, err := n.submit(ctx, catalogID, encodeWire(&catalogCommand{ActivateSeed: &want.Peer}))
	if err != nil {
		return err
	}
	reply, err := decodeCatalogReply(raw)
	if err != nil || reply.Error != "" {
		return errors.New("catalog rejected peer activation")
	}
	n.install(reply.View.view())
	if address(n.view(), n.cfg.Peer.ID) != want.Peer.Address {
		return errors.New("committed peer endpoint could not be installed")
	}
	transport.ready.Store(true)
	failed = false
	return nil
}

// preparePeerActivationIntent publishes a fresh intent or durably re-fences a
// matching retry. A prior link may be visible even though its directory sync
// failed, so visibility alone cannot authorize the durability latch or listener.
func preparePeerActivationIntent(path string, want peerActivation, syncDirectory func(string) error) error {
	raw, err := os.ReadFile(path)
	if err == nil {
		var prior peerActivation
		if decodeWire(raw, &prior) != nil || prior != want {
			return errors.New("persistent peer activation does not match endpoint")
		}
		if err := syncDirectory(filepath.Dir(path)); err != nil {
			return fmt.Errorf("sync persistent peer activation directory: %w", err)
		}
		return nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return provisionFile(path, encodeWire(&want))
	}
	return err
}

// Every inbound peer operation is gated until endpoint publication commits.
type activationHandler struct {
	node      *Node
	transport *peerTransport
}

func (h *activationHandler) Raft(ctx context.Context, id uint64, m []*pb.Message) error {
	if !h.transport.ready.Load() {
		return ErrUnavailable
	}
	return h.node.Raft(ctx, id, m)
}
func (h *activationHandler) PressureStatus() []byte { return h.node.PressureStatus() }
func (h *activationHandler) RaftStreamOpen(sender, receiver uint64) error {
	if !h.transport.ready.Load() {
		return ErrUnavailable
	}
	return h.node.RaftStreamOpen(sender, receiver)
}
func (h *activationHandler) RaftStream(ctx context.Context, sender, id uint64, m []*pb.Message) error {
	if !h.transport.ready.Load() {
		return ErrUnavailable
	}
	return h.node.RaftStream(ctx, sender, id, m)
}
func (h *activationHandler) RaftStreamRoom(id uint64, size int64) bool {
	return h.node.RaftStreamRoom(id, size)
}
func (h *activationHandler) Command(ctx context.Context, b []byte) ([]byte, error) {
	if !h.transport.ready.Load() {
		return nil, ErrUnavailable
	}
	return h.node.Command(ctx, b)
}

// Preserve the transport's split reply fast paths while applying the same
// enrollment gate as the ordinary handler methods.
func (h *activationHandler) CommandParts(ctx context.Context, b []byte) ([]byte, []byte, error) {
	if !h.transport.ready.Load() {
		return nil, nil, ErrUnavailable
	}
	return h.node.CommandParts(ctx, b)
}
func (h *activationHandler) ReadCommandParts(ctx context.Context, b []byte) ([]byte, []byte, error) {
	if !h.transport.ready.Load() {
		return nil, nil, ErrUnavailable
	}
	return h.node.ReadCommandParts(ctx, b)
}
func (h *activationHandler) Membership(ctx context.Context, b []byte) ([]byte, error) {
	if !h.transport.ready.Load() {
		return nil, ErrUnavailable
	}
	return h.node.Membership(ctx, b)
}
func (h *activationHandler) ReadCommand(ctx context.Context, b []byte) ([]byte, error) {
	if !h.transport.ready.Load() {
		return nil, ErrUnavailable
	}
	return h.node.ReadCommand(ctx, b)
}
func (h *activationHandler) WaitCommand(ctx context.Context, b []byte) ([]byte, error) {
	if !h.transport.ready.Load() {
		return nil, ErrUnavailable
	}
	return h.node.WaitCommand(ctx, b)
}
func (h *activationHandler) PeerStatus(ctx context.Context) ([]byte, error) {
	if !h.transport.ready.Load() {
		return nil, ErrUnavailable
	}
	return h.node.PeerStatus(ctx)
}
func (h *activationHandler) ReceiveMQTTForward(ctx context.Context, b []byte) ([]byte, error) {
	if !h.transport.ready.Load() {
		return nil, ErrUnavailable
	}
	return h.node.ReceiveMQTTForward(ctx, b)
}

// LocalGroupStatuses reports actual applied Raft membership, including the
// catalog, for observing learner catch-up and quorum convergence.
func (n *Node) LocalGroupStatuses() map[uint64]clusterraft.Status {
	n.groupsMu.RLock()
	defer n.groupsMu.RUnlock()
	statuses := make(map[uint64]clusterraft.Status, len(n.groups))
	for id, g := range n.groups {
		statuses[id] = g.Status()
	}
	return statuses
}
