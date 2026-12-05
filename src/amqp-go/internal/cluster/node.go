package cluster

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterauth"
	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	defaultShards  = 32
	maxEntryBytes  = 32 << 20
	maxWireBytes   = 128 << 20
	requestTimeout = 6 * time.Second
)

var ErrUnavailable = errors.New("shard leader unavailable")

// ErrClosed is ErrUnavailable from a node that was closed: it is permanent, so
// a caller stops retrying at once instead of at its deadline.
var ErrClosed = fmt.Errorf("%w: node closed", ErrUnavailable)
var ErrUncertain = errors.New("shard command outcome uncertain")

// refusal is ErrUnavailable from a leader that was reached and would not take
// the command before its log: it is busy, or its journal quota is under
// pressure. Callers that retry ErrUnavailable retry it too, but its text names
// the refusal: the leader is not missing, and saying so sends the reader to
// elections and routing when the cause is backpressure. RabbitMQ likewise
// blocks a publisher on a resource alarm or flow control without calling the
// queue's leader unavailable.
type refusal struct{ cause error }

func (r *refusal) Error() string        { return "shard leader refused the command: " + r.cause.Error() }
func (r *refusal) Is(target error) bool { return target == ErrUnavailable }
func (r *refusal) Unwrap() error        { return r.cause }

var (
	errRefusedBusy     error = &refusal{clusterraft.ErrBusy}
	errRefusedPressure error = &refusal{clusterraft.ErrQuotaPressure}
)

type Config struct {
	local bool
	// maintainEvery and catalogReadEvery replace the maintenance tick
	// (maintainTick) and the catalog read interval (catalogReadInterval)
	// when nonzero.
	maintainEvery, catalogReadEvery time.Duration
	// raftTick replaces the Raft groups' tick (clusterraft's 100 ms) when
	// nonzero: a leader heartbeats every 2 ticks, a follower campaigns
	// after 10-20 silent ones.
	raftTick time.Duration
	// peerTimeout replaces the peer wire timeout (requestTimeout plus a
	// second) when nonzero.
	peerTimeout time.Duration
	// transferPackBytes replaces the 4 MiB record a snapshot install stages
	// its received bodies in when nonzero.
	transferPackBytes                       int
	localPeerEndpointConfigured             bool
	ClusterID                               string
	Peer                                    Peer
	Seeds                                   []Peer
	Discovery                               []string
	Listen, Directory, Token                string
	Shards                                  uint64
	AllowInsecure                           bool
	ProcessDurability                       bool
	JournalQuotaBytes                       int64
	ExperimentalRaftRangeSync               bool
	RaftJournalSyncDepth                    int
	ExperimentalAckAndClaim                 bool
	ExperimentalAssignments                 bool
	ExperimentalReplicaBodies               bool
	ExperimentalRaftJournalDualStream       bool
	ExperimentalJournalBodyCompression      bool
	ExperimentalJournalSmallBodyCompression bool
	MinProtocolVersion                      uint8
	MaxProtocolVersion                      uint8
	TLS                                     *tls.Config
	NewMachine                              func(uint64) clusterraft.Machine
	// ShardViews is opaque to the cluster: the node-local read views that NewMachine's
	// machines publish to. Node.ShardViews hands it back to the layer that reads them.
	ShardViews any
	// HotPayloads is the node's hot payload budget that NewMachine's machines
	// charge. Node.Telemetry reports its charge; nil reports zero.
	HotPayloads   *clusterqueue.HotPayloadCacheSet
	ExpiryCommand func(time.Time) []byte
	// GatewayDownCommand encodes the queue command that releases every
	// session of one dead gateway process. Nil: only the lease ends them.
	GatewayDownCommand        func(node, boot uint64, now time.Time) []byte
	RecoverStandaloneMessages bool
	EnableAuthGroup           bool
	AuthOnChange              func(clusterauth.ChangeEvent)
	EnableMQTTGroup           bool
	MQTTOnChange              func(clustermqtt.ChangeEvent)
}

type Node struct {
	activationMu           sync.Mutex
	transport              atomic.Pointer[peerTransport]
	cfg                    Config
	nonce                  string
	catalog                *catalog
	authMachine            *clusterauth.Machine
	authOnChange           atomic.Pointer[func(clusterauth.ChangeEvent)]
	mqttMachine            *clustermqtt.Machine
	mqttOnChange           atomic.Pointer[func(clustermqtt.ChangeEvent)]
	mqttLive               atomic.Pointer[func(context.Context, []byte) (int, error)]
	mqttLanesMu            sync.Mutex
	mqttLanes              map[uint64]*mqttLane
	current                atomic.Pointer[view]
	viewMu                 sync.Mutex
	client                 *clusterwire.Client
	wire                   *clusterwire.Server
	ctx                    context.Context
	cancel                 context.CancelFunc
	groupsMu               sync.RWMutex
	groups                 map[uint64]*clusterraft.Group
	expiry                 map[uint64]*expiryTimers // data groups' head expiry timers, under groupsMu
	journal                nodeJournalOwner
	pressure               peerPressureTable
	assignmentReplicaSlots chan struct{}
	routeMu                sync.RWMutex
	routes                 map[uint64]uint64
	waitCount              atomic.Int32
	stalePolls             atomic.Uint64 // assignment polls sent on as stale
	stalePollLogAt         atomic.Int64  // unix nanos of the last stale-poll log line
	sendMu                 sync.Mutex
	receipts               raftReceipts
	lanes                  map[uint64][raftDataLanes + 1]chan packet
	sendBytes              atomic.Int64
	streamsOut             [raftDataLanes]clusterwire.RaftStreamCounters
	wg                     sync.WaitGroup
	closeOnce              sync.Once
	closeErr               error
	snapshotsStreamed      atomic.Int64
	steppingDown           atomic.Bool  // a hand-off sweep is running
	drainState             atomic.Int32 // 0=active, 1=draining, 2=drained
	// Test seams. openTransfer replaces the group's snapshot transfer and
	// observeSend sees each send outcome that is reported to Raft.
	openTransfer func(group uint64, token []byte) (snapshotSource, error)
	observeSend  func(group, peer uint64, snapshot, ok bool)
	// streamUnackedAge replaces raftStreamUnackedAge when nonzero.
	streamUnackedAge time.Duration
	// streamLivedAge replaces raftStreamRedialMax, the age at which an
	// ended stream counts as lived, when nonzero.
	streamLivedAge time.Duration
	// assignmentIdle replaces an assignment poll's idle bound
	// (assignmentIdleBound).
	assignmentIdle func(ctx context.Context) (context.Context, context.CancelFunc)
	// observeDeadline replaces the bound on one peer's status query
	// (observeBound).
	observeDeadline func(ctx context.Context, peer Peer) (context.Context, context.CancelFunc)
	// routeRetryWait replaces the pause before a route probes again
	// (awaitRouteRetry).
	routeRetryWait func(ctx context.Context) bool
	// asyncPropose replaces the group's asynchronous propose (proposeAsync).
	asyncPropose func(ctx context.Context, g *clusterraft.Group, data []byte) (func(context.Context) ([]byte, error), error)
	// observeGatewayRound sees each round of the gateway loop.
	observeGatewayRound func(swept bool)
	// gatewaySweepEvery replaces gatewaySweepInterval when nonzero (ns).
	gatewaySweepEvery atomic.Int64
	// observeTransfer sees each leadership transfer reconcile asks for.
	observeTransfer atomic.Pointer[func(group, target uint64)]
	// boot identifies this process among the node's lives: its start time in
	// nanoseconds, never persisted, so a later process has a larger one. It is
	// ordered rather than random on purpose: a node restarted within one probe
	// interval may open sessions before any probe reaches the new process, and
	// with a random boot E1 would judge those sessions dead against the stale
	// verified boot. Ordered boots let the verdict say: an older boot than the
	// last verified one is dead (E1); a newer unknown boot is never judged; two
	// refusals prove death only for boots no newer than the last verified one
	// (E2). A clock stepped back across a restart can at worst cause a flagged
	// redelivery, never a loss.
	boot uint64
	// watchLostAlive counts peer streams that ended from the peer's side
	// while its process lived (its endpoint accepted and the same boot
	// answered again): how often stream loss alone would have been a false
	// death verdict.
	watchLostAlive atomic.Uint64
	// dropAppends drops inbound appends that carry entries while it is set,
	// so a test can make this node a follower that lags but still answers.
	dropAppends atomic.Bool
	// dropFrom, when not zero, drops every inbound Raft message from that
	// peer, so a test can cut a leader off from this node.
	dropFrom atomic.Uint64
}

// Initialize provisions one original voter's empty storage. Provision all
// three original voters before starting the cluster.
func Initialize(cfg Config) error {
	n, err := open(cfg, true)
	if err != nil {
		return err
	}
	return n.Close()
}

func Open(cfg Config) (*Node, error) { return open(cfg, false) }

func open(cfg Config, initialize bool) (*Node, error) {
	if cfg.Directory != "" {
		if err := refuseOlderFormat(cfg.Directory); err != nil {
			return nil, err
		}
	}
	if cfg.ProcessDurability && !cfg.local {
		return nil, errors.New("process durability requires a local node")
	}
	if cfg.Shards == 0 {
		cfg.Shards = defaultShards
	}
	if !clusterraft.ValidMemberID(cfg.Peer.ID) || (!cfg.local && (!validAddress(cfg.Peer.Address) || cfg.Listen == "")) || cfg.Directory == "" || cfg.NewMachine == nil {
		return nil, errors.New("cluster requires a valid peer, listener, storage directory and machine")
	}
	if cfg.ExperimentalRaftJournalDualStream && !cfg.ExperimentalRaftRangeSync {
		return nil, errors.New("cluster two-stream journal requires range sync")
	}
	if cfg.ExperimentalAssignments && cfg.ExperimentalAckAndClaim {
		return nil, errors.New("cluster assignments require a separate journal storage mode")
	}
	if cfg.ExperimentalReplicaBodies && !cfg.ExperimentalAssignments {
		return nil, errors.New("cluster replica bodies require assignments")
	}
	if cfg.ExperimentalJournalBodyCompression && !cfg.ExperimentalAssignments {
		return nil, errors.New("cluster journal body compression requires assignments")
	}
	if cfg.ExperimentalJournalSmallBodyCompression && !cfg.ExperimentalJournalBodyCompression {
		return nil, errors.New("cluster journal small body compression requires journal body compression")
	}
	c, err := newCatalog(cfg.ClusterID, cfg.Shards, cfg.Seeds)
	if err != nil {
		return nil, err
	}
	initialPeer, seed := lookupPeer(c.initial, cfg.Peer.ID)
	initialAddr := initialPeer.Address
	if (seed && initialAddr != cfg.Peer.Address) || (!seed && initialize) {
		return nil, errors.New("bootstrap peer identity mismatch")
	}
	wcfg := peerWireConfig(cfg)
	if err := clusterwire.ValidateRaftProtocolBounds(wcfg.ProtocolVersion, wcfg.MinProtocolVersion, wcfg.MaxProtocolVersion); err != nil {
		return nil, err
	}
	var client *clusterwire.Client
	if !cfg.local {
		client, err = clusterwire.NewClient(wcfg)
		if err != nil {
			return nil, err
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{cfg: cfg, catalog: c, client: client, ctx: ctx, cancel: cancel, groups: map[uint64]*clusterraft.Group{},
		expiry: map[uint64]*expiryTimers{}, routes: map[uint64]uint64{}, lanes: map[uint64][raftDataLanes + 1]chan packet{},
		boot: uint64(time.Now().UnixNano())}
	if cfg.ExperimentalReplicaBodies && !initialize {
		n.assignmentReplicaSlots = make(chan struct{}, maxAssignmentReplicaRequests)
	}
	success := false
	defer func() {
		if !success {
			_ = n.Close()
		}
	}()
	if err := n.prepareIdentity(seed, initialize || cfg.local); err != nil {
		return nil, err
	}
	if err := n.prepareJournal(); err != nil {
		return nil, err
	}
	if err := n.upgradeStorageMode(); err != nil {
		return nil, err
	}
	n.initAuthMachine()
	n.initMQTTMachine()
	n.current.Store(&c.initial)
	cache, err := os.ReadFile(n.path(catalogCacheFile))
	if err == nil {
		v, err := decodeView(cache)
		if err != nil || !c.valid(v) {
			return nil, errors.New("invalid cached catalog")
		}
		n.current.Store(&v)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if err := n.openExisting(seed, initialize || cfg.local); err != nil {
		return nil, err
	}
	if initialize {
		success = true
		return n, nil
	}
	if !cfg.local {
		n.pressure.leaders.Store(n.leaderNodes())
		n.pressure.voters.Store(n.voterNodes())
		if n.journal != nil {
			_, limit := n.journal.RetainedBytes()
			n.pressure.refusalRoom.Store(clusterraft.PeerRefusalRoom(limit))
		}
		n.wire, err = clusterwire.NewServer(wcfg, n)
		if err != nil {
			return nil, err
		}
		if err = n.wire.Start(); err != nil {
			return nil, err
		}
	}
	n.wg.Add(1)
	go n.maintain()
	if !cfg.local {
		n.wg.Add(1)
		go n.pressureLoop()
	}
	if !cfg.local && cfg.GatewayDownCommand != nil {
		n.wg.Add(1)
		go n.gatewayLoop()
	}
	success = true
	return n, nil
}

// Gateway names this process for the sessions it opens: its node and boot.
func (n *Node) Gateway() (node, boot uint64) { return n.cfg.Peer.ID, n.boot }

func (n *Node) path(name string) string  { return filepath.Join(n.cfg.Directory, name) }
func (n *Node) store(id uint64) string   { return n.path(strconv.FormatUint(id, 10)) }
func (n *Node) opened(id uint64) string  { return n.path("opened-" + strconv.FormatUint(id, 10)) }
func (n *Node) retired(id uint64) string { return n.path("retired-" + strconv.FormatUint(id, 10)) }
func (n *Node) validGroup(id uint64) bool {
	return id == catalogID || (n.cfg.EnableAuthGroup && id == authGroupID) || (n.cfg.EnableMQTTGroup && id == mqttGroupID) || (id > 0 && id <= n.cfg.Shards)
}

func (n *Node) prepareIdentity(seed, initialize bool) error {
	name, mode, err := n.storageIdentity()
	if err != nil {
		return err
	}
	p := n.path(name)
	want := identity{Local: n.cfg.local, Peer: n.cfg.Peer, Cluster: n.cfg.ClusterID, Shards: n.cfg.Shards, Seeds: n.catalog.initial.Nodes}
	raw, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		if seed && !initialize {
			return errors.New("original voter is missing persistent identity")
		}
		if seed && !n.cfg.local {
			addresses := make([]string, 0, len(n.catalog.initial.Nodes)+len(n.cfg.Discovery))
			for _, other := range n.catalog.initial.Nodes {
				addresses = append(addresses, other.Address)
			}
			addresses = append(addresses, n.cfg.Discovery...)
			seen := map[string]bool{n.cfg.Peer.Address: true}
			for _, address := range addresses {
				if seen[address] {
					continue
				}
				seen[address] = true
				ctx, cancel := context.WithTimeout(n.ctx, 500*time.Millisecond)
				_, err := n.client.Membership(ctx, address, nil)
				cancel()
				if err == nil {
					return errors.New("cannot initialize an original voter while the cluster is running")
				}
			}
		}
		if err := durableDirectory(n.cfg.Directory); err != nil {
			return err
		}
		entries, err := os.ReadDir(n.cfg.Directory)
		if err != nil {
			return err
		}
		if !freshStorageDirectory(entries) {
			return errors.New("cluster directory exists without its persistent identity")
		}
		if err := n.claimStorageMode(mode); err != nil {
			return err
		}
		if !seed {
			var b [16]byte
			if _, err := rand.Read(b[:]); err != nil {
				return err
			}
			want.Nonce = hex.EncodeToString(b[:])
		}
		if err := provisionFile(p, encodeWire(&want)); !errors.Is(err, os.ErrExist) {
			if err == nil {
				n.nonce = want.Nonce
			}
			return err
		}
		// A matching initializer published the identity while we created
		// the mode claim. Sync the directory before trusting that identity.
		if err := syncStorageDirectory(n.cfg.Directory); err != nil {
			return err
		}
		raw, err = os.ReadFile(p)
	}
	if err != nil {
		return err
	}
	var prior identity
	if decodeWire(raw, &prior) != nil || prior.Local != want.Local || prior.Peer != want.Peer || prior.Cluster != want.Cluster ||
		prior.Shards != want.Shards || !slices.Equal(prior.Seeds, want.Seeds) ||
		(seed && prior.Nonce != "") || (!seed && !validNonce(prior.Nonce)) {
		return errors.New("persistent cluster identity does not match configuration")
	}
	if err := n.ensureStorageModeClaim(mode); err != nil {
		return err
	}
	n.nonce = prior.Nonce
	return nil
}

func durableDirectory(path string) error {
	exists, err := pathExists(path)
	if err != nil || exists {
		return err
	}
	parent := filepath.Dir(path)
	if err := durableDirectory(parent); err != nil {
		return err
	}
	if err := os.Mkdir(path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	dir, err := os.Open(parent)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func durableFile(path string, value []byte) error {
	return writeDurableFile(path, value, ".cluster-", os.Rename)
}

func provisionFile(path string, value []byte) error {
	return writeDurableFile(path, value, clusterProvisionTemp, os.Link)
}

func writeDurableFile(path string, value []byte, prefix string, publish func(string, string) error) error {
	f, err := os.CreateTemp(filepath.Dir(path), prefix)
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(value)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = publish(f.Name(), path); err != nil {
		return err
	}
	return syncStorageDirectory(filepath.Dir(path))
}

func syncStorageDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func pathExists(path string) (bool, error) {
	_, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (n *Node) openExisting(seed, initialize bool) error {
	initialized, err := pathExists(n.path("initialized"))
	if err != nil {
		return err
	}
	initializing := seed && !initialized
	if initializing && !initialize {
		return errors.New("original voter provisioning did not complete")
	}
	names, err := os.ReadDir(n.cfg.Directory)
	if err != nil {
		return err
	}
	ids := make(map[uint64]bool)
	for _, name := range names {
		text, marked := strings.CutPrefix(name.Name(), "opened-")
		if !marked && !name.IsDir() {
			continue
		}
		id, err := strconv.ParseUint(text, 10, 64)
		if err == nil && n.validGroup(id) {
			ids[id] = true
		}
	}
	if n.journal != nil {
		for _, id := range n.journal.GroupIDs() {
			if !n.validGroup(id) {
				return fmt.Errorf("persistent raft journal contains unknown group %d", id)
			}
			ids[id] = true
		}
	}
	if seed {
		ids[catalogID] = true
		if n.cfg.EnableAuthGroup {
			ids[authGroupID] = true
		}
		if n.cfg.EnableMQTTGroup {
			ids[mqttGroupID] = true
		}
		for id := uint64(1); id <= n.cfg.Shards; id++ {
			ids[id] = true
		}
	}
	for id := range ids {
		retired, err := pathExists(n.retired(id))
		if err != nil {
			return err
		}
		if retired {
			continue
		}
		exists, err := n.storeExists(id)
		if err != nil {
			return err
		}
		if !exists && seed && initialized && id != authGroupID && id != mqttGroupID {
			return fmt.Errorf("shard %d lost its persistent store", id)
		}
		var peers []uint64
		if initializing {
			peers = n.catalog.initial.Placements[0].Voters
		} else if (id == authGroupID || id == mqttGroupID) && !exists {
			if voters := n.view().Catalog.Voters; len(voters) > 0 {
				peers = voters
			} else {
				peers = n.catalog.initial.Placements[0].Voters
			}
		}
		if err := n.openGroup(id, peers); err != nil {
			return fmt.Errorf("shard %d: %w", id, err)
		}
	}
	if initializing {
		return durableFile(n.path("initialized"), []byte{1})
	}
	return nil
}

func (n *Node) openGroup(id uint64, peers []uint64) error {
	if n.group(id) != nil {
		return nil
	}
	retired, err := pathExists(n.retired(id))
	if err != nil {
		return err
	}
	if retired {
		return errors.New("shard replica identity retired")
	}
	exists, err := n.storeExists(id)
	if err != nil {
		return err
	}
	opened, err := pathExists(n.opened(id))
	if err != nil {
		return err
	}
	if opened && !exists {
		return errors.New("replica lost its persistent store")
	}
	isControl := id == catalogID || id == authGroupID || id == mqttGroupID
	var machine clusterraft.Machine = n.catalog
	if id == authGroupID {
		machine = n.authMachine
	} else if id == mqttGroupID {
		machine = n.mqttMachine
	} else if id != catalogID {
		machine = n.cfg.NewMachine(id)
	}
	var timers *expiryTimers
	if watched, ok := machine.(interface {
		WatchHeadExpiry(clusterqueue.HeadExpiryWatcher)
	}); ok {
		// Watched before the group opens, so its restore and replay arm them.
		timers = newExpiryTimers(n, id)
		watched.WatchHeadExpiry(timers)
	}
	var gatherProposal func([]byte) time.Duration
	if n.cfg.ExperimentalAssignments && !isControl {
		gatherProposal = gatherSettlement
	}
	peerPressure, peerDebit := n.peerPressure(id)
	g, err := n.journal.OpenGroup(clusterraft.Config{
		ID: n.cfg.Peer.ID, GroupID: id, Dir: n.store(id), Peers: peers, Machine: machine, MaxEntryBytes: maxEntryBytes,
		TickInterval:                 n.cfg.raftTick,
		DeferJournalCommit:           !isControl,
		ProcessDurability:            !isControl && n.cfg.ProcessDurability,
		BackgroundJournalCheckpoints: !isControl,
		RefSnapshotTransfer:          !isControl,
		AssignmentReplicaBodies:      n.assignmentReplicaSlots != nil && !isControl,
		GatherProposal:               gatherProposal,
		PeerPressure:                 peerPressure,
		PeerDebit:                    peerDebit,
		Send:                         func(msg *pb.Message) error { return n.send(id, msg) },
	})
	if err != nil {
		timers.close()
		return err
	}
	if !opened {
		if err := durableFile(n.opened(id), []byte{1}); err != nil {
			_ = g.Close()
			timers.close()
			return err
		}
	}
	n.groupsMu.Lock()
	n.groups[id] = g
	if timers != nil {
		n.expiry[id] = timers
	}
	n.groupsMu.Unlock()
	return nil
}

func gatherSettlement(data []byte) time.Duration {
	if len(data) > 4096 || !clusterqueue.IsSettlementCommand(data) {
		return 0
	}
	return 125 * time.Microsecond
}

func (n *Node) group(id uint64) *clusterraft.Group {
	n.groupsMu.RLock()
	defer n.groupsMu.RUnlock()
	return n.groups[id]
}

// ShardViews returns Config.ShardViews.
func (n *Node) ShardViews() any { return n.cfg.ShardViews }

// LocalReplica names the data shard that holds key and reports whether this node hosts a
// replica of it and whether that replica is running. It takes no group lock, so a publish
// can ask on every burst.
func (n *Node) LocalReplica(key string) (shard uint64, hosted, running bool) {
	shard = groupFor(key, n.cfg.Shards)
	group := n.group(shard)
	if group == nil {
		return shard, false, false
	}
	select {
	case <-group.Done():
		return shard, true, false
	default:
		return shard, true, true
	}
}

// LocalQueueShardStatus returns the local Raft status and preferred leader for queue.
func (n *Node) LocalQueueShardStatus(queue string) (clusterraft.Status, uint64, bool) {
	id := groupFor(queue, n.cfg.Shards)
	group := n.group(id)
	if group == nil {
		return clusterraft.Status{}, 0, false
	}
	return group.Status(), rank(n.view(), id)[0], true
}

func (n *Node) view() view { return *n.current.Load() }
func (n *Node) install(v view) {
	if v.Epoch <= n.view().Epoch || !n.catalog.valid(v) {
		return
	}
	n.viewMu.Lock()
	defer n.viewMu.Unlock()
	if v.Epoch <= n.view().Epoch {
		return
	}
	wire := v.wire()
	if durableFile(n.path(catalogCacheFile), encodeWire(&wire)) == nil {
		n.current.Store(&v)
		if !v.isDraining(n.cfg.Peer.ID) {
			if st := n.drainState.Load(); st == drainCodeDraining || st == drainCodeDrained {
				n.drainState.Store(drainCodeActive)
			}
		}
	}
}
func (n *Node) enrolled(v view) bool {
	peer, known := lookupPeer(v, n.cfg.Peer.ID)
	return known && (n.cfg.local || peer.Address == n.cfg.Peer.Address) && v.Nonces[n.cfg.Peer.ID] == n.nonce
}
func (n *Node) SupportsAckAndClaim() bool { return n.cfg.ExperimentalAckAndClaim }

// AppliesAckAndClaim is true in every storage mode: the replicated queue
// machine applies the AckAndClaim command (kind 18) with no mode check. The
// experimental_ack_and_claim marker and peer protocol only
// fence brokers older than that command, which can't open V4 shard state or
// join peer protocol 128/133 anyway.
func (n *Node) AppliesAckAndClaim() bool { return true }

func (n *Node) SupportsAssignments() bool { return n.cfg.ExperimentalAssignments }

// JournalRetainedBytes reports journal bytes in use and the journal quota.
func (n *Node) JournalRetainedBytes() (used, limit int64, ok bool) {
	if n.journal == nil {
		return 0, 0, false
	}
	used, limit = n.journal.RetainedBytes()
	return used, limit, limit > 0
}

// JournalAlarmBand reports journal bytes in use and the used-bytes values at
// which the usage alarm raises and clears.
func (n *Node) JournalAlarmBand() (used, set, clear int64, ok bool) {
	if n.journal == nil {
		return 0, 0, 0, false
	}
	used, set, clear = n.journal.AlarmBand()
	return used, set, clear, set > 0
}

func (n *Node) SupportsJournalBodyCompression() bool { return n.cfg.ExperimentalJournalBodyCompression }

func (n *Node) SupportsJournalSmallBodyCompression() bool {
	return n.cfg.ExperimentalJournalSmallBodyCompression
}

func (n *Node) Ready() error {
	if n.ctx.Err() != nil {
		return ErrClosed
	}
	if !n.enrolled(n.view()) {
		return ErrUnavailable
	}
	if n.journal != nil {
		if err := n.journal.Failure(); err != nil {
			return errors.Join(ErrUnavailable, err)
		}
	}
	return nil
}
func (n *Node) Close() error {
	n.closeOnce.Do(func() {
		n.activationMu.Lock()
		n.cancel()
		defer n.activationMu.Unlock()
		// Quiesce admissions that can register workers before waiting on n.wg.
		n.sendMu.Lock()
		n.sendMu.Unlock()
		n.receipts.mu.Lock()
		n.receipts.mu.Unlock()
		if n.wire != nil {
			ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
			n.closeErr = n.wire.Close(ctx)
			cancel()
		}
		if transport := n.transport.Load(); transport != nil {
			ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
			n.closeErr = errors.Join(n.closeErr, transport.server.Close(ctx))
			cancel()
			transport.client.Close()
		}
		n.wg.Wait()
		for _, g := range n.groups {
			n.closeErr = errors.Join(n.closeErr, g.Close())
		}
		for _, timers := range n.expiry {
			timers.close()
		}
		if n.journal != nil {
			n.closeErr = errors.Join(n.closeErr, n.journal.Close())
		}
		if n.client != nil {
			n.client.Close()
		}
	})
	return n.closeErr
}

// raftDataLanes is the number of ordinary send lanes per peer. A group always
// maps to one lane, so per-group FIFO holds; the snapshot lane is separate.
const raftDataLanes = RaftDataLanes

// RaftDataLanes is the number of Raft streams a node keeps to each peer.
const RaftDataLanes = clusterwire.RaftStreamLanes

type packet struct {
	group uint64
	msg   *pb.Message
	bytes int64
}

func (n *Node) send(group uint64, msg *pb.Message) error {
	id := msg.GetTo()
	if address(n.view(), id) == "" || n.peerClient() == nil {
		return ErrUnavailable
	}
	n.sendMu.Lock()
	defer n.sendMu.Unlock()
	if n.ctx.Err() != nil {
		return n.ctx.Err()
	}
	lanes := n.lanes[id]
	offset := group % raftDataLanes
	if msg.GetType() == pb.MsgSnap {
		offset = raftDataLanes
	}
	queue := lanes[offset]
	if queue == nil {
		queue = make(chan packet, 128)
		lanes[offset] = queue
		n.lanes[id] = lanes
		n.wg.Add(1)
		if offset == raftDataLanes {
			go n.sendSnapshots(id, queue)
		} else {
			go n.sendLoop(id, uint8(offset), queue)
		}
	}
	size := int64(proto.Size(msg))
	if n.sendBytes.Add(size) > 2*maxWireBytes {
		n.sendBytes.Add(-size)
		return errors.New("peer replication budget exhausted")
	}
	select {
	case queue <- packet{group, msg, size}:
		return nil
	default:
		n.sendBytes.Add(-size)
		return errors.New("peer replication queue full")
	}
}

// sendSnapshots is the snapshot lane of a peer: one transfer at a time.
func (n *Node) sendSnapshots(peer uint64, queue <-chan packet) {
	defer n.wg.Done()
	defer func() { n.discardRaftSendQueue(queue, packet{}) }()
	state := n.pressure.peer(peer)
	for {
		var p packet
		select {
		case <-n.ctx.Done():
			return
		case p = <-queue:
		}
		err := error(ErrUnavailable)
		if clusterraft.IsSnapshotToken(p.msg.GetSnapshot().GetData()) {
			// The token is tiny and the stream is paced by the receiver, so
			// neither may hold the peer replication budget.
			n.sendBytes.Add(-p.bytes)
			err = n.sendSnapshot(peer, p)
		} else {
			ctx, cancel := context.WithTimeout(n.ctx, requestTimeout)
			if client := n.peerClient(); client != nil {
				base := state.debited.Load()
				var status []byte
				if status, err = client.RaftStatus(ctx, address(n.view(), peer), p.group, []*pb.Message{p.msg}); err == nil {
					if s, ok := decodePressureStatus(status); ok {
						state.record(s, base, time.Now())
					}
				}
			}
			cancel()
			n.sendBytes.Add(-p.bytes)
		}
		n.reportSend(p.group, peer, true, err == nil)
	}
}

// reportSend tells Raft how a send ended. A snapshot, streamed or not, only
// ever reports ReportSnapshot: ReportUnreachable would leave the follower in
// the snapshot state with no pending transfer.
func (n *Node) reportSend(group, peer uint64, snapshot, ok bool) {
	if n.observeSend != nil {
		n.observeSend(group, peer, snapshot, ok)
	}
	g := n.group(group)
	if g == nil {
		return
	}
	ctx, cancel := context.WithTimeout(n.ctx, time.Second)
	defer cancel()
	if snapshot {
		_ = g.ReportSnapshot(ctx, peer, ok)
	} else {
		_ = g.ReportUnreachable(ctx, peer)
	}
}

func gatherRaftSendBatch(queue <-chan packet, group uint64, batch []*pb.Message, charged int64) ([]*pb.Message, int64, packet) {
	const target = 1 << 20
	// A stream frame is a 32-byte header and a 4-byte length per message. A
	// first packet above the target still travels on its own.
	size := 32 + 4 + charged
	for len(batch) < cap(batch) && size < target {
		select {
		case next := <-queue:
			if next.group != group || size+4+next.bytes > target {
				return batch, charged, next
			}
			batch = append(batch, next.msg)
			size += 4 + next.bytes
			charged += next.bytes
		default:
			return batch, charged, packet{}
		}
	}
	return batch, charged, packet{}
}

func (n *Node) discardRaftSendQueue(queue <-chan packet, ahead packet) {
	// A sender that passed the cancellation check can still be enqueuing.
	// Take the admission lock before returning its packet charge.
	n.sendMu.Lock()
	defer n.sendMu.Unlock()
	charged := ahead.bytes
	for len(queue) != 0 {
		charged += (<-queue).bytes
	}
	n.sendBytes.Add(-charged)
}
