package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/tinylib/msgp/msgp"
)

const (
	exchangePrefix          byte = 0xff
	exchangeDeclare              = "declare"
	exchangeDescribe             = "describe"
	exchangeDelete               = "delete"
	exchangeBind                 = "bind"
	exchangeUnbind               = "unbind"
	exchangePrune                = "prune"
	exchangeBindEx               = "bind-ex"
	exchangeUnbindEx             = "unbind-ex"
	exchangePruneEx              = "prune-ex"
	exchangeList                 = "list"
	maxExchangeSnapshot          = 8 << 20
	exchangeSnapshotFraming      = 19 // an empty exchangeSnapshot: map header, key "r", a uint64, key "x", array header
	maxClusterExchanges          = 2048
	maxExchangeBindings          = 4096
	// maxExchangeCommand bounds a whole exchange entry. The largest legal one is a prune of
	// maxExchangeBindings targets, about 1.1 MiB, so anything larger is refused unread.
	maxExchangeCommand = 2 << 20
)

// exchangeSnapshotFormat is the snapshot's first byte. Format 3 added the exchange revision.
// A format 2 snapshot has none, and a replica that started counting from zero would disagree
// with its peers, so restore refuses it.
const exchangeSnapshotFormat byte = 3

func (r clusterExchangeReply) err(name string) error {
	switch r.Code {
	case "":
		return nil
	case "missing":
		return broker.ExchangeNotFoundError(name)
	case "inequivalent":
		return fmt.Errorf("%w: exchange %q", broker.ErrInequivalentArgs, name)
	case "binding":
		return fmt.Errorf("%w: exchange %q", broker.ErrInvalidBindingArgument, name)
	case "in-use":
		return broker.ExchangeInUseError(name)
	case "limit":
		return broker.ErrExchangeLimitReached
	default:
		return errors.New("invalid cluster exchange operation")
	}
}

// ClusterMachine holds queue and source-exchange state for one data shard.
type ClusterMachine struct {
	queues        clusterqueue.Machine
	exchanges     map[string]clusterExchange
	exchangeBytes int
	// exchangeRev counts the applied commands that changed exchanges. It is replicated
	// state: every replica holds the same value at the same log index.
	exchangeRev uint64
	// projection is where this replica publishes its exchanges for local routing; nil for
	// a machine that serves no node.
	projection *shardExchanges
	// exchangeStats is local telemetry behind a pointer, so the by-value copy a
	// snapshot capture takes shares the counters. Apply is its only writer.
	exchangeStats *exchangeStats
}

// exchangeStats counts the exchange entries a machine applied and their bytes.
type exchangeStats struct{ entries, bytes atomic.Uint64 }

func NewClusterMachine() *ClusterMachine { return &ClusterMachine{exchangeStats: new(exchangeStats)} }

// NewClusterHotPayloadMachine uses the node's shared, bounded delivery cache.
func NewClusterHotPayloadMachine(cache *clusterqueue.HotPayloadCache) *ClusterMachine {
	return &ClusterMachine{queues: clusterqueue.NewHotPayloadMachine(cache), exchangeStats: new(exchangeStats)}
}

// WatchHeadExpiry hands the queue machine this replica's head expiry watcher,
// which the cluster node arms its expiry timers from.
func (m *ClusterMachine) WatchHeadExpiry(w clusterqueue.HeadExpiryWatcher) {
	m.queues.WatchHeadExpiry(w)
}

// QueueStats reports the queue machine's counters with the exchange entries
// this machine applied in slot 0, which no queue command kind uses. The caller
// serializes it with apply, as Group.ObserveMachine does.
func (m *ClusterMachine) QueueStats() clusterqueue.QueueStats {
	stats := m.queues.QueueStats()
	if m.exchangeStats != nil {
		stats.AppliedEntries[0] = m.exchangeStats.entries.Load()
		stats.AppliedBytes[0] = m.exchangeStats.bytes.Load()
	}
	return stats
}

func (m *ClusterMachine) Apply(data []byte) []byte {
	result, _ := m.ApplyCommitted(data, true)
	return result
}

func (m *ClusterMachine) ApplyJournaled(data []byte, wantReply bool, source io.ReaderAt) ([]byte, error) {
	if len(data) == 0 || data[0] != exchangePrefix {
		return m.queues.ApplyJournaled(data, wantReply, source)
	}
	return m.ApplyCommitted(data, wantReply)
}

// ApplyJournaledReply can defer queue delivery encoding after applying the
// command. Exchange results use the inline response.
func (m *ClusterMachine) ApplyJournaledReply(data []byte, wantReply bool, source io.ReaderAt) (inline []byte, encode func() ([]byte, error), err error) {
	if len(data) == 0 || data[0] != exchangePrefix {
		return m.queues.ApplyJournaledReply(data, wantReply, source)
	}
	inline, err = m.ApplyCommitted(data, wantReply)
	return inline, nil, err
}

func (m *ClusterMachine) ApplyCommitted(data []byte, wantReply bool) ([]byte, error) {
	if len(data) == 0 || data[0] != exchangePrefix {
		return m.queues.ApplyCommitted(data, wantReply)
	}
	var request clusterExchangeCommand
	var response clusterExchangeReply
	if len(data) > maxExchangeCommand {
		response.Code = "invalid"
	} else if err := unmarshalExchange(&request, data[1:]); err != nil {
		response.Code = "invalid"
	} else {
		if m.exchangeStats == nil {
			m.exchangeStats = new(exchangeStats)
		}
		m.exchangeStats.entries.Add(1)
		m.exchangeStats.bytes.Add(uint64(len(data)))
		if !wantReply && (request.Kind == exchangeDescribe || request.Kind == exchangeList) {
			return nil, nil
		}
		rev := m.exchangeRev
		response = m.applyExchange(request)
		if m.exchangeRev != rev {
			m.publishExchanges()
		}
	}
	if !wantReply {
		return nil, nil
	}
	response.Rev = m.exchangeRev
	return response.MarshalMsg(make([]byte, 0, response.Msgsize()))
}

// unmarshalExchange decodes exactly one value and refuses trailing bytes. msgp leaves absent
// fields alone, so callers pass a zero target.
func unmarshalExchange(target msgp.Unmarshaler, data []byte) error {
	rest, err := target.UnmarshalMsg(data)
	if err == nil && len(rest) != 0 {
		err = errors.New("trailing bytes after cluster exchange value")
	}
	return err
}

// AppendQueueNames appends the shard's queue names in no particular order. The
// caller serializes it with apply, as Group.ObserveMachine does.
func (m *ClusterMachine) AppendQueueNames(names []string) []string {
	return m.queues.AppendQueueNames(names)
}

// Query accepts exchange descriptions and the queue list. The caller
// establishes a quorum fence.
func (m *ClusterMachine) Query(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, errors.New("invalid cluster query")
	}
	if data[0] != exchangePrefix {
		command, err := clusterqueue.DecodeCommand(data)
		if err != nil {
			return nil, err
		}
		if command.Kind != clusterqueue.ListQueues {
			return nil, errors.New("unsupported cluster queue query")
		}
		return m.queues.ListQueuesReply()
	}
	if len(data) > maxExchangeCommand {
		return nil, errors.New("cluster exchange query exceeds its size limit")
	}
	var request clusterExchangeCommand
	if err := unmarshalExchange(&request, data[1:]); err != nil {
		return nil, err
	}
	if request.Kind != exchangeDescribe {
		return nil, errors.New("unsupported cluster exchange query")
	}
	reply := m.describeExchange(request.Name)
	reply.Rev = m.exchangeRev
	return reply.MarshalMsg(make([]byte, 0, reply.Msgsize()))
}

func knownClusterExchange(name string) (clusterExchange, bool) {
	switch name {
	case "amq.direct", "amq.fanout", "amq.topic", "amq.headers":
		return clusterExchange{Name: name, Type: strings.TrimPrefix(name, "amq."), Durable: true}, true
	default:
		return clusterExchange{}, false
	}
}

func (m *ClusterMachine) describeExchange(name string) clusterExchangeReply {
	if len(name) == 0 || len(name) > 255 {
		return clusterExchangeReply{Code: "invalid"}
	}
	exchange, exists := m.exchanges[name]
	if !exists {
		exchange, exists = knownClusterExchange(name)
	}
	if !exists {
		return clusterExchangeReply{Code: "missing"}
	}
	return clusterExchangeReply{Exchange: exchange}
}

func (m *ClusterMachine) applyExchange(request clusterExchangeCommand) clusterExchangeReply {
	if request.Kind == exchangeDescribe {
		// Preserve replay of describe entries from existing shard logs.
		return m.describeExchange(request.Name)
	}
	if request.Kind == exchangeList {
		return clusterExchangeReply{Exchanges: sortedExchanges(m.exchanges)}
	}
	if len(request.Name) == 0 || len(request.Name) > 255 {
		return clusterExchangeReply{Code: "invalid"}
	}
	old, exists := m.exchanges[request.Name]
	prior := old
	builtin, builtinOK := knownClusterExchange(request.Name)
	if !exists && builtinOK {
		old = builtin
	}
	if !exists && !builtinOK && request.Kind != exchangeDeclare {
		return clusterExchangeReply{Code: "missing"}
	}
	switch request.Kind {
	case exchangeDeclare:
		want := request.Exchange
		if !isSupportedExchangeType(want.Type) || want.Name != request.Name || len(want.Arguments) > 64<<10 {
			return clusterExchangeReply{Code: "invalid"}
		}
		if exists || builtinOK {
			if want.Type != old.Type || want.Durable != old.Durable || want.AutoDelete != old.AutoDelete || want.Internal != old.Internal || !exchangeArgsEquivalent(want.Arguments, old.Arguments) {
				return clusterExchangeReply{Code: "inequivalent", Exchange: clusterExchange{
					Type: old.Type, Durable: old.Durable, AutoDelete: old.AutoDelete, Internal: old.Internal,
				}}
			}
			return clusterExchangeReply{}
		}
		if len(m.exchanges) >= maxClusterExchanges {
			return clusterExchangeReply{Code: "limit"}
		}
		want.Bindings = nil
		want.ExchangeBindings = nil
		old = want
	case exchangeDelete:
		if builtinOK {
			return clusterExchangeReply{Code: "binding"}
		}
		if request.IfUnused && (len(old.Bindings) > 0 || len(old.ExchangeBindings) > 0) {
			return clusterExchangeReply{Code: "in-use"}
		}
		m.exchangeBytes -= exchangeRecordSize(old)
		delete(m.exchanges, request.Name)
		m.exchangeRev++
		return clusterExchangeReply{}
	case exchangeBind:
		binding := request.Binding
		if binding.Target.Queue == "" || len(binding.Target.Queue) > 255 || binding.Target.Incarnation == 0 || len(binding.Key) > 255 || len(binding.Arguments) > 64<<10 {
			return clusterExchangeReply{Code: "binding"}
		}
		for _, existing := range old.Bindings {
			if existing.Target == binding.Target && existing.Key == binding.Key && bytes.Equal(existing.Arguments, binding.Arguments) {
				return clusterExchangeReply{}
			}
		}
		old.Bindings = slices.DeleteFunc(slices.Clone(old.Bindings), func(existing clusterBinding) bool {
			return existing.Target.Queue == binding.Target.Queue && existing.Target.Incarnation < binding.Target.Incarnation
		})
		if len(old.Bindings)+len(old.ExchangeBindings) >= maxExchangeBindings {
			return clusterExchangeReply{Code: "limit"}
		}
		old.Bindings = append(old.Bindings, binding)
	case exchangeUnbind:
		binding := request.Binding
		before := len(old.Bindings)
		old.Bindings = slices.DeleteFunc(slices.Clone(old.Bindings), func(existing clusterBinding) bool {
			return existing.Target == binding.Target && existing.Key == binding.Key && bytes.Equal(existing.Arguments, binding.Arguments)
		})
		if m.maybeAutoDeleteLocked(request.Name, prior, old, builtinOK, len(old.Bindings) < before) {
			return clusterExchangeReply{}
		}
	case exchangePrune:
		before := len(old.Bindings)
		old.Bindings = slices.DeleteFunc(slices.Clone(old.Bindings), func(binding clusterBinding) bool {
			return slices.Contains(request.Prune, binding.Target)
		})
		if m.maybeAutoDeleteLocked(request.Name, prior, old, builtinOK, len(old.Bindings) < before) {
			return clusterExchangeReply{}
		}
	case exchangeBindEx:
		eb := request.ExchangeBinding
		if eb.Destination == "" || len(eb.Destination) > 255 || eb.Destination == request.Name || len(eb.Key) > 255 || len(eb.Arguments) > 64<<10 {
			return clusterExchangeReply{Code: "binding"}
		}
		for _, existing := range old.ExchangeBindings {
			if existing.Destination == eb.Destination && existing.Key == eb.Key && bytes.Equal(existing.Arguments, eb.Arguments) {
				return clusterExchangeReply{}
			}
		}
		if len(old.Bindings)+len(old.ExchangeBindings) >= maxExchangeBindings {
			return clusterExchangeReply{Code: "limit"}
		}
		old.ExchangeBindings = append(slices.Clone(old.ExchangeBindings), eb)
	case exchangeUnbindEx:
		eb := request.ExchangeBinding
		before := len(old.ExchangeBindings)
		old.ExchangeBindings = slices.DeleteFunc(slices.Clone(old.ExchangeBindings), func(existing clusterExchangeBinding) bool {
			if existing.Destination != eb.Destination || existing.Key != eb.Key {
				return false
			}
			return len(eb.Arguments) == 0 || bytes.Equal(existing.Arguments, eb.Arguments)
		})
		if m.maybeAutoDeleteLocked(request.Name, prior, old, builtinOK, len(old.ExchangeBindings) < before) {
			return clusterExchangeReply{}
		}
	case exchangePruneEx:
		before := len(old.ExchangeBindings)
		old.ExchangeBindings = slices.DeleteFunc(slices.Clone(old.ExchangeBindings), func(existing clusterExchangeBinding) bool {
			return slices.ContainsFunc(request.Prune, func(t clusterTarget) bool {
				return t.Queue == existing.Destination
			})
		})
		if m.maybeAutoDeleteLocked(request.Name, prior, old, builtinOK, len(old.ExchangeBindings) < before) {
			return clusterExchangeReply{}
		}
	default:
		return clusterExchangeReply{Code: "invalid"}
	}
	used := m.exchangeBytes + exchangeRecordSize(old) - exchangeRecordSize(prior)
	if used > maxExchangeSnapshot-exchangeSnapshotFraming || prior.Name == "" && len(m.exchanges) >= maxClusterExchanges {
		return clusterExchangeReply{Code: "limit"}
	}
	if m.exchanges == nil {
		m.exchanges = make(map[string]clusterExchange)
	}
	m.exchanges[request.Name] = old
	m.exchangeBytes = used
	m.exchangeRev++
	return clusterExchangeReply{}
}

func (m *ClusterMachine) maybeAutoDeleteLocked(name string, prior, updated clusterExchange, builtinOK, removed bool) bool {
	if !removed || !updated.AutoDelete || builtinOK || len(updated.Bindings) > 0 || len(updated.ExchangeBindings) > 0 {
		return false
	}
	m.exchangeBytes -= exchangeRecordSize(prior)
	delete(m.exchanges, name)
	m.exchangeRev++
	return true
}

func exchangeArgsEquivalent(wantWire, oldWire []byte) bool {
	if bytes.Equal(wantWire, oldWire) {
		return true
	}
	wantMap, err := decodeClusterArguments(wantWire)
	if err != nil {
		return false
	}
	oldMap, err := decodeClusterArguments(oldWire)
	if err != nil {
		return false
	}
	o, oOK := oldMap["alternate-exchange"]
	n, nOK := wantMap["alternate-exchange"]
	if oOK != nOK {
		return false
	}
	if !oOK {
		return true
	}
	return protocol.FieldTablesEqual(
		map[string]interface{}{"alternate-exchange": o},
		map[string]interface{}{"alternate-exchange": n},
	)
}

// sortedExchanges lists the exchanges by name, the order every snapshot and list reply uses.
func sortedExchanges(exchanges map[string]clusterExchange) exchangeRecords {
	list := make(exchangeRecords, 0, len(exchanges))
	for _, exchange := range exchanges {
		list = append(list, exchange)
	}
	slices.SortFunc(list, func(a, b clusterExchange) int { return strings.Compare(a.Name, b.Name) })
	return list
}

// exchangeRecordSize is what an exchange charges against maxExchangeSnapshot. Msgsize is an upper
// bound that depends only on field lengths, so every replica reaches the same decision whatever
// bytes the strings hold.
func exchangeRecordSize(ex clusterExchange) int {
	if ex.Name == "" {
		return 0
	}
	return ex.Msgsize()
}

func (m *ClusterMachine) AcceptsImmutableJournalCommands() bool {
	return m.queues.AcceptsImmutableJournalCommands()
}

func (m *ClusterMachine) JournalBodyCRCRanges(data []byte) []clusterproposal.BodyRange {
	return m.queues.JournalBodyCRCRanges(data)
}

func (m *ClusterMachine) ReleaseJournalSources() { m.queues.ReleaseJournalSources() }

func (m *ClusterMachine) CheckpointCostBytes() uint64 {
	return m.queues.EstimatedSnapshotBytes() + uint64(m.exchangeBytes)
}

// Snapshot only satisfies clusterraft.Machine: the shard state is indexed, so
// CaptureRefSnapshot is the one way out and this always refuses.
func (m *ClusterMachine) Snapshot() ([]byte, error) { return m.queues.Snapshot() }

func exchangeSnapshotPrefix(rev uint64, exchanges map[string]clusterExchange) (header [5]byte, encoded []byte, err error) {
	snapshot := exchangeSnapshot{Rev: rev, Exchanges: sortedExchanges(exchanges)}
	encoded, err = snapshot.MarshalMsg(make([]byte, 0, snapshot.Msgsize()))
	if err != nil {
		return [5]byte{}, nil, err
	}
	if len(encoded) > maxExchangeSnapshot {
		return [5]byte{}, nil, errors.New("cluster exchange snapshot exceeds its size limit")
	}
	header = [5]byte{exchangeSnapshotFormat}
	binary.BigEndian.PutUint32(header[1:], uint32(len(encoded)))
	return header, encoded, nil
}

var _ clusterraft.RefSnapshotMachine = (*ClusterMachine)(nil)

// CaptureRefSnapshot freezes shard state for one encoder, which runs off-lock.
// The exchange snapshot precedes the queue state, as in the ref snapshot layout.
func (m *ClusterMachine) CaptureRefSnapshot() func() ([]byte, []clusterproposal.BodyRef, error) {
	rev, exchanges := m.exchangeRev, maps.Clone(m.exchanges)
	encode := m.queues.CaptureRefSnapshotWithPrefix()
	return func() ([]byte, []clusterproposal.BodyRef, error) {
		header, exchangeSnapshot, err := exchangeSnapshotPrefix(rev, exchanges)
		if err != nil {
			return nil, nil, err
		}
		return encode(header[:], exchangeSnapshot)
	}
}

// RestoreRefs restores a snapshot from CaptureRefSnapshot. The queue machine
// takes its journal span holds through holds.
func (m *ClusterMachine) RestoreRefs(data []byte, refs []clusterproposal.BodyRef,
	holds clusterproposal.SpanHolds) error {
	return m.restore(data, func(queues *clusterqueue.Machine, state []byte) error {
		return queues.RestoreRefs(state, refs, holds)
	})
}

func (m *ClusterMachine) Restore(data []byte) error {
	return m.restore(data, (*clusterqueue.Machine).Restore)
}

func (m *ClusterMachine) restore(data []byte, restoreQueues func(*clusterqueue.Machine, []byte) error) error {
	if len(data) >= 5 && data[0] == 2 {
		return errors.New("AMQP shard snapshot format 2 carries no exchange revision and cannot be restored")
	}
	if len(data) < 5 || data[0] != exchangeSnapshotFormat {
		return errors.New("invalid AMQP shard snapshot")
	}
	length := int(binary.BigEndian.Uint32(data[1:5]))
	if length > maxExchangeSnapshot || length > len(data)-5 {
		return errors.New("invalid AMQP exchange snapshot length")
	}
	// Nothing routes on this replica's view while it is being replaced. The view comes back
	// with whatever the machine holds when restore returns: the snapshot, or on failure the
	// state it had.
	if m.projection != nil {
		m.projection.view.Store(nil)
		defer func() { m.publishExchanges() }()
	}
	restored := ClusterMachine{queues: m.queues, exchangeStats: m.exchangeStats, projection: m.projection}
	var snapshot exchangeSnapshot
	if err := unmarshalExchange(&snapshot, data[5:5+length]); err != nil {
		return err
	}
	if len(snapshot.Exchanges) > maxClusterExchanges {
		return errors.New("too many exchanges in snapshot")
	}
	restored.exchangeRev = snapshot.Rev
	if len(snapshot.Exchanges) > 0 {
		restored.exchanges = make(map[string]clusterExchange, len(snapshot.Exchanges))
	}
	previous := ""
	for _, exchange := range snapshot.Exchanges {
		// Names strictly increase, so a slice cannot collapse duplicates into one map entry.
		if exchange.Name == "" || exchange.Name <= previous || !isSupportedExchangeType(exchange.Type) ||
			len(exchange.Bindings) > maxExchangeBindings || len(exchange.ExchangeBindings) > maxExchangeBindings ||
			len(exchange.Bindings)+len(exchange.ExchangeBindings) > maxExchangeBindings {
			return errors.New("invalid exchange in snapshot")
		}
		previous = exchange.Name
		restored.exchanges[exchange.Name] = exchange
		restored.exchangeBytes += exchangeRecordSize(exchange)
	}
	if err := restoreQueues(&restored.queues, data[5+length:]); err != nil {
		return err
	}
	*m = restored
	return nil
}

func exchangeRequest(request clusterExchangeCommand) ([]byte, error) {
	data := append(make([]byte, 0, 1+request.Msgsize()), exchangePrefix)
	return request.MarshalMsg(data)
}

type exchangeReader interface {
	Query(context.Context, string, []byte) ([]byte, error)
}

func (b *ClusterBroker) exchange(ctx context.Context, name string, request clusterExchangeCommand) (clusterExchangeReply, error) {
	request.Name = name
	encoded, err := exchangeRequest(request)
	if err != nil {
		return clusterExchangeReply{}, err
	}
	// A source exchange's catalog lives in a normal data shard, so different
	// named exchanges can route concurrently on different shard leaders.
	key := exchangeShardKey(name)
	var raw []byte
	if request.Kind == exchangeDescribe {
		if reader, ok := b.cluster.(exchangeReader); ok {
			raw, err = reader.Query(ctx, key, encoded)
		} else {
			raw, err = b.submitReplay(ctx, key, encoded)
		}
	} else {
		err = retryMetadataBusy(ctx, func() (err error) {
			raw, err = b.cluster.Submit(ctx, key, encoded)
			return err
		})
	}
	if err != nil {
		return clusterExchangeReply{}, err
	}
	var reply clusterExchangeReply
	if err := unmarshalExchange(&reply, raw); err != nil {
		return reply, err
	}
	b.raiseExchangeFloor(name, reply.Rev)
	return reply, reply.err(name)
}

func (b *ClusterBroker) DeclareExchange(name, kind string, durable, autoDelete, internal bool, args map[string]interface{}) error {
	wire, err := protocol.EncodeCanonicalFieldTable(args)
	if err != nil {
		return fmt.Errorf("%w: %w", broker.ErrInvalidBindingArgument, err)
	}
	ctx, cancel := clusterContext()
	defer cancel()
	reply, err := b.exchange(ctx, name, clusterExchangeCommand{Kind: exchangeDeclare, Exchange: clusterExchange{
		Name: name, Type: kind, Durable: durable, AutoDelete: autoDelete, Internal: internal, Arguments: wire,
	}})
	if errors.Is(err, broker.ErrInequivalentArgs) && reply.Exchange.Type != "" {
		current := reply.Exchange
		if kind != current.Type {
			return broker.ExchangeDeclarationMismatch(name, "type", "'"+kind+"'", "'"+current.Type+"'")
		}
		for _, field := range []struct {
			name          string
			want, current bool
		}{
			{clusterFieldDurable, durable, current.Durable},
			{clusterFieldAutoDelete, autoDelete, current.AutoDelete},
			{"internal", internal, current.Internal},
		} {
			if field.want != field.current {
				return broker.ExchangeDeclarationMismatch(
					name,
					field.name,
					"'"+strconv.FormatBool(field.want)+"'",
					"'"+strconv.FormatBool(field.current)+"'",
				)
			}
		}
	}
	return err
}

func (b *ClusterBroker) ExchangeDeclarePassive(name string) error {
	ctx, cancel := clusterContext()
	defer cancel()
	_, err := b.exchange(ctx, name, clusterExchangeCommand{Kind: exchangeDescribe})
	return err
}

func (b *ClusterBroker) DeleteExchange(name string, ifUnused bool) error {
	ctx, cancel := clusterContext()
	defer cancel()
	request := clusterExchangeCommand{Kind: exchangeDelete, IfUnused: ifUnused}
	_, err := b.exchange(ctx, name, request)
	if errors.Is(err, broker.ErrExchangeInUse) {
		if err := b.pruneObsoleteBindings(ctx, name); err != nil {
			return err
		}
		_, err = b.exchange(ctx, name, request)
	}
	if errors.Is(err, interfaces.ErrExchangeNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	b.cleanupIncomingExchangeBindings(ctx, name)
	return nil
}

func (b *ClusterBroker) pruneObsoleteBindings(ctx context.Context, name string) error {
	reply, err := b.exchange(ctx, name, clusterExchangeCommand{Kind: exchangeDescribe})
	if errors.Is(err, interfaces.ErrExchangeNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	var stale []clusterTarget
	seen := make(map[clusterTarget]struct{})
	hasLive := false
	for _, binding := range reply.Exchange.Bindings {
		target := binding.Target
		if _, ok := seen[target]; ok {
			continue
		}
		seen[target] = struct{}{}
		info, err := b.describe(ctx, target.Queue)
		switch {
		case errors.Is(err, clusterqueue.ErrQueueNotFound):
			stale = append(stale, target)
		case err != nil:
			return err
		case info.Incarnation == target.Incarnation:
			hasLive = true
		default:
			stale = append(stale, target)
		}
	}
	var staleEx []clusterTarget
	seenEx := make(map[string]struct{})
	for _, eb := range reply.Exchange.ExchangeBindings {
		if _, ok := seenEx[eb.Destination]; ok {
			continue
		}
		seenEx[eb.Destination] = struct{}{}
		_, err := b.exchange(ctx, eb.Destination, clusterExchangeCommand{Kind: exchangeDescribe})
		switch {
		case errors.Is(err, interfaces.ErrExchangeNotFound):
			staleEx = append(staleEx, clusterTarget{Queue: eb.Destination, Incarnation: 1})
		case err != nil:
			return err
		default:
			hasLive = true
		}
	}
	if len(stale) > 0 {
		if _, err := b.exchange(ctx, name, clusterExchangeCommand{Kind: exchangePrune, Prune: stale}); err != nil && !errors.Is(err, interfaces.ErrExchangeNotFound) {
			return err
		}
	}
	if len(staleEx) > 0 {
		if _, err := b.exchange(ctx, name, clusterExchangeCommand{Kind: exchangePruneEx, Prune: staleEx}); err != nil && !errors.Is(err, interfaces.ErrExchangeNotFound) {
			return err
		}
	}
	if hasLive {
		return broker.ExchangeInUseError(name)
	}
	return nil
}

func (b *ClusterBroker) cleanupIncomingExchangeBindings(ctx context.Context, deleted string) {
	exchanges, err := b.listAllExchanges(ctx)
	if err != nil {
		return
	}
	toClean := []string{deleted}
	cleaned := map[string]struct{}{deleted: {}}
	for len(toClean) > 0 {
		dst := toClean[0]
		toClean = toClean[1:]
		pruneArg := []clusterTarget{{Queue: dst, Incarnation: 1}}
		for _, ex := range exchanges {
			hasDest := false
			for _, eb := range ex.ExchangeBindings {
				if eb.Destination == dst {
					hasDest = true
					break
				}
			}
			if !hasDest {
				continue
			}
			if _, err := b.exchange(ctx, ex.Name, clusterExchangeCommand{Kind: exchangePruneEx, Prune: pruneArg}); err != nil {
				continue
			}
			if ex.AutoDelete {
				if _, visited := cleaned[ex.Name]; visited {
					continue
				}
				_, derr := b.exchange(ctx, ex.Name, clusterExchangeCommand{Kind: exchangeDescribe})
				if errors.Is(derr, interfaces.ErrExchangeNotFound) {
					cleaned[ex.Name] = struct{}{}
					toClean = append(toClean, ex.Name)
				}
			}
		}
	}
}

func (b *ClusterBroker) listAllExchanges(ctx context.Context) ([]clusterExchange, error) {
	if b == nil || b.cluster == nil {
		return nil, nil
	}
	data, err := exchangeRequest(clusterExchangeCommand{Kind: exchangeList})
	if err != nil {
		return nil, err
	}
	var replies [][]byte
	if query, ok := b.cluster.(clusterShardReader); ok {
		replies, err = query.SubmitEachShard(ctx, data)
		if err != nil {
			return nil, err
		}
	} else {
		raw, err := b.cluster.Submit(ctx, "\x00exchange:", data)
		if err != nil {
			return nil, err
		}
		replies = [][]byte{raw}
	}
	var out []clusterExchange
	for _, raw := range replies {
		var reply clusterExchangeReply
		if err := unmarshalExchange(&reply, raw); err != nil {
			return nil, err
		}
		if reply.Code != "" {
			return nil, reply.err("")
		}
		out = append(out, reply.Exchanges...)
	}
	return out, nil
}

func (b *ClusterBroker) BindQueue(queue, exchange, key string, args map[string]interface{}) error {
	ctx, cancel := clusterContext()
	defer cancel()
	info, err := b.describe(ctx, queue)
	if err != nil {
		return clusterQueueError(queue, err)
	}
	ex, err := b.exchange(ctx, exchange, clusterExchangeCommand{Kind: exchangeDescribe})
	if err != nil {
		return err
	}
	if ex.Exchange.Type == "headers" {
		if err := broker.ValidateHeadersBinding(args); err != nil {
			return err
		}
	}
	wire, err := protocol.EncodeCanonicalFieldTable(args)
	if err != nil {
		return fmt.Errorf("%w: %w", broker.ErrInvalidBindingArgument, err)
	}
	_, err = b.exchange(ctx, exchange, clusterExchangeCommand{Kind: exchangeBind, Binding: clusterBinding{
		Target: clusterTarget{Queue: queue, Incarnation: info.Incarnation}, Key: key, Arguments: wire,
	}})
	return err
}

func (b *ClusterBroker) UnbindQueue(queue, exchange, key string) error {
	return b.UnbindQueueWithArguments(queue, exchange, key, nil)
}
func (b *ClusterBroker) UnbindQueueWithArguments(queue, exchange, key string, args map[string]interface{}) error {
	ctx, cancel := clusterContext()
	defer cancel()
	info, err := b.describe(ctx, queue)
	if err != nil {
		return clusterQueueError(queue, err)
	}
	wire, err := protocol.EncodeCanonicalFieldTable(args)
	if err != nil {
		return fmt.Errorf("%w: %w", broker.ErrInvalidBindingArgument, err)
	}
	_, err = b.exchange(ctx, exchange, clusterExchangeCommand{Kind: exchangeUnbind, Binding: clusterBinding{
		Target: clusterTarget{Queue: queue, Incarnation: info.Incarnation}, Key: key, Arguments: wire,
	}})
	return err
}

func (b *ClusterBroker) BindExchange(destination, source, routingKey string, arguments map[string]interface{}) error {
	if source == "" {
		return fmt.Errorf("%w: cannot bind from default exchange", broker.ErrInvalidBindingArgument)
	}
	if destination == "" {
		return fmt.Errorf("%w: cannot bind to default exchange", broker.ErrInvalidBindingArgument)
	}
	ctx, cancel := clusterContext()
	defer cancel()
	src, err := b.exchange(ctx, source, clusterExchangeCommand{Kind: exchangeDescribe})
	if err != nil {
		return err
	}
	if src.Exchange.Type == "headers" {
		if err := broker.ValidateHeadersBinding(arguments); err != nil {
			return err
		}
	}
	if _, err := b.exchange(ctx, destination, clusterExchangeCommand{Kind: exchangeDescribe}); err != nil {
		return err
	}
	if source == destination {
		return fmt.Errorf("%w: exchange binding cycle detected: %s -> %s", broker.ErrInvalidBindingArgument, destination, source)
	}
	cycle, err := b.wouldCreateExchangeCycle(ctx, destination, source)
	if err != nil {
		return err
	}
	if cycle {
		return fmt.Errorf("%w: exchange binding cycle detected: binding %s -> %s would create a cycle", broker.ErrInvalidBindingArgument, destination, source)
	}
	wire, err := protocol.EncodeCanonicalFieldTable(arguments)
	if err != nil {
		return fmt.Errorf("%w: %w", broker.ErrInvalidBindingArgument, err)
	}
	_, err = b.exchange(ctx, source, clusterExchangeCommand{
		Kind:            exchangeBindEx,
		ExchangeBinding: clusterExchangeBinding{Destination: destination, Key: routingKey, Arguments: wire},
	})
	return err
}

func (b *ClusterBroker) wouldCreateExchangeCycle(ctx context.Context, destination, source string) (bool, error) {
	visited := make(map[string]struct{})
	var reachable func(string) (bool, error)
	reachable = func(current string) (bool, error) {
		if current == source {
			return true, nil
		}
		if _, ok := visited[current]; ok {
			return false, nil
		}
		visited[current] = struct{}{}
		reply, err := b.exchange(ctx, current, clusterExchangeCommand{Kind: exchangeDescribe})
		if errors.Is(err, interfaces.ErrExchangeNotFound) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		for _, eb := range reply.Exchange.ExchangeBindings {
			hit, err := reachable(eb.Destination)
			if err != nil || hit {
				return hit, err
			}
		}
		return false, nil
	}
	return reachable(destination)
}

func (b *ClusterBroker) UnbindExchange(destination, source, routingKey string) error {
	if source == "" || destination == "" {
		return nil
	}
	ctx, cancel := clusterContext()
	defer cancel()
	_, err := b.exchange(ctx, source, clusterExchangeCommand{
		Kind:            exchangeUnbindEx,
		ExchangeBinding: clusterExchangeBinding{Destination: destination, Key: routingKey},
	})
	if errors.Is(err, interfaces.ErrExchangeNotFound) {
		return nil
	}
	return err
}

func (b *ClusterBroker) route(ctx context.Context, name, key string, headers map[string]interface{}) ([]clusterTarget, error) {
	reply, err := b.describeForPublish(ctx, name)
	if err != nil {
		return nil, err
	}
	if reply.Exchange.Internal {
		return nil, broker.ExchangeInternalError(name)
	}
	if len(reply.Exchange.ExchangeBindings) == 0 && len(reply.Exchange.Arguments) == 0 {
		return routeClusterExchange(reply.Exchange, key, headers)
	}

	visited := make(map[string]struct{})
	seen := make(map[clusterTarget]struct{})
	targets := make([]clusterTarget, 0)
	if err := b.collectClusterTargets(ctx, reply.Exchange, key, headers, visited, seen, &targets); err != nil {
		return nil, err
	}
	cur := reply.Exchange
	for len(targets) == 0 {
		ae := alternateExchangeName(cur.Arguments)
		if ae == "" {
			break
		}
		if _, already := visited[ae]; already {
			break
		}
		aeReply, err := b.describeForPublish(ctx, ae)
		if errors.Is(err, interfaces.ErrExchangeNotFound) {
			break
		}
		if err != nil {
			return nil, err
		}
		if err := b.collectClusterTargets(ctx, aeReply.Exchange, key, headers, visited, seen, &targets); err != nil {
			return nil, err
		}
		cur = aeReply.Exchange
	}
	return targets, nil
}

func (b *ClusterBroker) collectClusterTargets(
	ctx context.Context,
	ex clusterExchange,
	key string,
	headers map[string]interface{},
	visited map[string]struct{},
	seen map[clusterTarget]struct{},
	targets *[]clusterTarget,
) error {
	if _, ok := visited[ex.Name]; ok {
		return nil
	}
	visited[ex.Name] = struct{}{}

	for _, binding := range ex.Bindings {
		match, err := matchClusterBinding(ex.Type, binding.Key, binding.Arguments, key, headers)
		if err != nil {
			return err
		}
		if _, ok := seen[binding.Target]; match && !ok {
			seen[binding.Target] = struct{}{}
			*targets = append(*targets, binding.Target)
		}
	}

	var staleEx []clusterTarget
	for _, eb := range ex.ExchangeBindings {
		match, err := matchClusterBinding(ex.Type, eb.Key, eb.Arguments, key, headers)
		if err != nil {
			return err
		}
		if !match {
			continue
		}
		if _, ok := visited[eb.Destination]; ok {
			continue
		}
		// describeForPublish reports a destination missing only from a fenced read, so the
		// prune below never removes a binding because this node's copy lagged.
		destReply, err := b.describeForPublish(ctx, eb.Destination)
		if errors.Is(err, interfaces.ErrExchangeNotFound) {
			staleEx = append(staleEx, clusterTarget{Queue: eb.Destination, Incarnation: 1})
			continue
		}
		if err != nil {
			return err
		}
		if err := b.collectClusterTargets(ctx, destReply.Exchange, key, headers, visited, seen, targets); err != nil {
			return err
		}
	}
	if len(staleEx) > 0 {
		_, _ = b.exchange(ctx, ex.Name, clusterExchangeCommand{Kind: exchangePruneEx, Prune: staleEx})
	}
	return nil
}

func alternateExchangeName(rawArgs []byte) string {
	if len(rawArgs) == 0 {
		return ""
	}
	args, err := decodeClusterArguments(rawArgs)
	if err != nil {
		return ""
	}
	ae, _ := args["alternate-exchange"].(string)
	return ae
}

func matchClusterBinding(exType, bindKey string, bindArgs []byte, routingKey string, headers map[string]interface{}) (bool, error) {
	switch exType {
	case "direct":
		return bindKey == routingKey, nil
	case "fanout":
		return true, nil
	case "topic":
		return broker.MatchTopicPattern(bindKey, routingKey), nil
	case "headers":
		args, err := decodeClusterArguments(bindArgs)
		if err != nil {
			return false, err
		}
		return broker.MatchHeaders(args, headers), nil
	default:
		return false, nil
	}
}

func routeClusterExchange(ex clusterExchange, key string, headers map[string]interface{}) ([]clusterTarget, error) {
	if ex.Internal {
		return nil, broker.ExchangeInternalError(ex.Name)
	}
	targets := make([]clusterTarget, 0)
	seen := make(map[clusterTarget]struct{})
	for _, binding := range ex.Bindings {
		match, err := matchClusterBinding(ex.Type, binding.Key, binding.Arguments, key, headers)
		if err != nil {
			return nil, err
		}
		if _, ok := seen[binding.Target]; match && !ok {
			seen[binding.Target] = struct{}{}
			targets = append(targets, binding.Target)
		}
	}
	return targets, nil
}

func (b *ClusterBroker) GetExchanges() map[string]*protocol.Exchange {
	result := make(map[string]*protocol.Exchange)
	result[""] = &protocol.Exchange{Kind: "direct", Durable: true}
	for _, kind := range []string{"direct", "fanout", "topic", "headers"} {
		name := "amq." + kind
		result[name] = &protocol.Exchange{Name: name, Kind: kind, Durable: true}
	}
	query, ok := b.cluster.(clusterShardReader)
	if !ok {
		return result
	}
	ctx, cancel := clusterContext()
	defer cancel()
	data, _ := exchangeRequest(clusterExchangeCommand{Kind: exchangeList})
	replies, err := query.SubmitEachShard(ctx, data)
	if err != nil {
		return result
	}
	for _, raw := range replies {
		var reply clusterExchangeReply
		if err := unmarshalExchange(&reply, raw); err != nil || reply.Code != "" {
			continue
		}
		for _, ex := range reply.Exchanges {
			args, err := decodeClusterArguments(ex.Arguments)
			if err == nil {
				result[ex.Name] = &protocol.Exchange{Name: ex.Name, Kind: ex.Type, Durable: ex.Durable, AutoDelete: ex.AutoDelete, Internal: ex.Internal, Arguments: args}
			}
		}
	}
	return result
}

// ListBindings returns every live queue and exchange-to-exchange binding in the
// replicated cluster exchange catalog. Bindings targeting deleted or superseded
// queue incarnations (or deleted destination exchanges) are filtered out.
func (b *ClusterBroker) ListBindings() ([]broker.BindingView, error) {
	if b == nil || b.cluster == nil {
		return nil, nil
	}
	query, ok := b.cluster.(clusterShardReader)
	if !ok {
		return []broker.BindingView{}, nil
	}
	ctx, cancel := clusterContext()
	defer cancel()

	exData, err := exchangeRequest(clusterExchangeCommand{Kind: exchangeList})
	if err != nil {
		return nil, err
	}
	exReplies, err := query.SubmitEachShard(ctx, exData)
	if err != nil {
		return nil, err
	}
	var exchanges []clusterExchange
	hasQueueBindings := false
	hasBindings := false
	liveExchanges := map[string]struct{}{
		"amq.direct":  {},
		"amq.fanout":  {},
		"amq.topic":   {},
		"amq.headers": {},
	}
	for _, raw := range exReplies {
		var reply clusterExchangeReply
		if err := unmarshalExchange(&reply, raw); err != nil {
			return nil, err
		}
		if reply.Code != "" {
			return nil, reply.err("")
		}
		for _, ex := range reply.Exchanges {
			liveExchanges[ex.Name] = struct{}{}
			if len(ex.Bindings) > 0 {
				hasQueueBindings = true
				hasBindings = true
			}
			if len(ex.ExchangeBindings) > 0 {
				hasBindings = true
			}
			exchanges = append(exchanges, ex)
		}
	}
	if !hasBindings {
		return []broker.BindingView{}, nil
	}

	var liveQueues map[string]clusterqueue.QueueID
	if hasQueueBindings {
		queueCmd, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.ListQueues})
		if err != nil {
			return nil, err
		}
		queueReplies, err := query.SubmitEachShard(ctx, queueCmd)
		if err != nil {
			return nil, err
		}
		liveQueues = make(map[string]clusterqueue.QueueID)
		for _, raw := range queueReplies {
			reply, err := clusterqueue.DecodeResponse(raw)
			if err != nil {
				return nil, err
			}
			if err := reply.Err(); err != nil {
				return nil, err
			}
			for _, info := range reply.Queues {
				liveQueues[info.Name] = info.Incarnation
			}
		}
	}

	var out []broker.BindingView
	for _, ex := range exchanges {
		for _, binding := range ex.Bindings {
			inc, exists := liveQueues[binding.Target.Queue]
			if !exists || inc != binding.Target.Incarnation {
				continue
			}
			args, err := decodeClusterArguments(binding.Arguments)
			if err != nil {
				return nil, err
			}
			out = append(out, broker.BindingView{
				Source:          ex.Name,
				Destination:     binding.Target.Queue,
				DestinationType: "queue",
				RoutingKey:      binding.Key,
				Arguments:       args,
			})
		}
		for _, eb := range ex.ExchangeBindings {
			if _, exists := liveExchanges[eb.Destination]; !exists {
				continue
			}
			args, err := decodeClusterArguments(eb.Arguments)
			if err != nil {
				return nil, err
			}
			out = append(out, broker.BindingView{
				Source:          ex.Name,
				Destination:     eb.Destination,
				DestinationType: "exchange",
				RoutingKey:      eb.Key,
				Arguments:       args,
			})
		}
	}
	if out == nil {
		return []broker.BindingView{}, nil
	}
	return out, nil
}
