package cluster

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"

	"github.com/tinylib/msgp/msgp"
)

const catalogID = ^uint64(0)
const replicaCount = 3

type view struct {
	Cluster       string
	Shards, Epoch uint64
	Nodes         []Peer
	Placements    []placement
	Catalog       placement
	CatalogTarget []uint64
	Nonces        map[uint64]string
	Draining      []uint64
	Retired       map[uint64]string
}

var errUnsortedNodeIDs = errors.New("node ID list must be strictly increasing")

// nodeIDList is a bounded, strictly increasing list of node IDs.
type nodeIDList []uint64

func (l *nodeIDList) UnmarshalMsg(b []byte) ([]byte, error) {
	n, rest, err := msgp.ReadArrayHeaderBytes(b)
	if err != nil {
		*l = nil
		return b, msgp.WrapError(err)
	}
	if uint64(n) > uint64(maxPeers) {
		*l = nil
		return b, msgp.ErrLimitExceeded
	}
	if uint64(n) > uint64(len(rest)) {
		*l = nil
		return b, msgp.ErrShortBytes
	}
	if n == 0 {
		*l = nil
		return rest, nil
	}
	s := make([]uint64, n)
	for i := range s {
		var id uint64
		if id, rest, err = msgp.ReadUint64Bytes(rest); err != nil {
			*l = nil
			return rest, msgp.WrapError(err, i)
		}
		if i > 0 && id <= s[i-1] {
			*l = nil
			return rest, errUnsortedNodeIDs
		}
		s[i] = id
	}
	*l = s
	return rest, nil
}

func (l nodeIDList) MarshalMsg(b []byte) ([]byte, error) {
	b = msgp.AppendArrayHeader(b, uint32(len(l)))
	for _, id := range l {
		b = msgp.AppendUint64(b, id)
	}
	return b, nil
}

func (l nodeIDList) Msgsize() int {
	return msgp.ArrayHeaderSize + len(l)*msgp.Uint64Size
}

var _ msgp.Unmarshaler = (*nodeIDList)(nil)

func (v view) isDraining(id uint64) bool {
	_, ok := slices.BinarySearch(v.Draining, id)
	return ok
}

func (v view) isRetired(id uint64) bool {
	_, ok := v.Retired[id]
	return ok
}

func (v view) isRetiredNonce(nonce string) bool {
	if nonce == "" || len(v.Retired) == 0 {
		return false
	}
	for _, retiredNonce := range v.Retired {
		if retiredNonce == nonce {
			return true
		}
	}
	return false
}

type catalog struct {
	initial view
	current atomic.Pointer[view]
}

func newCatalog(id string, shards uint64, seeds []Peer) (*catalog, error) {
	if id == "" || len(id) > 128 || shards == 0 || shards > 1024 || (len(seeds) == 0 || len(seeds) > replicaCount) {
		return nil, errors.New("cluster requires an ID, one to three seed peers and 1-1024 shards")
	}
	nodes := slices.Clone(seeds)
	slices.SortFunc(nodes, comparePeer)
	if err := checkPeers(nodes); err != nil {
		return nil, err
	}
	voters := make([]uint64, 0, len(nodes))
	for _, node := range nodes {
		voters = append(voters, node.ID)
	}
	initial := view{Cluster: id, Shards: shards, Epoch: 1, Nodes: nodes, Placements: make([]placement, shards), Catalog: placement{Group: catalogID, Voters: voters}, CatalogTarget: voters}
	for i := range initial.Placements {
		initial.Placements[i] = placement{Group: uint64(i + 1), Voters: voters}
	}
	c := &catalog{initial: initial}
	c.current.Store(&initial)
	return c, nil
}

func compareID(a, b uint64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}
func comparePeer(a, b Peer) int           { return compareID(a.ID, b.ID) }
func (c *catalog) view() view             { return *c.current.Load() }
func contains(a []uint64, id uint64) bool { return slices.Contains(a, id) }
func lookupPeer(v view, id uint64) (Peer, bool) {
	i, ok := slices.BinarySearchFunc(v.Nodes, id, func(p Peer, id uint64) int { return compareID(p.ID, id) })
	if !ok {
		return Peer{}, false
	}
	return v.Nodes[i], true
}
func address(v view, id uint64) string {
	peer, _ := lookupPeer(v, id)
	return peer.Address
}
func equalMembers(a, b []uint64) bool {
	return len(a) == len(b) && slices.Equal(a, b)
}
func validAddress(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	n, numberErr := strconv.ParseUint(port, 10, 16)
	return err == nil && numberErr == nil && n != 0 && host != "" && !strings.ContainsAny(host, " \t\r\n/?#@")
}
func checkPeers(peers []Peer) error {
	addresses := make(map[string]bool, len(peers))
	var prior uint64
	for _, peer := range peers {
		localOnly := len(peers) == 1 && peer.Address == ""
		if !clusterraft.ValidMemberID(peer.ID) || peer.ID <= prior || (!localOnly && !validAddress(peer.Address)) || addresses[peer.Address] {
			return errors.New("peer IDs and advertised addresses must be valid and unique")
		}
		prior, addresses[peer.Address] = peer.ID, true
	}
	return nil
}

func groupFor(queue string, shards uint64) uint64 { return clusterqueue.ShardFor(queue, shards) }

// rank returns the highest scoring peers first, with preferred leader first.
func rank(v view, group uint64) []uint64 {
	type candidate struct{ id, score uint64 }
	var top [replicaCount]candidate
	var key [16]byte
	binary.BigEndian.PutUint64(key[:8], group)
	for _, peer := range v.Nodes {
		binary.BigEndian.PutUint64(key[8:], peer.ID)
		sum := sha256.Sum256(key[:])
		c := candidate{peer.ID, binary.BigEndian.Uint64(sum[:8])}
		for i := range top {
			if top[i].id == 0 || c.score > top[i].score {
				top[i], c = c, top[i]
				if c.id == 0 {
					break
				}
			}
		}
	}
	result := make([]uint64, 0, replicaCount)
	for _, peer := range top {
		if peer.id != 0 {
			result = append(result, peer.id)
		}
	}
	return result
}

// wire converts a view to its encoded form, with the nonces, draining IDs, and retired tombstones sorted by node ID.
func (v view) wire() viewWire {
	w := viewWire{Cluster: v.Cluster, Shards: v.Shards, Epoch: v.Epoch, Nodes: v.Nodes, Placements: v.Placements,
		Catalog: v.Catalog, CatalogTarget: v.CatalogTarget}
	if len(v.Nonces) != 0 {
		w.Nonces = make(nonceList, 0, len(v.Nonces))
		for id, nonce := range v.Nonces {
			w.Nonces = append(w.Nonces, nodeNonce{ID: id, Nonce: nonce})
		}
		slices.SortFunc(w.Nonces, func(a, b nodeNonce) int { return compareID(a.ID, b.ID) })
	}
	if len(v.Draining) != 0 {
		w.Draining = nodeIDList(slices.Clone(v.Draining))
		slices.Sort(w.Draining)
	}
	if len(v.Retired) != 0 {
		w.Retired = make(nonceList, 0, len(v.Retired))
		for id, nonce := range v.Retired {
			w.Retired = append(w.Retired, nodeNonce{ID: id, Nonce: nonce})
		}
		slices.SortFunc(w.Retired, func(a, b nodeNonce) int { return compareID(a.ID, b.ID) })
	}
	return w
}

func (w viewWire) view() view {
	v := view{Cluster: w.Cluster, Shards: w.Shards, Epoch: w.Epoch, Nodes: w.Nodes, Placements: w.Placements,
		Catalog: w.Catalog, CatalogTarget: w.CatalogTarget}
	if len(w.Nonces) != 0 {
		v.Nonces = make(map[uint64]string, len(w.Nonces))
		for _, n := range w.Nonces {
			v.Nonces[n.ID] = n.Nonce
		}
	}
	if len(w.Draining) != 0 {
		v.Draining = slices.Clone([]uint64(w.Draining))
	}
	if len(w.Retired) != 0 {
		v.Retired = make(map[uint64]string, len(w.Retired))
		for _, n := range w.Retired {
			v.Retired[n.ID] = n.Nonce
		}
	}
	return v
}

// encodeWire encodes a generated wire value. Encoding a wire type cannot fail.
func encodeWire(m msgp.Marshaler) []byte {
	data, err := m.MarshalMsg(nil)
	if err != nil {
		panic(err)
	}
	return data
}

// decodeWire decodes into a target the caller has just zeroed and refuses trailing bytes.
func decodeWire(raw []byte, target msgp.Unmarshaler) error {
	rest, err := target.UnmarshalMsg(raw)
	if err != nil {
		return err
	}
	if len(rest) != 0 {
		return errTrailingBytes
	}
	return nil
}

var errTrailingBytes = errors.New("trailing bytes after wire value")

func decodeView(raw []byte) (view, error) {
	var w viewWire
	if err := decodeWire(raw, &w); err != nil {
		return view{}, err
	}
	return w.view(), nil
}

func decodeCatalogReply(raw []byte) (catalogReply, error) {
	var reply catalogReply
	err := decodeWire(raw, &reply)
	return reply, err
}

func validNonce(s string) bool {
	if len(s) != 32 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func (c *catalog) Apply(raw []byte) []byte {
	v := c.view()
	reply := catalogReply{View: v.wire()}
	var cmd catalogCommand
	if decodeWire(raw, &cmd) != nil {
		reply.Error = "invalid catalog command"
		return encodeWire(&reply)
	}
	changed := false
	switch {
	case cmd.ActivateSeed != nil && cmd.Join == nil && cmd.Report == nil && cmd.Nonce == "" && cmd.DrainNode == 0 && cmd.UndrainNode == 0 && cmd.RemoveNode == 0:
		p := *cmd.ActivateSeed
		current, known := lookupPeer(v, p.ID)
		switch {
		case len(c.initial.Nodes) != 1 || p.ID != c.initial.Nodes[0].ID || !known || !validAddress(p.Address):
			reply.Error = "activation requires the sole original voter and a valid peer address"
		case current.Address == p.Address:
			// A retry can arrive after the first replicas have already joined.
		case current.Address != "" || len(v.Nodes) != 1:
			reply.Error = "seed peer address already established"
		default:
			v.Nodes = []Peer{p}
			changed = true
		}
	case cmd.Join != nil && cmd.ActivateSeed == nil && cmd.Report == nil && cmd.DrainNode == 0 && cmd.UndrainNode == 0 && cmd.RemoveNode == 0:
		p := *cmd.Join
		known, enrolled := lookupPeer(v, p.ID)
		switch {
		case len(v.Nodes) == 1 && v.Nodes[0].Address == "":
			reply.Error = "activate the seed peer address before enrollment"
		case !validNonce(cmd.Nonce):
			reply.Error = "invalid enrollment identity"
		case v.isRetired(p.ID):
			reply.Error = "node identity permanently retired"
		case v.isRetiredNonce(cmd.Nonce):
			reply.Error = "enrollment identity permanently retired"
		case enrolled && known.Address == p.Address && v.Nonces[p.ID] == cmd.Nonce:
		case enrolled:
			reply.Error = "node identity already enrolled"
		case len(v.Nodes) >= maxPeers:
			reply.Error = "cluster peer limit reached"
		default:
			nodes := append(slices.Clone(v.Nodes), p)
			slices.SortFunc(nodes, comparePeer)
			if err := checkPeers(nodes); err != nil {
				reply.Error = err.Error()
				break
			}
			v.Nodes = nodes
			v.Nonces = maps.Clone(v.Nonces)
			if v.Nonces == nil {
				v.Nonces = make(map[uint64]string)
			}
			v.Nonces[p.ID] = cmd.Nonce
			if len(v.CatalogTarget) < replicaCount {
				v.CatalogTarget = append(slices.Clone(v.CatalogTarget), p.ID)
			}
			changed = true
		}
	case cmd.Report != nil && cmd.Join == nil && cmd.ActivateSeed == nil && cmd.Nonce == "" && cmd.DrainNode == 0 && cmd.UndrainNode == 0 && cmd.RemoveNode == 0:
		p := *cmd.Report
		if !checkPlacement(v, p) {
			reply.Error = "invalid committed placement"
			break
		}
		current := groupPlacement(v, p.Group)
		if p.Index == current.Index && (!equalMembers(p.Voters, current.Voters) || !equalMembers(p.Learners, current.Learners)) {
			reply.Error = "conflicting placement at one index"
		} else if p.Index > current.Index {
			if p.Group == catalogID {
				v.Catalog = p
			} else {
				v.Placements = slices.Clone(v.Placements)
				v.Placements[p.Group-1] = p
			}
			changed = true
		}
	case cmd.DrainNode != 0 && cmd.Join == nil && cmd.ActivateSeed == nil && cmd.Report == nil && cmd.Nonce == "" && cmd.UndrainNode == 0 && cmd.RemoveNode == 0:
		id := cmd.DrainNode
		if _, known := lookupPeer(v, id); !known {
			reply.Error = "unknown node"
			break
		}
		if !v.isDraining(id) {
			draining := append(slices.Clone(v.Draining), id)
			slices.Sort(draining)
			v.Draining = draining
			changed = true
		}
	case cmd.UndrainNode != 0 && cmd.Join == nil && cmd.ActivateSeed == nil && cmd.Report == nil && cmd.Nonce == "" && cmd.DrainNode == 0 && cmd.RemoveNode == 0:
		id := cmd.UndrainNode
		if _, known := lookupPeer(v, id); !known {
			reply.Error = "unknown node"
			break
		}
		if v.isDraining(id) {
			draining := make([]uint64, 0, len(v.Draining)-1)
			for _, existing := range v.Draining {
				if existing != id {
					draining = append(draining, existing)
				}
			}
			if len(draining) == 0 {
				v.Draining = nil
			} else {
				v.Draining = draining
			}
			changed = true
		}
	case cmd.RemoveNode != 0 && cmd.Join == nil && cmd.ActivateSeed == nil && cmd.Report == nil && cmd.Nonce == "" && cmd.DrainNode == 0 && cmd.UndrainNode == 0:
		id := cmd.RemoveNode
		if _, known := lookupPeer(v, id); !known {
			if v.isRetired(id) {
				// Idempotent retry of an already-retired node.
				break
			}
			reply.Error = "unknown node"
			break
		}
		if len(v.Nodes) <= 1 {
			reply.Error = "cannot remove the last node in the cluster"
			break
		}
		if len(v.Retired) >= maxNonces {
			reply.Error = "retired node limit reached"
			break
		}
		retired := maps.Clone(v.Retired)
		if retired == nil {
			retired = make(map[uint64]string)
		}
		retired[id] = v.Nonces[id]
		v.Retired = retired
		if _, hasNonce := v.Nonces[id]; hasNonce {
			nonces := maps.Clone(v.Nonces)
			delete(nonces, id)
			if len(nonces) == 0 {
				v.Nonces = nil
			} else {
				v.Nonces = nonces
			}
		}
		if v.isDraining(id) {
			draining := make([]uint64, 0, len(v.Draining)-1)
			for _, existing := range v.Draining {
				if existing != id {
					draining = append(draining, existing)
				}
			}
			if len(draining) == 0 {
				v.Draining = nil
			} else {
				v.Draining = draining
			}
		}
		nodes := make([]Peer, 0, len(v.Nodes)-1)
		for _, p := range v.Nodes {
			if p.ID != id {
				nodes = append(nodes, p)
			}
		}
		v.Nodes = nodes
		if contains(v.CatalogTarget, id) {
			target := make([]uint64, 0, min(replicaCount, len(v.Nodes)))
			for _, existing := range v.CatalogTarget {
				if existing != id {
					target = append(target, existing)
				}
			}
			wantLen := min(replicaCount, len(v.Nodes))
			for _, p := range v.Nodes {
				if len(target) >= wantLen {
					break
				}
				if !contains(target, p.ID) {
					target = append(target, p.ID)
				}
			}
			v.CatalogTarget = target
		}
		changed = true
	default:
		reply.Error = "invalid catalog command"
	}
	if changed {
		v.Epoch++
		c.current.Store(&v)
		reply.View = v.wire()
	}
	return encodeWire(&reply)
}

func checkPlacement(v view, p placement) bool {
	if p.Group == 0 || (p.Group != catalogID && p.Group > v.Shards) || len(p.Voters) < 1 || len(p.Voters) > replicaCount+1 || len(p.Learners) > 1 {
		return false
	}
	for _, list := range [][]uint64{p.Voters, p.Learners} {
		var prior uint64
		for _, id := range list {
			_, known := lookupPeer(v, id)
			if id <= prior || (!known && !v.isRetired(id)) {
				return false
			}
			prior = id
		}
	}
	return len(p.Learners) == 0 || !contains(p.Voters, p.Learners[0])
}

func groupPlacement(v view, id uint64) placement {
	if id == catalogID || id == authGroupID || id == mqttGroupID {
		return v.Catalog
	}
	return v.Placements[id-1]
}

// preferNonDraining returns members with non-draining peers ordered before
// draining peers while preserving relative order within each partition.
func preferNonDraining(v view, members []uint64) []uint64 {
	if len(v.Draining) == 0 || len(members) <= 1 {
		return members
	}
	hasDraining := false
	for _, id := range members {
		if v.isDraining(id) {
			hasDraining = true
			break
		}
	}
	if !hasDraining {
		return members
	}
	out := make([]uint64, 0, len(members))
	for _, id := range members {
		if !v.isDraining(id) {
			out = append(out, id)
		}
	}
	for _, id := range members {
		if v.isDraining(id) {
			out = append(out, id)
		}
	}
	return out
}

func desiredMembers(v view, id uint64) []uint64 {
	if id == catalogID || id == authGroupID || id == mqttGroupID {
		return preferNonDraining(v, v.CatalogTarget)
	}
	return preferNonDraining(v, rank(v, id))
}

const catalogSnapshotVersion = 2

func (c *catalog) Snapshot() ([]byte, error) {
	return encodeWire(&catalogSnapshot{Version: catalogSnapshotVersion, View: c.view().wire()}), nil
}
func (c *catalog) Restore(data []byte) error {
	var snap catalogSnapshot
	if err := decodeWire(data, &snap); err != nil {
		return err
	}
	v := snap.View.view()
	if snap.Version != catalogSnapshotVersion || !c.valid(v) {
		return errors.New("invalid catalog snapshot")
	}
	c.current.Store(&v)
	return nil
}
func (c *catalog) valid(v view) bool {
	if v.Cluster != c.initial.Cluster || v.Shards != c.initial.Shards || v.Epoch < 1 ||
		len(v.Placements) != int(v.Shards) || len(v.Nodes) == 0 || checkPeers(v.Nodes) != nil {
		return false
	}
	for id, retiredNonce := range v.Retired {
		if !clusterraft.ValidMemberID(id) {
			return false
		}
		if _, active := lookupPeer(v, id); active {
			return false
		}
		if _, hasActiveNonce := v.Nonces[id]; hasActiveNonce {
			return false
		}
		if _, original := lookupPeer(c.initial, id); original {
			if retiredNonce != "" {
				return false
			}
		} else if !validNonce(retiredNonce) {
			return false
		}
	}
	var priorDraining uint64
	for _, id := range v.Draining {
		if _, known := lookupPeer(v, id); id <= priorDraining || !known {
			return false
		}
		priorDraining = id
	}
	for _, p := range c.initial.Nodes {
		if v.isRetired(p.ID) {
			continue
		}
		peer, known := lookupPeer(v, p.ID)
		// A singleton's endpoint is established by the replicated activation.
		// A joiner's discovery address need not be its authoritative endpoint.
		if !known || (len(c.initial.Nodes) > 1 && peer.Address != p.Address) || v.Nonces[p.ID] != "" {
			return false
		}
	}
	joinedActive := 0
	for _, p := range v.Nodes {
		if _, original := lookupPeer(c.initial, p.ID); !original {
			if !validNonce(v.Nonces[p.ID]) {
				return false
			}
			joinedActive++
		}
	}
	if len(v.Nonces) != joinedActive {
		return false
	}
	if v.Catalog.Group != catalogID || !checkPlacement(v, v.Catalog) ||
		len(v.CatalogTarget) != min(replicaCount, len(v.Nodes)) {
		return false
	}
	targets := make(map[uint64]bool, len(v.CatalogTarget))
	for _, id := range v.CatalogTarget {
		if _, known := lookupPeer(v, id); !known || targets[id] {
			return false
		}
		targets[id] = true
	}
	for _, peer := range c.initial.Nodes {
		if v.isRetired(peer.ID) {
			continue
		}
		if !targets[peer.ID] {
			return false
		}
	}
	for _, id := range append(slices.Clone(v.Catalog.Voters), v.Catalog.Learners...) {
		if !targets[id] && !v.isRetired(id) {
			return false
		}
	}
	for i, p := range v.Placements {
		if p.Group != uint64(i+1) || !checkPlacement(v, p) {
			return false
		}
	}
	return true
}
