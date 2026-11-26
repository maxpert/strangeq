package cluster

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

func TestPeerProtocolIncludesIndexedStateOffset(t *testing.T) {
	require.Equal(t, 152, deadLetterPeerProtocolOffset+indexedStatePeerProtocolOffset+refMovePeerProtocolOffset+crossShardLendPeerProtocolOffset+publishDedupPeerProtocolOffset+pipelinesPeerProtocolOffset+orderedSubmitPeerProtocolOffset+pushAssignmentsPeerProtocolOffset)
	require.Equal(t, uint32(152), uint32(peerWireConfig(Config{}).ProtocolVersion))
	require.Equal(t, uint32(152+smallCompressedBodyPeerProtocol),
		uint32(peerWireConfig(Config{ExperimentalJournalSmallBodyCompression: true}).ProtocolVersion))
	require.Equal(t, uint32(157), uint32(peerWireConfig(Config{ExperimentalJournalSmallBodyCompression: true}).ProtocolVersion))
	// Mixed binaries refuse to bootstrap a cluster together only because the
	// protocol version is part of the peer auth domain (clusterwire/config.go),
	// so a machine version bump must ship with a peer protocol offset bump.
	require.Equal(t, 6, int(clusterqueue.MachineVersionPushAssignments))
}

func TestUpgradeProposedOncePerLeaderTerm(t *testing.T) {
	t.Run("record only on success", func(t *testing.T) {
		var u upgradeTerms
		calls := 0
		fail := true
		propose := func(ctx context.Context, data []byte) ([]byte, error) {
			calls++
			require.Equal(t, []byte("up"), data)
			if fail {
				return nil, errors.New("not leader")
			}
			return nil, nil
		}
		require.True(t, u.due(1, 5))
		u.proposeUpgrade(t.Context(), 1, 5, []byte("up"), propose)
		require.True(t, u.due(1, 5), "failed proposal must be retried")
		fail = false
		u.proposeUpgrade(t.Context(), 1, 5, []byte("up"), propose)
		require.False(t, u.due(1, 5))
		require.True(t, u.due(1, 6), "new term proposes again")
		require.True(t, u.due(2, 5), "other group is independent")
		require.Equal(t, 2, calls)
	})
	t.Run("timeout is not recorded", func(t *testing.T) {
		var u upgradeTerms
		start := time.Now()
		u.proposeUpgrade(t.Context(), 1, 5, []byte("up"), func(ctx context.Context, _ []byte) ([]byte, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		require.Less(t, time.Since(start), 3*time.Second)
		require.True(t, u.due(1, 5))
	})
	t.Run("node proposes to data shards once and never to the catalog", func(t *testing.T) {
		upgrade := []byte("upgrade-machine")
		var mu sync.Mutex
		counts := map[uint64]int{}
		cfg := journalTestNodeConfig(t)
		cfg.UpgradeCommand = upgrade
		cfg.NewMachine = func(id uint64) clusterraft.Machine {
			return &upgradeCountingMachine{count: func() { mu.Lock(); counts[id]++; mu.Unlock() }, upgrade: upgrade}
		}
		require.NoError(t, Initialize(cfg))
		node, err := Open(cfg)
		require.NoError(t, err)
		t.Cleanup(func() { _ = node.Close() })
		require.NoError(t, node.openGroup(1, nil))
		// Initialize applies the upgrade once to the new group's machine before
		// Raft starts. The leader then proposes it once.
		require.Eventually(t, func() bool { mu.Lock(); defer mu.Unlock(); return counts[1] >= 2 }, 15*time.Second, 50*time.Millisecond)
		time.Sleep(2 * time.Second)
		mu.Lock()
		defer mu.Unlock()
		require.Equal(t, 2, counts[1], "the bootstrap upgrade plus one proposal per leader term")
		require.Zero(t, counts[catalogID], "catalog is never upgraded")
	})
}

type upgradeCountingMachine struct {
	count   func()
	upgrade []byte
}

func (m *upgradeCountingMachine) Apply(data []byte) []byte {
	if string(data) == string(m.upgrade) {
		m.count()
	}
	return nil
}
func (m *upgradeCountingMachine) Snapshot() ([]byte, error) { return []byte("{}"), nil }
func (m *upgradeCountingMachine) Restore([]byte) error      { return nil }

// versionMachine holds only a machine version, so a test can see the version of
// a group's first snapshot and whether an upgrade was applied outside Raft.
type versionMachine struct {
	mu                    sync.Mutex
	upgrade               []byte
	version               byte
	snapshotted, restored bool
	firstSnapshot         byte
	// early counts commands applied before the machine was snapshotted or
	// restored, which only openGroup can do.
	early int
}

func (m *versionMachine) Apply(data []byte) []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.snapshotted && !m.restored {
		m.early++
	}
	if string(data) == string(m.upgrade) {
		m.version = 4
	}
	return nil
}

func (m *versionMachine) Snapshot() ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.snapshotted {
		m.snapshotted, m.firstSnapshot = true, m.version
	}
	return []byte{m.version}, nil
}

func (m *versionMachine) Restore(data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.restored = true
	if len(data) == 1 {
		m.version = data[0]
	}
	return nil
}

func (m *versionMachine) state() (version, firstSnapshot byte, early int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.version, m.firstSnapshot, m.early
}

func TestNewGroupStartsAtUpgradedVersion(t *testing.T) {
	upgrade := []byte("upgrade-machine")
	var mu sync.Mutex
	machines := map[uint64]*versionMachine{}
	cfg := journalTestNodeConfig(t)
	cfg.UpgradeCommand = upgrade
	cfg.NewMachine = func(id uint64) clusterraft.Machine {
		m := &versionMachine{upgrade: upgrade}
		mu.Lock()
		machines[id] = m
		mu.Unlock()
		return m
	}
	created := func() map[uint64]*versionMachine {
		mu.Lock()
		defer mu.Unlock()
		out := machines
		machines = map[uint64]*versionMachine{}
		return out
	}
	// Initialize creates every data group from its bootstrap snapshot. The
	// catalog has its own machine.
	require.NoError(t, Initialize(cfg))
	bootstrapped := created()
	require.Len(t, bootstrapped, int(cfg.Shards))
	for id, m := range bootstrapped {
		_, snapshot, early := m.state()
		require.EqualValues(t, 4, snapshot, "shard %d: the bootstrap snapshot carries the upgraded version", id)
		require.Equal(t, 1, early, "shard %d: upgraded once before Raft started", id)
	}

	// A retried Initialize finds the groups already provisioned and leaves
	// their machines to Raft.
	require.NoError(t, os.Remove(filepath.Join(cfg.Directory, "initialized")))
	require.NoError(t, Initialize(cfg))
	for id, m := range created() {
		_, _, early := m.state()
		require.Zero(t, early, "shard %d: an existing group is not upgraded outside Raft", id)
	}

	// An existing group restores its version from durable state and is never
	// upgraded outside Raft.
	node, err := Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close() })
	reopened := created()
	require.Len(t, reopened, int(cfg.Shards))
	for id, m := range reopened {
		version, _, early := m.state()
		require.EqualValues(t, 4, version, "shard %d", id)
		require.Zero(t, early, "shard %d: an existing group is not upgraded outside Raft", id)
	}

	// A replica added later starts empty and takes the leader's snapshot.
	require.NoError(t, node.openGroup(cfg.Shards+1, nil))
	joined := created()
	require.Len(t, joined, 1)
	_, _, early := joined[cfg.Shards+1].state()
	require.Zero(t, early, "a joining replica is not upgraded outside Raft")
}

func TestNewGroupWithoutUpgradeCommandStartsAtZero(t *testing.T) {
	var mu sync.Mutex
	var machines []*versionMachine
	cfg := journalTestNodeConfig(t)
	cfg.NewMachine = func(uint64) clusterraft.Machine {
		m := &versionMachine{upgrade: []byte("upgrade-machine")}
		mu.Lock()
		machines = append(machines, m)
		mu.Unlock()
		return m
	}
	require.NoError(t, Initialize(cfg))
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, machines, int(cfg.Shards))
	for _, m := range machines {
		_, snapshot, early := m.state()
		require.Zero(t, snapshot)
		require.Zero(t, early)
	}
}
