package clusterraft

import (
	"math"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/stretchr/testify/require"
)

// peerBeacon is a fake peer pressure source for one group.
type peerBeacon struct {
	pressured          atomic.Bool
	room               atomic.Int64
	pressureCalls      atomic.Int64
	debitCalls, debits atomic.Int64
	refuseDebit        atomic.Bool
}

func (b *peerBeacon) install(g *Group) {
	g.cfg.PeerPressure = func() (bool, int64) {
		b.pressureCalls.Add(1)
		if !b.pressured.Load() {
			return false, math.MaxInt64
		}
		return true, b.room.Load()
	}
	g.cfg.PeerDebit = func(n, slack int64) bool {
		b.debitCalls.Add(1)
		if b.refuseDebit.Load() || b.room.Load() < n {
			return false
		}
		b.debits.Add(n)
		return true
	}
}

func TestAdmitRefusesBodiesWhenVoterPressured(t *testing.T) {
	group, q, machine := openBoundedGroup(t, 128*mib, 4<<20, 0, true)
	var beacon peerBeacon
	beacon.install(group)
	require.False(t, q.underPressure(), "only the peer is pressured")
	free := func(data []byte) bool { return data[0] == 'a' }
	bounded := func(data []byte) bool { return data[0] == 'r' }

	charge, err := group.admitUnderPressure(boundedCommand('p', 100), free, bounded)
	require.NoError(t, err)
	require.EqualValues(t, 100+16+boundedEntryOverhead, charge, "charged in flight below the pressure line")
	group.releaseBounded(charge)
	require.Zero(t, machine.freeCalls.Load())

	beacon.pressured.Store(true)
	beacon.room.Store(1 << 30)
	_, err = group.admitUnderPressure(boundedCommand('p', 100), free, bounded)
	require.ErrorIs(t, err, ErrQuotaPressure, "a body-adding command is refused while a voter is pressured")
	charge, err = group.admitUnderPressure(boundedCommand('a', 100), free, bounded)
	require.NoError(t, err)
	require.Zero(t, charge, "space-freeing commands still pass")

	_, err = group.Propose(t.Context(), boundedCommand('p', 100))
	require.ErrorIs(t, err, ErrQuotaPressure)
	_, err = group.Propose(t.Context(), boundedCommand('a', 100))
	require.NoError(t, err)

	allocation := make([]byte, clusterproposal.PrefixBytes+100)
	owned, err := clusterproposal.Adopt(allocation)
	require.NoError(t, err)
	submission, err := owned.Begin()
	require.NoError(t, err)
	_, err = group.ProposeOwned(t.Context(), submission)
	require.ErrorIs(t, err, ErrQuotaPressure, "owned publishes stay refused while a voter is pressured")
	require.True(t, submission.Available())

	beacon.pressured.Store(false)
	_, err = group.admitUnderPressure(boundedCommand('p', 100), free, bounded)
	require.NoError(t, err, "admission resumes when the peer clears")
}

func TestAdmitBoundedRespectsPeerRoom(t *testing.T) {
	group, q, _ := openBoundedGroup(t, 128*mib, 4<<20, 0, true)
	var beacon peerBeacon
	beacon.install(group)
	beacon.pressured.Store(true)
	free := func(data []byte) bool { return data[0] == 'a' }
	bounded := func(data []byte) bool { return data[0] == 'r' }
	const n = 100 + 16 + boundedEntryOverhead

	beacon.room.Store(n - 1)
	_, err := group.admitUnderPressure(boundedCommand('r', 100), free, bounded)
	require.ErrorIs(t, err, ErrQuotaPressure, "the peer room is below n")
	require.Zero(t, beacon.debitCalls.Load(), "an early refusal debits nothing")

	beacon.room.Store(n)
	charge, err := group.admitUnderPressure(boundedCommand('r', 100), free, bounded)
	require.NoError(t, err)
	require.Zero(t, charge, "only the peer is pressured, so nothing is charged locally")
	require.EqualValues(t, n, beacon.debits.Load(), "the grant was debited")
	require.Zero(t, q.boundedBytes())

	_, err = group.admitUnderPressure(boundedCommand('p', 100), free, bounded)
	require.ErrorIs(t, err, ErrQuotaPressure, "only bounded commands get through")
}

func TestAdmitBoundedBothSidesPressured(t *testing.T) {
	group, q, _ := openBoundedGroup(t, 128*mib, 4<<20, 0, true)
	reachPressure(t, q)
	var beacon peerBeacon
	beacon.install(group)
	beacon.pressured.Store(true)
	beacon.room.Store(1 << 30)
	bounded := func(data []byte) bool { return data[0] == 'r' }
	const n = 100 + 16 + boundedEntryOverhead

	charge, err := group.admitUnderPressure(boundedCommand('r', 100), nil, bounded)
	require.NoError(t, err)
	require.EqualValues(t, n, charge)
	require.EqualValues(t, n, q.boundedBytes())
	q.releaseBounded(charge)

	beacon.refuseDebit.Store(true)
	_, err = group.admitUnderPressure(boundedCommand('r', 100), nil, bounded)
	require.ErrorIs(t, err, ErrQuotaPressure, "the peer's atomic debit can refuse after the local reservation")
	require.Zero(t, q.boundedBytes(), "and then the local reservation is given back")

	beacon.refuseDebit.Store(false)
	beacon.pressured.Store(false)
	charge, err = group.admitUnderPressure(boundedCommand('r', 100), nil, bounded)
	require.NoError(t, err)
	require.EqualValues(t, n, charge, "local pressure alone still charges and debits")
	require.EqualValues(t, 2*n, beacon.debits.Load(), "the grant is debited whether or not a peer is pressured")
	q.releaseBounded(charge)

	beacon.room.Store(0)
	beacon.pressured.Store(true)
	_, err = group.admitUnderPressure(boundedCommand('r', 100), nil, bounded)
	require.ErrorIs(t, err, ErrQuotaPressure)
	require.Zero(t, q.boundedBytes(), "a peer refusal reserves nothing locally")
}

func TestAdmitPeerFastPathSkipsClassifier(t *testing.T) {
	group, _, machine := openBoundedGroup(t, 128*mib, 4<<20, 0, true)
	var beacon peerBeacon
	beacon.install(group)
	for _, kind := range []byte{'r', 'p', 'a'} {
		_, err := group.Propose(t.Context(), boundedCommand(kind, 1<<10))
		require.NoError(t, err)
	}
	require.EqualValues(t, 3, beacon.pressureCalls.Load(), "one peer check per proposal")
	require.Zero(t, machine.freeCalls.Load(), "classifiers run only under pressure")
	require.Zero(t, machine.boundedCalls.Load())
	require.Zero(t, beacon.debitCalls.Load())
}

func TestGroupVotersPublishedOnConfChange(t *testing.T) {
	group, _, _ := openBoundedGroup(t, 128*mib, 4<<20, 0, true)
	require.Equal(t, []uint64{1}, group.Voters(), "the bootstrap voter")
	group.setConf(&pb.ConfState{Voters: []uint64{3, 1}, VotersOutgoing: []uint64{2, 1}, Learners: []uint64{9}})
	require.Equal(t, []uint64{1, 2, 3}, group.Voters(), "joint voters, learners excluded")
	group.setConf(&pb.ConfState{Voters: []uint64{4}, Learners: []uint64{1}})
	require.Equal(t, []uint64{4}, group.Voters())
	var fresh Group
	require.Nil(t, fresh.Voters())
}

func TestPressureRoomMatchesQuota(t *testing.T) {
	q := &journalSegmentQuota{limit: 128 * mib, streams: 1}
	pressured, room := q.pressureRoom()
	require.False(t, pressured)
	require.Equal(t, boundedCeiling(q), room)

	q.used = 10 * mib
	q.bounded = mib
	_, room = q.pressureRoom()
	require.Equal(t, boundedCeiling(q)-11*mib, room)

	q.used = 48 * mib // P at 128 MiB
	pressured, _ = q.pressureRoom()
	require.True(t, pressured)
	q.used, q.bounded = 70*mib, 0
	pressured, room = q.pressureRoom()
	require.True(t, pressured)
	require.Equal(t, -6*mib, room, "negative past the ceiling (C is 64 MiB)")
}

func TestNodeJournalPressureRoom(t *testing.T) {
	single, err := OpenNodeJournalWithOptions(filepath.Join(t.TempDir(), "j"), true, JournalOptions{RetainedBytes: 128 * mib})
	require.NoError(t, err)
	pressured, room := single.PressureRoom()
	require.False(t, pressured)
	require.EqualValues(t, 64*mib, room)
	writeOneEntry(t, single)
	_, after := single.PressureRoom()
	require.Less(t, after, room)
	require.NoError(t, single.Close())

	pair, err := OpenNodeJournalPairWithOptions(t.TempDir(), true, 1, JournalOptions{RetainedBytes: 1024 * mib})
	require.NoError(t, err)
	pressured, room = pair.PressureRoom()
	require.False(t, pressured)
	require.EqualValues(t, 848*mib, room, "dual-stream C at 1 GiB")
	require.NoError(t, pair.Close())
}

// benchGroup opens the BenchmarkProposeNoPressure group, with the peer
// pressure hook wired as a cluster shard has it.
func benchGroup(b *testing.B) *Group {
	b.Helper()
	dir := b.TempDir()
	hooks := journalSegmentHooks{
		syncFile: func(*os.File) error { return nil },
		syncDir:  func(string) error { return nil },
	}
	node, err := openSegmentedGroupNode(dir, true, false, 64<<20, 1<<30, nil, hooks)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = node.close() })
	var idle atomic.Int64
	config := Config{
		ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group"), Peers: []uint64{1}, Machine: proposeBenchMachine{},
		TickInterval: -1, SnapshotEntries: 1 << 40, SnapshotBytes: 1 << 40,
	}
	benchWirePeerPressure(&config, &idle)
	group, err := node.openGroup(config)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = group.Close() })
	if err := group.Campaign(b.Context()); err != nil {
		b.Fatal(err)
	}
	return group
}

// benchWirePeerPressure is the one line that differs from the base commit.
func benchWirePeerPressure(config *Config, idle *atomic.Int64) {
	config.PeerPressure = func() (bool, int64) {
		if idle.Load() == 0 {
			return false, math.MaxInt64
		}
		return true, 0
	}
}

// BenchmarkProposeBeaconNoPressure is BenchmarkProposeNoPressure with the
// peer pressure hook wired and idle.
func BenchmarkProposeBeaconNoPressure(b *testing.B) {
	group := benchGroup(b)
	data := make([]byte, 1024)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := group.Propose(b.Context(), data); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkProposeOwnedNoPressure covers the main publish path.
func BenchmarkProposeOwnedNoPressure(b *testing.B) {
	group := benchGroup(b)
	b.SetBytes(1024)
	b.ReportAllocs()
	for b.Loop() {
		owned, err := clusterproposal.Adopt(make([]byte, clusterproposal.PrefixBytes+1024))
		if err != nil {
			b.Fatal(err)
		}
		submission, err := owned.Begin()
		if err != nil {
			b.Fatal(err)
		}
		if _, err := group.ProposeOwned(b.Context(), submission); err != nil {
			b.Fatal(err)
		}
	}
}
