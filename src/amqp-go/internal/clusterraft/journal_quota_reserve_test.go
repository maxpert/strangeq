package clusterraft

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const mib = int64(1 << 20)

func TestQuotaPressureThresholds(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		limit, streams            int64
		headroom, reserve         int64
		catchup                   int64
		pressureAt, peerRefusedAt int64
	}{
		// pressure is L - H - 5R/4 - C, the addsBody line L - H - C - R/2.
		{"single stream 1 GiB", 1024 * mib, 1, 64 * mib, 64 * mib, 32 * mib, 1024*mib - 64*mib - 80*mib - 32*mib, 1024*mib - 64*mib - 32*mib - 32*mib},
		{"dual stream 1 GiB", 1024 * mib, 2, 128 * mib, 64 * mib, 32 * mib, 1024*mib - 128*mib - 80*mib - 32*mib, 1024*mib - 128*mib - 32*mib - 32*mib},
		{"limit/8 headroom, 256 MiB", 256 * mib, 1, 32 * mib, 64 * mib, 32 * mib, 256*mib - 32*mib - 80*mib - 32*mib, 256*mib - 32*mib - 32*mib - 32*mib},
		{"limit/32 reserve, 8 GiB", 8192 * mib, 1, 64 * mib, 256 * mib, 128 * mib, 8192*mib - 64*mib - 320*mib - 128*mib, 8192*mib - 64*mib - 128*mib - 128*mib},
		{"zero streams count as one", 1024 * mib, 0, 64 * mib, 64 * mib, 32 * mib, 1024*mib - 64*mib - 80*mib - 32*mib, 1024*mib - 64*mib - 32*mib - 32*mib},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := &journalSegmentQuota{limit: tc.limit, streams: tc.streams}
			require.Equal(t, tc.headroom, journalFrameHeadroom(q))
			require.Equal(t, tc.reserve, journalQuotaReserve(tc.limit))
			require.Equal(t, tc.catchup, journalCatchupBudget(tc.limit))
			for _, probe := range []struct {
				used              int64
				pressure, refused bool
			}{
				{0, false, false},
				{tc.pressureAt - 1, false, tc.pressureAt-1 >= tc.peerRefusedAt},
				{tc.pressureAt, true, tc.pressureAt >= tc.peerRefusedAt},
				{tc.peerRefusedAt - 1, true, false},
				{tc.peerRefusedAt, true, true},
				{tc.limit, true, true},
			} {
				q.used = probe.used
				require.Equal(t, probe.pressure, q.underPressure(), "underPressure at used=%d", probe.used)
				require.Equal(t, probe.refused, !followerAdmits(q, 1, true), "body-adding append refused at used=%d", probe.used)
			}
			require.Less(t, tc.pressureAt, tc.peerRefusedAt, "publishes back off before peer appends are refused")
		})
	}
}

func TestQuotaPublishRoomEndsAtThePressureLine(t *testing.T) {
	q := &journalSegmentQuota{limit: 1024 * mib, streams: 1}
	pressureAt := 1024*mib - 64*mib - 80*mib - 32*mib // L - H - 5R/4 - C
	q.used = pressureAt - 10
	require.EqualValues(t, 10, q.publishRoom())
	require.True(t, q.chargeBelowPressure(4))
	require.EqualValues(t, 6, q.publishRoom(), "charged commands in flight use the room")
	q.used = pressureAt - 4
	require.Zero(t, q.publishRoom())
	require.True(t, q.underPressure(), "no room left is where publishes are refused")
	q.used = 1024 * mib
	require.Negative(t, q.publishRoom())
}

// reserveFrame must keep admitting exactly what it admitted before it called
// journalFrameHeadroom.
func TestQuotaReserveFrameKeepsOldBoundaries(t *testing.T) {
	for _, streams := range []int64{1, 2} {
		const limit = 1024 * mib
		output, reader, _ := openTestRetainedJournalSegments(t, t.TempDir(), true, 1*mib, limit, journalSegmentHooks{}, nil)
		_ = reader
		q := output.store.quota
		index, err := newJournalAppendIndex(nil)
		require.NoError(t, err)
		output.index = index
		q.streams = streams
		headroom := min(int64(maxJournalCheckpointBytes)*streams, limit/8)
		require.Equal(t, headroom, journalFrameHeadroom(q))
		free := limit - headroom
		require.NoError(t, output.reserveFrame(free), "a frame that leaves exactly the headroom is admitted")
		require.Equal(t, free, q.used)
		require.ErrorIs(t, output.reserveFrame(1), errJournalTooLarge, "one byte into the headroom is refused")
		require.Equal(t, free, q.used)
	}
}

func TestAdmitUnderPressureUsesClassifier(t *testing.T) {
	_, group, q := openQuotaGroup(t, 256*mib)
	var calls int
	classify := func(command []byte) clusterproposal.Class {
		calls++
		if bytes.Equal(command, []byte("frees")) {
			return clusterproposal.Free
		}
		return clusterproposal.AddsBody
	}

	admit := func(command []byte, classify func([]byte) clusterproposal.Class) error {
		charge, err := group.admitUnderPressure(command, classify)
		group.releaseBounded(charge)
		return err
	}

	require.NoError(t, admit([]byte("body"), classify))
	require.Zero(t, calls, "the classifier runs only under pressure")

	pressureAt := 256*mib - 32*mib - 80*mib - 32*mib // L - H - 5R/4 - C
	require.NoError(t, q.reserve(pressureAt-q.usedBytes()-1))
	require.NoError(t, admit([]byte("body"), classify), "one byte below the boundary")
	require.Zero(t, calls)
	require.NoError(t, q.reserve(1))
	require.True(t, q.underPressure())

	require.NoError(t, admit([]byte("frees"), classify))
	require.ErrorIs(t, admit([]byte("body"), classify), ErrBusy)
	require.ErrorIs(t, admit([]byte("body"), classify), ErrQuotaPressure)
	require.Equal(t, 3, calls)
	require.ErrorIs(t, admit([]byte("frees"), nil), ErrBusy, "no classifier means nothing is known to free space")

	q.release(1)
	require.NoError(t, admit([]byte("body"), classify), "pressure lifts when space is released")

	_, err := new(Group).admitUnderPressure([]byte("body"), classify)
	require.NoError(t, err, "a group without a segment quota is never under pressure")
	require.True(t, admitsPeerAppend(new(Group), appendWithEntries()))
}

func TestAdmitUnderPressureDoesNotTakeGroupMutex(t *testing.T) {
	_, group, q := openQuotaGroup(t, 128*mib)
	require.NoError(t, q.reserve(100*mib-q.usedBytes()))
	group.mu.Lock()
	defer group.mu.Unlock()
	done := make(chan error, 3)
	go func() {
		_, err := group.admitUnderPressure([]byte("body"), nil)
		done <- err
		if !admitsPeerAppend(group, appendWithEntries()) {
			done <- ErrBusy
		} else {
			done <- nil
		}
		if !admitsPeerAppend(group, &pb.Message{Type: pb.MsgHeartbeat.Enum()}) {
			done <- ErrBusy
		} else {
			done <- nil
		}
	}()
	for _, want := range []error{ErrQuotaPressure, ErrBusy, nil} {
		select {
		case err := <-done:
			require.Equal(t, want, err)
		case <-time.After(5 * time.Second):
			t.Fatal("admission blocked on g.mu")
		}
	}
}

func appendWithEntries() *pb.Message {
	return &pb.Message{Type: pb.MsgApp.Enum(), Entries: []*pb.Entry{{Data: []byte("x")}}}
}

func peerAppendCharge(m *pb.Message) int64 {
	return int64(proto.Size(m)) + int64(len(m.GetEntries()))*journalEntryInputOverhead
}

// admitsPeerAppend admits m and gives its charge straight back.
func admitsPeerAppend(g *Group, m *pb.Message) bool {
	charge, ok := g.admitPeerAppend(m, uint64(proto.Size(m)))
	g.releaseInbound(charge)
	return ok
}

// Appends admitted together are charged together: many groups stepping
// appends at once must not all pass the refusal line on the same usage and
// run the shared writer into its hard limit.
func TestPeerAppendsInFlightShareTheRefusalLine(t *testing.T) {
	_, group, q := openQuotaGroupMode(t, 1024*mib, false)
	group.class = letterClass
	refusedAt := addsBodyLine(q)
	m := &pb.Message{Type: pb.MsgApp.Enum(), Entries: []*pb.Entry{{Data: bytes.Repeat([]byte{1}, 1<<20)}}}
	n := peerAppendCharge(m)
	require.NoError(t, q.reserve(refusedAt-n-n/2-q.usedBytes()))
	pressured, room := q.pressureRoom()
	stageRoom := addsBodyLine(q) - q.usedBytes()
	holdsNothing := func() int64 { return 0 }

	first, ok := group.admitPeerAppend(m, uint64(proto.Size(m)))
	require.True(t, ok, "one append fits below the line")
	require.Equal(t, n, first)
	require.Equal(t, n, q.inboundBytes(), "an admitted append holds its charge")
	_, ok = group.admitPeerAppend(m, uint64(proto.Size(m)))
	require.False(t, ok, "a second append in flight would pass the line")
	require.Equal(t, stageRefused, q.admitStream(stageRoom-n+1, holdsNothing), "staging counts appends in flight")
	require.Equal(t, stageBelowLine, q.admitStream(stageRoom-n, holdsNothing))
	q.releaseStage(stageBelowLine, stageRoom-n)
	gotPressured, gotRoom := q.pressureRoom()
	require.Equal(t, pressured, gotPressured)
	require.Equal(t, room, gotRoom,
		"appends in flight stay out of the reported room: their leaders already debited them")

	group.releaseInbound(first)
	second, ok := group.admitPeerAppend(m, uint64(proto.Size(m)))
	require.True(t, ok, "once the first is written its room is back")
	group.releaseInbound(second)
	require.Zero(t, q.inboundBytes())
}

func TestPeerAppendRefusedAtHardMargin(t *testing.T) {
	for _, pair := range []bool{false, true} {
		t.Run(map[bool]string{false: "single", true: "pair"}[pair], func(t *testing.T) {
			_, group, q := openQuotaGroupMode(t, 1024*mib, pair)
			group.class = letterClass
			streams := int64(1)
			if pair {
				streams = 2
			}
			refusedAt := 1024*mib - min(64*mib*streams, 128*mib) - 32*mib - 32*mib // L - H - C - R/2
			require.NoError(t, q.reserve(refusedAt-peerAppendCharge(appendWithEntries())-q.usedBytes()))
			require.True(t, admitsPeerAppend(group, appendWithEntries()), "the append fits exactly below the margin")
			require.NoError(t, q.reserve(1))

			require.False(t, admitsPeerAppend(group, appendWithEntries()), "entries are refused past the margin")
			free := &pb.Message{Type: pb.MsgApp.Enum(), Entries: []*pb.Entry{{Data: append(make([]byte, len(key{})), 'a')}}}
			require.True(t, admitsPeerAppend(group, free), "an append that adds no body passes the margin")
			for name, message := range map[string]*pb.Message{
				"heartbeat":          {Type: pb.MsgHeartbeat.Enum()},
				"heartbeat response": {Type: pb.MsgHeartbeatResp.Enum()},
				"empty append":       {Type: pb.MsgApp.Enum()},
				"append response":    {Type: pb.MsgAppResp.Enum()},
				"snapshot":           {Type: pb.MsgSnap.Enum(), Snapshot: &pb.Snapshot{}},
				"vote":               {Type: pb.MsgVote.Enum()},
				"entry-less probe":   {Type: pb.MsgApp.Enum(), Entries: []*pb.Entry{}},
			} {
				require.True(t, admitsPeerAppend(group, message), name)
			}
			q.release(1)
			require.True(t, admitsPeerAppend(group, appendWithEntries()))
		})
	}
}

func openQuotaGroup(t *testing.T, limit int64) (retainedOwner, *Group, *journalSegmentQuota) {
	return openQuotaGroupMode(t, limit, false)
}

func openQuotaGroupMode(t *testing.T, limit int64, pair bool) (retainedOwner, *Group, *journalSegmentQuota) {
	return openQuotaGroupWith(t, limit, pair, &testMachine{})
}

func openQuotaGroupWith(t *testing.T, limit int64, pair bool, machine Machine) (retainedOwner, *Group, *journalSegmentQuota) {
	t.Helper()
	config := Config{ID: 1, GroupID: 11, Dir: filepath.Join(t.TempDir(), "group"), Peers: []uint64{1}, Machine: machine, TickInterval: -1}
	var owner retainedOwner
	if pair {
		p, err := OpenNodeJournalPairWithOptions(t.TempDir(), true, 1, JournalOptions{RetainedBytes: limit})
		require.NoError(t, err)
		owner = p
	} else {
		n, err := OpenNodeJournalWithOptions(filepath.Join(t.TempDir(), "j"), true, JournalOptions{RetainedBytes: limit})
		require.NoError(t, err)
		owner = n
	}
	group, err := owner.OpenGroup(config)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = group.Close()
		_ = owner.Close()
	})
	require.NoError(t, group.Campaign(t.Context()))
	return owner, group, group.groupQuota()
}

func (q *journalSegmentQuota) usedBytes() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.used
}
