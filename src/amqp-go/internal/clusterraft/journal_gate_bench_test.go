package clusterraft

import (
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
)

// BenchmarkAdmitPeerAppendBelowLine is the follower gate on the hot path: an
// append that fits below every line is charged and released without being
// classified.
func BenchmarkAdmitPeerAppendBelowLine(b *testing.B) {
	q := &journalSegmentQuota{limit: 1 << 30, streams: 1}
	g := &Group{store: &journalGroupStore{node: &journalGroupNode{
		reader: &journalSegmentReader{store: &journalSegmentStorage{quota: q}},
	}}}
	m := &pb.Message{Type: pb.MsgApp.Enum(), Entries: []*pb.Entry{{Data: make([]byte, 64)}}}
	b.ReportAllocs()
	for b.Loop() {
		charge, ok := g.admitPeerAppend(m, 4096)
		if !ok {
			b.Fatal("refused below the line")
		}
		g.releaseInbound(charge)
	}
}
