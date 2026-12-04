package clusterraft

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
)

// BenchmarkJournalSpanSingleAcks64PerSpan is one message of a queue whose
// publishes land 64 to a journal span and whose consumers ack each message on
// its own, through a real group, its journal and the store lock every span hold
// and release takes. The backlog is published before the timer starts; one op
// is one claim and one ack, from 64 sessions at once so that proposals batch
// and the apply path, not the commit wait, is what an op costs.
func BenchmarkJournalSpanSingleAcks64PerSpan(b *testing.B) {
	const perSpan, sessions = 64, 64
	group := openSpanAckGroup(b)
	propose := func(raw []byte) (clusterqueue.QueueResponse, error) { return proposeQueueRaw(b.Context(), group, raw) }
	command := func(c clusterqueue.QueueCommand) (clusterqueue.QueueResponse, error) {
		raw, err := clusterqueue.EncodeCommand(c)
		if err != nil {
			return clusterqueue.QueueResponse{}, err
		}
		return propose(raw)
	}
	const queue = "q"
	declared, err := command(clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: queue,
		QueueSpec: clusterqueue.QueueSpec{Durable: true}})
	if err != nil {
		b.Fatal(err)
	}
	incarnation := declared.Queue.Incarnation
	bodies := make([][]byte, perSpan)
	for i := range bodies {
		bodies[i] = make([]byte, 1024)
		bodies[i][0] = byte(i)
	}
	batch, err := clusterqueue.EncodePublishBatch(queue, incarnation, bodies)
	if err != nil {
		b.Fatal(err)
	}
	perSession := (b.N + sessions - 1) / sessions
	for range (perSession*sessions + perSpan - 1) / perSpan {
		if _, err := propose(batch); err != nil {
			b.Fatal(err)
		}
	}
	open := make([]clusterqueue.QueueCommand, sessions)
	for s := range open {
		open[s] = clusterqueue.QueueCommand{Kind: clusterqueue.OpenQueueSession, Queue: queue, Incarnation: incarnation,
			Session: clusterqueue.SessionID(s + 1), Owner: "bench", Prefetch: 1, Consumer: true, Deadline: 1 << 40}
		if _, err := command(open[s]); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	var wg sync.WaitGroup
	for s := range open {
		session := open[s]
		wg.Go(func() {
			for i := range perSession {
				session.Kind, session.Sequence, session.Attempt = clusterqueue.ClaimMessage, uint64(2*i+1), 0
				claimed, err := command(session)
				if err == nil && len(claimed.Result.Delivery.Body) != 1024 {
					err = fmt.Errorf("claimed %d bytes, want 1024", len(claimed.Result.Delivery.Body))
				}
				if err == nil {
					session.Kind, session.Sequence, session.Attempt = clusterqueue.AckMessage, uint64(2*i+2), claimed.Result.Delivery.Attempt
					_, err = command(session)
				}
				if err != nil {
					b.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
}

// openSpanAckGroup opens a process-durability queue group on a serving-extent node and makes
// it the leader. Both close when b ends.
func openSpanAckGroup(b *testing.B) *Group {
	b.Helper()
	dir := b.TempDir()
	node, err := openSegmentedGroupNode(dir, true, false, journalServingExtentBytes, 8<<30, nil,
		journalSegmentHooks{processRoots: true, processBootID: "span-ack-bench"})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = node.close() })
	group, err := node.openGroup(Config{ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group"), Peers: []uint64{1},
		Machine: &clusterqueue.Machine{}, TickInterval: -1, ProcessDurability: true, DeferJournalCommit: true})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = group.Close() })
	if err := group.Campaign(b.Context()); err != nil {
		b.Fatal(err)
	}
	return group
}

// proposeQueueRaw proposes an encoded queue command and decodes its reply.
func proposeQueueRaw(ctx context.Context, group *Group, raw []byte) (clusterqueue.QueueResponse, error) {
	reply, err := group.Propose(ctx, raw)
	if err != nil {
		return clusterqueue.QueueResponse{}, err
	}
	resp, err := clusterqueue.DecodeResponse(reply)
	if err != nil {
		return clusterqueue.QueueResponse{}, err
	}
	return resp, resp.Err()
}
