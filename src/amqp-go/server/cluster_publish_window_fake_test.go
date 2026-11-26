package server

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// windowFake is an ordered submitter over one real queue machine. An accepted
// entry waits in pending, in order, until the test lets the log commit it, the
// way a leader holds entries until the journal syncs. Synchronous Submit calls
// (fences, retries) go straight to the machine, as they do through the log
// once everything accepted before them has committed.
type windowFake struct {
	*uncertainSubmitter
	version uint32

	wmu     sync.Mutex
	hold    bool
	pending []*windowCall
	// submits counts SubmitOrdered calls, accepted or refused.
	submits int
	// maxPending is the most entries that were accepted and uncommitted at once.
	maxPending int
	// frames and entries count commits, and the messages they stored.
	frames, entries int
	// refuseAccept refuses a call before the log.
	refuseAccept func(call int) error
	// reply replaces a call's commit with a canned reply, applying nothing.
	reply func(call int, data []byte) ([]byte, bool)
}

type windowCall struct {
	call  int
	data  []byte
	done  chan struct{}
	reply []byte
	err   error
}

func (f *windowFake) MachineVersion() uint32 { return f.version }

func (f *windowFake) SubmitOrdered(_ context.Context, _ string, data []byte) (func(context.Context) ([]byte, error), error) {
	f.wmu.Lock()
	defer f.wmu.Unlock()
	f.submits++
	if f.refuseAccept != nil {
		if err := f.refuseAccept(f.submits); err != nil {
			return nil, err
		}
	}
	c := &windowCall{call: f.submits, data: append([]byte(nil), data...), done: make(chan struct{})}
	f.pending = append(f.pending, c)
	f.maxPending = max(f.maxPending, len(f.pending))
	if !f.hold {
		f.commitLocked(len(f.pending))
	}
	return func(ctx context.Context) ([]byte, error) {
		select {
		case <-c.done:
			return c.reply, c.err
		case <-ctx.Done():
			return nil, fmt.Errorf("%w: %v", cluster.ErrUncertain, ctx.Err())
		}
	}, nil
}

// commitLocked commits the oldest n pending entries as one frame.
func (f *windowFake) commitLocked(n int) {
	if n == 0 {
		return
	}
	f.frames++
	for _, c := range f.pending[:n] {
		if f.reply != nil {
			if reply, ok := f.reply(c.call, c.data); ok {
				c.reply = reply
				close(c.done)
				continue
			}
		}
		c.reply, c.err = f.uncertainSubmitter.Submit(context.Background(), "", c.data)
		if c.err == nil {
			if response, err := clusterqueue.DecodeResponse(c.reply); err == nil {
				f.entries += int(response.Count)
			}
		}
		close(c.done)
	}
	f.pending = append([]*windowCall(nil), f.pending[n:]...)
}

func (f *windowFake) holdCommits() {
	f.wmu.Lock()
	f.hold = true
	f.wmu.Unlock()
}

func (f *windowFake) release() {
	f.wmu.Lock()
	f.hold = false
	f.commitLocked(len(f.pending))
	f.wmu.Unlock()
}

func (f *windowFake) inFlight() int {
	f.wmu.Lock()
	defer f.wmu.Unlock()
	return len(f.pending)
}

func (f *windowFake) stats() (frames, entries, maxPending, submits int) {
	f.wmu.Lock()
	defer f.wmu.Unlock()
	return f.frames, f.entries, f.maxPending, f.submits
}

// crash is a leader that dies with entries in flight: the first applied reach
// the log and apply but their replies are lost; the rest never reach it and
// leave a late copy that could still apply. Every waiter learns nothing.
func (f *windowFake) crash(applied int, keepLate bool) {
	f.wmu.Lock()
	defer f.wmu.Unlock()
	u := f.uncertainSubmitter
	for i, c := range f.pending {
		u.mu.Lock()
		if i < applied {
			u.calls++
			_, _ = u.applyLocked(u.calls, c.data)
		} else if keepLate {
			u.late = append(u.late, append([]byte(nil), c.data...))
		}
		u.mu.Unlock()
		c.err = fmt.Errorf("leader lost: %w", cluster.ErrUncertain)
		close(c.done)
	}
	f.pending = nil
}

// windowRouter keeps exchanges on a catalog machine and queues on a windowFake.
type windowRouter struct {
	catalog *localClusterMachine
	*windowFake
}

func (r *windowRouter) Submit(ctx context.Context, key string, data []byte) ([]byte, error) {
	if len(key) >= len(exchangeKeyPrefix) && key[:len(exchangeKeyPrefix)] == exchangeKeyPrefix {
		return r.catalog.Submit(ctx, key, data)
	}
	return r.windowFake.Submit(ctx, key, data)
}

// windowRig is a confirm-mode channel on a gateway whose frame processor runs
// for real, over a version 5 shard that holds commits on demand.
type windowRig struct {
	*dedupRig
	wf     *windowFake
	done   chan struct{}
	closed bool
	// started is set once the frame processor runs.
	started bool
}

func newWindowRig(t *testing.T, version uint8, sub func(*windowFake) ClusterSubmitter) *windowRig {
	t.Helper()
	r := newDedupRig(t, version, true)
	wf := &windowFake{uncertainSubmitter: r.fake, version: uint32(version)}
	var submitter ClusterSubmitter = wf
	if sub != nil {
		submitter = sub(wf)
	}
	r.attach(submitter, true)
	w := &windowRig{dedupRig: r, wf: wf, done: make(chan struct{})}
	t.Cleanup(func() {
		wf.release()
		w.closeFrames()
		if !w.started {
			return
		}
		select {
		case <-w.done:
		case <-time.After(5 * time.Second):
			t.Error("frame processor did not exit")
		}
	})
	return w
}

func (w *windowRig) start() {
	w.t.Helper()
	w.started = true
	go w.srv.processFrames(w.srv.runtimeFor(w.conn), w.done)
}

func (w *windowRig) closeFrames() {
	if !w.closed {
		w.closed = true
		close(w.conn.FrameQueue)
	}
}

func (w *windowRig) push(frame *protocol.Frame) {
	w.conn.FrameQueueBytes.Add(frameCost(frame))
	w.conn.FrameQueue <- frame
}

func (w *windowRig) send(exchange, key, body string, mandatory bool) {
	w.t.Helper()
	method := &protocol.BasicPublishMethod{Exchange: exchange, RoutingKey: key, Mandatory: mandatory}
	payload, err := method.Serialize()
	require.NoError(w.t, err)
	w.push(protocol.EncodeMethodFrameForChannel(w.ch.ID, 60, protocol.BasicPublish, payload))
	header := &protocol.ContentHeader{ClassID: 60, BodySize: uint64(len(body)), DeliveryMode: 2, PropertyFlags: protocol.FlagDeliveryMode}
	payload, err = header.Serialize()
	require.NoError(w.t, err)
	w.push(&protocol.Frame{Type: protocol.FrameHeader, Channel: w.ch.ID, Size: uint32(len(payload)), Payload: payload})
	w.push(&protocol.Frame{Type: protocol.FrameBody, Channel: w.ch.ID, Size: uint32(len(body)), Payload: []byte(body)})
}

// sendBatch publishes the bodies to the rig's queue, then waits until the
// gateway has put them in flight as one more batch.
func (w *windowRig) sendBatch(inFlight int, bodies ...string) {
	w.t.Helper()
	for _, body := range bodies {
		w.send("", w.queue, body, false)
	}
	require.Eventually(w.t, func() bool { return w.wf.inFlight() == inFlight }, 5*time.Second, time.Millisecond,
		"the batch must be accepted while earlier ones are uncommitted")
}

// requireSettled reads confirm frames until every tag is acked, and fails on a nack.
func (w *windowRig) requireAcked(count int) {
	w.t.Helper()
	acked, nacked := w.confirms(count)
	require.Empty(w.t, nacked)
	require.Len(w.t, acked, count)
}

func numbered(prefix string, from, to int) []string {
	var out []string
	for i := from; i < to; i++ {
		out = append(out, fmt.Sprintf("%s%03d", prefix, i))
	}
	return out
}

// withCatalog puts exchanges on their own machine, as a cluster does.
func withCatalog(wf *windowFake) ClusterSubmitter {
	return &windowRouter{catalog: &localClusterMachine{}, windowFake: wf}
}
