package server

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
)

// orderedFate is what a leader does to one command proposed in order.
type orderedFate int

const (
	fateApply     orderedFate = iota // commits and replies
	fateLoseReply                    // commits, the reply is lost
	fateDrop                         // never commits, the reply is lost
	fateHang                         // commits, the reply never comes
	fateBusy                         // refused before the log: never commits, the reply is a quota refusal
)

// windowRuntime is a runtime over the real queue machine that accepts commands in order, applies them as it accepts them and
// can hold their replies or lose some of them.
type windowRuntime struct {
	state   localClusterMachine
	latency time.Duration // each session command takes this long to commit

	hold atomic.Pointer[holdGate] // set while the test holds session replies
	// refuse makes SubmitOrdered fail before the log, counting each refusal in
	// refused, and submitErr makes Submit fail.
	refuse    atomic.Bool
	refused   atomic.Int32
	submitErr atomic.Pointer[error]

	mu       sync.Mutex
	fate     func(n int, c clusterqueue.QueueCommand) orderedFate
	ordered  int
	commands []clusterqueue.QueueCommand // every session command, in the order the runtime saw it
	proposed []clusterqueue.QueueCommand // the ones that came through SubmitOrdered

	inflight    atomic.Int32
	maxInflight atomic.Int32
}

func newWindowRuntime() *windowRuntime { return &windowRuntime{} }

// isSessionCommand is a command the runtime orders, holds and fates: a
// settlement, a requeue or a claim.
func isSessionCommand(k clusterqueue.QueueCommandKind) bool {
	return isSettleOrClaim(k) || k == clusterqueue.RequeueMessage
}

func (r *windowRuntime) AppliesAckAndClaim() bool { return true }

func (r *windowRuntime) enter() {
	n := r.inflight.Add(1)
	for {
		m := r.maxInflight.Load()
		if n <= m || r.maxInflight.CompareAndSwap(m, n) {
			return
		}
	}
}

func (r *windowRuntime) holdReplies() (release func()) {
	g := newHoldGate()
	r.hold.Store(g)
	return g.release
}

func (r *windowRuntime) setFate(fate func(n int, c clusterqueue.QueueCommand) orderedFate) {
	r.mu.Lock()
	r.fate, r.ordered = fate, 0
	r.mu.Unlock()
}

// wait holds a reply while the test holds them. Like the real submitter, it
// gives up with ErrUncertain when the caller's context ends first.
func (r *windowRuntime) wait(ctx context.Context) error {
	g := r.hold.Load()
	if g == nil {
		return nil
	}
	select {
	case <-g.ch:
		return nil
	case <-ctx.Done():
		return cluster.ErrUncertain
	}
}

func (r *windowRuntime) Submit(ctx context.Context, queue string, request []byte) ([]byte, error) {
	command, err := clusterqueue.DecodeCommand(request)
	if err != nil || !isSessionCommand(command.Kind) {
		return r.state.Submit(ctx, queue, request)
	}
	r.enter()
	defer r.inflight.Add(-1)
	r.mu.Lock()
	r.commands = append(r.commands, command)
	r.mu.Unlock()
	if err := r.wait(ctx); err != nil {
		return nil, err
	}
	if err := r.submitErr.Load(); err != nil {
		return nil, *err
	}
	time.Sleep(r.latency)
	return r.state.Submit(ctx, queue, request)
}

func (r *windowRuntime) SubmitOrdered(ctx context.Context, queue string, request []byte) (func(context.Context) ([]byte, error), error) {
	command, err := clusterqueue.DecodeCommand(request)
	if err != nil || !isSessionCommand(command.Kind) {
		data, err := r.state.Submit(ctx, queue, request)
		return func(context.Context) ([]byte, error) { return data, err }, nil
	}
	if r.refuse.Load() {
		r.refused.Add(1)
		return nil, cluster.ErrUnavailable
	}
	r.mu.Lock()
	fate := fateApply
	if r.fate != nil {
		fate = r.fate(r.ordered, command)
	}
	r.ordered++
	r.commands = append(r.commands, command)
	r.proposed = append(r.proposed, command)
	var data []byte
	if fate != fateDrop && fate != fateBusy {
		data, err = r.state.Submit(ctx, queue, request)
	}
	r.mu.Unlock()
	r.enter()
	return func(ctx context.Context) ([]byte, error) {
		defer r.inflight.Add(-1)
		if err := r.wait(ctx); err != nil {
			return nil, err
		}
		time.Sleep(r.latency)
		if fate == fateHang {
			<-ctx.Done()
		}
		if fate == fateBusy {
			return nil, clusterraft.ErrQuotaPressure
		}
		if fate != fateApply {
			return nil, cluster.ErrUncertain
		}
		return data, err
	}, nil
}

func (r *windowRuntime) TrySubmitOrderedLocal(ctx context.Context, queue string, request []byte) (func(context.Context) ([]byte, error), error) {
	return r.SubmitOrdered(ctx, queue, request)
}

func (r *windowRuntime) log() []clusterqueue.QueueCommand {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]clusterqueue.QueueCommand(nil), r.commands...)
}

func (r *windowRuntime) inOrder() []clusterqueue.QueueCommand {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]clusterqueue.QueueCommand(nil), r.proposed...)
}

// replayed is every session command sent again: one whose queue, session and
// sequence the runtime had already seen, through either submit.
func (r *windowRuntime) replayed() []clusterqueue.QueueCommand {
	type key struct {
		queue    string
		session  clusterqueue.SessionID
		sequence uint64
	}
	seen := make(map[key]bool)
	var again []clusterqueue.QueueCommand
	for _, c := range r.log() {
		k := key{c.Queue, c.Session, c.Sequence}
		if seen[k] {
			again = append(again, c)
		}
		seen[k] = true
	}
	return again
}

func (r *windowRuntime) count(kinds ...clusterqueue.QueueCommandKind) int {
	n := 0
	for _, c := range r.log() {
		for _, k := range kinds {
			if c.Kind == k {
				n++
			}
		}
	}
	return n
}

// withoutOrder hides SubmitOrdered, like a cluster that can't submit in order.
func (r *windowRuntime) withoutOrder() ClusterSubmitter {
	return struct {
		ClusterSubmitter
		clusterAckClaimCommand
	}{clusterSubmitFunc(r.Submit), r}
}

// localProcessRuntime is the runtime on a lone process-durability node, which
// takes owned publishes.
type localProcessRuntime struct{ *windowRuntime }

func (localProcessRuntime) SupportsOwnedPublishes() bool { return true }

func (r localProcessRuntime) SubmitOwned(ctx context.Context, queue string, command *clusterproposal.Owned) ([]byte, error) {
	owned, err := command.Begin()
	if err != nil {
		return nil, err
	}
	defer owned.Discard()
	return r.Submit(ctx, queue, owned.Command())
}
