package server

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

// orderedFate is what a leader does to one command proposed in order.
type orderedFate int

const (
	fateApply     orderedFate = iota // commits and replies
	fateLoseReply                    // commits, the reply is lost
	fateDrop                         // never commits, the reply is lost
)

// windowRuntime is a runtime over the real queue machine, at a chosen machine
// version, that accepts commands in order, applies them as it accepts them and
// can hold their replies or lose some of them.
type windowRuntime struct {
	state   localClusterMachine
	version uint32
	latency time.Duration // each session command takes this long to commit

	hold atomic.Pointer[holdGate] // set while the test holds session replies
	// refuse makes SubmitOrdered fail before the log, and submitErr makes Submit fail.
	refuse    atomic.Bool
	submitErr atomic.Pointer[error]

	mu       sync.Mutex
	fate     func(n int, c clusterqueue.QueueCommand) orderedFate
	ordered  int
	commands []clusterqueue.QueueCommand // every session command, in the order the runtime saw it
	proposed []clusterqueue.QueueCommand // the ones that came through SubmitOrdered
	replays  []clusterqueue.QueueCommand // the ones that came through Submit

	inflight    atomic.Int32
	maxInflight atomic.Int32
}

// newWindowRuntime returns a runtime whose machine is upgraded to version.
func newWindowRuntime(t *testing.T, version uint8) *windowRuntime {
	t.Helper()
	r := &windowRuntime{version: uint32(version)}
	upgrade, err := clusterqueue.EncodeUpgradeMachine(version)
	require.NoError(t, err)
	_, err = r.state.machine.ApplyCommitted(upgrade, true)
	require.NoError(t, err)
	return r
}

func (r *windowRuntime) AppliesAckAndClaim() bool { return true }
func (r *windowRuntime) MachineVersion() uint32   { return r.version }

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

func (r *windowRuntime) wait() {
	if g := r.hold.Load(); g != nil {
		g.wait()
	}
}

func (r *windowRuntime) Submit(ctx context.Context, queue string, request []byte) ([]byte, error) {
	command, err := clusterqueue.DecodeCommand(request)
	if err != nil || !isSettleOrClaim(command.Kind) {
		return r.state.Submit(ctx, queue, request)
	}
	r.enter()
	defer r.inflight.Add(-1)
	r.mu.Lock()
	r.commands = append(r.commands, command)
	r.replays = append(r.replays, command)
	r.mu.Unlock()
	r.wait()
	if err := r.submitErr.Load(); err != nil {
		return nil, *err
	}
	time.Sleep(r.latency)
	return r.state.Submit(ctx, queue, request)
}

func (r *windowRuntime) SubmitOrdered(ctx context.Context, queue string, request []byte) (func(context.Context) ([]byte, error), error) {
	command, err := clusterqueue.DecodeCommand(request)
	if err != nil || !isSettleOrClaim(command.Kind) {
		data, err := r.state.Submit(ctx, queue, request)
		return func(context.Context) ([]byte, error) { return data, err }, nil
	}
	if r.refuse.Load() {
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
	if fate != fateDrop {
		data, err = r.state.Submit(ctx, queue, request)
	}
	r.mu.Unlock()
	r.enter()
	return func(context.Context) ([]byte, error) {
		defer r.inflight.Add(-1)
		r.wait()
		time.Sleep(r.latency)
		if fate != fateApply {
			return nil, cluster.ErrUncertain
		}
		return data, err
	}, nil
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

func (r *windowRuntime) replayed() []clusterqueue.QueueCommand {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]clusterqueue.QueueCommand(nil), r.replays...)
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

// withoutOrder hides SubmitOrdered, like a runtime from before it.
func (r *windowRuntime) withoutOrder() ClusterSubmitter {
	return struct {
		ClusterSubmitter
		clusterAckClaimCommand
		clusterMachineVersion
	}{clusterSubmitFunc(r.Submit), r, r}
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

// withoutVersion hides MachineVersion, so its value is unknown.
func (r *windowRuntime) withoutVersion() ClusterSubmitter {
	return struct {
		ClusterSubmitter
		clusterAckClaimCommand
		clusterOrderedSubmitter
	}{clusterSubmitFunc(r.Submit), r, r}
}
