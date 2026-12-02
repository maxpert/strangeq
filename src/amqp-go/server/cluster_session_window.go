package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
)

// clusterSessionWindow is how many commands a consumer session may keep in
// flight. The machine keeps the last eight outcomes of a session,
// so a replay of any command in the window gets its recorded outcome.
const clusterSessionWindow = 4

// clusterLocalOrderedSubmitter makes one ordered admission attempt only when
// this process leads the queue's shard. A nil wait and nil error means there is
// no local leader and nothing was proposed.
type clusterLocalOrderedSubmitter interface {
	TrySubmitOrderedLocal(ctx context.Context, queue string, data []byte) (wait func(context.Context) ([]byte, error), err error)
}

// sessionWindowLimit is how many commands one consumer session may keep in
// flight: 1 unless the cluster can submit in order and doesn't commit locally.
func (b *ClusterBroker) sessionWindowLimit() int {
	if b == nil {
		return 1
	}
	if _, ok := b.cluster.(clusterOrderedSubmitter); !ok {
		return 1
	}
	if b.commitsLocally() {
		return 1
	}
	return clusterSessionWindow
}

// windowLimit is the session's own limit. Only a session with a settlement
// queue (a manual consumer the dispatcher drives) is windowed, and one with
// server-side assignment keeps its page cursor in step with each command. A
// push session's window holds settlements only, so it is windowed too.
func (s *clusterSession) windowLimit() int {
	if s.autoAssign && s.push == nil || s.settles == nil {
		return 1
	}
	return s.broker.sessionWindowLimit()
}

// sessionFlight is one issued command. Once done is closed it holds the reply:
// result for a command executed in place, data and err for one proposed in
// order.
type sessionFlight struct {
	command clusterqueue.QueueCommand
	encoded []byte
	// queued is how many queued settlements the command carries, 0 for any
	// other command.
	queued int
	// delta is how the command moves the session's holds if it succeeds.
	delta  int32
	done   chan struct{}
	result clusterqueue.QueueResponse
	direct bool // result is set; data and err are not
	data   []byte
	err    error
	// refill marks a claim issued behind drops: its deliveries go to the
	// session's refill mailbox, whoever completes it.
	refill bool
	// prepare, when set, turns a reply into the command's outcome before done
	// closes, off the session lock. It reports false for a reply the session
	// must settle itself.
	prepare func([]byte) (clusterqueue.QueueResponse, bool)
}

var flightDone = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

func (f *sessionFlight) await(ctx context.Context, wait func(context.Context) ([]byte, error)) {
	// wait is bounded by the runtime's own request timeout, and it must be
	// called once. The detached request context preserves values without letting
	// the caller cancel an accepted command whose outcome the session must learn.
	f.data, f.err = wait(ctx)
	if f.err == nil && f.prepare != nil {
		if result, ok := f.prepare(f.data); ok {
			f.result, f.direct = result, true
		}
	}
	close(f.done)
}

// commandDelta is the change a command makes to the session's holds if it
// settles everything it names and claims everything it may.
func commandDelta(c clusterqueue.QueueCommand) int32 {
	switch c.Kind {
	case clusterqueue.AckAndClaim:
		return int32(c.ClaimLimit) - int32(len(c.Attempts))
	case clusterqueue.ClaimBatch:
		return int32(c.ClaimLimit)
	case clusterqueue.ClaimMessage:
		return 1
	case clusterqueue.SettleBatch:
		return -int32(len(c.Attempts))
	case clusterqueue.AckMessage, clusterqueue.DropMessage, clusterqueue.RequeueMessage, clusterqueue.ReturnMessage:
		return -1
	}
	return 0
}

// failUncertainLocked ends the session after a command whose outcome is not
// known. The caller holds s.mu.
func (s *clusterSession) failUncertainLocked(err error) error {
	s.failed = fmt.Errorf("queue session outcome uncertain: %w", err)
	s.cancel()
	s.abandonWindowLocked()
	return s.failed
}

// abandonWindowLocked forgets the commands still in flight after the session
// failed. Their settlements may or may not have committed, so they are counted
// like the queued ones that never committed. The caller holds s.mu.
func (s *clusterSession) abandonWindowLocked() {
	var dropped int
	for _, f := range s.window {
		dropped += f.queued
	}
	s.broker.queuedSettlesDropped.Add(uint64(dropped))
	s.window, s.projected = nil, 0
}

// issueLocked gives command the next sequence and sends it. With async set and
// room in the window, it returns once the leader has accepted the command in
// order, and completeHeadLocked collects the reply later. Otherwise it first
// completes every earlier command and then executes in place, which is the
// mode when async is unset. The caller holds s.mu.
func (s *clusterSession) issueLocked(ctx context.Context, command clusterqueue.QueueCommand, queued int, async bool) (*sessionFlight, error) {
	if s.failed != nil {
		return nil, s.failed
	}
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.consumer && isClaimCommand(command.Kind) {
		s.broker.consumerClaims.Add(1)
	}
	if async && len(s.window) < s.windowLimit() {
		if ordered, ok := s.broker.cluster.(clusterOrderedSubmitter); ok {
			if flight, err := s.tryIssueOrderedLocked(ctx, ordered.SubmitOrdered, &command, queued); flight != nil || err != nil {
				return flight, err
			}
			// Nothing was proposed. Execute in place after the earlier commands.
		}
	}
	if err := s.drainWindowLocked(ctx); err != nil {
		return nil, err
	}
	command.Sequence = s.issued + 1
	s.requestAssignmentPage(&command)
	result, err := s.broker.execute(ctx, command, true)
	if err != nil {
		return nil, s.failUncertainLocked(err)
	}
	f := &sessionFlight{command: command, queued: queued, delta: commandDelta(command), done: flightDone, result: result, direct: true}
	s.pushLocked(f)
	return f, nil
}

// tryIssueOrderedLocked returns nil on a refusal before the log. Callers can
// choose whether to retry synchronously or leave an optional claim unissued.
func (s *clusterSession) tryIssueOrderedLocked(
	ctx context.Context,
	submit func(context.Context, string, []byte) (func(context.Context) ([]byte, error), error),
	command *clusterqueue.QueueCommand,
	queued int,
) (*sessionFlight, error) {
	issued := *command
	issued.Sequence = s.issued + 1
	encoded, err := clusterqueue.EncodeCommand(issued)
	if err != nil {
		return nil, s.failUncertainLocked(err)
	}
	wait, err := submit(ctx, s.queue, encoded)
	if err != nil || wait == nil {
		return nil, nil
	}
	f := &sessionFlight{command: issued, encoded: encoded, queued: queued, delta: commandDelta(issued), done: make(chan struct{})}
	if s.settles != nil && (issued.Kind == clusterqueue.AckAndClaim || issued.Kind == clusterqueue.ClaimBatch) {
		// Prefetch borrowed bodies while the command is in flight instead of
		// holding up the dispatcher when it next asks for a page.
		f.prepare = s.broker.prefetchBorrowed
	}
	go f.await(context.WithoutCancel(ctx), wait)
	s.pushLocked(f)
	return f, nil
}

func (s *clusterSession) pushLocked(f *sessionFlight) {
	s.window = append(s.window, f)
	s.issued = f.command.Sequence
	s.projected += f.delta
}

// completeHeadLocked waits for the oldest command in flight, applies its
// outcome to the session's holds and credit, and returns it with the number of
// settlements it committed. Outcomes are applied in sequence order because only
// the head is ever completed. An unknown outcome is replayed until it is known:
// the machine answers a command it already ran from its recorded outcome. The
// caller holds s.mu and the window is not empty.
func (s *clusterSession) completeHeadLocked(ctx context.Context) (f *sessionFlight, result clusterqueue.QueueResponse, settled int, err error) {
	f = s.window[0]
	select {
	case <-f.done:
	case <-ctx.Done():
		return f, result, 0, s.failUncertainLocked(ctx.Err())
	}
	s.window[0] = nil
	s.window = s.window[1:]
	s.projected -= f.delta
	result = f.result
	if !f.direct {
		if result, err = s.settleFlightLocked(ctx, f); err != nil {
			err = s.failUncertainLocked(err)
			s.failUnsettledLocked(f.queued, err)
			return f, clusterqueue.QueueResponse{}, 0, err
		}
	}
	result, err = s.applyLocked(f.command, result)
	if f.refill && len(result.Deliveries) != 0 {
		s.broker.mu.Lock()
		s.refill = append(s.refill, result.Deliveries...)
		s.broker.mu.Unlock()
		result.Deliveries = nil
		if s.readyWait != nil {
			s.readyWait()
		}
	}
	settled = settledBy(f.command, result, err)
	if f.queued != 0 {
		s.failUnsettledLocked(f.queued-settled, err)
	}
	if s.failed != nil {
		s.abandonWindowLocked()
	}
	return f, result, settled, err
}

// settledBy is how many of the settlements a command named it committed.
func settledBy(command clusterqueue.QueueCommand, result clusterqueue.QueueResponse, err error) int {
	switch command.Kind {
	case clusterqueue.AckAndClaim:
		return int(result.Settled)
	case clusterqueue.SettleBatch:
		return int(result.Count)
	case clusterqueue.AckMessage, clusterqueue.DropMessage, clusterqueue.RequeueMessage, clusterqueue.ReturnMessage:
		if err == nil {
			return 1
		}
	}
	return 0
}

// settleFlightLocked turns a command's reply into its outcome. A command whose
// reply was lost is sent again with the same sequence. So is one that arrived
// after an earlier command was lost: it was refused with a gap and changed
// nothing, and the earlier command has been replayed by now.
func (s *clusterSession) settleFlightLocked(ctx context.Context, f *sessionFlight) (clusterqueue.QueueResponse, error) {
	var result clusterqueue.QueueResponse
	err := f.err
	if err == nil {
		if result, err = clusterqueue.DecodeResponse(f.data); err != nil {
			return result, err
		}
		if !errors.Is(result.Err(), clusterqueue.ErrSequenceGap) {
			return result, nil
		}
	}
	data, err := s.broker.submitReplay(ctx, s.queue, f.encoded)
	if err != nil {
		return result, err
	}
	return clusterqueue.DecodeResponse(data)
}

// drainWindowLocked completes every command in flight.
func (s *clusterSession) drainWindowLocked(ctx context.Context) error {
	for len(s.window) != 0 {
		// A command that fails on its own, such as an unknown attempt, does not
		// stop the rest. Only a failed session does.
		if _, _, _, err := s.completeHeadLocked(ctx); err != nil && s.failed != nil {
			return s.failed
		}
	}
	return nil
}

// awaitHeadLocked completes the oldest command once it has a reply. While it
// waits it lets go of s.mu, and it returns false without completing anything if
// a settlement was queued meanwhile, so the dispatcher can issue it, or if
// another caller completed the command first. The caller holds s.mu.
func (s *clusterSession) awaitHeadLocked(ctx context.Context) (f *sessionFlight, result clusterqueue.QueueResponse, settled int, completed bool, err error) {
	head := s.window[0]
	select {
	case <-head.done:
	default:
		s.mu.Unlock()
		select {
		case <-head.done:
		case <-s.creditWake:
		case <-s.ctx.Done():
		case <-ctx.Done():
		}
		s.mu.Lock()
		if len(s.window) == 0 || s.window[0] != head {
			return nil, result, 0, false, nil
		}
		select {
		case <-head.done:
		default:
			if ctx.Err() == nil {
				return nil, result, 0, false, nil
			}
		}
	}
	f, result, settled, err = s.completeHeadLocked(ctx)
	return f, result, settled, true, err
}
