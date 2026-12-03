package server

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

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

// sessionFlight is one issued command. Its pursuer closes done once the
// outcome is known: result holds it, or err says why it never will be (the
// session ended, or the reply did not decode).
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
	err    error
	// refill marks a claim issued behind drops: its deliveries go to the
	// session's refill mailbox, whoever completes it.
	refill bool
	// prepare, when set, turns a reply into the command's outcome before done
	// closes, off the session lock. It reports false for a reply the session
	// must decode itself.
	prepare func([]byte) (clusterqueue.QueueResponse, bool)
}

// resolve records reply as f's outcome. It reports false for a refusal with a
// sequence gap: the command changed nothing and must be sent again.
func (f *sessionFlight) resolve(reply []byte) bool {
	if f.prepare != nil {
		if result, ok := f.prepare(reply); ok {
			f.result = result
			return true
		}
	}
	result, err := clusterqueue.DecodeResponse(reply)
	if err != nil {
		f.err = err
		return true
	}
	if errors.Is(result.Err(), clusterqueue.ErrSequenceGap) {
		return false
	}
	f.result = result
	return true
}

// Replays of a command whose outcome is not known back off from
// clusterReplayDelayMin to clusterReplayDelayMax, with jitter. After the first
// replay, the leader is given clusterReplayAdmission to accept one, so an outage
// costs a few route attempts a second, not one every 40 ms.
const (
	clusterReplayDelayMin  = 15 * time.Millisecond
	clusterReplayDelayMax  = time.Second
	clusterReplayAdmission = 250 * time.Millisecond
)

// pursue learns f's outcome off the session lock and closes f.done, as
// rabbit_fifo_client keeps a command pending until it is applied and resends it
// on a leader change. It waits for f's first reply, from wait, for at most one
// attempt bound and then abandons that wait; replay follows.
func (s *clusterSession) pursue(f *sessionFlight, after <-chan struct{}, wait func(context.Context) ([]byte, error)) {
	defer close(f.done)
	ctx, cancel := context.WithTimeout(s.ctx, s.broker.attemptBound())
	reply, err := wait(ctx)
	cancel()
	if err == nil && f.resolve(reply) {
		return
	}
	s.replay(f, after)
}

// pursueReplay closes f.done once replay has learned the outcome of f, whose
// first attempt issueLocked made in place and lost.
func (s *clusterSession) pursueReplay(f *sessionFlight) {
	defer close(f.done)
	s.replay(f, closedFlight)
}

// replay sends f's bytes again, only once after is closed (the flight before f
// is done, so a session replays one command at a time and in order), until one
// is answered or the session ends. A reply that is lost, late or refused with a
// gap is followed by the next replay. The machine answers a replay from the
// outcome it recorded, so nothing applies twice.
func (s *clusterSession) replay(f *sessionFlight, after <-chan struct{}) {
	select {
	case <-after:
	case <-s.ctx.Done():
		f.err = s.ctx.Err()
		return
	}
	b := s.broker
	since := time.Now()
	defer b.pursuing(f)()
	admission := b.attemptBound()
	for delay := clusterReplayDelayMin; ; delay = min(2*delay, clusterReplayDelayMax) {
		reply, err := b.replayAttempt(s.ctx, s.queue, f.encoded, admission)
		if err == nil && f.resolve(reply) {
			return
		}
		admission = min(admission, clusterReplayAdmission)
		b.warnPursuit(s.queue, since)
		timer := time.NewTimer(delay/2 + rand.N(delay/2+1))
		select {
		case <-timer.C:
		case <-s.ctx.Done():
			timer.Stop()
			f.err = s.ctx.Err()
			return
		}
	}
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
// order. Otherwise it waits for every earlier command and then makes the
// command's first attempt in place, which is the mode when async is unset; a
// first attempt that does not learn the outcome hands the command to its
// pursuer, which replays it. Either way the command is a flight from the moment
// it has a sequence, and the caller or a later one completes it with
// completeHeadLocked. An error means no sequence was given out. The caller
// holds s.mu.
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
			// Nothing was proposed. Send it after the earlier commands.
		}
	}
	if err := s.drainWindowLocked(ctx); err != nil {
		return nil, err
	}
	command.Sequence = s.issued + 1
	s.requestAssignmentPage(&command)
	encoded, err := clusterqueue.EncodeCommand(command)
	if err != nil {
		return nil, s.failUncertainLocked(err)
	}
	f := &sessionFlight{command: command, encoded: encoded, queued: queued, delta: commandDelta(command), done: closedFlight}
	reply, err := s.broker.cluster.Submit(s.firstAttemptContextLocked(ctx), s.queue, encoded)
	if err != nil || !f.resolve(reply) {
		f.done = make(chan struct{})
		go s.pursueReplay(f)
	}
	s.pushLocked(f)
	return f, nil
}

// firstAttemptContextLocked bounds the first attempt of a command issued in
// place, and the leader's acceptance of one issued in order, so s.mu is held on
// the network for one attempt bound at most. A
// caller's context that ends within the bound bounds it as it is. Otherwise
// the attempt ends with the session or at the session's attempt deadline,
// which is renewed whenever it is not between seven eighths of a bound and one
// away: a first attempt waits that long without a context per command, and one
// cut short is replayed as any other. The teardown
// deadline ends the session, which lets go of s.mu. The caller holds s.mu.
func (s *clusterSession) firstAttemptContextLocked(ctx context.Context) context.Context {
	bound := s.broker.attemptBound()
	now := time.Now()
	if deadline, ok := ctx.Deadline(); ok && deadline.Sub(now) <= bound {
		return ctx
	}
	if left := s.attemptEnd.Sub(now); s.attempt == nil || left < bound-bound/8 || left > bound {
		if s.attemptCancel != nil {
			s.attemptCancel()
		}
		s.attemptEnd = now.Add(bound)
		s.attempt, s.attemptCancel = context.WithDeadline(s.ctx, s.attemptEnd)
	}
	return s.attempt
}

// closedFlight is the after of a flight with nothing before it.
var closedFlight = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// tryIssueOrderedLocked returns nil on a refusal before the log. Callers can
// choose whether to retry synchronously or leave an optional claim unissued.
// The leader is given one attempt bound to accept the command, so s.mu is
// never held on the network for longer.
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
	wait, err := submit(s.firstAttemptContextLocked(ctx), s.queue, encoded)
	if err != nil || wait == nil {
		return nil, nil
	}
	f := &sessionFlight{command: issued, encoded: encoded, queued: queued, delta: commandDelta(issued), done: make(chan struct{})}
	if s.settles != nil && (issued.Kind == clusterqueue.AckAndClaim || issued.Kind == clusterqueue.ClaimBatch) {
		// Prefetch borrowed bodies while the command is in flight instead of
		// holding up the dispatcher when it next asks for a page.
		f.prepare = s.broker.prefetchBorrowed
	}
	after := closedFlight
	if n := len(s.window); n != 0 {
		after = s.window[n-1].done
	}
	go s.pursue(f, after, wait)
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
// the head is ever completed. The head's pursuer learns its outcome, replaying
// it as long as the session lives. When ctx ends first, f is nil and nothing
// changed: the caller's deadline is the caller's, and the command stays at the
// head. The caller holds s.mu and the window is not empty.
func (s *clusterSession) completeHeadLocked(ctx context.Context) (f *sessionFlight, result clusterqueue.QueueResponse, settled int, err error) {
	f = s.window[0]
	select {
	case <-f.done:
	default:
		select {
		case <-f.done:
		case <-s.ctx.Done():
			return f, result, 0, s.failUncertainLocked(s.ctx.Err())
		case <-ctx.Done():
			if s.ctx.Err() != nil {
				return f, result, 0, s.failUncertainLocked(s.ctx.Err())
			}
			return nil, result, 0, ctx.Err()
		}
	}
	s.window[0] = nil
	s.window = s.window[1:]
	s.projected -= f.delta
	if f.err != nil {
		err = s.failUncertainLocked(f.err)
		s.failUnsettledLocked(f.queued, err)
		return f, clusterqueue.QueueResponse{}, 0, err
	}
	result, err = s.applyLocked(f.command, f.result)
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

// drainWindowLocked completes every command in flight. It returns ctx's error,
// with the rest still in flight, when ctx ends first.
func (s *clusterSession) drainWindowLocked(ctx context.Context) error {
	for len(s.window) != 0 {
		// A command that fails on its own, such as an unknown attempt, does not
		// stop the rest. Only a failed session does.
		f, _, _, err := s.completeHeadLocked(ctx)
		if f == nil {
			return err
		}
		if err != nil && s.failed != nil {
			return s.failed
		}
	}
	return nil
}

// awaitHeadLocked completes the oldest command once it has a reply. While it
// waits it lets go of s.mu, and it returns false without completing anything if
// a settlement was queued meanwhile, so the dispatcher can issue it, or if
// another caller completed the command first, or with ctx's error if ctx ended.
// The caller holds s.mu.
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
			if ctx.Err() == nil && s.ctx.Err() == nil {
				return nil, result, 0, false, nil
			}
		}
	}
	f, result, settled, err = s.completeHeadLocked(ctx)
	return f, result, settled, f != nil, err
}
