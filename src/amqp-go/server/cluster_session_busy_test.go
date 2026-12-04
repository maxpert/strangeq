package server

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

// R7: under a disk alarm RabbitMQ blocks publishers only; acks, consumers and
// their leases keep working. A leader under journal pressure refuses a
// command before its log (busy), which commits nothing. Inside a session the
// pursuer replays a busy command for the session's life (clusterSession.replay);
// a session's open and its lease renewals wait out busy refusals past the
// gateway's deadline while the connection or the session lives
// (submitReplayTracked).

const busyQueue = "busy"

// busyWindow makes the uncertain fake refuse the named kinds with a quota
// refusal until it is cleared, and counts refusals and passes per kind.
type busyWindow struct {
	mu      sync.Mutex
	until   time.Time
	kinds   []clusterqueue.QueueCommandKind
	refused map[clusterqueue.QueueCommandKind]int
	passed  map[clusterqueue.QueueCommandKind]int
}

func (w *busyWindow) set(d time.Duration, kinds ...clusterqueue.QueueCommandKind) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.until, w.kinds = time.Now().Add(d), kinds
}

func (w *busyWindow) fault(_ int, data []byte) faultMode {
	command, err := clusterqueue.DecodeCommand(data)
	if err != nil {
		return faultPass
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.refused == nil {
		w.refused, w.passed = map[clusterqueue.QueueCommandKind]int{}, map[clusterqueue.QueueCommandKind]int{}
	}
	if slices.Contains(w.kinds, command.Kind) && time.Now().Before(w.until) {
		w.refused[command.Kind]++
		return faultBusy
	}
	w.passed[command.Kind]++
	return faultPass
}

func (w *busyWindow) counts(kind clusterqueue.QueueCommandKind) (refused, passed int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.refused[kind], w.passed[kind]
}

// busyConsumer is a manual consumer over the uncertain fake holding n
// deliveries.
func busyConsumer(t *testing.T, n int) (*frameHarness, *busyWindow, []clusterqueue.AttemptID) {
	t.Helper()
	w := &busyWindow{}
	h := newFrameHarness(t, &uncertainSubmitter{fault: w.fault}, 100)
	h.declare(busyQueue, nil)
	for i := range n {
		h.publish(busyQueue, fmt.Sprintf("m%02d", i))
	}
	h.startManualConsumer(busyQueue, n)
	attempts := make([]clusterqueue.AttemptID, n)
	for i, tag := range h.tags {
		attempts[i] = h.attempt(tag)
	}
	return h, w, attempts
}

// busyPast is a busy window that outlasts the short deadline the tests give.
// The tests that wait one out run in a synctest bubble, so its clock is fake.
const (
	busyDeadline = 100 * time.Millisecond
	busyPast     = 400 * time.Millisecond
)

// A settlement read outside the frame path runs for the session's life
// (settleAttempt): a busy ack waits for space and commits once.
func TestSessionSyncSettleWaitsOutBusy(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h, w, a := busyConsumer(t, 2)
		s := h.entry.session
		w.set(busyPast, clusterqueue.AckMessage)
		start := time.Now()
		_, err := s.run(s.ctx, clusterqueue.AckMessage, a[0])
		require.NoError(t, err, "a busy ack waits for space")
		require.GreaterOrEqual(t, time.Since(start), busyPast, "the ack committed only once the leader had room")
		require.NoError(t, s.failed)
		require.NoError(t, s.ctx.Err(), "the session lives")
		refused, passed := w.counts(clusterqueue.AckMessage)
		require.Positive(t, refused)
		require.Equal(t, 1, passed, "the ack committed once")
		_, unacked := h.counts(busyQueue)
		require.EqualValues(t, 1, unacked)
	})
}

// The dispatcher's round (entry.live) waits out busy queued acks.
func TestSessionQueuedAcksWaitOutBusy(t *testing.T) {
	t.Parallel()
	h, w, a := busyConsumer(t, 3)
	s := h.entry.session
	w.set(busyPast, clusterqueue.AckMessage, clusterqueue.SettleBatch, clusterqueue.AckAndClaim)
	s.wakeSettles(s.settles.push(clusterqueue.AckMessage, a[0:2]))
	_, err := h.entry.nextManualClaims(h.entry.live)
	t.Logf("claims after the acks: %v", err)
	require.NoError(t, s.failed)
	require.Zero(t, h.b.QueuedSettlementsDropped(), "no queued ack was dropped")
	ready, unacked := h.counts(busyQueue)
	require.Zero(t, ready, "nothing was requeued")
	require.EqualValues(t, 1, unacked, "both acks committed")
}

// A run queued behind one that waited out a busy leader is still issued, and
// so is the claim that ends the round.
func TestSessionRunsBehindABusyWaitStillCommit(t *testing.T) {
	t.Parallel()
	h, w, a := busyConsumer(t, 3)
	s := h.entry.session
	w.set(busyPast, clusterqueue.AckMessage, clusterqueue.AckAndClaim)
	s.wakeSettles(s.settles.push(clusterqueue.AckMessage, a[0:1]))
	s.wakeSettles(s.settles.push(clusterqueue.RequeueMessage, a[1:2]))
	_, err := h.entry.nextManualClaims(h.entry.live)
	require.NoError(t, err, "the round outlives the busy wait")
	require.NoError(t, s.failed)
	require.Zero(t, h.b.QueuedSettlementsDropped(), "the requeue behind the ack was not dropped")
	_, passed := w.counts(clusterqueue.RequeueMessage)
	require.Equal(t, 1, passed, "the requeue committed")
	require.Zero(t, s.settles.pending())
}

// A reply that has arrived is applied, never failed as uncertain, even when
// the caller's context ended. Go picks among ready select cases at random, so
// this repeats.
func TestSessionArrivedReplyIsNeverUncertain(t *testing.T) {
	t.Parallel()
	h, _, _ := busyConsumer(t, 1)
	s := h.entry.session
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	for range 64 {
		command := s.command(clusterqueue.RenewQueueSession)
		command.Sequence = s.issued + 1
		s.pushLocked(&sessionFlight{command: command, done: closedFlight})
		_, _, _, err := s.completeHeadLocked(ctx)
		require.NoError(t, err)
		require.NoError(t, s.failed)
		s.holds.Add(1) // the synthetic flight's apply released a hold it never had
	}
}

// A command the leader accepted in order and then refused as busy is
// replayed, and the replay waits out the refusals too.
func TestSessionWindowFlightWaitsOutBusyReplay(t *testing.T) {
	t.Parallel()
	rt := newWindowRuntime()
	h, entry, a := windowConsumer(t, rt, 4)
	s := entry.session
	rt.setFate(func(int, clusterqueue.QueueCommand) orderedFate { return fateBusy })
	busy := error(clusterraft.ErrQuotaPressure)
	rt.submitErr.Store(&busy)
	// The leader has room again after busyPast: replays go through the
	// ordered path, so the busy fate ends with the plain refusal.
	time.AfterFunc(busyPast, func() { rt.submitErr.Store(nil); rt.setFate(nil) })
	s.wakeSettles(s.settles.push(clusterqueue.AckMessage, a[0:2]))
	_, err := entry.nextManualClaims(entry.live)
	t.Logf("claims after the acks: %v", err)
	require.NoError(t, s.failed)
	require.Zero(t, entry.session.broker.QueuedSettlementsDropped())
	_, unacked := h.counts(windowQueue)
	require.EqualValues(t, 2, unacked)
}

// A caller whose deadline ends while its busy flight is replayed gets its
// error back; the flight stays with its pursuer and commits once the leader
// has room, and the session lives.
func TestSessionWindowFlightOutlivesTheCallDeadline(t *testing.T) {
	t.Parallel()
	rt := newWindowRuntime()
	h, entry, a := windowConsumer(t, rt, 4)
	s := entry.session
	rt.setFate(func(int, clusterqueue.QueueCommand) orderedFate { return fateBusy })
	busy := error(clusterraft.ErrQuotaPressure)
	rt.submitErr.Store(&busy)
	// The leader has room again after busyPast: replays go through the
	// ordered path, so the busy fate ends with the plain refusal.
	time.AfterFunc(busyPast, func() { rt.submitErr.Store(nil); rt.setFate(nil) })
	s.wakeSettles(s.settles.push(clusterqueue.AckMessage, a[0:2]))
	ctx, cancel := context.WithTimeout(context.Background(), busyDeadline)
	defer cancel()
	_, err := entry.nextManualClaims(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded, "the caller's deadline is the caller's")
	_, err = entry.nextManualClaims(entry.live)
	t.Logf("claims after the deadline: %v", err)
	require.NoError(t, s.failed)
	require.Zero(t, entry.session.broker.QueuedSettlementsDropped())
	_, unacked := h.counts(windowQueue)
	require.EqualValues(t, 2, unacked)
}

// The open and the renewal run under the gateway's own 4 s
// deadline, so their busy windows outlast it.
const busyPastRPC = clusterRPCDeadline + 500*time.Millisecond

func TestSessionOpenWaitsOutBusyPastItsDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		w := &busyWindow{}
		h := newFrameHarness(t, &uncertainSubmitter{fault: w.fault}, 100)
		h.declare(busyQueue, nil)
		h.publish(busyQueue, "m00")
		w.set(busyPastRPC, clusterqueue.OpenQueueSession)
		start := time.Now()
		h.startManualConsumer(busyQueue, 1)
		require.GreaterOrEqual(t, time.Since(start), busyPastRPC, "the open outlasted its deadline")
		refused, passed := w.counts(clusterqueue.OpenQueueSession)
		require.Positive(t, refused)
		require.Equal(t, 1, passed)
	})
}

// basic.get: the get's session open waits out a busy leader while the
// connection is up, as RabbitMQ never fails a get over a disk alarm.
func TestSessionGetOpenWaitsOutBusyPastItsDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		w := &busyWindow{}
		h := newFrameHarness(t, &uncertainSubmitter{fault: w.fault}, 100)
		h.declare(busyQueue, nil)
		h.publish(busyQueue, "m00")
		w.set(busyPastRPC, clusterqueue.OpenQueueSession)
		t.Cleanup(func() { h.b.RequeueGetDeliveries("getter") })
		start := time.Now()
		message, _, _, err := h.b.getMessageForChannel(busyQueue, true, "getter", 1, make(chan struct{}))
		require.NoError(t, err)
		require.NotNil(t, message)
		require.GreaterOrEqual(t, time.Since(start), busyPastRPC, "the open outlasted its deadline")
		refused, passed := w.counts(clusterqueue.OpenQueueSession)
		require.Positive(t, refused)
		require.Equal(t, 1, passed)
	})
}

// getUntilClosed starts a basic.get on busyQueue for a connection that closes
// done, runs the bubble's clock past the gateway's deadline, and checks the get
// is still waiting. It returns the get's result.
func getUntilClosed(t *testing.T, h *frameHarness, done chan struct{}) <-chan error {
	t.Helper()
	t.Cleanup(func() { h.b.RequeueGetDeliveries("getter") })
	got := make(chan error, 1)
	go func() {
		_, _, _, err := h.b.getMessageForChannel(busyQueue, true, "getter", 1, done)
		got <- err
	}()
	time.Sleep(clusterRPCDeadline + 500*time.Millisecond)
	synctest.Wait()
	select {
	case err := <-got:
		t.Fatalf("the get ended while its connection was up: %v", err)
	default:
	}
	return got
}

// endedWithConnection returns the result of a get whose connection just
// closed, which ends it at once on the bubble's clock. A get that ignores the
// close keeps retrying on its timers, so an hour of them passes and the test
// fails by name; unstick then lets it finish, so the bubble can exit.
func endedWithConnection(t *testing.T, got <-chan error, unstick func()) error {
	t.Helper()
	closed := time.Now()
	select {
	case err := <-got:
		require.Zero(t, time.Since(closed), "the get ends as its connection closes")
		return err
	case <-time.After(time.Hour):
		unstick()
		t.Fatalf("the get did not end with its connection (it ended once unstuck: %v)", <-got)
		return nil
	}
}

// The get's wait ends with its connection.
func TestSessionGetOpenEndsWithItsConnection(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		w := &busyWindow{}
		h := newFrameHarness(t, &uncertainSubmitter{fault: w.fault}, 100)
		h.declare(busyQueue, nil)
		w.set(time.Hour, clusterqueue.OpenQueueSession)
		done := make(chan struct{})
		got := getUntilClosed(t, h, done)
		close(done)
		require.Error(t, endedWithConnection(t, got, func() { w.set(0) }))
		_, passed := w.counts(clusterqueue.OpenQueueSession)
		require.Zero(t, passed)
	})
}

// slowCommitSubmitter commits the next slow session opens, then holds each
// reply until its caller's deadline cuts it, as a Post behind a long log
// backlog does: the caller sees ErrUncertain (routing.go) for an open that
// committed.
type slowCommitSubmitter struct {
	*uncertainSubmitter
	mu    sync.Mutex
	slow  int
	opens int
}

func (s *slowCommitSubmitter) Submit(ctx context.Context, key string, data []byte) ([]byte, error) {
	command, err := clusterqueue.DecodeCommand(data)
	if err != nil || command.Kind != clusterqueue.OpenQueueSession {
		return s.uncertainSubmitter.Submit(ctx, key, data)
	}
	s.mu.Lock()
	s.opens++
	slow := s.slow > 0
	if slow {
		s.slow--
	}
	s.mu.Unlock()
	reply, err := s.uncertainSubmitter.Submit(ctx, key, data)
	if err != nil || !slow {
		return reply, err
	}
	<-ctx.Done()
	return nil, fmt.Errorf("%w: %v", cluster.ErrUncertain, ctx.Err())
}

func (s *slowCommitSubmitter) setSlow(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.slow = n
}

func (s *slowCommitSubmitter) openCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.opens
}

// drain-1: a consume on a queue whose commits run behind a long backlog
// outlasts the gateway's 4 s deadline. RabbitMQ never fails basic.consume
// because a commit is slow, so the open is replayed while the connection is
// up, and the replay of the open that did commit registers nothing twice.
func TestSessionOpenOutlastsASlowCommit(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := &slowCommitSubmitter{uncertainSubmitter: &uncertainSubmitter{}}
		h := newFrameHarness(t, s, 100)
		h.declare(busyQueue, nil)
		h.publish(busyQueue, "m00")
		s.setSlow(1)
		start := time.Now()
		h.startManualConsumer(busyQueue, 1)
		require.GreaterOrEqual(t, time.Since(start), clusterRPCDeadline, "the commit outlasted the deadline")
		require.Equal(t, 2, s.openCount(), "the cut open was replayed once")
		ctx, cancel := clusterContext()
		defer cancel()
		info, err := h.b.describe(ctx, busyQueue)
		require.NoError(t, err)
		require.Equal(t, 1, int(info.Consumers), "exactly one consumer registered")
		require.Equal(t, clusterqueue.SessionID(2), info.NextSession, "exactly one session opened")
	})
}

// The wait for a slow commit ends with the connection.
func TestSessionGetOpenSlowCommitEndsWithItsConnection(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := &slowCommitSubmitter{uncertainSubmitter: &uncertainSubmitter{}}
		h := newFrameHarness(t, s, 100)
		h.declare(busyQueue, nil)
		h.publish(busyQueue, "m00")
		s.setSlow(1 << 20)
		done := make(chan struct{})
		got := getUntilClosed(t, h, done)
		require.GreaterOrEqual(t, s.openCount(), 2, "the cut open was replayed while the connection was up")
		close(done)
		require.Error(t, endedWithConnection(t, got, func() { s.setSlow(0) }))
	})
}

func TestSessionRenewWaitsOutBusyPastItsDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h, w, _ := busyConsumer(t, 1)
		s := h.entry.session
		w.set(busyPastRPC, clusterqueue.RenewQueueSession)
		start := time.Now()
		require.False(t, s.renewOnce(time.Now()))
		require.GreaterOrEqual(t, time.Since(start), busyPastRPC, "the renewal outlasted its deadline")
		refused, passed := w.counts(clusterqueue.RenewQueueSession)
		require.Positive(t, refused)
		require.Equal(t, 1, passed, "the lease was renewed")
		require.NoError(t, s.failed)
	})
}

// A close ends the pursuit: a settle stuck behind a leader that stays busy
// returns once the consumer is unregistered, and nothing submits after. The
// pursuer leaves the broker's pursuits only once its replays have returned, and
// it is the ack's only sender. So when no pursuit is left and the session is
// done, nothing can send the ack again. That ordering marker is the proof; no
// quiet window is watched. A pursuer
// that outlives its session never leaves, and the marker's guard names it. The
// 4 s teardown bound is shortened to 50 ms. Whether the pursuit ends within
// that bound is not proved: on a fake clock the close waits on the session's
// lock behind the pursuit, which no bubble can see past.
func TestSessionCloseEndsBusyRetries(t *testing.T) {
	t.Parallel()
	h, w, a := busyConsumer(t, 1)
	h.b.SetSettleAttemptBound(50 * time.Millisecond)
	s := h.entry.session
	w.set(time.Hour, clusterqueue.AckMessage)
	done := make(chan error, 1)
	go func() {
		_, err := s.run(s.ctx, clusterqueue.AckMessage, a[0])
		done <- err
	}()
	require.Eventually(t, func() bool {
		refused, _ := w.counts(clusterqueue.AckMessage)
		n, _ := h.b.SessionsInPursuit()
		return refused >= 3 && n == 1
	}, 10*time.Second, time.Millisecond, "the ack is replayed while busy")
	select {
	case err := <-done:
		t.Fatalf("the ack gave up while the session lived: %v", err)
	default:
	}

	unregistered := make(chan error, 1)
	go func() { unregistered <- h.b.UnregisterConsumer("manual") }()
	var err error
	select {
	case err = <-done:
	case <-time.After(10 * time.Second):
		w.set(0) // let the stuck ack finish so the failure reports instead of hanging cleanup
		t.Fatal("the close did not end the pursuit")
	}
	require.Error(t, err)
	select {
	case err := <-unregistered:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the close did not finish")
	}
	require.Error(t, s.ctx.Err(), "the close ended the session")
	require.Eventually(t, func() bool { n, _ := h.b.SessionsInPursuit(); return n == 0 }, 10*time.Second, time.Millisecond,
		"the pursuer ends with the session: nothing retries after the close")
}

// The retries never wait when nothing is busy: a session command that is
// answered first time submits once.
func TestSessionCommandNotBusySubmitsOnce(t *testing.T) {
	t.Parallel()
	h, w, a := busyConsumer(t, 1)
	s := h.entry.session
	_, err := s.run(context.Background(), clusterqueue.AckMessage, a[0])
	require.NoError(t, err)
	refused, passed := w.counts(clusterqueue.AckMessage)
	require.Zero(t, refused)
	require.Equal(t, 1, passed)
}

// A round of retries cut short before its first attempt, as a close does,
// still reports the busy refusal the earlier round met, not a bare cancel.
func TestReplayRoundCutShortReportsTheRefusal(t *testing.T) {
	t.Parallel()
	life, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := (&ClusterBroker{}).replayFor(life, busyQueue, nil, false, clusterraft.ErrQuotaPressure)
	require.ErrorIs(t, err, clusterraft.ErrBusy)
	require.ErrorIs(t, err, context.Canceled)
}
