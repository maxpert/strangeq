package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/stagetrace"
	"github.com/maxpert/amqp-go/protocol"
)

type clusterGetKey struct {
	Connection, Queue string
	Channel           uint16
}

type clusterDelivery struct {
	Session  *clusterSession
	Attempt  clusterqueue.AttemptID
	Consumer string
}

type clusterConsumer struct {
	id       string
	protocol *protocol.Consumer
	session  *clusterSession
	credit   atomic.Uint32
	start    sync.Once
	exited   chan struct{} // closed when the dispatcher has returned, or will never start
	// live is the dispatcher's context, set before it starts and used only by
	// it: it ends with the session or at basic.cancel. Nothing else bounds the
	// dispatcher's settlements and claims, since RabbitMQ never gives up on a
	// slow commit.
	live context.Context
}

// A readiness hint never reserves a message. The next replicated claim
// decides whether this queue incarnation still has an eligible delivery.
// ErrEmpty means the leader completed a healthy wait without seeing work.
type clusterQueueWaiter interface {
	WaitQueueReady(context.Context, string, clusterqueue.QueueID) error
}

type clusterSession struct {
	broker      *ClusterBroker
	queue       string
	id          clusterqueue.SessionID
	incarnation clusterqueue.QueueID
	owner       string
	autoAssign  bool
	consumer    bool
	push        *pushSession // non-nil: the machine assigns and the gateway polls for pages
	ctx         context.Context
	cancel      context.CancelFunc
	creditWake  chan struct{}

	mu        sync.Mutex
	seq       uint64 // the newest command applied; issued is the newest sent
	issued    uint64
	window    []*sessionFlight // sent, not yet applied, in sequence order
	projected int32            // what window's commands will add to holds if they settle and claim in full
	failed    error
	holds     atomic.Int32
	refill    []clusterqueue.Delivery // broker.mu protects the mailbox and its contribution to holds
	readyWait context.CancelFunc
	settles   *settleQueue // nil: settlements commit synchronously
	// stageTraces finds a sampled delivery's stage trace by its attempt from
	// the queued ack to the returned credit.
	stageTraces stagetrace.Table
	// attempt bounds the first attempt of a command issued in place until
	// attemptEnd (firstAttemptContextLocked); attemptCancel releases it.
	attempt       context.Context
	attemptCancel context.CancelFunc
	attemptEnd    time.Time
	// stopped is the channel that still holds a cancelled consumer's
	// deliveries, kept of them; its settlements commit synchronously. nil
	// while the consumer runs. broker.mu protects both.
	stopped *protocol.Channel
	kept    int
	// delivered is the newest attempt handed to the client, the release's
	// cursor: flights past it go back unflagged. broker.mu protects it.
	delivered clusterqueue.AttemptID
	flushes   atomic.Uint64 // flushQueuedLocked calls, so tests can see a dispatcher spin

	// broker.mu serializes the dispatcher and settlement reply.
	assignmentCursor clusterqueue.AttemptID
	assignmentPage   bufferedAssignmentPage
	assignmentWait   context.CancelFunc
}

func (b *ClusterBroker) openSession(ctx context.Context, queue string, consumer bool, credit uint32, autoAssign bool) (*clusterSession, error) {
	return b.openSessionWithOptions(ctx, nil, queue, consumer, credit, autoAssign, false, "")
}

// openSessionWithOptions opens a queue session. A non-nil life keeps a busy
// or slow open queued past ctx until life ends (submitReplayTracked).
func (b *ClusterBroker) openSessionWithOptions(ctx, life context.Context, queue string, consumer bool, credit uint32, autoAssign, exclusive bool, connID string) (*clusterSession, error) {
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return nil, err
	}
	owner := hex.EncodeToString(token[:])
	// The machine only accepts the queue's next session ID, so this gateway's
	// own opens of one queue go one at a time instead of racing for it.
	unlock, err := b.opens.lock(ctx, queue)
	if err != nil {
		return nil, err
	}
	defer unlock()
	for {
		info, err := b.describe(ctx, queue)
		if err != nil {
			return nil, clusterQueueError(queue, err)
		}
		sessionOwner := owner
		if info.QueueSpec.Exclusive && connID != "" {
			sessionOwner = connID
		}
		now := time.Now()
		command := clusterqueue.QueueCommand{
			Kind: clusterqueue.OpenQueueSession, Queue: queue, Incarnation: info.Incarnation, Session: info.NextSession, Owner: sessionOwner,
			Prefetch: credit, Consumer: consumer, AutoAssign: autoAssign, Exclusive: exclusive, Deadline: now.Add(clusterLease).UnixNano(),
			NowUnixNS: now.UnixNano(),
		}
		if gateway, ok := b.cluster.(clusterGateway); ok {
			node, boot := gateway.Gateway()
			command.Body = clusterqueue.GatewayBody(clusterqueue.Gateway{Node: node, Boot: boot})
		}
		_, err = b.repeatableQueue(ctx, life, command)
		// Another gateway took the ID first, and may have closed it already.
		// It made progress, so read the next ID and retry until ctx ends.
		if errors.Is(err, clusterqueue.ErrSessionConflict) || errors.Is(err, clusterqueue.ErrSessionOrder) ||
			errors.Is(err, clusterqueue.ErrSessionClosed) {
			continue
		}
		if err != nil {
			if consumer && errors.Is(err, clusterqueue.ErrResourceLocked) {
				return nil, b.consumerLockError(ctx, queue, sessionOwner)
			}
			return nil, clusterQueueError(queue, err)
		}
		lifetime, cancel := context.WithCancel(context.Background())
		return &clusterSession{
			broker: b, queue: queue, id: info.NextSession, incarnation: info.Incarnation,
			owner: sessionOwner, autoAssign: autoAssign, consumer: consumer, ctx: lifetime, cancel: cancel,
		}, nil
	}
}

// consumerLockError tells apart the two locks a consumer session open can hit.
// The machine answers both with ErrResourceLocked: an exclusive queue held by
// another connection is 405, and a conflict with an exclusive consumer is
// RabbitMQ's 403 "in exclusive use". Only an exclusive queue makes a describe
// as the same owner fail.
func (b *ClusterBroker) consumerLockError(ctx context.Context, queue, owner string) error {
	if _, err := b.describeAs(ctx, queue, owner); err != nil {
		return clusterQueueError(queue, err)
	}
	return clusterQueueInExclusiveUse(queue)
}

// queueLocks is a per-queue mutex whose wait honors a context. An entry
// lives only while someone holds or waits for it.
type queueLocks struct {
	mu    sync.Mutex
	locks map[string]*queueLock
}

type queueLock struct {
	token chan struct{}
	refs  int
}

func (k *queueLocks) lock(ctx context.Context, queue string) (func(), error) {
	k.mu.Lock()
	if k.locks == nil {
		k.locks = make(map[string]*queueLock)
	}
	l := k.locks[queue]
	if l == nil {
		l = &queueLock{token: make(chan struct{}, 1)}
		k.locks[queue] = l
	}
	l.refs++
	k.mu.Unlock()
	select {
	case l.token <- struct{}{}:
		return func() {
			<-l.token
			k.drop(queue, l)
		}, nil
	case <-ctx.Done():
		k.drop(queue, l)
		return nil, ctx.Err()
	}
}

func (k *queueLocks) drop(queue string, l *queueLock) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if l.refs--; l.refs == 0 {
		delete(k.locks, queue)
	}
}

func (s *clusterSession) command(kind clusterqueue.QueueCommandKind) clusterqueue.QueueCommand {
	command := clusterqueue.QueueCommand{Kind: kind, Queue: s.queue, Incarnation: s.incarnation, Session: s.id, Owner: s.owner}
	switch kind {
	case clusterqueue.DropMessage:
		now := time.Now().UnixNano()
		command.RejectedAt = now
		command.NowUnixNS = now
	case clusterqueue.ReleaseQueueSession, clusterqueue.ClaimMessage, clusterqueue.ClaimBatch,
		clusterqueue.AckAndClaim, clusterqueue.AckMessage, clusterqueue.RequeueMessage, clusterqueue.ReturnMessage,
		clusterqueue.SettleBatch, clusterqueue.StopConsuming:
		command.NowUnixNS = time.Now().UnixNano()
	}
	return command
}

func (s *clusterSession) run(ctx context.Context, kind clusterqueue.QueueCommandKind, attempt clusterqueue.AttemptID) (clusterqueue.QueueResponse, error) {
	command := s.command(kind)
	command.Attempt = attempt
	return s.runCommand(ctx, command)
}

func (s *clusterSession) runCommand(ctx context.Context, command clusterqueue.QueueCommand) (clusterqueue.QueueResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.runCommandLocked(ctx, command)
}

func (s *clusterSession) runCommandLocked(ctx context.Context, command clusterqueue.QueueCommand) (clusterqueue.QueueResponse, error) {
	if _, err := s.issueLocked(ctx, command, 0, false); err != nil {
		return clusterqueue.QueueResponse{}, err
	}
	_, result, _, err := s.completeHeadLocked(ctx)
	return result, err
}

// applyLocked applies a command's outcome to the session's holds and credit.
func (s *clusterSession) applyLocked(command clusterqueue.QueueCommand, result clusterqueue.QueueResponse) (clusterqueue.QueueResponse, error) {
	s.traceSettles(command, stagetrace.AckApplied)
	defer s.traceSettles(command, stagetrace.CreditReturned)
	err := result.Err()
	switch command.Kind {
	case clusterqueue.AckAndClaim:
		if !validAckClaimResult(command, result, err) {
			s.failed = errors.New("queue ACK and claim outcome has invalid counts")
			s.cancel()
			return clusterqueue.QueueResponse{}, s.failed
		}
		s.broker.mu.Lock()
		s.holds.Add(int32(result.Count) - int32(result.Settled))
		// An earlier command of the window may have left deliveries that the
		// dispatcher has not taken yet.
		if len(s.refill) == 0 {
			s.refill = result.Deliveries
		} else {
			s.refill = append(s.refill, result.Deliveries...)
		}
		s.broker.mu.Unlock()
		if errors.Is(result.ClaimErr(), clusterqueue.ErrIDsExhausted) {
			s.failed = result.ClaimErr()
			s.cancel()
		}
		if result.Count != 0 && s.readyWait != nil {
			s.readyWait()
		}
		if result.Settled != 0 {
			s.wakeCredit()
		}
	case clusterqueue.SettleBatch:
		maxCount := uint64(len(command.Attempts))
		switch {
		case err == nil && result.Count == maxCount:
		case result.Count < maxCount && (errors.Is(err, clusterqueue.ErrUnknownAttempt) ||
			command.Settlement == clusterqueue.DropMessage && errors.Is(err, clusterqueue.ErrIDsExhausted)):
		case err != nil && result.Count == 0:
		default:
			s.failed = errors.New("queue settlement outcome has an invalid count")
			s.cancel()
			return clusterqueue.QueueResponse{}, s.failed
		}
		if result.Count != 0 {
			s.holds.Add(-int32(result.Count))
			s.wakeCredit()
		}
	case clusterqueue.ClaimBatch:
		if err == nil {
			if !result.DeliveryBatch || result.Count == 0 || result.Count > uint64(command.ClaimLimit) ||
				result.Count != uint64(len(result.Deliveries)) {
				s.failed = errors.New("queue claim batch outcome has an invalid count")
				s.cancel()
				return clusterqueue.QueueResponse{}, s.failed
			}
			s.holds.Add(int32(result.Count))
		}
	default:
		if err == nil {
			if command.Kind == clusterqueue.ClaimMessage {
				s.holds.Add(1)
			} else {
				s.holds.Add(-1)
				s.wakeCredit()
			}
		}
	}
	s.seq = command.Sequence
	if result.Count != 0 && (command.Kind == clusterqueue.ClaimBatch || command.Kind == clusterqueue.AckAndClaim) {
		s.broker.depth.observeDrain(s.queue, result.Queue.Ready)
		if !s.consumer {
			s.broker.depth.observeReader(s.queue, s.ctx)
		}
	}
	if err == nil {
		s.bufferAssignmentPage(command.AssignmentAfter, result)
	}
	switch {
	case errors.Is(err, clusterqueue.ErrQueueIncarnation), errors.Is(err, clusterqueue.ErrQueueNotFound),
		errors.Is(err, clusterqueue.ErrSessionClosed), errors.Is(err, clusterqueue.ErrUnknownSession),
		errors.Is(err, clusterqueue.ErrSessionOwner), errors.Is(err, clusterqueue.ErrSequenceGap),
		errors.Is(err, clusterqueue.ErrStaleSequence), errors.Is(err, clusterqueue.ErrSequenceConflict):
		s.failed = err
		s.cancel()
	}
	return result, err
}

func (s *clusterSession) wakeCredit() {
	select {
	case s.creditWake <- struct{}{}:
	default:
	}
}

func (s *clusterSession) renew() {
	timer := time.NewTicker(clusterLease / 3)
	defer timer.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case now := <-timer.C:
			if s.renewOnce(now) {
				return
			}
		}
	}
}

// renewOnce extends the session's lease from now. It reports true when the
// session or its queue is gone: the session then fails with that error and
// is cancelled. A busy refusal is retried for as long as the session lives.
func (s *clusterSession) renewOnce(now time.Time) bool {
	command := s.command(clusterqueue.RenewQueueSession)
	command.Deadline = now.Add(clusterLease).UnixNano()
	ctx, cancel := context.WithTimeout(s.ctx, clusterRPCDeadline)
	_, err := s.broker.repeatableQueue(ctx, s.ctx, command)
	cancel()
	if !sessionGone(err) {
		return false
	}
	// A later command of the session fails with this error, not the
	// cancellation's, so a cancelled consumer's settlement is ignored.
	s.mu.Lock()
	if s.failed == nil {
		s.failed = err
	}
	s.mu.Unlock()
	s.cancel()
	return true
}

// sessionGone reports whether err says the session, or its queue, no longer
// exists on the machine.
func sessionGone(err error) bool {
	return errors.Is(err, clusterqueue.ErrQueueIncarnation) || errors.Is(err, clusterqueue.ErrQueueNotFound) ||
		errors.Is(err, clusterqueue.ErrSessionClosed) || errors.Is(err, clusterqueue.ErrUnknownSession)
}

func (s *clusterSession) release() error {
	ctx, cancel := clusterContext()
	defer cancel()
	return s.releaseContext(ctx)
}

func (s *clusterSession) releaseContext(ctx context.Context) error {
	s.cancel()
	command := s.command(clusterqueue.ReleaseQueueSession)
	s.broker.mu.Lock()
	command.Attempt = s.delivered
	s.broker.mu.Unlock()
	_, err := s.broker.repeatableQueue(ctx, nil, command)
	if errors.Is(err, clusterqueue.ErrQueueIncarnation) || errors.Is(err, clusterqueue.ErrQueueNotFound) ||
		errors.Is(err, clusterqueue.ErrSessionClosed) {
		return nil
	}
	return err
}

func (b *ClusterBroker) retain(s *clusterSession, attempt clusterqueue.AttemptID, consumer string) uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if s.ctx.Err() != nil {
		return 0
	}
	return b.retainLocked(s, attempt, consumer)
}

// settledLocked counts n settled deliveries of session s. It reports true
// when s is a cancelled consumer's session whose channel now holds none of
// its deliveries: s is then no longer the channel's, and the caller releases
// it. The caller holds b.mu.
func (b *ClusterBroker) settledLocked(s *clusterSession, n int) bool {
	if s.stopped == nil || n == 0 {
		return false
	}
	s.kept -= n
	if s.kept > 0 {
		return false
	}
	return b.forgetStoppedLocked(s)
}

// settleGoneLocked handles a cancelled consumer's settlement of n deliveries
// that failed with err. When the queue or session is gone, so are the
// deliveries: RabbitMQ ignores a settlement for a deleted queue, so they are
// counted as ignored, and it reports true with s taken off its channel, for
// the caller to release. The caller holds b.mu.
func (b *ClusterBroker) settleGoneLocked(s *clusterSession, n int, err error) (ignored, release bool) {
	if s.stopped == nil || !sessionGone(err) {
		return false, false
	}
	b.lateSettlesIgnored.Add(uint64(n))
	return true, b.forgetStoppedLocked(s)
}

// forgetStoppedLocked takes s off its channel's stopped sessions. It reports
// false when the channel's teardown already took it, and so releases it.
func (b *ClusterBroker) forgetStoppedLocked(s *clusterSession) bool {
	sessions := b.stopped[s.stopped]
	i := slices.Index(sessions, s)
	if i < 0 {
		return false
	}
	if len(sessions) == 1 {
		delete(b.stopped, s.stopped)
	} else {
		b.stopped[s.stopped] = slices.Delete(sessions, i, i+1)
	}
	return true
}

func (b *ClusterBroker) retainLocked(s *clusterSession, attempt clusterqueue.AttemptID, consumer string) uint64 {
	tag := b.nextTag.Add(1)
	b.deliveries[tag] = clusterDelivery{s, attempt, consumer}
	s.delivered = max(s.delivered, attempt)
	return tag
}

func (b *ClusterBroker) claim(ctx context.Context, s *clusterSession, noAck bool, consumer string) (*protocol.Message, uint64, uint32, error) {
	res, err := s.run(ctx, clusterqueue.ClaimMessage, 0)
	if errors.Is(err, clusterqueue.ErrEmpty) || errors.Is(err, clusterqueue.ErrNoCredit) {
		return nil, 0, clusterCount(res.Queue.Ready), nil
	}
	if err != nil {
		return nil, 0, 0, err
	}
	delivery := res.Result.Delivery
	if isBorrowedEnvelope(delivery.Body) {
		// The body is read before any noAck ack below, because that ack queues
		// the custodian's release.
		var empty bool
		if res, delivery, empty, err = b.resolveClaimed(ctx, s, res); err != nil {
			return nil, 0, 0, err
		} else if empty {
			return nil, 0, clusterCount(res.Queue.Ready), nil
		}
	}
	message, err := decodeStoredClusterMessage(delivery.Body, delivery.Packed)
	if err != nil {
		return nil, 0, 0, err
	}
	message.Redelivered = delivery.Redelivered
	var tag uint64
	if noAck {
		if _, err := s.run(ctx, clusterqueue.AckMessage, delivery.Attempt); err != nil {
			return nil, 0, 0, err
		}
	} else {
		tag = b.retain(s, delivery.Attempt, consumer)
		if tag == 0 {
			return nil, 0, 0, context.Canceled
		}
	}
	message.DeliveryTag = tag
	return message, tag, clusterCount(res.Queue.Ready), nil
}

// getSession returns the get session of key, opening one if needed. A non-nil
// life keeps a busy refusal of the open queued past ctx until life ends.
func (b *ClusterBroker) getSession(ctx, life context.Context, key clusterGetKey) (*clusterSession, error) {
	b.mu.Lock()
	old := b.gets[key]
	if old != nil && old.ctx.Err() == nil {
		b.mu.Unlock()
		return old, nil
	}
	b.mu.Unlock()
	session, err := b.openSessionWithOptions(ctx, life, key.Queue, false, clusterDeliveryCredit, false, false, key.Connection)
	if err != nil {
		return nil, err
	}

	b.mu.Lock()
	old = b.gets[key]
	if old != nil && old.ctx.Err() == nil {
		b.mu.Unlock()
		_ = session.release()
		return old, nil
	}
	if old != nil {
		b.purgeDeliveryLocked(old, nil)
	}
	b.gets[key] = session
	b.mu.Unlock()
	go func() {
		session.renew()
		b.mu.Lock()
		defer b.mu.Unlock()
		// The queue may have been deleted, or the broker may have replaced
		// this lease while renewal was shutting down.
		if b.gets[key] == session {
			delete(b.gets, key)
			if session.holds.Load() != 0 {
				b.purgeDeliveryLocked(session, nil)
			}
		}
	}()
	return session, nil
}

func (b *ClusterBroker) GetMessageForGet(queue string, noAck bool) (*protocol.Message, uint64, uint32, error) {
	return b.GetMessageForGetOwned(queue, noAck, "")
}
func (b *ClusterBroker) GetMessageForGetOwned(queue string, noAck bool, connection string) (*protocol.Message, uint64, uint32, error) {
	return b.getMessageForChannel(queue, noAck, connection, 0, nil)
}

// getMessageForChannel is one basic.get. A non-nil done, the connection's
// teardown channel, keeps a busy refusal of the get's session open queued
// past the get's deadline while the connection is up: RabbitMQ never fails a
// basic.get because of a disk alarm.
func (b *ClusterBroker) getMessageForChannel(queue string, noAck bool, connection string, channel uint16, done <-chan struct{}) (*protocol.Message, uint64, uint32, error) {
	ctx, cancel := clusterContext()
	defer func() { cancel() }()
	var life context.Context
	if done != nil {
		life = connLife{done: done}
	}
	key := clusterGetKey{Connection: connection, Queue: queue, Channel: channel}
	// An open that waited out a busy leader past the get's deadline leaves
	// the claim a deadline of its own.
	open := func() (*clusterSession, error) {
		session, err := b.getSession(ctx, life, key)
		if err == nil && ctx.Err() != nil {
			cancel()
			ctx, cancel = clusterContext()
		}
		return session, err
	}
	session, err := open()
	if err != nil {
		return nil, 0, 0, err
	}
	message, tag, ready, err := b.claim(ctx, session, noAck, "")
	if errors.Is(err, clusterqueue.ErrQueueIncarnation) {
		// The failed claim made no change, and run canceled the old session.
		// Reopen once against the current queue to handle delete/redeclare.
		session, err = open()
		if err != nil {
			return nil, 0, 0, err
		}
		message, tag, ready, err = b.claim(ctx, session, noAck, "")
	}
	return message, tag, ready, clusterQueueError(queue, err)
}

func (b *ClusterBroker) RequeueGetDeliveries(connection string) {
	b.requeueGets(connection, 0)
}

func (b *ClusterBroker) requeueGetChannelDeliveries(connection string, channel uint16) {
	b.requeueGets(connection, channel)
}

func (b *ClusterBroker) requeueGets(connection string, channel uint16) {
	b.mu.Lock()
	var sessions []*clusterSession
	for key, session := range b.gets {
		if key.Connection == connection && (channel == 0 || key.Channel == channel) {
			session.cancel()
			delete(b.gets, key)
			b.purgeDeliveryLocked(session, nil)
			sessions = append(sessions, session)
		}
	}
	b.mu.Unlock()
	ctx, cancel := clusterContext()
	defer cancel()
	for _, session := range sessions {
		_ = session.releaseContext(ctx)
	}
}

// purgeDeliveryLocked drops a session's deliveries. Those of a consumer are
// remembered as ended under channel, the consumer's channel, unless channel
// is nil: the channel is gone and nothing can settle them.
func (b *ClusterBroker) purgeDeliveryLocked(session *clusterSession, channel *protocol.Channel) {
	clusterqueue.ReleaseDeliveryBodies(session.assignmentPage.deliveries)
	session.assignmentPage = bufferedAssignmentPage{}
	for tag, delivery := range b.deliveries {
		if delivery.Session == session {
			delete(b.deliveries, tag)
			if delivery.Consumer != "" && channel != nil {
				// The client may still acknowledge this delivery. That late
				// settlement is ignored, not an error.
				b.rememberEndedLocked(tag, delivery.Consumer, channel)
			}
		}
	}
}

// dropLateSettlesLocked counts and discards the acks queued after the drain
// that ran before the session was cancelled. The release requeues their
// messages.
func (b *ClusterBroker) dropLateSettlesLocked(session *clusterSession) {
	b.queuedSettlesDropped.Add(uint64(session.settles.discard()))
}

func (b *ClusterBroker) rememberEndedLocked(tag uint64, consumer string, channel *protocol.Channel) {
	if b.ended == nil {
		b.ended = make(map[uint64]endedDelivery)
		b.endedByChannel = make(map[*protocol.Channel]map[uint64]struct{})
	}
	b.ended[tag] = endedDelivery{consumer: consumer, channel: channel}
	tags := b.endedByChannel[channel]
	if tags == nil {
		tags = make(map[uint64]struct{})
		b.endedByChannel[channel] = tags
	}
	tags[tag] = struct{}{}
}

func (b *ClusterBroker) forgetEndedLocked(tag uint64) {
	record, ok := b.ended[tag]
	if !ok {
		return
	}
	delete(b.ended, tag)
	if tags := b.endedByChannel[record.channel]; tags != nil {
		delete(tags, tag)
		if len(tags) == 0 {
			delete(b.endedByChannel, record.channel)
		}
	}
}

func (b *ClusterBroker) GetConsumerForDelivery(tag uint64) (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	entry, ok := b.deliveries[tag]
	return entry.Consumer, ok
}

func (b *ClusterBroker) settle(consumer string, tag uint64, multiple bool, kind clusterqueue.QueueCommandKind) error {
	b.mu.Lock()
	var tags []uint64
	if multiple {
		for candidate, delivery := range b.deliveries {
			if delivery.Consumer == consumer && (tag == 0 || candidate <= tag) {
				tags = append(tags, candidate)
			}
		}
	} else if entry, ok := b.deliveries[tag]; ok && entry.Consumer == consumer {
		tags = append(tags, tag)
	} else if b.ignoreEndedLocked(tag) {
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()
	if len(tags) == 0 {
		return clusterqueue.ErrUnknownAttempt
	}
	slices.Sort(tags)
	for _, tag := range tags {
		if err := b.settleAttempt(consumer, tag, kind); err != nil {
			return err
		}
	}
	return nil
}

// settleAttempt commits one settlement read outside the frame path (tx.commit,
// management). It waits as long as the delivery's session lives: RabbitMQ never
// fails a settlement because its commit is slow, and the session ends with its
// channel, its connection or the broker.
func (b *ClusterBroker) settleAttempt(consumer string, tag uint64, kind clusterqueue.QueueCommandKind) error {
	b.mu.Lock()
	entry, ok := b.deliveries[tag]
	b.mu.Unlock()
	if !ok || entry.Consumer != consumer {
		return clusterqueue.ErrUnknownAttempt
	}
	_, err := entry.Session.runAfterQueued(entry.Session.ctx, kind, entry.Attempt)
	b.mu.Lock()
	ignored, release := b.settleGoneLocked(entry.Session, 1, err)
	if err != nil && !ignored {
		b.mu.Unlock()
		return err
	}
	delete(b.deliveries, tag)
	if !ignored {
		release = b.settledLocked(entry.Session, 1)
	}
	b.mu.Unlock()
	if release {
		ctx, cancel := clusterContext()
		defer cancel()
		return entry.Session.releaseContext(ctx)
	}
	return nil
}

func (b *ClusterBroker) settleWireTags(channel *protocol.Channel, upto uint64, kind settleKind, requeue bool) (int, error) {
	command := clusterqueue.AckMessage
	if kind == settleNack {
		command = clusterqueue.DropMessage
		if requeue {
			command = clusterqueue.RequeueMessage
		}
	}

	tags, refs := channel.TakeWireTagEntriesUpTo(upto)
	ctx := connContext(channel.Connection)
	settled := 0
	for i := 0; i < len(refs); {
		if b.ignoreEnded(refs[i].MsgID) {
			i++
			continue
		}
		count, err := b.settleWireRun(ctx, command, refs[i:])
		i += count
		settled += count
		if err != nil {
			for j := i; j < len(refs); j++ {
				unsettled := refs[j]
				channel.TrackDelivery(tags[j], unsettled.MsgID, unsettled.ConsumerID, unsettled.IsGet)
			}
			return settled, fmt.Errorf("cluster cumulative settlement at delivery tag %d: %w", tags[i], err)
		}
	}
	return settled, nil
}

// ignoreEnded reports whether broker tag tag is a delivery of a consumer that
// has ended: its session requeued it when it failed or its queue went. The settlement is then
// ignored and counted, and the record dropped.
func (b *ClusterBroker) ignoreEnded(tag uint64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ignoreEndedLocked(tag)
}

func (b *ClusterBroker) ignoreEndedLocked(tag uint64) bool {
	if _, ok := b.ended[tag]; !ok {
		return false
	}
	b.forgetEndedLocked(tag)
	b.lateSettlesIgnored.Add(1)
	return true
}

// A run contains only consecutive tags in one session. Splitting at a
// session change preserves the channel-wide successful prefix on failure.
func (b *ClusterBroker) settleWireRun(ctx context.Context, kind clusterqueue.QueueCommandKind, refs []protocol.WireDeliveryRef) (int, error) {
	var attempts [clusterqueue.MaxSettlementBatch]clusterqueue.AttemptID
	count := 0
	b.mu.Lock()
	first, ok := b.deliveries[refs[0].MsgID]
	b.mu.Unlock()
	if !ok || first.Consumer != refs[0].ConsumerID {
		return 0, clusterqueue.ErrUnknownAttempt
	}
	session := first.Session
	session.mu.Lock()
	defer session.mu.Unlock()
	if _, err := session.flushQueuedLocked(ctx); err != nil {
		return 0, err
	}
	b.mu.Lock()
	for _, ref := range refs[:min(len(refs), len(attempts))] {
		delivery, ok := b.deliveries[ref.MsgID]
		if !ok || delivery.Consumer != ref.ConsumerID || delivery.Session != first.Session {
			break
		}
		attempts[count] = delivery.Attempt
		count++
	}
	if count == 0 {
		b.mu.Unlock()
		return 0, clusterqueue.ErrUnknownAttempt
	}
	command := session.command(kind)
	if count == 1 {
		command.Attempt = attempts[0]
	} else {
		command.Kind = clusterqueue.SettleBatch
		command.Settlement = kind
		command.Attempts = attempts[:count]
	}
	if kind == clusterqueue.AckMessage && !refs[0].IsGet {
		if limit := b.ackClaimLimitLocked(first, count); limit != 0 {
			command = session.command(clusterqueue.AckAndClaim)
			command.Attempts = attempts[:count]
			command.ClaimLimit = limit
			command.ClaimBytes = clusterqueue.MaxClaimBatchBytes
		}
	}
	b.mu.Unlock()

	result, err := session.runCommandLocked(ctx, command)
	settled := 0
	switch command.Kind {
	case clusterqueue.AckAndClaim:
		settled = int(result.Settled)
	case clusterqueue.SettleBatch:
		settled = int(result.Count)
	default:
		if err == nil {
			settled = 1
		}
	}
	b.mu.Lock()
	ignored, release := false, false
	if settled == 0 {
		if ignored, release = b.settleGoneLocked(session, count, err); ignored {
			settled, err = count, nil
		}
	}
	for _, ref := range refs[:settled] {
		delete(b.deliveries, ref.MsgID)
	}
	if !ignored {
		release = b.settledLocked(session, settled)
	}
	b.mu.Unlock()
	if release {
		if releaseErr := session.releaseContext(ctx); err == nil {
			err = releaseErr
		}
	}
	return settled, err
}

func (b *ClusterBroker) AcknowledgeMessage(c string, t uint64, m bool) error {
	return b.settle(c, t, m, clusterqueue.AckMessage)
}
func (b *ClusterBroker) RejectMessage(c string, t uint64, requeue bool) error {
	return b.NacknowledgeMessage(c, t, false, requeue)
}
func (b *ClusterBroker) NacknowledgeMessage(c string, t uint64, m, requeue bool) error {
	kind := clusterqueue.DropMessage
	if requeue {
		kind = clusterqueue.RequeueMessage
	}
	return b.settle(c, t, m, kind)
}
func (b *ClusterBroker) AcknowledgeGetDelivery(t uint64) error {
	return b.AcknowledgeMessage("", t, false)
}
func (b *ClusterBroker) RejectGetDelivery(t uint64, requeue bool) error {
	return b.NacknowledgeMessage("", t, false, requeue)
}
func (b *ClusterBroker) NackGetDelivery(t uint64, requeue bool) error {
	return b.NacknowledgeMessage("", t, false, requeue)
}

func (b *ClusterBroker) RegisterConsumer(queue, id string, consumer *protocol.Consumer) error {
	if err := b.registerConsumer(queue, id, consumer); err != nil {
		return err
	}
	b.startConsumer(id)
	return nil
}

func (b *ClusterBroker) registerConsumer(queue, id string, consumer *protocol.Consumer) error {
	ctx, cancel := clusterContext()
	defer cancel()
	var connID string
	// The open waits out busy refusals and slow commits while the connection is up.
	var life context.Context
	if consumer != nil && consumer.Channel != nil && consumer.Channel.Connection != nil {
		connID = consumer.Channel.Connection.ID
		if done := consumer.Channel.Connection.Done; done != nil {
			life = connLife{done: done}
		}
	}
	credit := clusterCredit(consumer.PrefetchCount)
	reservation := uint32(clusterDeliveryCredit)
	runtime, supportsAssignments := b.cluster.(clusterAssignmentRuntime)
	autoAssign := !consumer.NoAck && supportsAssignments && runtime.SupportsAssignments()
	pushRuntime, supportsPush := b.cluster.(clusterPushRuntime)
	push := !consumer.NoAck && supportsPush && pushRuntime.SupportsPushAssignments()
	if push {
		autoAssign = true
	}
	if autoAssign {
		reservation = credit
	}
	session, err := b.openSessionWithOptions(ctx, life, queue, true, reservation, autoAssign, consumer.Exclusive, connID)
	if push && pushRefused(err) {
		// A certain refusal changed nothing, so the shard can still serve claims.
		push, autoAssign, reservation = false, false, clusterDeliveryCredit
		session, err = b.openSessionWithOptions(ctx, life, queue, true, reservation, false, consumer.Exclusive, connID)
	}
	if err != nil {
		return err
	}
	if !consumer.NoAck {
		session.creditWake = make(chan struct{}, 1)
	}
	if !consumer.NoAck && (!autoAssign || push) {
		session.settles = &settleQueue{}
	}
	if push {
		session.push = newPushSession(b.commitsLocally())
	}
	entry := &clusterConsumer{id: id, protocol: consumer, session: session, exited: make(chan struct{})}
	entry.credit.Store(credit)
	b.mu.Lock()
	if b.consumers[id] != nil {
		b.mu.Unlock()
		_ = session.release()
		return errors.New("consumer identity already registered")
	}
	b.consumers[id] = entry
	b.mu.Unlock()
	go session.renew()
	return nil
}

func (b *ClusterBroker) startConsumer(id string) {
	b.mu.Lock()
	entry := b.consumers[id]
	b.mu.Unlock()
	if entry != nil {
		entry.start.Do(func() { go b.consume(id, entry) })
	}
}

func clusterCredit(prefetch uint16) uint32 {
	if prefetch == 0 {
		return clusterDeliveryCredit
	}
	return min(uint32(prefetch), clusterDeliveryCredit)
}

func (b *ClusterBroker) consume(id string, entry *clusterConsumer) {
	live, stop := context.WithCancel(entry.session.ctx)
	go func() {
		select {
		case <-entry.protocol.Cancel:
			stop()
		case <-live.Done():
		}
	}()
	entry.live = live
	defer func() {
		stop()
		close(entry.exited)
		select {
		case <-entry.protocol.Cancel:
			// The AMQP cancel handler owns the release before cancel-ok.
		default:
			b.consumerExited(id, entry)
		}
	}()
	if !entry.protocol.NoAck {
		b.consumeManualBatch(id, entry)
		return
	}
	b.consumeNoAckBatch(id, entry)
}

func (b *ClusterBroker) consumeManualBatch(id string, entry *clusterConsumer) {
	s := entry.session
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()

	var pending []clusterqueue.Delivery
	var message *protocol.Message
	defer func() {
		if message != nil {
			message.ReleaseBody()
		}
		clusterqueue.ReleaseDeliveryBodies(pending)
	}()
	var cursor clusterqueue.AttemptID
	if s.push != nil && !s.push.inline {
		// The poller stops with the dispatcher: a cancelled consumer's session
		// lives on to settle, but nothing more is handed to it.
		ctx, stop := context.WithCancel(s.ctx)
		polled := make(chan struct{})
		go func() {
			defer close(polled)
			b.runPushPoller(ctx, s, b.cluster.(clusterPushRuntime))
		}()
		defer func() {
			stop()
			<-polled
		}()
	}
	for s.ctx.Err() == nil {
		if len(pending) == 0 {
			select {
			case <-entry.protocol.Cancel:
				return // claim nothing more for a cancelled consumer
			default:
			}
			result, next, err := entry.nextManualPage(entry.live, cursor)
			if errors.Is(err, clusterqueue.ErrNoCredit) {
				if s.settles.pending() {
					continue
				}
				if !entry.waitForBatchDispatch(timer, 0) {
					return
				}
				continue
			}
			if err != nil && !errors.Is(err, clusterqueue.ErrEmpty) {
				if !s.autoAssign || assignmentEnded(err) || !entry.waitForBatchDispatch(timer, 5*time.Millisecond) {
					return
				}
				continue
			}
			pending, cursor = result, next
			if len(pending) == 0 {
				if !entry.waitForManualPage(timer, cursor, err) {
					return
				}
				continue
			}
		}

		// A borrowed body is read only when its delivery is next, so a page
		// never holds more than one read's worth of resolved bodies.
		for len(pending) != 0 && isBorrowedEnvelope(pending[0].Body) {
			if !b.resolveManualHead(entry, &pending) {
				return
			}
		}
		if len(pending) == 0 {
			continue
		}
		claimed := pending[0]
		if message == nil {
			var err error
			message, err = decodeStoredClusterMessage(claimed.Body, claimed.Packed)
			if err != nil {
				return
			}
			message.Redelivered = claimed.Redelivered
			if claimed.BodyLease != nil {
				// This decoder created a fresh egress-only message. Move the
				// sole lease owner out of the pending item before publication.
				message.SetBodyRelease(claimed.BodyLease.Release)
				pending[0].BodyLease, claimed.BodyLease = nil, nil
			}
		}
		// Drop the envelope aliases before publication. A fast writer may
		// finish and release the loan as soon as the channel handoff succeeds.
		// While credit is unavailable, the decoded message and lease suffice
		// for retry; the envelope is never decoded twice.
		pending[0].Body = nil
		claimed.Body = nil
		issued, delay := b.offerBatchDelivery(id, entry, claimed.Attempt, message, len(pending))
		if !issued {
			// Queued acknowledgements are what open credit. Commit them
			// before waiting, and retry at once only if that freed anything.
			// A pumped push session has its settle pump do that.
			if s.ctx.Err() == nil && !s.pumped() {
				committed, err := entry.flushQueuedSettles(entry.live)
				if err != nil {
					return
				}
				if committed != 0 {
					continue
				}
			}
			if !entry.waitForBatchDispatch(timer, delay) {
				return
			}
			continue
		}
		pending[0] = clusterqueue.Delivery{}
		pending = pending[1:]
		message = nil
	}
}

func (entry *clusterConsumer) waitForQueueReady(timer *time.Timer, claimErr error) bool {
	session := entry.session
	// Queued settlements never wait behind an idle queue: the next claim
	// commits them.
	if session.settles.pending() {
		return session.ctx.Err() == nil
	}
	waiter, ok := session.broker.cluster.(clusterQueueWaiter)
	if !ok || !errors.Is(claimErr, clusterqueue.ErrEmpty) {
		return entry.waitForBatchDispatch(timer, 100*time.Millisecond)
	}
	for session.ctx.Err() == nil {
		// Register the child wait under the sequence lock so an installed
		// refill either prevents the wait or cancels that exact request.
		session.mu.Lock()
		if session.hasRefill() {
			session.mu.Unlock()
			return session.ctx.Err() == nil
		}
		select {
		case <-entry.protocol.Cancel:
			// awaitDispatcherExit cancels only a wait registered before it.
			session.mu.Unlock()
			return false
		default:
		}
		ctx, cancel := context.WithCancel(session.ctx)
		session.readyWait = cancel
		session.mu.Unlock()
		// A settlement queued from here on cancels the wait; one queued
		// before it keeps the wait from starting.
		if !session.settles.park(cancel) {
			cancel()
			session.mu.Lock()
			session.readyWait = nil
			session.mu.Unlock()
			return session.ctx.Err() == nil
		}
		err := waiter.WaitQueueReady(ctx, session.queue, session.incarnation)
		cancel()
		session.settles.unpark()
		session.mu.Lock()
		session.readyWait = nil
		refilled := session.hasRefill()
		session.mu.Unlock()
		if refilled || session.settles.pending() {
			return session.ctx.Err() == nil
		}
		if err == nil || errors.Is(err, clusterqueue.ErrQueueNotFound) || errors.Is(err, clusterqueue.ErrQueueIncarnation) {
			return session.ctx.Err() == nil
		}
		if !errors.Is(err, clusterqueue.ErrEmpty) {
			// A busy, unreachable or older peer may be unable to wait even
			// though the queue can accept authoritative claims.
			return entry.waitForBatchDispatch(timer, 100*time.Millisecond)
		}
		// A healthy idle wait releases its admission slot periodically.
		if !entry.waitForBatchDispatch(timer, 5*time.Millisecond) {
			return false
		}
	}
	return false
}

func (entry *clusterConsumer) waitForBatchDispatch(timer *time.Timer, delay time.Duration) bool {
	var retry <-chan time.Time
	if delay > 0 {
		timer.Reset(delay)
		defer timer.Stop()
		retry = timer.C
	}
	select {
	case <-entry.session.ctx.Done():
		return false
	case <-entry.protocol.Cancel:
		return false
	case <-entry.session.creditWake:
		return true
	case <-retry:
		return true
	}
}

func (b *ClusterBroker) offerBatchDelivery(id string, entry *clusterConsumer, attempt clusterqueue.AttemptID, message *protocol.Message, pending int) (bool, time.Duration) {
	s := entry.session
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.consumers[id] != entry || s.ctx.Err() != nil {
		return false, 0
	}
	select {
	case <-entry.protocol.Cancel:
		return false, 0
	default:
	}
	// A push session's machine frees credit when it applies a settle, before
	// the reply lowers holds here, so an assigned page can arrive while the
	// sent deliveries already fill the credit. It waits for the reply.
	sent := s.holds.Load() - int32(pending) - int32(len(s.refill))
	if sent >= int32(entry.credit.Load()) {
		return false, 0
	}
	messages := entry.protocol.Messages
	if cap(messages) != 0 && len(messages) == cap(messages) {
		return false, time.Millisecond
	}
	delivered := s.delivered
	tag := b.retainLocked(s, attempt, id)
	message.DeliveryTag = tag
	delivery := &protocol.Delivery{Message: message, DeliveryTag: tag, ConsumerID: id,
		Exchange: message.Exchange, RoutingKey: message.RoutingKey, Redelivered: message.Redelivered}
	sampled := stagetrace.SampledID(tag)
	if sampled {
		// Filed before the writer can see the delivery and stamp it.
		trace := stagetrace.New(stagetrace.Consume)
		trace.Mark(stagetrace.Offered)
		b.stageTraces.Put(tag, trace)
	}
	select {
	case messages <- delivery:
		return true, 0
	default:
		if sampled {
			b.stageTraces.Take(tag) // never offered: dropped unrecorded, as unsampled
		}
		delete(b.deliveries, tag)
		s.delivered = delivered
		return false, time.Millisecond
	}
}

func (b *ClusterBroker) consumerExited(id string, entry *clusterConsumer) {
	b.mu.Lock()
	current := b.consumers[id] == entry
	b.mu.Unlock()
	if !current {
		return
	}
	// A failed session discards and counts its queue; otherwise queued
	// acknowledgements commit before the release requeues the rest.
	ctx, cancel := b.teardownContext()
	entry.session.drainSettles(ctx)
	cancel()

	b.mu.Lock()
	if b.consumers[id] != entry {
		b.mu.Unlock()
		return
	}
	entry.session.cancel()
	delete(b.consumers, id)
	// Auto-ack deliveries are already settled. The forwarder can still
	// send buffered deliveries until the server cancels the consumer.
	if !entry.protocol.NoAck {
		drainConsumerBodyLeases(entry.protocol.Messages)
	}
	b.purgeDeliveryLocked(entry.session, entry.protocol.Channel)
	b.dropLateSettlesLocked(entry.session)
	b.mu.Unlock()

	_ = entry.session.release()
	if b.cancelConsumers != nil {
		b.cancelConsumers([]string{id})
	}
}

// awaitDispatcherExit returns once the consumer's dispatcher can hand over no
// more deliveries. The caller closed protocol.Cancel first; an idle wait for
// the queue is cut short, and every other wait watches Cancel. A settlement
// from outside the frame path may hold the session's lock while it pursues its
// outcome: past the teardown deadline the session ends, which lets go of it.
func (b *ClusterBroker) awaitDispatcherExit(id string) {
	b.mu.Lock()
	entry := b.consumers[id]
	b.mu.Unlock()
	if entry == nil {
		return
	}
	entry.start.Do(func() { close(entry.exited) })
	ctx, cancel := b.teardownContext()
	defer cancel()
	defer context.AfterFunc(ctx, entry.session.cancel)()
	entry.session.mu.Lock()
	if entry.session.readyWait != nil {
		entry.session.readyWait()
	}
	entry.session.mu.Unlock()
	b.mu.Lock()
	if entry.session.assignmentWait != nil {
		entry.session.assignmentWait()
	}
	b.mu.Unlock()
	<-entry.exited
}

// StopConsumer ends a manual-ack consumer the way RabbitMQ's basic.cancel
// does: the queue stops delivering to it, and the deliveries its channel holds
// stay unacked on that channel, where they still settle (rabbit_channel.erl
// handle_method basic.cancel leaves the channel's unacked map alone). The
// channel's close, or its connection's, requeues what is left. The caller
// closed protocol.Cancel and waited for the dispatcher to exit.
func (b *ClusterBroker) StopConsumer(id string) error {
	b.mu.Lock()
	entry := b.consumers[id]
	b.mu.Unlock()
	if entry == nil {
		return nil
	}
	s := entry.session
	ctx, cancel := b.teardownContext()
	defer cancel()
	// Queued acknowledgements commit before the stop, which returns every
	// flight the channel does not hold. Past the deadline the session ends, and
	// the stop degrades to a close: the deliveries it kept are requeued.
	s.drainSettles(ctx)
	defer context.AfterFunc(ctx, s.cancel)()
	s.mu.Lock()
	err := s.drainWindowLocked(ctx)
	b.mu.Lock()
	if b.consumers[id] != entry {
		b.mu.Unlock()
		s.mu.Unlock()
		return nil
	}
	delete(b.consumers, id)
	var kept []clusterqueue.AttemptID
	for _, delivery := range b.deliveries {
		if delivery.Session == s {
			kept = append(kept, delivery.Attempt)
		}
	}
	// Claimed or assigned deliveries the channel never received go back to
	// the queue with the stop.
	clusterqueue.ReleaseDeliveryBodies(s.refill)
	s.refill = nil
	clusterqueue.ReleaseDeliveryBodies(s.assignmentPage.deliveries)
	s.assignmentPage = bufferedAssignmentPage{}
	channel := entry.protocol.Channel
	s.stopped, s.kept = channel, len(kept)
	// The channel's settlement session for this queue, if an earlier cancel
	// left one, takes the kept deliveries, so the channel holds one session
	// per queue however often it consumes and cancels.
	var target *clusterSession
	if len(kept) != 0 {
		target = b.stoppedSessionLocked(channel, s)
	}
	b.mu.Unlock()
	if err == nil {
		slices.Sort(kept)
		command := s.command(clusterqueue.StopConsuming)
		if target != nil {
			command.Body = clusterqueue.StopConsumingBody(target.id, target.owner, kept)
		} else {
			command.Body = clusterqueue.StopConsumingBody(0, "", kept)
		}
		_, err = s.runCommandLocked(ctx, command)
	}
	s.mu.Unlock()
	b.mu.Lock()
	if err != nil {
		// The session failed, the queue is gone, or the target expired: end
		// it as a close would.
		s.cancel()
		b.purgeDeliveryLocked(s, channel)
		b.dropLateSettlesLocked(s)
		b.mu.Unlock()
		drainConsumerBodyLeases(entry.protocol.Messages)
		return s.releaseContext(ctx)
	}
	// The stop returned every flight but the kept ones (applyLocked's
	// generic arm took one off holds; this is the exact count).
	s.holds.Store(int32(s.kept))
	if target != nil {
		for tag, delivery := range b.deliveries {
			if delivery.Session == s {
				delivery.Session = target
				b.deliveries[tag] = delivery
			}
		}
		target.kept += s.kept
		target.delivered = max(target.delivered, s.delivered)
		target.holds.Add(int32(s.kept))
		s.kept = 0
		s.holds.Store(0)
	}
	if s.kept <= 0 {
		// The channel holds nothing of this consumer (any more), or its
		// settlement session took it.
		b.mu.Unlock()
		return s.releaseContext(ctx)
	}
	if b.stopped == nil {
		b.stopped = make(map[*protocol.Channel][]*clusterSession)
	}
	b.stopped[channel] = append(b.stopped[channel], s)
	b.mu.Unlock()
	return nil
}

// stoppedSessionLocked returns channel's live settlement session for s's
// queue incarnation, or nil. The caller holds b.mu.
func (b *ClusterBroker) stoppedSessionLocked(channel *protocol.Channel, s *clusterSession) *clusterSession {
	for _, t := range b.stopped[channel] {
		if t.queue == s.queue && t.incarnation == s.incarnation && t.ctx.Err() == nil {
			return t
		}
	}
	return nil
}

// releaseChannelSessions is a channel's teardown: the sessions of its
// cancelled consumers requeue what the channel still held, and the
// late-settlement records of its ended consumers go.
func (b *ClusterBroker) releaseChannelSessions(channel *protocol.Channel) {
	b.mu.Lock()
	sessions := b.stopped[channel]
	delete(b.stopped, channel)
	for _, s := range sessions {
		s.cancel()
		b.purgeDeliveryLocked(s, nil)
	}
	for tag := range b.endedByChannel[channel] {
		delete(b.ended, tag)
	}
	delete(b.endedByChannel, channel)
	b.mu.Unlock()
	if len(sessions) == 0 {
		return
	}
	ctx, cancel := clusterContext()
	defer cancel()
	for _, s := range sessions {
		_ = s.releaseContext(ctx)
	}
}

func (b *ClusterBroker) UnregisterConsumer(id string) error {
	return b.unregisterConsumers([]string{id})
}

func (b *ClusterBroker) unregisterConsumers(ids []string) error {
	// Acknowledgements queued before this close, cancel or teardown commit
	// first, so the release below never requeues an acked message.
	b.mu.Lock()
	var queued []*clusterSession
	for _, id := range ids {
		if entry := b.consumers[id]; entry != nil && entry.session.settles != nil {
			queued = append(queued, entry.session)
		}
	}
	b.mu.Unlock()
	// One deadline for the whole teardown, not one per session.
	drain, cancelDrain := b.teardownContext()
	for _, s := range queued {
		s.drainSettles(drain)
	}
	cancelDrain()

	b.mu.Lock()
	var sessions []*clusterSession
	for _, id := range ids {
		if entry := b.consumers[id]; entry != nil {
			entry.session.cancel()
			delete(b.consumers, id)
			if !entry.protocol.NoAck {
				drainConsumerBodyLeases(entry.protocol.Messages)
			}
			b.purgeDeliveryLocked(entry.session, entry.protocol.Channel)
			b.dropLateSettlesLocked(entry.session)
			sessions = append(sessions, entry.session)
		}
	}
	b.mu.Unlock()
	ctx, cancel := clusterContext()
	defer cancel()
	var releaseErr error
	for _, s := range sessions {
		releaseErr = errors.Join(releaseErr, s.releaseContext(ctx))
	}
	return releaseErr
}

func (b *ClusterBroker) RequeueAllForConsumer(id string) error {
	err := b.settle(id, 0, true, clusterqueue.RequeueMessage)
	if errors.Is(err, clusterqueue.ErrUnknownAttempt) {
		return nil
	}
	return err
}

func (b *ClusterBroker) GetConsumers() map[string]*protocol.Consumer {
	b.mu.Lock()
	defer b.mu.Unlock()
	result := make(map[string]*protocol.Consumer, len(b.consumers))
	for id, entry := range b.consumers {
		result[id] = entry.protocol
	}
	return result
}

// traceQueued moves a sampled delivery's trace, found by its delivery tag,
// to the session as its ack is queued: from here on only the attempt names it.
func (s *clusterSession) traceQueued(attempt clusterqueue.AttemptID, t *stagetrace.Trace, readAt int64) {
	if t == nil {
		return
	}
	t.MarkAt(stagetrace.AckRead, readAt)
	t.Mark(stagetrace.AckQueued)
	s.stageTraces.Put(uint64(attempt), t)
}

// traceSettles stamps the sampled deliveries a settle command acks. The
// credit is the last stage: the trace is finished there.
//
//nolint:gocritic // settlement path: command by value as applyLocked holds it, and its deferred call keeps that copy.
func (s *clusterSession) traceSettles(command clusterqueue.QueueCommand, stage stagetrace.Stage) {
	if !s.stageTraces.Holding() {
		return
	}
	attempts := command.Attempts
	switch command.Kind {
	case clusterqueue.AckMessage:
		attempts = []clusterqueue.AttemptID{command.Attempt}
	case clusterqueue.AckAndClaim:
	case clusterqueue.SettleBatch:
		if command.Settlement != clusterqueue.AckMessage {
			return
		}
	default:
		return
	}
	for _, attempt := range attempts {
		if stage == stagetrace.CreditReturned {
			s.stageTraces.Finish(uint64(attempt), stage)
		} else {
			s.stageTraces.Mark(uint64(attempt), stage)
		}
	}
}
