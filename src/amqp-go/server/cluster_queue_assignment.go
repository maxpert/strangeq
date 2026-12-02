package server

import (
	"context"
	"errors"
	"sync"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
)

var errClusterQueueAssignmentsUnavailable = errors.New("cluster queue assignments are unavailable")

// ClusterQueueAssignment owns one registered queue session whose flights are
// assigned by the replicated queue. Read and Close are serialized by the
// caller; WaitReady may run concurrently with either one.
type ClusterQueueAssignment struct {
	broker  *ClusterBroker
	runtime clusterAssignmentRuntime
	session *clusterSession

	closeMu  sync.Mutex
	closed   bool
	released bool
}

// SupportsQueueAssignments reports whether this broker's cluster runtime is
// running the registered-assignment storage mode.
func (b *ClusterBroker) SupportsQueueAssignments() bool {
	runtime, ok := b.cluster.(clusterAssignmentRuntime)
	return ok && runtime.SupportsAssignments()
}

// SettlesLikeClassicQueue reports a lone process-durability node, where
// queues follow RabbitMQ classic semantics: a consumer's credit returns when
// its acknowledgement arrives, and the settlement commits behind it.
// Clustered and quorum queues keep credit until the settlement commits.
func (b *ClusterBroker) SettlesLikeClassicQueue() bool { return b.commitsLocally() }

// OpenQueueAssignment opens a dedicated registered consumer session. The
// session is not shared with basic.get or an AMQP consumer.
func (b *ClusterBroker) OpenQueueAssignment(ctx context.Context, queue string, credit uint32) (*ClusterQueueAssignment, error) {
	runtime, ok := b.cluster.(clusterAssignmentRuntime)
	if !ok || !runtime.SupportsAssignments() {
		return nil, errClusterQueueAssignmentsUnavailable
	}
	session, err := b.openSession(ctx, queue, true, credit, true)
	if err != nil {
		return nil, err
	}
	assignment := &ClusterQueueAssignment{broker: b, runtime: runtime, session: session}
	go session.renew()
	return assignment, nil
}

// Read materializes the next bounded page of flights and publishes ordinary
// broker delivery tags. Those tags are settled through the existing get ACK
// and requeue methods.
func (a *ClusterQueueAssignment) Read(ctx context.Context, maxCount, maxBytes int) ([]ClaimedGetMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := a.session.ctx.Err(); err != nil {
		return nil, err
	}
	if maxCount <= 0 || maxBytes <= 0 {
		return nil, nil
	}

	a.broker.mu.Lock()
	after := a.session.assignmentCursor
	page := a.session.takeBufferedAssignmentPageBounded(maxCount, maxBytes)
	if len(page.deliveries) != 0 {
		a.session.assignmentCursor = page.through
	}
	a.broker.mu.Unlock()
	if len(page.deliveries) != 0 {
		return a.materialize(ctx, page.deliveries)
	}

	request := a.session.assignmentRequest(after)
	request.Limit = uint32(min(maxCount, clusterqueue.MaxClaimBatchMessages))
	request.Bytes = uint32(min(maxBytes, clusterqueue.MaxClaimBatchBytes))
	readCtx, cancel := a.sessionContext(ctx)
	deliveries, through, err := a.runtime.ReadAssignmentPage(readCtx, request)
	cancel()

	// A settlement may have installed the same assignments while the ordinary
	// page read was in flight. Prefer that committed reply and discard the
	// duplicate read. The cursor belongs to the assignment stream, not to
	// successful decoding: once a page is captured it must not be exposed twice.
	a.broker.mu.Lock()
	page = a.session.takeBufferedAssignmentPageBounded(maxCount, maxBytes)
	if len(page.deliveries) != 0 {
		a.session.assignmentCursor = page.through
	} else if err == nil {
		a.session.assignmentCursor = through
	}
	a.broker.mu.Unlock()
	if len(page.deliveries) != 0 {
		clusterqueue.ReleaseDeliveryBodies(deliveries)
		deliveries = page.deliveries
		err = nil
	}
	if err != nil {
		clusterqueue.ReleaseDeliveryBodies(deliveries)
		return nil, clusterQueueError(a.session.queue, err)
	}
	if len(deliveries) == 0 {
		return nil, nil
	}
	return a.materialize(ctx, deliveries)
}

func (a *ClusterQueueAssignment) materialize(ctx context.Context, deliveries []clusterqueue.Delivery) ([]ClaimedGetMessage, error) {
	a.session.holds.Add(int32(min(len(deliveries), clusterqueue.MaxClaimBatchMessages)))
	result := clusterqueue.QueueResponse{
		Count:         uint64(len(deliveries)),
		DeliveryBatch: true,
		Deliveries:    deliveries,
	}
	messages, _, err := a.broker.materializeClaimedGetBatch(ctx, a.session, &result)
	return messages, err
}

// WaitReady waits until a flight exists after the handle's current cursor.
func (a *ClusterQueueAssignment) WaitReady(ctx context.Context) error {
	if err := a.session.ctx.Err(); err != nil {
		return err
	}
	a.broker.mu.Lock()
	after := a.session.assignmentCursor
	buffered := a.session.assignmentPage.ready(after)
	a.broker.mu.Unlock()
	if buffered {
		return nil
	}
	waitCtx, cancel := a.sessionContext(ctx)
	err := a.runtime.WaitAssignmentReady(waitCtx, a.session.assignmentRequest(after))
	cancel()
	return clusterQueueError(a.session.queue, err)
}

// Close removes every delivery tag owned by this handle and releases the
// registered session. Release requeues both unread assignments and deliveries
// that Read returned but the caller did not send or settle.
func (a *ClusterQueueAssignment) Close(ctx context.Context) error {
	a.closeMu.Lock()
	defer a.closeMu.Unlock()
	if !a.closed {
		a.session.cancel()
		a.broker.mu.Lock()
		a.broker.purgeDeliveryLocked(a.session, nil)
		a.broker.mu.Unlock()
		a.closed = true
	}
	if a.released {
		return nil
	}
	if err := a.session.releaseContext(ctx); err != nil {
		return err
	}
	a.released = true
	return nil
}

// sessionContext makes closing the assignment interrupt an in-flight wait or
// read without making the session lifetime depend on the opening call's ctx.
func (a *ClusterQueueAssignment) sessionContext(ctx context.Context) (context.Context, context.CancelFunc) {
	callCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(a.session.ctx, cancel)
	return callCtx, func() {
		stop()
		cancel()
	}
}
