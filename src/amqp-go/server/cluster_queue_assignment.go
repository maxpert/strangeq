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

	cursorMu sync.Mutex
	cursor   clusterqueue.AttemptID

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
	session.externalAssignment = true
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

	a.cursorMu.Lock()
	after := a.cursor
	a.cursorMu.Unlock()
	request := a.session.assignmentRequest(after)
	request.Limit = uint32(min(maxCount, clusterqueue.MaxClaimBatchMessages))
	request.Bytes = uint32(min(maxBytes, clusterqueue.MaxClaimBatchBytes))
	readCtx, cancel := a.sessionContext(ctx)
	deliveries, through, err := a.runtime.ReadAssignmentPage(readCtx, request)
	cancel()
	if err != nil {
		clusterqueue.ReleaseDeliveryBodies(deliveries)
		return nil, clusterQueueError(a.session.queue, err)
	}

	// The cursor belongs to the assignment stream, not to successful decoding.
	// Once a page has been captured its attempts must not be exposed twice; the
	// materializer either publishes every live tag or settles the whole page.
	a.cursorMu.Lock()
	a.cursor = through
	a.cursorMu.Unlock()
	if len(deliveries) == 0 {
		return nil, nil
	}
	a.session.holds.Add(int32(len(deliveries)))
	result := clusterqueue.QueueResponse{
		Count:         uint64(len(deliveries)),
		DeliveryBatch: true,
		Deliveries:    deliveries,
	}
	messages, _, err := a.broker.materializeClaimedGetBatch(ctx, a.session, result)
	return messages, err
}

// WaitReady waits until a flight exists after the handle's current cursor.
func (a *ClusterQueueAssignment) WaitReady(ctx context.Context) error {
	if err := a.session.ctx.Err(); err != nil {
		return err
	}
	a.cursorMu.Lock()
	after := a.cursor
	a.cursorMu.Unlock()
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
