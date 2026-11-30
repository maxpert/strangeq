package server

import (
	"context"
	"errors"
	"time"
)

var errClusterQueueReadinessUnavailable = errors.New("cluster queue readiness wait is unavailable")

// WaitNamedQueueReady parks on the queue's current incarnation. The readiness
// predicate runs on the shard leader's applied state, so a requeue committed by
// another gateway wakes this gateway without polling every queue.
func (b *ClusterBroker) WaitNamedQueueReady(ctx context.Context, queue string) error {
	info, err := b.describe(ctx, queue)
	if err != nil {
		return err
	}
	waiter, ok := b.cluster.(clusterQueueWaiter)
	if !ok {
		return errClusterQueueReadinessUnavailable
	}
	return waiter.WaitQueueReady(ctx, queue, info.Incarnation)
}

// NamedQueueDepth returns authoritative applied ready and unacknowledged depth
// for one exact queue incarnation selected by name.
func (b *ClusterBroker) NamedQueueDepth(ctx context.Context, queue string) (ready, unacknowledged uint64, err error) {
	info, err := b.describe(ctx, queue)
	if err != nil {
		return 0, 0, err
	}
	return info.Ready, info.Unacknowledged, nil
}

// QueueSessionLease is the replicated manual-get reservation lease. MQTT uses
// it to bound takeover observation long enough for a crashed gateway's last
// renewal to expire.
func (b *ClusterBroker) QueueSessionLease() time.Duration { return clusterLease }
