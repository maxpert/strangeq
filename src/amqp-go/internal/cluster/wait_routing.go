package cluster

import (
	"context"
	"encoding/binary"
	"errors"
	"unicode/utf8"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
)

const maxNodeWaitRequests = 256

var errInvalidWait = errors.New("invalid shard readiness wait")

type queueReadinessMachine interface {
	QueueReady(string, clusterqueue.QueueID) (bool, error)
}

type assignmentReadinessMachine interface {
	AssignmentReady(clusterqueue.AssignmentRequest) (bool, error)
}

func validWaitQueue(queue string, incarnation clusterqueue.QueueID) bool {
	return incarnation != 0 && len(queue) > 0 && len(queue) <= clusterwire.MaxWaitQueueBytes && utf8.ValidString(queue)
}

// WaitQueueReady parks on the current shard leader's applied state. The next
// replicated claim determines whether the consumer can acquire a message.
// ErrEmpty means the leader completed an idle wait without seeing work.
func (n *Node) WaitQueueReady(ctx context.Context, queue string, incarnation clusterqueue.QueueID) error {
	if !validWaitQueue(queue, incarnation) {
		return errInvalidWait
	}
	data := make([]byte, 8, 8+len(queue))
	binary.BigEndian.PutUint64(data, uint64(incarnation))
	data = append(data, queue...)
	return n.waitReadiness(ctx, queue, data)
}

func (n *Node) WaitAssignmentReady(ctx context.Context, request clusterqueue.AssignmentRequest) error {
	if !n.cfg.ExperimentalAssignments {
		return errInvalidWait
	}
	packet, err := clusterqueue.EncodeAssignmentRequest(request)
	if err != nil {
		return err
	}
	// Legacy waits reserve incarnation zero as invalid. Use it to
	// discriminate the new predicate in the fenced assignment mode.
	data := make([]byte, 8, 8+len(packet))
	return n.waitReadiness(ctx, request.Queue, append(data, packet...))
}

func (n *Node) ReadAssignmentPage(ctx context.Context, request clusterqueue.AssignmentRequest) ([]clusterqueue.Delivery, clusterqueue.AttemptID, error) {
	if !n.cfg.ExperimentalAssignments {
		return nil, request.After, clusterqueue.ErrInvalidCommand
	}
	data, err := clusterqueue.EncodeAssignmentRequest(request)
	if err != nil {
		return nil, request.After, err
	}
	if n.assignmentReplicaSlots != nil {
		return n.readAssignmentReplica(ctx, request, data)
	}
	return n.readAssignmentInline(ctx, request, data)
}

func (n *Node) waitReadiness(ctx context.Context, queue string, data []byte) error {
	if err := n.Ready(); err != nil {
		return err
	}
	count := n.waitCount.Add(1)
	defer n.waitCount.Add(-1)
	if count > maxNodeWaitRequests {
		return clusterraft.ErrBusy
	}
	id := groupFor(queue, n.cfg.Shards)
	// A wait on a shard this node leads is served here, without the route's
	// contexts: executeWait bounds it at requestTimeout/5, inside both
	// requestTimeout and the route's per-peer attempt bound, and ends it with
	// the node as the route's context would. A reply that asks the route to
	// try another peer takes the route.
	if n.group(id) != nil {
		response := n.executeWait(ctx, id, data, nil, true)
		if err := ctx.Err(); err != nil {
			return err
		}
		if n.ctx.Err() != nil {
			return context.Canceled
		}
		if err, ok := waitReplyEnd(response); ok {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	stop := context.AfterFunc(n.ctx, cancel)
	defer stop()
	_, err := n.tryRoute(ctx, id, data, routeWait)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

// waitReplyEnd maps a wait reply that ends a route to the route's error, as
// tryRouteWithAssignment does. It reports false for a reply that asks the route
// to try another peer.
func waitReplyEnd(response reply) (error, bool) {
	switch response.code {
	case committed:
		return nil, true
	case invalidRead:
		return errInvalidRead, true
	case waitIdle:
		return clusterqueue.ErrEmpty, true
	case waitQueueMissing:
		return clusterqueue.ErrQueueNotFound, true
	case waitQueueChanged:
		return clusterqueue.ErrQueueIncarnation, true
	}
	return nil, false
}

func (n *Node) WaitCommand(ctx context.Context, data []byte) ([]byte, error) {
	// An assignment poll carries one tag byte ahead of its request.
	if len(data) < 16 || len(data) > 17+clusterqueue.MaxAssignmentRequestBytes {
		return nil, errInvalidWait
	}
	id := binary.BigEndian.Uint64(data[:8])
	if id == catalogID || id == authGroupID || id == mqttGroupID || !n.validGroup(id) {
		return nil, errInvalidWait
	}
	if err := n.Ready(); err != nil {
		return nil, err
	}
	return encodeReply(n.executeWait(ctx, id, data[8:], nil, false)), nil
}

// waitObserver decodes a wait for shard id: an assignment request when the
// incarnation is 0 and assignments are on, else a queue and its incarnation.
// It returns the readiness check WaitApplied runs, or nil when data is not a
// valid wait on that shard.
func (n *Node) waitObserver(id uint64, data []byte) func(clusterraft.Machine) (bool, error) {
	incarnation := clusterqueue.QueueID(binary.BigEndian.Uint64(data[:8]))
	if incarnation == 0 && n.cfg.ExperimentalAssignments {
		request, err := clusterqueue.DecodeAssignmentRequest(data[8:])
		if err != nil || groupFor(request.Queue, n.cfg.Shards) != id {
			return nil
		}
		return func(machine clusterraft.Machine) (bool, error) {
			readiness, ok := machine.(assignmentReadinessMachine)
			if !ok {
				return false, errInvalidWait
			}
			return readiness.AssignmentReady(request)
		}
	}
	queue := string(data[8:])
	if !validWaitQueue(queue, incarnation) || groupFor(queue, n.cfg.Shards) != id {
		return nil
	}
	return func(machine clusterraft.Machine) (bool, error) {
		readiness, ok := machine.(queueReadinessMachine)
		if !ok {
			return false, errInvalidWait
		}
		return readiness.QueueReady(queue, incarnation)
	}
}

// executeWait serves a readiness wait on a shard this node leads. withNode
// also ends the wait when the node closes.
func (n *Node) executeWait(ctx context.Context, id uint64, data []byte, local *localAssignmentResult, withNode bool) reply {
	if len(data) < 8 {
		return reply{code: invalidRead}
	}
	if len(data) > 8 && data[8] == assignmentPollTag && binary.BigEndian.Uint64(data[:8]) == 0 {
		return n.executeAssignmentPoll(ctx, id, data[9:], local)
	}
	observe := n.waitObserver(id, data)
	if observe == nil {
		return reply{code: invalidRead}
	}
	group := n.group(id)
	if group == nil {
		return reply{code: unavailable}
	}
	if leader := group.Leader(); leader != n.cfg.Peer.ID {
		return reply{code: redirect, leader: leader}
	}
	// Leave time to sign and return an idle response before the client's
	// per-peer attempt deadline. Ending idle waits also releases admission
	// so other queues can subscribe.
	var wait context.Context
	var cancel context.CancelFunc
	if withNode {
		wait, cancel = context.WithTimeout(ctx, requestTimeout/5)
		defer context.AfterFunc(n.ctx, cancel)()
	} else {
		wait, cancel = withinBound(ctx, requestTimeout/5)
	}
	defer cancel()
	return waitReply(ctx, group, group.WaitApplied(wait, observe))
}

// waitReply is the reply to a wait that group's WaitApplied ended with err. A
// deadline is an idle wait only while the caller's own ctx is still live.
func waitReply(ctx context.Context, group *clusterraft.Group, err error) reply {
	switch {
	case err == nil:
		return reply{}
	case errors.Is(err, clusterraft.ErrNotLeader), errors.Is(err, clusterraft.ErrLeadershipLost):
		return reply{code: redirect, leader: group.Leader()}
	case errors.Is(err, clusterqueue.ErrQueueNotFound):
		return reply{code: waitQueueMissing}
	case errors.Is(err, clusterqueue.ErrQueueIncarnation):
		return reply{code: waitQueueChanged}
	case errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil:
		return reply{code: waitIdle}
	case errors.Is(err, errInvalidWait):
		return reply{code: invalidRead}
	default:
		return reply{code: unavailable}
	}
}
