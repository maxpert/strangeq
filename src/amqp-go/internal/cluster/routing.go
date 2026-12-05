package cluster

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
)

type reply struct {
	code   byte
	leader uint64
	body   []byte
}

const (
	committed byte = iota
	redirect
	unavailable
	uncertain
	oversize
	invalidRead
	waitIdle
	waitQueueMissing
	waitQueueChanged
	busy
	quotaPressure
)

type routeMode uint8

const (
	routeCommand routeMode = iota
	routeRead
	routeWait
)

var errInvalidRead = errors.New("invalid shard read")
var errInvalidShard = errors.New("invalid shard ID")

func (n *Node) Submit(ctx context.Context, queue string, data []byte) ([]byte, error) {
	if err := n.Ready(); err != nil {
		return nil, err
	}
	return n.submit(ctx, groupFor(queue, n.cfg.Shards), data)
}

// Query routes a read-only request to the shard leader and waits for its quorum fence.
func (n *Node) Query(ctx context.Context, key string, data []byte) ([]byte, error) {
	if err := n.Ready(); err != nil {
		return nil, err
	}
	return n.retryRoute(ctx, groupFor(key, n.cfg.Shards), data, n.tryQuery)
}

// SubmitShard routes a command to one data shard's leader by id, for callers
// that already computed the shard from a queue name they don't own.
func (n *Node) SubmitShard(ctx context.Context, id uint64, data []byte) ([]byte, error) {
	if !n.dataShard(id) {
		return nil, errInvalidShard
	}
	return n.retryRoute(ctx, id, data, n.trySubmit)
}

// QueryShard is the read-only twin of SubmitShard, fenced by the leader's quorum.
func (n *Node) QueryShard(ctx context.Context, id uint64, data []byte) ([]byte, error) {
	if !n.dataShard(id) {
		return nil, errInvalidShard
	}
	return n.retryRoute(ctx, id, data, n.tryQuery)
}

func (n *Node) dataShard(id uint64) bool {
	return id != catalogID && id != authGroupID && id != mqttGroupID && n.validGroup(id)
}

const maxSubmitShardWorkers = 16

func (n *Node) SubmitEachShard(ctx context.Context, data []byte) ([][]byte, error) {
	if err := n.Ready(); err != nil {
		return nil, err
	}
	return submitEachShard(ctx, n.cfg.Shards, func(ctx context.Context, id uint64) ([]byte, error) {
		return n.submit(ctx, id, data)
	})
}

// QueryEachShard is the read-only twin of SubmitEachShard: each shard's leader
// answers after a quorum fence, and nothing is appended to any log.
func (n *Node) QueryEachShard(ctx context.Context, data []byte) ([][]byte, error) {
	if err := n.Ready(); err != nil {
		return nil, err
	}
	return submitEachShard(ctx, n.cfg.Shards, func(ctx context.Context, id uint64) ([]byte, error) {
		return n.retryRoute(ctx, id, data, n.tryQuery)
	})
}

// LocalQueueNames lists the queues from this node's replicas, as RabbitMQ
// lists from its node-local metadata projection: no Raft round and no journal
// write. A replica may trail its leader by its apply lag. A shard this node
// does not host is read from its leader behind a quorum fence.
func (n *Node) LocalQueueNames(ctx context.Context) ([]string, error) {
	if err := n.Ready(); err != nil {
		return nil, err
	}
	var names []string
	var list []byte
	for id := uint64(1); id <= n.cfg.Shards; id++ {
		local := false
		if g := n.group(id); g != nil {
			err := g.ObserveMachine(func(m clusterraft.Machine) {
				if lister, ok := m.(interface{ AppendQueueNames([]string) []string }); ok {
					names, local = lister.AppendQueueNames(names), true
				}
			})
			if err != nil {
				local = false
			}
		}
		if local {
			continue
		}
		if list == nil {
			var err error
			if list, err = clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.ListQueues}); err != nil {
				return nil, err
			}
		}
		data, err := n.retryRoute(ctx, id, list, n.tryQuery)
		if err != nil {
			return nil, err
		}
		reply, err := clusterqueue.DecodeResponse(data)
		if err != nil {
			return nil, err
		}
		if err := reply.Err(); err != nil {
			return nil, err
		}
		for _, info := range reply.Queues {
			names = append(names, info.Name)
		}
	}
	return names, nil
}

func submitEachShard(ctx context.Context, shards uint64, submit func(context.Context, uint64) ([]byte, error)) ([][]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if shards == 0 {
		return nil, nil
	}
	if shards == 1 {
		response, err := submit(ctx, 1)
		if err != nil {
			return nil, err
		}
		return [][]byte{response}, nil
	}
	out := make([][]byte, shards)
	workers := min(int(shards), maxSubmitShardWorkers)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		next     atomic.Uint64
		firstErr error
		errOnce  sync.Once
		wg       sync.WaitGroup
	)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if runCtx.Err() != nil {
					return
				}
				id := next.Add(1)
				if id > shards {
					return
				}
				response, err := submit(runCtx, id)
				if err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
				out[id-1] = response
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (n *Node) submit(ctx context.Context, id uint64, data []byte) ([]byte, error) {
	return n.retryRoute(ctx, id, data, n.trySubmit)
}

func (n *Node) retryRoute(ctx context.Context, id uint64, data []byte, try func(context.Context, uint64, []byte) ([]byte, error)) ([]byte, error) {
	if len(data) > maxEntryBytes-128 {
		return nil, clusterraft.ErrTooLarge
	}
	ctx, cancel := withinBound(ctx, requestTimeout)
	defer cancel()
	for {
		response, err := try(ctx, id, data)
		if !errors.Is(err, ErrUnavailable) {
			return response, err
		}
		// A busy refusal proposed nothing. Retrying here would re-send the
		// full payload to the leader every routeRetryPause for the whole deadline, so
		// hand it back and let the server pace the resubmission.
		if errors.Is(err, clusterraft.ErrBusy) {
			return nil, err
		}
		if !n.awaitRouteRetry(ctx) {
			return nil, err
		}
	}
}

// routeRetryPause is how long a route waits after an unavailable answer before
// it probes the shard's nodes again.
const routeRetryPause = 40 * time.Millisecond

// awaitRouteRetry waits out routeRetryPause and reports false when ctx ended
// first. routeRetryWait, when set, replaces it in tests.
func (n *Node) awaitRouteRetry(ctx context.Context) bool {
	if n.routeRetryWait != nil {
		return n.routeRetryWait(ctx)
	}
	timer := time.NewTimer(routeRetryPause)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// withinBound is context.WithTimeout(ctx, bound), except that a ctx which
// already ends within bound is returned as it is, with a cancel that does
// nothing: the context WithTimeout would make ends when ctx does, and making it
// costs a context, its registration with ctx and a done channel per call. A
// caller with a deadline routes every message, so that is several per message.
// The returned context is not canceled when the caller returns, so a callee
// must not leave work running on it.
func withinBound(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc) {
	return withinDeadline(ctx, time.Now().Add(bound))
}

// withinDeadline is withinBound for context.WithDeadline.
func withinDeadline(ctx context.Context, deadline time.Time) (context.Context, context.CancelFunc) {
	if end, ok := ctx.Deadline(); ok && !end.After(deadline) {
		return ctx, noCancel
	}
	return context.WithDeadline(ctx, deadline)
}

func noCancel() {}

func (n *Node) trySubmit(ctx context.Context, id uint64, data []byte) ([]byte, error) {
	return n.tryRoute(ctx, id, data, routeCommand)
}

func (n *Node) tryQuery(ctx context.Context, id uint64, data []byte) ([]byte, error) {
	return n.tryRoute(ctx, id, data, routeRead)
}

func (n *Node) tryRoute(ctx context.Context, id uint64, data []byte, mode routeMode) ([]byte, error) {
	return n.tryRouteOwned(ctx, id, data, mode, nil)
}

func (n *Node) tryRouteOwned(ctx context.Context, id uint64, data []byte, mode routeMode, owned *clusterproposal.Submission) ([]byte, error) {
	return n.tryRouteWithAssignment(ctx, id, data, mode, owned, nil)
}

func (n *Node) tryRouteWithAssignment(ctx context.Context, id uint64, data []byte, mode routeMode, owned *clusterproposal.Submission, localAssignment *localAssignmentResult) ([]byte, error) {
	readOnly := mode != routeCommand
	v := n.view()
	n.routeMu.RLock()
	targets := []uint64{n.routes[id]}
	n.routeMu.RUnlock()
	if g := n.group(id); g != nil {
		targets = append(targets, g.Leader(), n.cfg.Peer.ID)
	}
	targets = append(targets, groupPlacement(v, id).Voters...)
	if id == catalogID || id == authGroupID || id == mqttGroupID {
		for _, p := range n.catalog.initial.Nodes {
			targets = append(targets, p.ID)
		}
	}
	var frame []byte
	var refused, pressured bool
	visited := make(map[uint64]bool)
	for len(targets) > 0 && ctx.Err() == nil {
		peer := targets[0]
		targets = targets[1:]
		addr := address(v, peer)
		client := n.peerClient()
		if (peer != n.cfg.Peer.ID && (addr == "" || client == nil)) || visited[peer] || peer == 0 {
			continue
		}
		visited[peer] = true
		attempt := ctx
		var cancel context.CancelFunc
		if readOnly {
			// A deposed leader can wait for a quorum for most of the caller's
			// deadline. Give other candidates time to answer a retry.
			attempt, cancel = withinBound(ctx, requestTimeout/4)
		}
		var response reply
		var wire []byte
		var wireErr error
		if peer == n.cfg.Peer.ID {
			switch mode {
			case routeRead:
				localData := data
				if n.assignmentReplicaSlots != nil {
					localData = clusterqueue.InlineAssignmentReplicaRequest(data)
				}
				response = n.executeReadWithAssignment(attempt, id, localData, localAssignment)
			case routeWait:
				response = n.executeWait(attempt, id, data, localAssignment, false)
			default:
				if owned != nil && n.SupportsOwnedPublishes() {
					response = n.executeProposal(attempt, id, data, owned)
				} else {
					response = n.execute(attempt, id, data)
				}
			}
		} else {
			if readOnly && frame == nil {
				frame = make([]byte, 8, 8+len(data))
				binary.BigEndian.PutUint64(frame, id)
				frame = append(frame, data...)
			}
			switch mode {
			case routeRead:
				wire, wireErr = client.Read(attempt, addr, frame)
			case routeWait:
				wire, wireErr = client.Wait(attempt, addr, frame)
			default:
				if owned != nil {
					// net/http can read a request body after RoundTrip returns.
					owned.Escape()
				}
				wire, wireErr = client.CommandForGroup(attempt, addr, id, data)
			}
		}
		if cancel != nil {
			cancel()
		}
		if peer != n.cfg.Peer.ID {
			if wireErr != nil {
				if mode != routeWait {
					n.routeMu.Lock()
					if n.routes[id] == peer {
						delete(n.routes, id)
					}
					n.routeMu.Unlock()
				}
				if readOnly || errors.Is(wireErr, clusterwire.ErrUnsent) {
					continue
				}
				return nil, fmt.Errorf("%w: %v", ErrUncertain, wireErr)
			}
			maxCode := oversize
			if mode == routeCommand && len(wire) > 0 && (wire[0] == busy || wire[0] == quotaPressure) {
				maxCode = quotaPressure
			}
			switch mode {
			case routeRead:
				maxCode = invalidRead
			case routeWait:
				// An assignment poll refused by an admission cap answers busy.
				maxCode = busy
			}
			if len(wire) < 9 || wire[0] > maxCode {
				if readOnly {
					continue
				}
				return nil, ErrUncertain
			}
			response = reply{wire[0], binary.BigEndian.Uint64(wire[1:9]), wire[9:]}
		}
		switch response.code {
		case committed:
			if mode != routeWait {
				n.routeMu.Lock()
				n.routes[id] = peer
				n.routeMu.Unlock()
			}
			return response.body, nil
		case redirect, unavailable, busy, quotaPressure:
			refused = refused || response.code == busy || response.code == quotaPressure
			pressured = pressured || response.code == quotaPressure
			if response.leader != 0 && !visited[response.leader] {
				targets = append([]uint64{response.leader}, targets...)
			}
		case oversize:
			return nil, clusterraft.ErrTooLarge
		case invalidRead:
			return nil, errInvalidRead
		case waitIdle:
			return nil, clusterqueue.ErrEmpty
		case waitQueueMissing:
			return nil, clusterqueue.ErrQueueNotFound
		case waitQueueChanged:
			return nil, clusterqueue.ErrQueueIncarnation
		default:
			if readOnly {
				continue
			}
			return nil, ErrUncertain
		}
	}
	if pressured {
		// Journal pressure must survive the hop: the dead-letter worker backs
		// off only on ErrQuotaPressure, and plain busy resets that backoff.
		return nil, errRefusedPressure
	}
	if refused {
		return nil, errRefusedBusy
	}
	return nil, ErrUnavailable
}

// SubmitOrdered proposes a command on queue's shard and returns once the leader
// has accepted the entry into its log, without waiting for the commit. An error
// means nothing was proposed. wait returns the committed reply; its error is
// ErrUncertain unless the leader reported a refusal before the log. Calls from
// one goroutine reach the leader's log in call order. A local leader is served
// directly; any other leader through the streamed command path.
func (n *Node) SubmitOrdered(ctx context.Context, queue string, data []byte) (wait func(context.Context) ([]byte, error), err error) {
	if err := n.Ready(); err != nil {
		return nil, err
	}
	id := groupFor(queue, n.cfg.Shards)
	if len(data) > maxEntryBytes-128 {
		return nil, clusterraft.ErrTooLarge
	}
	if wait, local, err := n.submitOrderedLocal(ctx, id, data); local {
		return wait, err
	}
	return n.submitOrderedRoute(ctx, id, data, n.startAsync)
}

// TrySubmitOrderedLocal proposes a command only when this node currently leads
// queue's shard. It makes one local admission attempt and returns nil, nil when
// there is no local leader, without routing the command to another node.
func (n *Node) TrySubmitOrderedLocal(ctx context.Context, queue string, data []byte) (
	wait func(context.Context) ([]byte, error), err error,
) {
	if err := n.Ready(); err != nil {
		return nil, err
	}
	if len(data) > maxEntryBytes-128 {
		return nil, clusterraft.ErrTooLarge
	}
	wait, local, err := n.submitOrderedLocal(ctx, groupFor(queue, n.cfg.Shards), data)
	if !local {
		return nil, nil
	}
	return wait, err
}

// submitOrderedLocal handles a shard this node leads. local is false when the
// shard has no local leader or lost leadership before the log, and nothing was
// proposed.
func (n *Node) submitOrderedLocal(ctx context.Context, id uint64, data []byte) (wait func(context.Context) ([]byte, error), local bool, err error) {
	deadline := time.Now().Add(requestTimeout)
	proposed, early := n.executeProposalAsync(ctx, id, data)
	if proposed == nil {
		switch early.code {
		case redirect, unavailable:
			return nil, false, nil
		case committed:
			return resolvedWait(early.body, nil), true, nil
		}
		return nil, true, orderedReplyError(early)
	}
	return func(ctx context.Context) ([]byte, error) {
		ctx, cancel := withinDeadline(ctx, deadline)
		defer cancel()
		r := proposed(ctx)
		if r.code == committed {
			return r.body, nil
		}
		if r.code == busy || r.code == quotaPressure {
			return nil, orderedReplyError(r)
		}
		return nil, ErrUncertain
	}, true, nil
}

// orderedReplyError maps a reply that ended a request before the log to the
// error Submit returns for it.
func orderedReplyError(r reply) error {
	switch r.code {
	case quotaPressure:
		return errRefusedPressure
	case busy:
		return errRefusedBusy
	case oversize:
		return clusterraft.ErrTooLarge
	case redirect, unavailable:
		return ErrUnavailable
	}
	return ErrUncertain
}

func resolvedWait(body []byte, err error) func(context.Context) ([]byte, error) {
	return func(context.Context) ([]byte, error) { return body, err }
}

func (n *Node) execute(ctx context.Context, id uint64, data []byte) reply {
	return n.executeProposal(ctx, id, data, nil)
}

func (n *Node) executeProposal(ctx context.Context, id uint64, data []byte, owned *clusterproposal.Submission) reply {
	g, early := n.proposalTarget(id, data)
	if g == nil {
		return early
	}
	var result []byte
	var err error
	if owned != nil && owned.Available() {
		result, err = g.ProposeOwned(ctx, owned)
	} else {
		// An earlier attempt took ownership and was safely rejected. Only
		// the unavailable/redirect route permits reaching this retry;
		// uncertain results leave retryRoute immediately. Retry with an
		// ordinary copy: the submission keeps the bytes until SubmitOwned
		// returns.
		result, err = g.Propose(ctx, data)
	}
	if err == nil {
		return reply{body: result}
	}
	return n.proposalReply(err, g.Status)
}

// proposalTarget returns the group this node leads for id. When it returns a
// nil group, early is the reply that ends the request.
func (n *Node) proposalTarget(id uint64, data []byte) (g *clusterraft.Group, early reply) {
	if n.cfg.ExperimentalRaftJournalDualStream && n.journal != nil && n.journal.Failure() != nil {
		return nil, reply{code: unavailable}
	}
	if !n.cfg.ExperimentalJournalBodyCompression && clusterqueue.IsPackedPublish(data) ||
		!n.cfg.ExperimentalJournalSmallBodyCompression && clusterqueue.IsSmallPackedPublish(data) {
		return nil, reply{body: clusterqueue.InvalidCommandReply()}
	}
	g = n.group(id)
	if g == nil {
		return nil, reply{code: unavailable}
	}
	leader := g.Status().Leader
	if leader != n.cfg.Peer.ID {
		return nil, reply{code: redirect, leader: leader}
	}
	return g, reply{}
}

// executeProposalAsync is executeProposal split at the point the entry is in
// RawNode. A nil wait means the request ended before the log and early is its
// reply; otherwise wait blocks for the commit and returns the final reply.
func (n *Node) executeProposalAsync(ctx context.Context, id uint64, data []byte) (wait func(context.Context) reply, early reply) {
	g, early := n.proposalTarget(id, data)
	if g == nil {
		return nil, early
	}
	raftWait, err := g.ProposeAsync(ctx, data)
	if err != nil {
		return nil, n.proposalReply(err, g.Status)
	}
	return func(ctx context.Context) reply {
		result, err := raftWait(ctx)
		if err == nil {
			return reply{body: result}
		}
		return n.proposalReply(err, g.Status)
	}, reply{}
}

// proposalReply maps a Propose error to a wire reply and counts a busy refusal
// in the journal's write stats.
func (n *Node) proposalReply(err error, status func() clusterraft.Status) reply {
	r := proposalErrorReply(err, status)
	if r.code == busy && n.journal != nil {
		n.journal.NoteBusyRefusal()
	}
	return r
}

// proposalErrorReply maps a Propose error to a wire reply. Group.stop fails
// proposals already in the log with ErrLeadershipLost joined to its cause, so
// that check comes before the pre-propose sentinels: a cause wrapping ErrBusy
// must not answer busy and have the publish stored twice.
func proposalErrorReply(err error, status func() clusterraft.Status) reply {
	switch {
	case errors.Is(err, clusterraft.ErrLeadershipLost):
		return reply{code: uncertain}
	case errors.Is(err, clusterraft.ErrNotLeader):
		return reply{code: redirect, leader: status().Leader}
	case errors.Is(err, clusterraft.ErrQuotaPressure):
		return reply{code: quotaPressure}
	case errors.Is(err, clusterraft.ErrBusy):
		return reply{code: busy}
	case errors.Is(err, clusterraft.ErrNotProposed):
		return reply{code: unavailable}
	case errors.Is(err, clusterraft.ErrTooLarge):
		return reply{code: oversize}
	default:
		return reply{code: uncertain}
	}
}

func (n *Node) Command(ctx context.Context, data []byte) ([]byte, error) {
	response, err := n.commandReply(ctx, data)
	if err != nil {
		return nil, err
	}
	return encodeReply(response), nil
}

// CommandParts encodes the routing prefix and leaves the owned command result
// in its existing buffer for the peer server to sign and write.
func (n *Node) CommandParts(ctx context.Context, data []byte) ([]byte, []byte, error) {
	response, err := n.commandReply(ctx, data)
	if err != nil {
		return nil, nil, err
	}
	return appendReplyPrefix(make([]byte, 0, 9), response), response.body, nil
}

func (n *Node) commandReply(ctx context.Context, data []byte) (reply, error) {
	if len(data) < 8 {
		return reply{}, errors.New("invalid shard command")
	}
	id := binary.BigEndian.Uint64(data[:8])
	if !n.validGroup(id) {
		return reply{}, errors.New("invalid shard ID")
	}
	return n.execute(ctx, id, data[8:]), nil
}

func (n *Node) ReadCommand(ctx context.Context, data []byte) ([]byte, error) {
	response, err := n.readReply(ctx, data)
	if err != nil {
		return nil, err
	}
	return encodeReply(response), nil
}

// ReadCommandParts leaves the owned read result in its existing buffer for
// the peer server to sign and write.
func (n *Node) ReadCommandParts(ctx context.Context, data []byte) ([]byte, []byte, error) {
	response, err := n.readReply(ctx, data)
	if err != nil {
		return nil, nil, err
	}
	return appendReplyPrefix(make([]byte, 0, 9), response), response.body, nil
}

func (n *Node) readReply(ctx context.Context, data []byte) (reply, error) {
	if len(data) < 8 {
		return reply{}, errInvalidRead
	}
	id := binary.BigEndian.Uint64(data[:8])
	if id == catalogID || id == authGroupID || id == mqttGroupID || !n.validGroup(id) {
		return reply{}, errInvalidRead
	}
	if err := n.Ready(); err != nil {
		return reply{}, err
	}
	return n.executeRead(ctx, id, data[8:]), nil
}

func (n *Node) executeRead(ctx context.Context, id uint64, data []byte) reply {
	return n.executeReadWithAssignment(ctx, id, data, nil)
}

func (n *Node) executeReadWithAssignment(ctx context.Context, id uint64, data []byte, localAssignment *localAssignmentResult) reply {
	if len(data) > maxEntryBytes-128 {
		return reply{code: oversize}
	}
	borrowed := clusterqueue.IsBorrowedBodyRequest(data)
	assignments := clusterqueue.IsAssignmentRequest(data)
	replicaBodies := clusterqueue.IsAssignmentReplica(data)
	var coverage clusterqueue.AssignmentCoverage
	var request clusterqueue.AssignmentRequest
	if assignments || replicaBodies {
		var err error
		if replicaBodies {
			if n.assignmentReplicaSlots == nil {
				return reply{code: invalidRead}
			}
			request, coverage, err = clusterqueue.DecodeAssignmentReplicaRequest(data)
		} else {
			request, err = clusterqueue.DecodeAssignmentRequest(data)
		}
		if err != nil || groupFor(request.Queue, n.cfg.Shards) != id {
			return reply{code: invalidRead}
		}
	}
	g := n.group(id)
	if g == nil {
		return reply{code: unavailable}
	}
	if leader := g.Leader(); leader != n.cfg.Peer.ID {
		return reply{code: redirect, leader: leader}
	}
	var result []byte
	var err error
	if borrowed {
		// Tested before the Query fallback so the tag is never read as a query.
		result, err = g.ReadCaptured(ctx, func(machine clusterraft.Machine) (func() ([]byte, error), int, error) {
			query, ok := machine.(interface {
				CaptureBorrowedBodies([]byte) (func() ([]byte, error), int, error)
			})
			if !ok {
				return nil, 0, errInvalidRead
			}
			encode, size, err := query.CaptureBorrowedBodies(data)
			if errors.Is(err, clusterqueue.ErrInvalidCommand) {
				return nil, 0, errInvalidRead
			}
			return encode, size, err
		}, clusterraft.CaptureOffLock)
	} else if assignments && localAssignment != nil && n.SupportsOwnedPublishes() {
		result, err = g.ReadCaptured(ctx, func(machine clusterraft.Machine) (func() ([]byte, error), int, error) {
			return captureLocalAssignment(machine, request, g.ProcessReadAllowed(), localAssignment)
		}, clusterraft.CaptureOffLock)
		if err != nil {
			localAssignment.release()
		}
	} else if assignments || replicaBodies {
		result, err = g.ReadCaptured(ctx, func(machine clusterraft.Machine) (func() ([]byte, error), int, error) {
			if replicaBodies {
				if query, ok := machine.(interface {
					CaptureAssignmentReplica(clusterqueue.AssignmentRequest, clusterqueue.AssignmentCoverage) (func() ([]byte, error), int, error)
				}); ok {
					return query.CaptureAssignmentReplica(request, coverage)
				}
				return nil, 0, errInvalidRead
			}
			query, ok := machine.(interface {
				CaptureAssignmentPage(clusterqueue.AssignmentRequest) (func() ([]byte, error), int, error)
			})
			if !ok {
				return nil, 0, errInvalidRead
			}
			return query.CaptureAssignmentPage(request)
		})
	} else {
		result, err = g.Read(ctx, func(machine clusterraft.Machine) ([]byte, error) {
			query, ok := machine.(interface{ Query([]byte) ([]byte, error) })
			if !ok {
				return nil, errInvalidRead
			}
			body, err := query.Query(data)
			if err != nil {
				return nil, errInvalidRead
			}
			return body, nil
		})
	}
	switch {
	case err == nil:
		return reply{body: result}
	case errors.Is(err, clusterraft.ErrNotLeader), (assignments || replicaBodies) && errors.Is(err, clusterraft.ErrLeadershipLost):
		return reply{code: redirect, leader: g.Leader()}
	case errors.Is(err, errInvalidRead):
		return reply{code: invalidRead}
	default:
		return reply{code: unavailable}
	}
}

func appendReplyPrefix(dst []byte, response reply) []byte {
	dst = append(dst, response.code)
	return binary.BigEndian.AppendUint64(dst, response.leader)
}

func encodeReply(response reply) []byte {
	frame := appendReplyPrefix(make([]byte, 0, 9+len(response.body)), response)
	return append(frame, response.body...)
}

func (n *Node) Membership(_ context.Context, data []byte) ([]byte, error) {
	if len(data) != 0 || !n.enrolled(n.view()) {
		return nil, ErrUnavailable
	}
	wire := n.view().wire()
	return encodeWire(&wire), nil
}
