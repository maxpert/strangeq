package cluster

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
)

// errAsyncUnsupported is what a propose seam returns when it cannot propose without waiting.
var errAsyncUnsupported = errors.New("group has no asynchronous propose")

// proposeAsync is the node's single seam to the leader group's asynchronous
// propose. asyncPropose, when set, replaces it in tests; a replacement may report
// errAsyncUnsupported, so callers fall back to the synchronous path.
func (n *Node) proposeAsync(ctx context.Context, g *clusterraft.Group, data []byte) (func(context.Context) ([]byte, error), error) {
	if n.asyncPropose != nil {
		return n.asyncPropose(ctx, g, data)
	}
	return g.ProposeAsync(ctx, data)
}

// asyncStart is one command started on this node's leader group: accepted is set
// once the entry is in the log and yields the final reply, otherwise refusal is
// the pre-log answer.
type asyncStart struct {
	accepted func(context.Context) reply
	refusal  reply
}

// startAsync mirrors executeProposal up to the log, then proposes without waiting.
// The error is clusterwire.ErrAsyncUnsupported when this node cannot propose
// asynchronously; nothing was proposed in that case.
func (n *Node) startAsync(ctx context.Context, id uint64, data []byte) (asyncStart, error) {
	if n.cfg.ExperimentalRaftJournalDualStream && n.journal != nil && n.journal.Failure() != nil {
		return asyncStart{refusal: reply{code: unavailable}}, nil
	}
	if !n.cfg.ExperimentalJournalBodyCompression && clusterqueue.IsPackedPublish(data) ||
		!n.cfg.ExperimentalJournalSmallBodyCompression && clusterqueue.IsSmallPackedPublish(data) {
		return asyncStart{refusal: reply{body: clusterqueue.InvalidCommandReply()}}, nil
	}
	g := n.group(id)
	if g == nil {
		return asyncStart{refusal: reply{code: unavailable}}, nil
	}
	if leader := g.Status().Leader; leader != n.cfg.Peer.ID {
		return asyncStart{refusal: reply{code: redirect, leader: leader}}, nil
	}
	if refusal, refused := n.assignmentRefusal(g, id, data); refused {
		return asyncStart{refusal: refusal}, nil
	}
	wait, err := n.proposeAsync(ctx, g, data)
	if errors.Is(err, errAsyncUnsupported) {
		return asyncStart{}, clusterwire.ErrAsyncUnsupported
	}
	if err != nil {
		return asyncStart{refusal: n.proposalReply(err, g.Status)}, nil
	}
	return asyncStart{accepted: func(ctx context.Context) reply {
		result, err := wait(ctx)
		if err != nil {
			return n.proposalReply(err, g.Status)
		}
		return reply{body: result}
	}}, nil
}

// CommandAsync serves the streamed command path: it proposes through the group's
// asynchronous propose and returns at once, and the peer server flushes the
// accepted byte before it waits for the reply.
func (n *Node) CommandAsync(ctx context.Context, data []byte) (clusterwire.AsyncCommand, error) {
	if len(data) < 8 {
		return clusterwire.AsyncCommand{}, errors.New("invalid shard command")
	}
	id := binary.BigEndian.Uint64(data[:8])
	if !n.validGroup(id) {
		return clusterwire.AsyncCommand{}, errors.New("invalid shard ID")
	}
	started, err := n.startAsync(ctx, id, data[8:])
	if err != nil {
		return clusterwire.AsyncCommand{}, err
	}
	if started.accepted == nil {
		return clusterwire.AsyncCommand{Prefix: appendReplyPrefix(make([]byte, 0, 9), started.refusal), Output: started.refusal.body}, nil
	}
	return clusterwire.AsyncCommand{Wait: func(ctx context.Context) ([]byte, []byte, error) {
		response := started.accepted(ctx)
		return appendReplyPrefix(make([]byte, 0, 9), response), response.body, nil
	}}, nil
}

// orderedLocal starts a command on this node's own group for submitOrderedRoute.
type orderedLocal func(ctx context.Context, id uint64, data []byte) (asyncStart, error)

// submitOrderedRoute is the routing half of SubmitOrdered. It returns once a
// leader accepted the entry into its log; an error means nothing was proposed.
// The returned wait yields the committed result, ErrUncertain when the outcome is
// unknown, or a retryable error when the leader dropped the entry before its log.
//
// Calls from one goroutine reach a leader in call order: the next call starts
// only after this one returned, that is after its entry was accepted. A leader
// without the streamed path (clusterwire.ErrAsyncUnsupported) is served by the
// synchronous route, so the call returns after the commit, a window of one.
// The caller's ctx governs only the phase before acceptance.
func (n *Node) submitOrderedRoute(ctx context.Context, id uint64, data []byte, local orderedLocal) (func(context.Context) ([]byte, error), error) {
	if len(data) > maxEntryBytes-128 {
		return nil, clusterraft.ErrTooLarge
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	for {
		wait, err := n.tryOrdered(ctx, id, data, local)
		if !errors.Is(err, ErrUnavailable) || errors.Is(err, clusterraft.ErrBusy) {
			return wait, err
		}
		timer := time.NewTimer(40 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, err
		case <-timer.C:
		}
	}
}

func (n *Node) tryOrdered(ctx context.Context, id uint64, data []byte, local orderedLocal) (func(context.Context) ([]byte, error), error) {
	v := n.view()
	n.routeMu.RLock()
	targets := []uint64{n.routes[id]}
	n.routeMu.RUnlock()
	if g := n.group(id); g != nil {
		targets = append(targets, g.Leader(), n.cfg.Peer.ID)
	}
	targets = append(targets, groupPlacement(v, id).Voters...)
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
		var started asyncStart
		var err error
		if peer == n.cfg.Peer.ID {
			started, err = local(ctx, id, data)
		} else {
			started, err = n.startRemote(ctx, client, addr, id, data)
			if err != nil && !errors.Is(err, clusterwire.ErrAsyncUnsupported) {
				n.routeMu.Lock()
				if n.routes[id] == peer {
					delete(n.routes, id)
				}
				n.routeMu.Unlock()
				if errors.Is(err, clusterwire.ErrUnsent) {
					continue
				}
				// The request reached the peer, which may have proposed it.
				return failedWait(fmt.Errorf("%w: %v", ErrUncertain, err)), nil
			}
		}
		if errors.Is(err, clusterwire.ErrAsyncUnsupported) {
			return n.submitSynchronously(ctx, id, data)
		}
		if err != nil {
			return nil, err
		}
		if started.accepted != nil {
			n.routeMu.Lock()
			n.routes[id] = peer
			n.routeMu.Unlock()
			return func(ctx context.Context) ([]byte, error) { return finalResult(started.accepted(ctx)) }, nil
		}
		response := started.refusal
		switch response.code {
		case committed:
			n.routeMu.Lock()
			n.routes[id] = peer
			n.routeMu.Unlock()
			return func(context.Context) ([]byte, error) { return response.body, nil }, nil
		case redirect, unavailable, busy, quotaPressure:
			refused = refused || response.code == busy || response.code == quotaPressure
			pressured = pressured || response.code == quotaPressure
			if response.leader != 0 && !visited[response.leader] {
				targets = append([]uint64{response.leader}, targets...)
			}
		case oversize:
			return nil, clusterraft.ErrTooLarge
		default:
			return failedWait(ErrUncertain), nil
		}
	}
	if pressured {
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, clusterraft.ErrQuotaPressure)
	}
	if refused {
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, clusterraft.ErrBusy)
	}
	return nil, ErrUnavailable
}

// startRemote sends the command to a peer's streamed path and returns after the
// peer accepted it or refused it. A non-nil error is the client's: ErrUnsent and
// ErrAsyncUnsupported mean nothing was proposed, anything else is unknown.
func (n *Node) startRemote(ctx context.Context, client *clusterwire.Client, addr string, id uint64, data []byte) (asyncStart, error) {
	wait, wire, err := client.CommandForGroupAsync(ctx, addr, id, data)
	if err != nil {
		return asyncStart{}, err
	}
	if wait == nil {
		response, ok := decodeReply(wire)
		if !ok {
			return asyncStart{refusal: reply{code: uncertain}}, nil
		}
		return asyncStart{refusal: response}, nil
	}
	return asyncStart{accepted: func(ctx context.Context) reply {
		wire, err := wait(ctx)
		if err != nil {
			return reply{code: uncertain}
		}
		response, ok := decodeReply(wire)
		if !ok {
			return reply{code: uncertain}
		}
		return response
	}}, nil
}

func decodeReply(wire []byte) (reply, bool) {
	if len(wire) < 9 || wire[0] > quotaPressure {
		return reply{}, false
	}
	return reply{wire[0], binary.BigEndian.Uint64(wire[1:9]), wire[9:]}, true
}

// finalResult maps the reply of an accepted entry. Only a pre-log refusal of a
// gathered proposal is safe to retry; everything else but a commit is uncertain.
func finalResult(response reply) ([]byte, error) {
	switch response.code {
	case committed:
		return response.body, nil
	case busy:
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, clusterraft.ErrBusy)
	case quotaPressure:
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, clusterraft.ErrQuotaPressure)
	case redirect, unavailable:
		return nil, ErrUnavailable
	case oversize:
		return nil, clusterraft.ErrTooLarge
	default:
		return nil, ErrUncertain
	}
}

func failedWait(err error) func(context.Context) ([]byte, error) {
	return func(context.Context) ([]byte, error) { return nil, err }
}

// submitSynchronously serves a leader that lacks the streamed path with the
// ordinary route, returning after the commit.
func (n *Node) submitSynchronously(ctx context.Context, id uint64, data []byte) (func(context.Context) ([]byte, error), error) {
	result, err := n.trySubmit(ctx, id, data)
	switch {
	case err == nil:
		return func(context.Context) ([]byte, error) { return result, nil }, nil
	case errors.Is(err, ErrUncertain):
		return failedWait(err), nil
	default:
		return nil, err
	}
}
