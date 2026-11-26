package cluster

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
)

// assignmentPollTag marks a wait-path request as a leader-parked assignment
// poll. It follows the zero incarnation that already discriminates assignment
// waits from queue readiness waits, and differs from the request tag (0xa7), the
// replica tag (0xa8) and the borrowed-body tag (0xa9).
const assignmentPollTag byte = 0xaa

// SupportsPushAssignments reports that this node can serve assignment polls and
// that a push session is worth opening: every binary at this peer protocol can
// poll, once the node is open and enrolled, but a lone voter has no replication
// to hide and its claim path settles and claims in one command, so only a node
// with peers pushes. A shard accepts assignment sessions only after it applies
// machine version 6; until then the open is refused with ErrInvalidCommand and
// the caller keeps the claim path.
func (n *Node) SupportsPushAssignments() bool {
	return n.Ready() == nil && len(n.view().Nodes) > 1
}

// assignmentFramesAllowed reports whether assignment commands may be proposed
// to shard id: the node runs the experimental assignment mode, or the local
// replica has applied machine version 6. A replica that has not applied it
// would answer the same refusal, but only after the proposal reached the log.
func (n *Node) assignmentFramesAllowed(id uint64) bool {
	if n.cfg.ExperimentalAssignments {
		return true
	}
	g := n.group(id)
	if g == nil {
		return false
	}
	allowed := false
	err := g.ObserveMachine(func(m clusterraft.Machine) {
		v, ok := m.(versionedMachine)
		allowed = ok && v.MachineVersion() >= clusterqueue.MachineVersionPushAssignments
	})
	return err == nil && allowed
}

var errStaleAssignmentLeader = errors.New("assignment poll cursor is past this leader's watermark")

// staleAssignmentPollLogEvery bounds the log of polls sent on as stale: the
// gateway re-polls an unavailable answer without surfacing it, so a poll that
// never finds a current leader would otherwise loop silently.
const staleAssignmentPollLogEvery = 10 * time.Second

// StaleAssignmentPolls counts the assignment polls this node, as a leader that
// trails the committed state, sent on instead of answering.
func (n *Node) StaleAssignmentPolls() uint64 { return n.stalePolls.Load() }

func (n *Node) noteStaleAssignmentPoll(request clusterqueue.AssignmentRequest) {
	total := n.stalePolls.Add(1)
	now := time.Now().UnixNano()
	last := n.stalePollLogAt.Load()
	if now-last >= int64(staleAssignmentPollLogEvery) && n.stalePollLogAt.CompareAndSwap(last, now) {
		log.Printf("node %d sent an assignment poll on as stale (queue %q session %d after %d), %d so far", n.cfg.Peer.ID, request.Queue, request.Session, request.After, total)
	}
}

// assignmentRefusal is the reply of the leader g of shard id to an assignment
// command its machine can't apply yet. It is certain only once the leader has
// applied an entry of its own term, because only then has it applied every
// version upgrade committed before: a fresh leader that still trails answers
// unavailable, so the caller retries instead of reading a refusal that a
// later leader may not repeat.
func (n *Node) assignmentRefusal(g *clusterraft.Group, id uint64, data []byte) (reply, bool) {
	if !clusterqueue.IsAssignmentCommand(data) || n.assignmentFramesAllowed(id) {
		return reply{}, false
	}
	if !n.currentTermApplied(g) {
		return reply{code: unavailable}, true
	}
	return reply{body: clusterqueue.InvalidCommandReply()}, true
}

func (n *Node) currentTermApplied(g *clusterraft.Group) bool {
	if n.leaderCaughtUp != nil {
		return n.leaderCaughtUp(g)
	}
	caughtUp := false
	err := g.ObserveMachine(func(clusterraft.Machine) { caughtUp = g.CurrentTermApplied() })
	return err == nil && caughtUp
}

// PollAssignmentPage parks at the shard leader until the session has an
// assignment past request.After, then returns the page of assigned deliveries
// and the queue depth after assignment (ready and dead-lettering). The poll is a read: it proposes nothing
// and carries no sequence, so a lost reply is recovered by polling the same
// cursor again. ErrEmpty means the leader saw no work for its idle bound. A
// poll refused by an admission cap returns an error wrapping
// clusterraft.ErrBusy.
func (n *Node) PollAssignmentPage(ctx context.Context, request clusterqueue.AssignmentRequest) ([]clusterqueue.Delivery, clusterqueue.AttemptID, clusterqueue.AssignmentDepth, error) {
	packet, err := clusterqueue.EncodeAssignmentRequest(request)
	if err != nil {
		return nil, request.After, clusterqueue.AssignmentDepth{}, err
	}
	if err := n.Ready(); err != nil {
		return nil, request.After, clusterqueue.AssignmentDepth{}, err
	}
	count := n.waitCount.Add(1)
	defer n.waitCount.Add(-1)
	if count > maxNodeWaitRequests {
		return nil, request.After, clusterqueue.AssignmentDepth{}, clusterraft.ErrBusy
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	stop := context.AfterFunc(n.ctx, cancel)
	defer stop()

	data := make([]byte, 8, 9+len(packet))
	data = append(append(data, assignmentPollTag), packet...)
	id := groupFor(request.Queue, n.cfg.Shards)
	for {
		var local localAssignmentResult
		wire, err := n.tryRouteWithAssignment(ctx, id, data, routeWait, nil, &local)
		if ctx.Err() != nil {
			// A canceled poll ends with its context's error, not a routing one.
			local.release()
			return nil, request.After, clusterqueue.AssignmentDepth{}, ctx.Err()
		}
		if err != nil {
			local.release()
			return nil, request.After, clusterqueue.AssignmentDepth{}, err
		}
		if local.domainErr != nil {
			return nil, request.After, clusterqueue.AssignmentDepth{}, local.domainErr
		}
		var items []clusterqueue.Delivery
		var through clusterqueue.AttemptID
		var depth clusterqueue.AssignmentDepth
		if local.page != nil {
			page := local.page
			local.page = nil
			items, through = page.TakeItems(), page.Through
			depth = clusterqueue.AssignmentDepth{Ready: page.Ready, DeadLettering: page.DeadLettering}
		} else if items, through, depth, err = clusterqueue.DecodeAssignmentPageReady(wire, request); err != nil {
			return nil, request.After, clusterqueue.AssignmentDepth{}, err
		}
		if len(items) != 0 {
			return items, through, depth, nil
		}
		// Every flight past the cursor was settled before the page was read.
		// Skip the settled range and park again instead of returning no work.
		if through <= request.After {
			return nil, request.After, clusterqueue.AssignmentDepth{}, clusterqueue.ErrEmpty
		}
		request.After = through
		if packet, err = clusterqueue.EncodeAssignmentRequest(request); err != nil {
			return nil, request.After, clusterqueue.AssignmentDepth{}, err
		}
		data = append(append(data[:8], assignmentPollTag), packet...)
	}
}

// executeAssignmentPoll parks on the shard this node leads. The predicate and
// the capture run under Group.mu on applied state with no quorum fence: a
// leader applies only committed entries, so every flight it reports is in every
// later leader's log, and a poll for flights past a cursor cannot repeat what
// the consumer already took.
func (n *Node) executeAssignmentPoll(ctx context.Context, id uint64, packet []byte, local *localAssignmentResult) reply {
	request, err := clusterqueue.DecodeAssignmentRequest(packet)
	if err != nil || groupFor(request.Queue, n.cfg.Shards) != id {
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
	// per-peer attempt deadline, and release admission for other sessions.
	wait, cancel := context.WithTimeout(ctx, requestTimeout/5)
	defer cancel()
	body, err := group.WaitCaptured(wait, func(machine clusterraft.Machine) (bool, error) {
		// A new leader can trail the cluster until it applies an entry of its
		// own term. Before then its state may lack the session, the cursor's
		// flights or later settles, so it parks instead of answering.
		if !group.CurrentTermApplied() {
			return false, nil
		}
		readiness, ok := machine.(assignmentReadinessMachine)
		if !ok {
			return false, errInvalidWait
		}
		ready, err := readiness.AssignmentReady(request)
		if errors.Is(err, clusterqueue.ErrUnknownAttempt) || errors.Is(err, clusterqueue.ErrUnknownSession) {
			// The cursor is past the session's watermark, or the session is past
			// the last this state issued. Both came from committed state, which
			// a leader that has applied its own term holds, so this leader is
			// stale (deposed, not yet stepped down): send the poll on.
			return false, errStaleAssignmentLeader
		}
		if err != nil && assignmentResultError(err) {
			// Let the capture report the refusal through the page header.
			return true, nil
		}
		return ready, err
	}, func(machine clusterraft.Machine) (func() ([]byte, error), int, error) {
		if local != nil && n.SupportsOwnedPublishes() {
			return captureLocalAssignment(machine, request, group.ProcessReadAllowed(), local)
		}
		query, ok := machine.(interface {
			CaptureAssignmentPage(clusterqueue.AssignmentRequest) (func() ([]byte, error), int, error)
		})
		if !ok {
			return nil, 0, errInvalidWait
		}
		return query.CaptureAssignmentPage(request)
	})
	switch {
	case err == nil:
		return reply{body: body}
	case errors.Is(err, clusterraft.ErrNotLeader), errors.Is(err, clusterraft.ErrLeadershipLost):
		local.release()
		return reply{code: redirect, leader: group.Leader()}
	case errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil:
		return reply{code: waitIdle}
	case errors.Is(err, clusterraft.ErrBusy):
		return reply{code: busy}
	case errors.Is(err, errInvalidWait), errors.Is(err, errInvalidRead):
		return reply{code: invalidRead}
	default:
		local.release()
		if errors.Is(err, errStaleAssignmentLeader) {
			n.noteStaleAssignmentPoll(request)
		}
		return reply{code: unavailable}
	}
}

// captureLocalAssignment captures a page for a caller in this process. The page
// moves through local without a wire encoding. A domain refusal is delivered
// through local.domainErr instead of failing the capture, so it never reaches
// ReadCaptured's terminal-storage-failure path.
func captureLocalAssignment(machine clusterraft.Machine, request clusterqueue.AssignmentRequest, allowBorrow bool, local *localAssignmentResult) (func() ([]byte, error), int, error) {
	if query, ok := machine.(interface {
		CaptureLocalAssignmentPage(clusterqueue.AssignmentRequest, bool) (func() (*clusterqueue.BorrowedAssignmentPage, error), int, error)
	}); ok {
		encode, size, err := query.CaptureLocalAssignmentPage(request, allowBorrow)
		if err != nil {
			if assignmentResultError(err) {
				return func() ([]byte, error) { local.domainErr = err; return nil, nil }, 0, nil
			}
			return nil, 0, err
		}
		return func() ([]byte, error) {
			page, err := encode()
			if err != nil {
				return nil, err
			}
			local.page = page
			return nil, nil
		}, size, nil
	}
	// A legacy local machine keeps the same portable capture inside this one
	// authorized read, without selecting a second time.
	if query, ok := machine.(interface {
		CaptureAssignmentPage(clusterqueue.AssignmentRequest) (func() ([]byte, error), int, error)
	}); ok {
		return query.CaptureAssignmentPage(request)
	}
	return nil, 0, errInvalidRead
}
