package cluster

import (
	"context"
	"errors"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterauth"
	"github.com/maxpert/amqp-go/internal/clusterraft"
)

// authGroupID is the reserved Raft group ID for the optional replicated
// authentication and authorization state machine (sibling to catalogID).
const authGroupID = ^uint64(1)

// ErrAuthGroupDisabled is returned by SubmitAuth when the node was opened
// without Config.EnableAuthGroup.
var ErrAuthGroupDisabled = errors.New("cluster auth group is not enabled")

func (n *Node) initAuthMachine() {
	if !n.cfg.EnableAuthGroup {
		return
	}
	if n.cfg.AuthOnChange != nil {
		fn := n.cfg.AuthOnChange
		n.authOnChange.Store(&fn)
	}
	n.authMachine = clusterauth.NewMachine(func(ev clusterauth.ChangeEvent) {
		if fn := n.authOnChange.Load(); fn != nil {
			(*fn)(ev)
		}
	})
}

// AuthMachine returns the local replicated auth state machine, or nil when
// Config.EnableAuthGroup is false.
func (n *Node) AuthMachine() *clusterauth.Machine {
	return n.authMachine
}

// SetAuthOnChange installs or clears the callback invoked after every
// committed mutation or snapshot restore on the auth state machine.
// The callback runs on the Raft apply goroutine and must not block.
func (n *Node) SetAuthOnChange(fn func(clusterauth.ChangeEvent)) {
	if fn == nil {
		n.authOnChange.Store(nil)
		return
	}
	n.authOnChange.Store(&fn)
}

// SubmitAuth proposes an encoded clusterauth.Command through the auth Raft
// group and returns the encoded clusterauth.Reply from Machine.Apply.
func (n *Node) SubmitAuth(ctx context.Context, cmd []byte) ([]byte, error) {
	if n.authMachine == nil {
		return nil, ErrAuthGroupDisabled
	}
	if err := n.Ready(); err != nil {
		return nil, err
	}
	return n.submit(ctx, authGroupID, cmd)
}

func (n *Node) ensureLocalAuth(v view) {
	if !n.cfg.EnableAuthGroup {
		return
	}
	p := v.Catalog
	p.Group = authGroupID
	n.ensureLocal(v, p)
}

// reconcileAuth keeps the auth Raft group's voter set aligned with the catalog
// target voters without reporting placement changes back into the catalog.
func (n *Node) reconcileAuth(g *clusterraft.Group) {
	st := g.Status()
	if st.Leader != n.cfg.Peer.ID || len(st.Voters) < 1 {
		return
	}
	v := n.view()
	wanted := desiredMembers(v, authGroupID)
	ctx, cancel := context.WithTimeout(n.ctx, 2*time.Second)
	defer cancel()

	for _, learner := range st.Learners {
		if !contains(wanted, learner) {
			_ = g.Remove(ctx, learner)
		} else if g.CaughtUp(learner) {
			_ = g.Promote(ctx, learner)
		}
		return
	}
	if len(st.Voters) > len(wanted) {
		for _, voter := range st.Voters {
			if voter != st.Leader && !contains(wanted, voter) {
				_ = g.Remove(ctx, voter)
				return
			}
		}
		for _, target := range wanted {
			if target != st.Leader && !v.isDraining(target) && !n.excludedPeer(target) && g.CaughtUp(target) {
				_ = g.TransferLeadership(ctx, target)
				return
			}
		}
		return
	}
	for _, target := range wanted {
		if !contains(st.Voters, target) {
			_ = g.AddLearner(ctx, target)
			return
		}
	}
	if v.isDraining(st.Leader) {
		for _, target := range wanted {
			if target != st.Leader && !v.isDraining(target) && !n.excludedPeer(target) && g.CaughtUp(target) {
				_ = g.TransferLeadership(ctx, target)
				return
			}
		}
	}
}
