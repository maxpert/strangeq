package server

import (
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

func (r *sessionRig) reject(i int) {
	r.h.push(encodeRejectFrame(r.t, r.h.ch.ID, r.tags[i], false))
}

// A rejecting consumer's claim joins the window behind its drops instead of
// waiting for them to commit, as an ack's claim rides on the ack.
func TestSessionWindowClaimRidesBehindDrops(t *testing.T) {
	r := newSessionRig(t, plainSubmitter, clusterqueue.MachineVersionPipelines, 8, 40)
	release := r.rt.holdReplies()
	t.Cleanup(release)

	r.reject(0)
	r.inflight(2)
	proposed := r.rt.inOrder()
	require.Len(t, proposed, 2)
	require.Equal(t, clusterqueue.DropMessage, proposed[0].Kind)
	require.Equal(t, clusterqueue.ClaimBatch, proposed[1].Kind)
	require.EqualValues(t, 1, proposed[1].ClaimLimit, "the claim takes only the credit the drop frees")
	time.Sleep(20 * time.Millisecond)
	require.EqualValues(t, 2, r.rt.inflight.Load(), "the drop freed one credit, so there is one claim")

	release()
	r.read(1)
	require.Equal(t, "m08", r.bodies[8], "the claimed delivery arrives once the claim commits")
	require.Eventually(t, func() bool {
		ready, unacked := r.state()
		return ready == 40-9 && unacked == 8
	}, 2*time.Second, time.Millisecond)
	require.EqualValues(t, 8, r.holds())
}

// A second reject's claim joins the window while the first claim is still in
// flight, so a rejecting consumer of large bodies isn't held to one claim's
// bytes per commit.
func TestSessionWindowTwoClaimsRideBehindDrops(t *testing.T) {
	r := newSessionRig(t, plainSubmitter, clusterqueue.MachineVersionPipelines, 8, 40)
	release := r.rt.holdReplies()
	t.Cleanup(release)

	r.reject(0)
	r.inflight(2)
	r.reject(1)
	r.inflight(4)
	proposed := r.rt.inOrder()
	require.Len(t, proposed, 4)
	for i, kind := range []clusterqueue.QueueCommandKind{clusterqueue.DropMessage, clusterqueue.ClaimBatch, clusterqueue.DropMessage, clusterqueue.ClaimBatch} {
		require.Equal(t, kind, proposed[i].Kind, "command %d", i)
	}
	require.EqualValues(t, 1, proposed[1].ClaimLimit)
	require.EqualValues(t, 1, proposed[3].ClaimLimit, "the second claim takes only the credit the second drop frees")

	release()
	r.read(2)
	require.Equal(t, []string{"m08", "m09"}, r.bodies[8:], "the claims deliver in order")
	require.Eventually(t, func() bool {
		ready, unacked := r.state()
		return ready == 40-10 && unacked == 8
	}, 2*time.Second, time.Millisecond)
	require.EqualValues(t, 8, r.holds())
}

// At most clusterRefillClaims refill claims ride behind drops, and a claim the
// dispatcher issued itself, or one riding acks, still stops them.
func TestSessionWindowRefillClaimsAreCapped(t *testing.T) {
	r := newSessionRig(t, plainSubmitter, clusterqueue.MachineVersionPipelines, 8, 40)
	s := r.session
	flight := func(kind clusterqueue.QueueCommandKind, refill bool) *sessionFlight {
		command := clusterqueue.QueueCommand{Kind: kind}
		if kind == clusterqueue.SettleBatch {
			command.Settlement = clusterqueue.DropMessage
		}
		return &sessionFlight{command: command, refill: refill}
	}
	drops := flight(clusterqueue.SettleBatch, false)
	refill := flight(clusterqueue.ClaimBatch, true)
	for name, tc := range map[string]struct {
		window []*sessionFlight
		rides  bool
	}{
		"drops alone":              {[]*sessionFlight{drops}, true},
		"one refill claim":         {[]*sessionFlight{drops, refill}, true},
		"two refill claims":        {[]*sessionFlight{drops, refill, refill}, false},
		"a dispatcher claim":       {[]*sessionFlight{drops, flight(clusterqueue.ClaimBatch, false)}, false},
		"a claim riding acks":      {[]*sessionFlight{drops, flight(clusterqueue.AckAndClaim, false)}, false},
		"a refill claim, no drops": {[]*sessionFlight{refill, flight(clusterqueue.AckMessage, false)}, false},
	} {
		s.mu.Lock()
		saved := s.window
		s.window = tc.window
		rides := s.claimRidesDropsLocked()
		s.window = saved
		s.mu.Unlock()
		require.Equal(t, tc.rides, rides, name)
	}
}

// Many rejects in a row never claim past the credit the drops before them free.
func TestSessionWindowClaimBehindDropsNeverOverClaims(t *testing.T) {
	r := newSessionRig(t, plainSubmitter, clusterqueue.MachineVersionPipelines, 8, 80)
	r.rt.latency = 300 * time.Microsecond
	for i := range 8 {
		r.reject(i)
	}
	for n := 8; n < 72; n++ {
		r.read(1)
		r.reject(n)
	}
	require.Eventually(t, func() bool {
		ready, unacked := r.state()
		return ready+unacked == 80-72 && unacked <= 8
	}, 5*time.Second, time.Millisecond)
	granted, dropped := 8, 0
	for _, c := range r.rt.inOrder() {
		switch c.Kind {
		case clusterqueue.DropMessage:
			dropped++
		case clusterqueue.SettleBatch:
			dropped += len(c.Attempts)
		case clusterqueue.ClaimBatch:
			require.LessOrEqual(t, int(c.ClaimLimit), 8-granted+dropped, "claim %d past the credit", c.Sequence)
			granted += int(c.ClaimLimit)
		}
	}
	require.EqualValues(t, 72, len(r.bodies))
	seen := map[string]bool{}
	for _, body := range r.bodies {
		require.False(t, seen[body], "delivered twice: %s", body)
		seen[body] = true
	}
}
