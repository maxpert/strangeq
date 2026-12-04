package cluster

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

// openExpiryNode opens a lone node over one queue shard with the broker's
// session sweep, inside the caller's synctest bubble.
func openExpiryNode(t *testing.T) *Node {
	t.Helper()
	cfg := localTestConfig(t)
	cfg.NewMachine = func(uint64) clusterraft.Machine { return queueMachine{&clusterqueue.Machine{}} }
	cfg.ExpiryCommand = func(now time.Time) []byte {
		request, _ := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.ExpireSessions, Deadline: now.UnixNano()})
		return request
	}
	n, err := OpenLocal(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, n.Close()) })
	require.Eventually(t, func() bool { return n.Ready() == nil }, 10*time.Second, time.Millisecond)
	return n
}

func declareTTLQueue(t *testing.T, n *Node, queue string, ttlMS int64) clusterqueue.QueueID {
	t.Helper()
	spec := clusterqueue.QueueSpec{Durable: true}
	if ttlMS > 0 {
		spec.Policy = &clusterqueue.QueuePolicySpec{MessageTTLMS: ttlMS, HasMessageTTL: true}
	}
	return submitCommand(t, n, clusterqueue.QueueCommand{
		Kind: clusterqueue.DeclareQueue, Queue: queue, QueueSpec: spec, NowUnixNS: time.Now().UnixNano(),
	}).Queue.Incarnation
}

// publishExpiring publishes one message at now; expiresInMS > 0 sets its
// expiration property.
func publishExpiring(t *testing.T, n *Node, queue string, inc clusterqueue.QueueID, now time.Time, expiresInMS int64) {
	t.Helper()
	c := clusterqueue.QueueCommand{
		Kind: clusterqueue.PublishMessage, Queue: queue, Incarnation: inc, Body: []byte(queue), NowUnixNS: now.UnixNano(),
	}
	if expiresInMS > 0 {
		c.PublishTTL = &clusterqueue.PublishTTL{ExpiresAtUnixMS: now.UnixMilli() + expiresInMS}
	}
	submitCommand(t, n, c)
}

// readyDepth reads a queue's ready count. The describe carries no clock, so
// it expires nothing itself.
func readyDepth(t *testing.T, n *Node, queue string) uint64 {
	t.Helper()
	return submitCommand(t, n, clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: queue}).Queue.Ready
}

// An idle queue's head leaves at its own expiry instant, as RabbitMQ's
// rabbit_fifo arms an expire_msgs timer for the next message's expiry and
// expires it when the timer fires, not at the next 5 s session sweep. The
// 300 ms message on a 10 s queue leaves before the 1 s control published
// ahead of it, and each head that replaces an expired one leaves at its own
// instant. Time is synctest's, so every instant is exact.
func TestIdleQueueHeadExpiresAtItsTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := openExpiryNode(t)
		control := declareTTLQueue(t, n, "control", 1000)
		short := declareTTLQueue(t, n, "short", 10_000)
		pair := declareTTLQueue(t, n, "pair", 0)

		start := time.Now()
		publishExpiring(t, n, "control", control, start, 0)
		publishExpiring(t, n, "short", short, start, 300)
		publishExpiring(t, n, "pair", pair, start, 400)
		publishExpiring(t, n, "pair", pair, start, 700)

		depthsAt := func(ms int64, control, short, pair uint64) {
			t.Helper()
			time.Sleep(time.Until(start.Add(time.Duration(ms) * time.Millisecond)))
			synctest.Wait()
			require.Equal(t, []uint64{control, short, pair},
				[]uint64{readyDepth(t, n, "control"), readyDepth(t, n, "short"), readyDepth(t, n, "pair")},
				"ready depths of control (1 s queue TTL), short (300 ms) and pair (400 ms, 700 ms) at +%d ms", ms)
		}
		depthsAt(299, 1, 1, 2)
		depthsAt(300, 1, 0, 2)
		depthsAt(399, 1, 0, 2)
		depthsAt(400, 1, 0, 1)
		depthsAt(699, 1, 0, 1)
		depthsAt(700, 1, 0, 0)
		depthsAt(999, 1, 0, 0)
		depthsAt(1000, 0, 0, 0)
	})
}

// proposals records what expiry timers propose: queue@clock in ms past start.
type proposals struct {
	mu    sync.Mutex
	start time.Time
	got   []string
}

func (p *proposals) propose(_ context.Context, data []byte) {
	c, err := clusterqueue.DecodeCommand(data)
	if err != nil || c.Kind != clusterqueue.ExpireMessages {
		panic(fmt.Sprintf("proposed %v, %v", c.Kind, err))
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.got = append(p.got, fmt.Sprintf("%s#%d@%d", c.Queue, c.Incarnation, time.Unix(0, c.NowUnixNS).Sub(p.start).Milliseconds()))
}

// take returns the proposals since the last take, once every timer due by now has run.
func (p *proposals) take() []string {
	synctest.Wait()
	p.mu.Lock()
	defer p.mu.Unlock()
	got := p.got
	p.got = nil
	return got
}

// A replica's head timers fire at the head's instant and propose
// ExpireMessages for that queue at it. A head that moves is fired at its new
// instant, not its old one, and a head that is gone is not fired. A follower's
// timers are stopped; gaining the lead arms them again and fires at once the
// heads that fell due meanwhile. That is StrangeQ's own, more eager rule:
// RabbitMQ 4.4.1's state_enter(leader) arms no timer (rabbit_fifo.erl:1167-1190),
// so its new leader expires nothing until its next command arms timer_effect.
func TestExpiryTimersFireAtTheHeadInstantOnTheLeader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		p := &proposals{start: start}
		timers := &expiryTimers{ctx: t.Context(), propose: p.propose, heads: map[string]*headTimer{}}
		defer timers.close()
		ms := func(d int64) int64 { return start.Add(time.Duration(d) * time.Millisecond).UnixMilli() }
		until := func(d int64) { time.Sleep(time.Until(start.Add(time.Duration(d) * time.Millisecond))) }

		timers.HeadExpiry("a", 1, ms(100))
		timers.HeadExpiry("b", 2, ms(200))
		timers.HeadExpiry("c", 3, ms(150))
		timers.HeadExpiry("b", 2, ms(250)) // b's head moved later
		timers.HeadExpiry("c", 3, 0)       // c emptied
		until(99)
		require.Empty(t, p.take())
		until(100)
		require.Equal(t, []string{"a#1@100"}, p.take(), "before maintain names the leader, the timers run")
		until(249)
		require.Empty(t, p.take(), "b's old instant and c's are not fired")
		until(250)
		require.Equal(t, []string{"b#2@250"}, p.take())

		timers.lead(false)
		timers.HeadExpiry("a", 1, ms(300))
		timers.HeadExpiry("b", 2, ms(400))
		until(350)
		require.Empty(t, p.take(), "a follower proposes nothing")
		timers.lead(true)
		require.Equal(t, []string{"a#1@350"}, p.take(), "the new leader fires the head that fell due at once")
		until(400)
		require.Equal(t, []string{"b#2@400"}, p.take(), "and the rest at their instants")
	})
}
