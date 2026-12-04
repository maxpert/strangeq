package server

import (
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// TestQueuedAcksCommitWhileBorrowedReadStalls checks that a custodian read that blocks for seconds
// (a route retrying through an outage) must not hold queued acks for as long. They commit within about
// 1 s of being acked, wherever in the retry cycle they arrive. 8.8 s lands in the 1 s backoff sleep
// that follows the seventh read.
func TestQueuedAcksCommitWhileBorrowedReadStalls(t *testing.T) {
	for _, offset := range []time.Duration{1700 * time.Millisecond, 2200 * time.Millisecond, 2700 * time.Millisecond, 8800 * time.Millisecond} {
		t.Run(offset.String(), func(t *testing.T) {
			t.Parallel()
			r := newBorrowRig(t, 8, 1<<10, packRaw, false)
			r.publish(r.envs[:5]...)
			c := r.consumer(10, false)
			wire := protocol.NewChannel(1, nil)
			var wireTags []uint64
			for i := range 5 {
				message := nextDelivery(t, c, 3*time.Second)
				require.NotNil(t, message, "delivery %d", i)
				w := wire.NextWireTag()
				wire.TrackDelivery(w, message.DeliveryTag, c.ID, false)
				wireTags = append(wireTags, w)
			}
			r.db.mu.Lock()
			session := r.db.consumers[c.ID].session
			r.db.mu.Unlock()
			require.EqualValues(t, 5, session.holds.Load())

			r.df.setStall(true)
			r.publish(r.envs[5:]...)
			require.Eventually(t, func() bool { return session.holds.Load() == 8 }, 2*time.Second, 5*time.Millisecond)
			time.Sleep(offset)

			for _, w := range wireTags {
				ref, ok := wire.ResolveWireTag(w)
				require.True(t, ok)
				outcome, count := r.db.queueSettle(wire, []uint64{w}, ref, clusterqueue.AckMessage, false, []int64{0})
				require.Equal(t, settleQueued, outcome)
				require.Equal(t, 1, count)
			}
			start := time.Now()
			require.Eventually(t, func() bool { return session.holds.Load() == 3 }, 1200*time.Millisecond, 10*time.Millisecond,
				"the five acks commit while the custodian read is stuck")
			t.Logf("acks committed %v after being queued", time.Since(start))
			r.df.setStall(false)
			for i := range 3 {
				require.NotNil(t, nextDelivery(t, c, 12*time.Second), "borrowed delivery %d after recovery", i)
			}
		})
	}
}
