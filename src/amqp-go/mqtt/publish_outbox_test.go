package mqtt

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// len counts the packets queued for the writer.
func (o *publishOutbox) len() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.queue)
}

// pop takes the oldest queued packet, waiting up to wait for one; nil if none
// arrived. Tests that call it run no writer, so it is the only reader.
func (o *publishOutbox) pop(wait time.Duration) *PublishPacket {
	deadline := time.NewTimer(wait)
	defer deadline.Stop()
	for {
		o.mu.Lock()
		if len(o.queue) > 0 {
			pkt := o.queue[0]
			o.queue = o.queue[1:]
			o.mu.Unlock()
			return pkt
		}
		o.mu.Unlock()
		select {
		case <-o.signal:
		case <-deadline.C:
			return nil
		}
	}
}

// outboxNext is the next packet queued for sess, failing the test if none
// arrives within a few seconds.
func outboxNext(t *testing.T, sess *clientSession) *PublishPacket {
	t.Helper()
	pkt := sess.outbox.pop(5 * time.Second)
	require.NotNil(t, pkt, "no PUBLISH was queued for the session")
	return pkt
}

func TestPublishOutboxGrowsOnlyAsPacketsArrive(t *testing.T) {
	o := newPublishOutbox(defaultOutboxSize + 2000)
	require.Zero(t, cap(o.queue), "a large window allocates nothing up front")
	for i := range defaultOutboxSize + 2000 {
		require.True(t, o.push(&PublishPacket{PacketID: uint16(i + 1)}), "packet %d fits", i)
	}
	require.False(t, o.push(&PublishPacket{QoS: 1}), "one past the limit is refused")
	queued := o.takeAll(nil)
	require.Len(t, queued, defaultOutboxSize+2000)
	for i, pkt := range queued {
		require.Equal(t, uint16(i+1), pkt.PacketID, "FIFO order")
	}
	require.True(t, o.push(&PublishPacket{}), "taking the queue frees the room")
}
