package mqtt

import (
	"bufio"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// failingConn accepts writes until its budget runs out.
type failingConn struct {
	net.Conn
	writes int
}

func (c *failingConn) Write(b []byte) (int, error) {
	if c.writes == 0 {
		return 0, errors.New("connection lost")
	}
	c.writes--
	return len(b), nil
}

func (*failingConn) SetWriteDeadline(time.Time) error { return nil }

// The writer settles a session queue's QoS 0 delivery once written, so it
// must know exactly which packets of a failed batch reached the connection:
// coalesced small packets, a large one written alone, and a coalesced tail.
func TestWriteQueuedCountsPacketsWrittenBeforeError(t *testing.T) {
	small := func() *PublishPacket { return &PublishPacket{Topic: "t", Payload: []byte("x")} }
	packets := []*PublishPacket{
		small(), small(), {Topic: "t", Payload: make([]byte, 40<<10)}, small(), small(),
	}
	for writes, want := range []int{0, 2, 3} {
		session := &clientSession{conn: &failingConn{writes: writes}, outbox: newPublishOutbox(1), protocolLevel: ProtocolMQTT311}
		_, written, err := session.writeQueued(packets, nil)
		require.Error(t, err, "budget %d", writes)
		require.Equal(t, want, written, "budget %d", writes)
	}
	session := &clientSession{conn: &failingConn{writes: 3}, outbox: newPublishOutbox(1), protocolLevel: ProtocolMQTT311}
	_, written, err := session.writeQueued(packets, nil)
	require.NoError(t, err)
	require.Equal(t, len(packets), written)
}

// A session queue's QoS 0 is never dropped on a full outbox, as live QoS 0 is:
// the delivery fails, so the caller returns it to the queue, and it no longer
// holds the window.
func TestOfflineQoS0IsNotDroppedOnAFullOutbox(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()
	session := &clientSession{
		conn: server, outbox: newPublishOutbox(1), done: make(chan struct{}),
		offlineQoS0: make(map[uint64]struct{}),
	}
	require.True(t, session.outbox.push(&PublishPacket{Topic: "live"}))
	require.Error(t, deliverOfflineQoS0(session, "queued", nil, routed{}, &Properties{}, 7))
	require.Empty(t, session.offlineQoS0)
}

// Only a session queue's QoS 0 wakes the settlement worker; a live batch takes
// no lock on the fan-out path.
func TestSettleWrittenQoS0IgnoresLiveTraffic(t *testing.T) {
	woken := 0
	session := &clientSession{offlineWritten: func() { woken++ }}
	session.settleWrittenQoS0([]*PublishPacket{{Topic: "live"}, {Topic: "live", QoS: 1, PacketID: 1}})
	require.Zero(t, woken)
	require.Empty(t, session.offlineQoS0Sent)
	session.settleWrittenQoS0([]*PublishPacket{{Topic: "live"}, {Topic: "queued", offlineQoS0: 9}})
	require.Equal(t, 1, woken)
	require.Equal(t, []uint64{9}, session.offlineQoS0Sent)
}

// A reply never waits for a writer blocked on a client that is not reading:
// such a client may read only between its own writes, which the blocked reader
// would stop. Replies queued meanwhile go out first, in order (MQTT 4.6).
func TestReplyDoesNotWaitForABlockedWriter(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	session := &clientSession{conn: server, outbox: newPublishOutbox(1), protocolLevel: ProtocolMQTT311}
	session.writeMu.Lock() // the writer, blocked on the client
	returned := make(chan error, 2)
	go func() {
		returned <- session.writePacket(&PubAckPacket{PacketID: 1})
		returned <- session.writePacket(&PubAckPacket{PacketID: 2})
	}()
	for range 2 {
		select {
		case err := <-returned:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("a reply waited for the writer")
		}
	}
	session.writeMu.Unlock()
	go func() { returned <- session.writePacket(&PubAckPacket{PacketID: 3}) }()
	r := bufio.NewReader(client)
	for want := uint16(1); want <= 3; want++ {
		p, err := ReadPacket(r, ProtocolMQTT311, DefaultMaxPacketSize)
		require.NoError(t, err)
		require.Equal(t, want, p.(*PubAckPacket).PacketID, "replies keep their order")
	}
	require.NoError(t, <-returned)
}

// The writer writes replies queued while the socket was held even when no
// PUBLISH follows them.
func TestWriterFlushesQueuedReplies(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()
	session := &clientSession{
		conn: server, outbox: newPublishOutbox(1), protocolLevel: ProtocolMQTT311, done: make(chan struct{}),
	}
	session.startWriter()
	defer func() { session.close(); session.writerWg.Wait() }()
	session.writeMu.Lock()
	require.NoError(t, session.writePacket(&PubAckPacket{PacketID: 1}))
	session.writeMu.Unlock()
	require.NoError(t, client.SetReadDeadline(time.Now().Add(5*time.Second)))
	p, err := ReadPacket(bufio.NewReader(client), ProtocolMQTT311, DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, uint16(1), p.(*PubAckPacket).PacketID)
}

// A large payload written with writev goes behind the replies queued while
// the socket was held, as every other write does.
func TestVectoredWriteFlushesQueuedRepliesFirst(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	session := &clientSession{conn: server, outbox: newPublishOutbox(1), protocolLevel: ProtocolMQTT311, vectored: true}
	session.writeMu.Lock()
	require.NoError(t, session.writePacket(&PubAckPacket{PacketID: 1}))
	session.writeMu.Unlock()
	written := make(chan error, 1)
	go func() {
		_, _, err := session.writeQueued([]*PublishPacket{{Topic: "big", Payload: make([]byte, writevPayloadBytes)}}, nil)
		written <- err
	}()
	require.NoError(t, client.SetReadDeadline(time.Now().Add(5*time.Second)))
	r := bufio.NewReader(client)
	p, err := ReadPacket(r, ProtocolMQTT311, DefaultMaxPacketSize)
	require.NoError(t, err)
	require.IsType(t, &PubAckPacket{}, p, "the queued reply is written first")
	p, err = ReadPacket(r, ProtocolMQTT311, DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, "big", p.(*PublishPacket).Topic)
	require.NoError(t, <-written)
}
