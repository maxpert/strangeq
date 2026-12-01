package server

import (
	"testing"

	"github.com/maxpert/amqp-go/broker"
	amqperrors "github.com/maxpert/amqp-go/errors"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func testConsumerForConn(connID, queue string, exclusive bool) *protocol.Consumer {
	conn := &protocol.Connection{ID: connID}
	ch := &protocol.Channel{ID: 1, Connection: conn}
	return &protocol.Consumer{
		Tag:           "tag-" + connID,
		ID:            protocol.NewConsumerID(),
		Channel:       ch,
		Queue:         queue,
		Exclusive:     exclusive,
		PrefetchCount: 10,
		Messages:      make(chan *protocol.Delivery, 16),
		Cancel:        make(chan struct{}, 1),
	}
}

func TestClusterBroker_ExclusiveQueueAnd405Mapping(t *testing.T) {
	state := &localClusterMachine{}
	b := NewClusterBroker(state)

	q, _, _, err := b.DeclareQueueWithOwner("excl-q", false, false, true, nil, "conn-1")
	require.NoError(t, err)
	require.True(t, q.Exclusive)
	require.Equal(t, "conn-1", q.OwnerConnID)
	require.Equal(t, []string{"excl-q"}, b.GetQueuesOwnedByConnection("conn-1"))

	// Publish a message so purge has work to do.
	require.NoError(t, b.PublishMessage("", "excl-q", &protocol.Message{Body: []byte("hello")}))

	// Another connection receives broker.ErrQueueLocked (405 RESOURCE_LOCKED) on all exclusive ops.
	assertLocked405 := func(err error) {
		t.Helper()
		require.ErrorIs(t, err, broker.ErrQueueLocked)
		code, _, ok := brokerErrorReply(err)
		require.True(t, ok)
		require.Equal(t, uint16(amqperrors.ResourceLocked), code)
	}

	_, _, _, err = b.DeclareQueueWithOwner("excl-q", false, false, true, nil, "conn-2")
	assertLocked405(err)

	_, _, _, err = b.QueueDeclarePassiveWithOwner("excl-q", "conn-2")
	assertLocked405(err)

	_, err = b.PurgeQueueWithOwner("excl-q", "conn-2")
	assertLocked405(err)

	_, err = b.DeleteQueueWithOwner("excl-q", false, false, "conn-2")
	assertLocked405(err)

	c2 := testConsumerForConn("conn-2", "excl-q", false)
	assertLocked405(b.registerConsumer("excl-q", c2.ID, c2))

	_, _, _, err = b.GetMessageForGetOwned("excl-q", true, "conn-2")
	assertLocked405(err)

	// Owning connection can passive-declare, consume, purge, and delete.
	_, _, _, err = b.QueueDeclarePassiveWithOwner("excl-q", "conn-1")
	require.NoError(t, err)

	c1 := testConsumerForConn("conn-1", "excl-q", false)
	require.NoError(t, b.registerConsumer("excl-q", c1.ID, c1))
	require.NoError(t, b.UnregisterConsumer(c1.ID))

	purged, err := b.PurgeQueueWithOwner("excl-q", "conn-1")
	require.NoError(t, err)
	require.Equal(t, 1, purged)

	_, err = b.DeleteQueueWithOwner("excl-q", false, false, "conn-1")
	require.NoError(t, err)
	require.Empty(t, b.GetQueuesOwnedByConnection("conn-1"))
}

// A consume that conflicts with an exclusive consumer is 403 ACCESS_REFUSED
// "in exclusive use", not 405: rabbit_classic_queue.erl consume/3 maps
// exclusive_consume_unavailable to access_refused. 405 belongs to exclusive
// queues (TestClusterBroker_ExclusiveQueueAnd405Mapping).
func TestClusterBroker_ExclusiveConsumer403Mapping(t *testing.T) {
	state := &localClusterMachine{}
	b := NewClusterBroker(state)

	_, err := b.DeclareQueue("shared-q", true, false, false, nil)
	require.NoError(t, err)

	c1 := testConsumerForConn("conn-1", "shared-q", true)
	require.NoError(t, b.registerConsumer("shared-q", c1.ID, c1))

	// Both non-exclusive and exclusive second consumers fail with 403 ACCESS_REFUSED.
	c2 := testConsumerForConn("conn-2", "shared-q", false)
	err = b.registerConsumer("shared-q", c2.ID, c2)
	code, text, ok := brokerErrorReply(err)
	require.True(t, ok)
	require.Equal(t, uint16(amqperrors.AccessRefused), code)
	require.Equal(t, "ACCESS_REFUSED - queue 'shared-q' in vhost '/' in exclusive use", text)

	c3 := testConsumerForConn("conn-3", "shared-q", true)
	err = b.registerConsumer("shared-q", c3.ID, c3)
	require.ErrorContains(t, err, "queue 'shared-q' in vhost '/' in exclusive use")

	// Releasing c1 unlocks the queue for c2.
	require.NoError(t, b.UnregisterConsumer(c1.ID))
	require.NoError(t, b.registerConsumer("shared-q", c2.ID, c2))
	require.NoError(t, b.UnregisterConsumer(c2.ID))
}

func TestClusterBroker_AutoDeleteQueueLifecycle(t *testing.T) {
	state := &localClusterMachine{}
	b := NewClusterBroker(state)

	q, _, _, err := b.DeclareQueueWithCounts("ad-q", true, true, false, nil)
	require.NoError(t, err)
	require.True(t, q.AutoDelete)

	c1 := testConsumerForConn("conn-1", "ad-q", false)
	require.NoError(t, b.registerConsumer("ad-q", c1.ID, c1))

	_, _, consumers, err := b.QueueDeclarePassiveWithCounts("ad-q")
	require.NoError(t, err)
	require.Equal(t, uint32(1), consumers)

	// Unregistering the last consumer deletes the auto-delete queue.
	require.NoError(t, b.UnregisterConsumer(c1.ID))
	_, _, _, err = b.QueueDeclarePassiveWithCounts("ad-q")
	require.ErrorIs(t, err, interfaces.ErrQueueNotFound)
}

func TestClusterServer_ExclusiveQueueRemovedOnOwnerDisconnect(t *testing.T) {
	state := &localClusterMachine{}
	cb := NewClusterBroker(state)
	srv := &Server{
		Broker:      cb,
		Log:         zap.NewNop(),
		Connections: make(map[string]*protocol.Connection),
	}

	conn1 := &protocol.Connection{ID: "owner-conn"}
	conn2 := &protocol.Connection{ID: "other-conn"}
	srv.Connections[conn1.ID] = conn1
	srv.Connections[conn2.ID] = conn2

	_, _, _, err := cb.DeclareQueueWithOwner("owner-excl-q", false, false, true, nil, conn1.ID)
	require.NoError(t, err)
	require.Equal(t, []string{"owner-excl-q"}, cb.GetQueuesOwnedByConnection(conn1.ID))

	// Other connection is locked out while owner is connected.
	_, _, _, err = cb.QueueDeclarePassiveWithOwner("owner-excl-q", conn2.ID)
	require.ErrorIs(t, err, broker.ErrQueueLocked)

	// Owner disconnects -> cleanupConnection deletes the exclusive queue.
	srv.cleanupConnection(conn1)

	require.Empty(t, cb.GetQueuesOwnedByConnection(conn1.ID))
	_, _, _, err = cb.QueueDeclarePassiveWithCounts("owner-excl-q")
	require.ErrorIs(t, err, interfaces.ErrQueueNotFound)

	// Another connection can now declare a queue with the same name.
	_, _, _, err = cb.DeclareQueueWithOwner("owner-excl-q", false, false, true, nil, conn2.ID)
	require.NoError(t, err)
	srv.cleanupConnection(conn2)
	_, _, _, err = cb.QueueDeclarePassiveWithCounts("owner-excl-q")
	require.ErrorIs(t, err, interfaces.ErrQueueNotFound)
}
