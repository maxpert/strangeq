package broker

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// tx_frontier_race_test.go guards the transactional publish path against a
// delivery-frontier race.
//
// The hazard: if PublishMessageTx minted its delivery tag lock-free (outside
// FrontierReserve), the tag would sit in a transaction buffer while a concurrent
// PublishMessage reserved a higher tag, stored it and advanced head past the
// buffered one. The consumer would claim the lower tag, miss it in storage (the
// tx message is still only in the buffer) and gap-skip it. When the tx later
// committed and made the tag visible, waiting would be incremented for a tag the
// consumer's tail had already passed, a permanent WaitingCount leak.
//
// The rule that prevents it: PublishMessageTx reserves the tag on the frontier at
// stage time via FrontierReserve, minting inside the callback as PublishMessage
// does. The deferred closure calls FrontierComplete(tag, true) on commit or
// FrontierComplete(tag, false) on abort, which releases the slot for a message
// that was never stored. A concurrent publish's FrontierComplete can then never
// advance head past the tx's pending tag, so the consumer can't claim and
// gap-skip it before commit.

// TestFrontierFlip_TxSibling_NoStrand reproduces the tx-path race
// deterministically: a tx publish (staged via ExecuteAtomic's buffered
// txnStore, not yet in real storage) races a concurrent non-tx PublishMessage
// to the same queue with a live consumer. FrontierReserve at stage time holds
// head at the tx tag until commit, so the consumer never claims it early (and
// never gap-skips it, which would strand the tag with a permanent WaitingCount
// leak). After full drain, WaitingCount and InflightCount must both be zero.
//
// The reproduction is deterministic (no probabilistic race): the buffered
// txnStore keeps the tx message out of real storage until ExecuteAtomic
// commits, and the concurrent PublishMessage + consumer drain both run inside
// the callback, before the post-commit deferred closures fire.
func TestFrontierFlip_TxSibling_NoStrand(t *testing.T) {
	b, cleanup := createTestBroker(t)
	defer cleanup()

	const qname = "q"
	_, err := b.DeclareQueue(qname, true, false, false, nil)
	require.NoError(t, err)
	qs := b.getOrCreateQueueState(qname)

	msgs := make(chan *protocol.Delivery, 256)
	var delivered atomic.Int64
	drainerDone := make(chan struct{})
	go func() {
		defer close(drainerDone)
		for range msgs {
			delivered.Add(1)
		}
	}()
	cons := &protocol.Consumer{Tag: "c", Queue: qname, NoAck: true, Messages: msgs}
	require.NoError(t, registerConsumer(b, qname, "c", cons))

	var deferred []func(bool)
	txMsg := &protocol.Message{RoutingKey: qname, Body: []byte("t"), DeliveryMode: 1}
	err = b.storage.ExecuteAtomic(func(txnStore interfaces.Storage) error {
		d, err := b.PublishMessageTx(txnStore, "", qname, txMsg)
		if err != nil {
			return err
		}
		deferred = d

		racingMsg := &protocol.Message{RoutingKey: qname, Body: []byte("x"), DeliveryMode: 1}
		if err := b.PublishMessage("", qname, racingMsg); err != nil {
			return err
		}

		require.Eventually(t, func() bool {
			return qs.tail.Load() >= qs.head.Load()
		}, 10*time.Second, 100*time.Microsecond, "consumer did not drain the visible range")

		return nil
	})
	require.NoError(t, err)

	for _, f := range deferred {
		f(true)
	}

	require.Eventually(t, func() bool {
		return qs.tail.Load() >= qs.head.Load()
	}, 10*time.Second, time.Millisecond, "consumer did not catch up after post-commit visibility")

	require.NoError(t, b.UnregisterConsumer("c"))
	close(msgs)
	<-drainerDone

	require.Zero(t, qs.WaitingCount(), "tx path must not leak WaitingCount (transient-vs-tx race)")
	require.Zero(t, qs.InflightCount(), "tx path must not leak InflightCount")
}

// TestFrontierFlip_TxAbort_ReleasesFrontierSlot verifies the abort path: when a
// transaction is rolled back after staging, the deferred closure must call
// FrontierComplete(tag, false) to release the frontier slot. Without this, the
// tag stays pending on the frontier forever, blocking all later publishes to the
// queue and leaking the slot. After abort, the consumer claims the released tag,
// GetMessage misses (rolled back, not in real storage), and gap-skips it: no
// leak.
func TestFrontierFlip_TxAbort_ReleasesFrontierSlot(t *testing.T) {
	b, cleanup := createTestBroker(t)
	defer cleanup()

	const qname = "q"
	_, err := b.DeclareQueue(qname, true, false, false, nil)
	require.NoError(t, err)
	qs := b.getOrCreateQueueState(qname)

	msgs := make(chan *protocol.Delivery, 256)
	var delivered atomic.Int64
	drainerDone := make(chan struct{})
	go func() {
		defer close(drainerDone)
		for range msgs {
			delivered.Add(1)
		}
	}()
	cons := &protocol.Consumer{Tag: "c", Queue: qname, NoAck: true, Messages: msgs}
	require.NoError(t, registerConsumer(b, qname, "c", cons))

	var deferred []func(bool)
	txMsg := &protocol.Message{RoutingKey: qname, Body: []byte("t"), DeliveryMode: 1}
	err = b.storage.ExecuteAtomic(func(txnStore interfaces.Storage) error {
		d, err := b.PublishMessageTx(txnStore, "", qname, txMsg)
		if err != nil {
			return err
		}
		deferred = d
		return errors.New("test abort")
	})
	require.Error(t, err)

	for _, f := range deferred {
		f(false)
	}

	require.Eventually(t, func() bool {
		return qs.tail.Load() >= qs.head.Load()
	}, 10*time.Second, time.Millisecond, "consumer did not drain after tx abort")

	require.NoError(t, b.UnregisterConsumer("c"))
	close(msgs)
	<-drainerDone

	require.Zero(t, qs.WaitingCount(), "tx abort must not leak WaitingCount")
	require.Zero(t, qs.InflightCount(), "tx abort must not leak InflightCount")
}
