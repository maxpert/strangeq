package transaction

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stubAtomicStorage implements interfaces.AtomicStorage for testing staged
// atomic execution without a storage engine.
type stubAtomicStorage struct{}

func (stubAtomicStorage) ExecuteAtomic(operations func(txnStorage interfaces.Storage) error) error {
	return operations(nil)
}

// recordingStagedExecutor implements TransactionExecutor and txStagingExecutor,
// recording the exact order of staged publish-visibility callbacks vs live
// settlement calls.
type recordingStagedExecutor struct {
	mu             sync.Mutex
	log            []string
	failOnExchange string
	settledTags    map[uint64]bool
}

func (r *recordingStagedExecutor) ExecutePublish(exchange, routingKey string, message *protocol.Message) error {
	if r.failOnExchange != "" && exchange == r.failOnExchange {
		return errors.New("exchange not found")
	}
	r.mu.Lock()
	r.log = append(r.log, "publish")
	r.mu.Unlock()
	return nil
}

func (r *recordingStagedExecutor) ExecutePublishStaged(_ interfaces.Storage, exchange, routingKey string, message *protocol.Message) ([]func(bool), error) {
	if r.failOnExchange != "" && exchange == r.failOnExchange {
		return nil, errors.New("exchange not found")
	}
	return []func(bool){
		func(commit bool) {
			if commit {
				r.mu.Lock()
				r.log = append(r.log, "visibility")
				r.mu.Unlock()
			}
		},
	}, nil
}

func (r *recordingStagedExecutor) ExecuteAck(consumerTag string, deliveryTag uint64, multiple bool) error {
	r.mu.Lock()
	r.log = append(r.log, fmt.Sprintf("ack:%d", deliveryTag))
	if r.settledTags != nil {
		r.settledTags[deliveryTag] = true
	}
	r.mu.Unlock()
	return nil
}

func (r *recordingStagedExecutor) ExecuteNack(consumerTag string, deliveryTag uint64, multiple, requeue bool) error {
	r.mu.Lock()
	r.log = append(r.log, fmt.Sprintf("nack:%d", deliveryTag))
	if r.settledTags != nil {
		r.settledTags[deliveryTag] = true
	}
	r.mu.Unlock()
	return nil
}

func (r *recordingStagedExecutor) ExecuteReject(consumerTag string, deliveryTag uint64, requeue bool) error {
	r.mu.Lock()
	r.log = append(r.log, fmt.Sprintf("reject:%d", deliveryTag))
	if r.settledTags != nil {
		r.settledTags[deliveryTag] = true
	}
	r.mu.Unlock()
	return nil
}

// TestTx_CommitFailure_SettlementNotApplied checks that a tx buffering
// [ack(get-delivery m1), publish to a MISSING exchange] fails at commit when
// the publish errors inside ExecuteAtomic, and the settlement does NOT touch the
// live broker. Settlements must not be applied inside the atomic scope, or the ack
// would land even though the commit aborted.
func TestTx_CommitFailure_SettlementNotApplied(t *testing.T) {
	tm := NewTransactionManagerWithStorage(stubAtomicStorage{})
	rec := &recordingStagedExecutor{
		failOnExchange: "missing-exchange",
		settledTags:    make(map[uint64]bool),
	}
	tm.SetExecutor(rec)

	const (
		ch    = uint16(1)
		m1tag = uint64(42)
	)
	require.NoError(t, tm.Select(ch))
	require.NoError(t, tm.AddOperation(ch, &interfaces.TransactionOperation{
		Type:        interfaces.OpAck,
		ConsumerTag: "",
		DeliveryTag: m1tag,
	}))
	require.NoError(t, tm.AddOperation(ch, NewPublishOperation("missing-exchange", "k",
		&protocol.Message{Exchange: "missing-exchange", RoutingKey: "k", Body: []byte("x")})))

	err := tm.Commit(ch)
	require.Error(t, err, "the publish failure aborts the commit")

	rec.mu.Lock()
	settled := rec.settledTags[m1tag]
	rec.mu.Unlock()
	assert.False(t, settled,
		"the settlement must NOT be applied on a failed commit (it must not be applied live inside ExecuteAtomic)")
}

// TestTx_Commit_PublishesVisibleBeforeSettlements checks that commit delivers
// publishes FIRST, then applies acks/rejects in buffered order.
func TestTx_Commit_PublishesVisibleBeforeSettlements(t *testing.T) {
	tm := NewTransactionManagerWithStorage(stubAtomicStorage{})
	rec := &recordingStagedExecutor{settledTags: make(map[uint64]bool)}
	tm.SetExecutor(rec)

	const (
		ch    = uint16(1)
		m1tag = uint64(7)
	)
	require.NoError(t, tm.Select(ch))
	require.NoError(t, tm.AddOperation(ch, &interfaces.TransactionOperation{
		Type: interfaces.OpAck, ConsumerTag: "", DeliveryTag: m1tag,
	}))
	require.NoError(t, tm.AddOperation(ch, NewPublishOperation("", "q",
		&protocol.Message{Exchange: "", RoutingKey: "q", Body: []byte("m2")})))

	require.NoError(t, tm.Commit(ch))

	rec.mu.Lock()
	log := append([]string(nil), rec.log...)
	settled := rec.settledTags[m1tag]
	rec.mu.Unlock()
	require.Equal(t, []string{"visibility", fmt.Sprintf("ack:%d", m1tag)}, log,
		"publish-first order: the publish's visibility callback runs BEFORE the settlement")
	assert.True(t, settled)
}

// TestTx_SettlementsAppliedInBufferedOrder checks that commit applies each
// settlement exactly once, in buffered order, even with multiple settlement
// kinds mixed.
func TestTx_SettlementsAppliedInBufferedOrder(t *testing.T) {
	tm := NewTransactionManagerWithStorage(stubAtomicStorage{})
	rec := &recordingStagedExecutor{}
	tm.SetExecutor(rec)

	const (
		ch = uint16(1)
		t1 = uint64(1)
		t2 = uint64(2)
		t3 = uint64(3)
	)
	require.NoError(t, tm.Select(ch))
	require.NoError(t, tm.AddOperation(ch, &interfaces.TransactionOperation{Type: interfaces.OpAck, ConsumerTag: "", DeliveryTag: t1}))
	require.NoError(t, tm.AddOperation(ch, &interfaces.TransactionOperation{Type: interfaces.OpReject, ConsumerTag: "", DeliveryTag: t2, Requeue: false}))
	require.NoError(t, tm.AddOperation(ch, &interfaces.TransactionOperation{Type: interfaces.OpNack, ConsumerTag: "", DeliveryTag: t3, Requeue: true}))

	require.NoError(t, tm.Commit(ch))

	rec.mu.Lock()
	log := append([]string(nil), rec.log...)
	rec.mu.Unlock()
	assert.Equal(t, []string{
		fmt.Sprintf("ack:%d", t1),
		fmt.Sprintf("reject:%d", t2),
		fmt.Sprintf("nack:%d", t3),
	}, log, "settlements applied in buffered order")
}

// --- undo support -------------------------------------------------------

// TestTx_AddOperationWithUndo_RollbackRestores checks that undos run in REVERSE order on
// rollback, then ops and undos are cleared.
func TestTx_AddOperationWithUndo_RollbackRestores(t *testing.T) {
	tm := NewTransactionManager()
	tm.SetExecutor(&MockExecutor{})

	const ch = uint16(1)
	require.NoError(t, tm.Select(ch))

	var ran []int
	for i := 1; i <= 3; i++ {
		i := i
		err := tm.AddOperationWithUndo(ch, NewPublishOperation("ex", "k", &protocol.Message{}), func() { ran = append(ran, i) })
		require.NoError(t, err)
	}
	require.NoError(t, tm.Rollback(ch))
	assert.Equal(t, []int{3, 2, 1}, ran, "undos run in reverse order on rollback")

	ops, err := tm.GetPendingOperations(ch)
	require.NoError(t, err)
	assert.Empty(t, ops)
}

// TestTx_AddOperationWithUndo_CommitSuccessSkipsUndos checks that a successful commit
// clears undos WITHOUT running them (the buffered state was genuinely consumed).
func TestTx_AddOperationWithUndo_CommitSuccessSkipsUndos(t *testing.T) {
	tm := NewTransactionManager()
	tm.SetExecutor(&MockExecutor{})

	const ch = uint16(1)
	require.NoError(t, tm.Select(ch))

	ran := false
	require.NoError(t, tm.AddOperationWithUndo(ch, NewPublishOperation("ex", "k", &protocol.Message{}), func() { ran = true }))
	require.NoError(t, tm.Commit(ch))
	assert.False(t, ran, "commit success must not run undos")
}

// TestTx_AddOperationWithUndo_CommitFailureRunsUndos checks that a FAILED commit runs
// undos in reverse (the channel-side state is restored; the server then closes
// the channel).
func TestTx_AddOperationWithUndo_CommitFailureRunsUndos(t *testing.T) {
	tm := NewTransactionManager()
	tm.SetExecutor(&MockExecutor{fail: true, failOn: "publish"})

	const ch = uint16(1)
	require.NoError(t, tm.Select(ch))

	var ran []int
	for i := 1; i <= 2; i++ {
		i := i
		require.NoError(t, tm.AddOperationWithUndo(ch, NewPublishOperation("ex", "k", &protocol.Message{}), func() { ran = append(ran, i) }))
	}
	require.Error(t, tm.Commit(ch))
	assert.Equal(t, []int{2, 1}, ran, "failed commit runs undos in reverse")

	// Undos are cleared: a second rollback does not re-run them.
	ran = nil
	_ = tm.Rollback(ch)
	assert.Empty(t, ran)
}

// TestTx_AddOperationWithUndo_ErrorRunsUndoImmediately checks that when buffering itself
// fails (channel not transactional), the undo runs at once and nothing is buffered.
func TestTx_AddOperationWithUndo_ErrorRunsUndoImmediately(t *testing.T) {
	tm := NewTransactionManager()
	tm.SetExecutor(&MockExecutor{})

	ran := false
	err := tm.AddOperationWithUndo(999, NewPublishOperation("ex", "k", &protocol.Message{}), func() { ran = true })
	require.Error(t, err)
	assert.True(t, ran, "undo runs immediately when buffering fails")
}

// TestTx_CloseDropsUndos checks that Close(channelID) drops undos without running them
// (the channel is gone; there is nothing to restore into).
func TestTx_CloseDropsUndos(t *testing.T) {
	tm := NewTransactionManager()
	tm.SetExecutor(&MockExecutor{})

	const ch = uint16(1)
	require.NoError(t, tm.Select(ch))
	ran := false
	require.NoError(t, tm.AddOperationWithUndo(ch, NewPublishOperation("ex", "k", &protocol.Message{}), func() { ran = true }))
	require.NoError(t, tm.Close(ch))
	assert.False(t, ran, "Close drops undos without running them")
}
