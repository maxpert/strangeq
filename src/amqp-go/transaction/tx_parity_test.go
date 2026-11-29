package transaction

import (
	"errors"
	"testing"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSelectIdempotentPreservesPendingOperations(t *testing.T) {
	tm := NewTransactionManager()
	exec := &MockExecutor{}
	tm.SetExecutor(exec)

	const ch = uint16(1)
	require.NoError(t, tm.Select(ch))
	require.NoError(t, tm.AddOperation(ch, NewPublishOperation("ex", "rk", &protocol.Message{Body: []byte("first")})))
	require.Equal(t, interfaces.TransactionStatePending, tm.GetState(ch))

	// Duplicate tx.select must succeed and preserve already-buffered operations.
	require.NoError(t, tm.Select(ch))
	require.Equal(t, interfaces.TransactionStatePending, tm.GetState(ch))

	ops, err := tm.GetPendingOperations(ch)
	require.NoError(t, err)
	require.Len(t, ops, 1)

	require.NoError(t, tm.Commit(ch))
	require.Len(t, exec.publishes, 1)
	assert.Equal(t, "first", string(exec.publishes[0].Message.Body))
}

func TestNonTransactionalCommitAndRollbackWrapErrTransactionNotActive(t *testing.T) {
	tm := NewTransactionManager()
	tm.SetExecutor(&MockExecutor{})

	// Never selected.
	err := tm.Commit(1)
	require.Error(t, err)
	assert.ErrorIs(t, err, interfaces.ErrTransactionNotActive)

	err = tm.Rollback(1)
	require.Error(t, err)
	assert.ErrorIs(t, err, interfaces.ErrTransactionNotActive)

	// After Close.
	require.NoError(t, tm.Select(2))
	require.NoError(t, tm.Close(2))
	assert.ErrorIs(t, tm.Commit(2), interfaces.ErrTransactionNotActive)
	assert.ErrorIs(t, tm.Rollback(2), interfaces.ErrTransactionNotActive)

	// After failed Commit (state drops to TransactionStateNone).
	tm.SetExecutor(&MockExecutor{fail: true, failOn: "publish"})
	require.NoError(t, tm.Select(3))
	require.NoError(t, tm.AddOperation(3, NewPublishOperation("ex", "rk", &protocol.Message{Body: []byte("x")})))
	require.Error(t, tm.Commit(3))
	assert.ErrorIs(t, tm.Commit(3), interfaces.ErrTransactionNotActive)
	assert.ErrorIs(t, tm.Rollback(3), interfaces.ErrTransactionNotActive)
}

func TestStagingLimits_EnforceOpCountAndBytesCap(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		tm := NewTransactionManager()
		maxBytes, maxOps := tm.stagingLimitsLocked()
		assert.Equal(t, DefaultMaxTxStagedBytes, maxBytes)
		assert.Equal(t, DefaultMaxTxStagedOps, maxOps)
	})

	t.Run("op count cap runs undo and preserves valid ops", func(t *testing.T) {
		tm := NewTransactionManager()
		exec := &MockExecutor{}
		tm.SetExecutor(exec)
		tm.SetStagingLimits(1<<20, 2)

		require.NoError(t, tm.Select(1))
		require.NoError(t, tm.AddOperation(1, NewPublishOperation("", "q", &protocol.Message{Body: []byte("1")})))
		require.NoError(t, tm.AddOperation(1, NewPublishOperation("", "q", &protocol.Message{Body: []byte("2")})))

		undone := false
		err := tm.AddOperationWithUndo(1, NewPublishOperation("", "q", &protocol.Message{Body: []byte("3")}), func() {
			undone = true
		})
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrTxStagingLimitExceeded))
		assert.True(t, undone, "undo must run when op cap rejects buffering")

		require.NoError(t, tm.Commit(1))
		require.Len(t, exec.publishes, 2)

		// Counter resets after Commit so a new transaction can buffer again.
		require.NoError(t, tm.AddOperation(1, NewPublishOperation("", "q", &protocol.Message{Body: []byte("4")})))
		require.NoError(t, tm.Commit(1))
		require.Len(t, exec.publishes, 3)
	})

	t.Run("byte cap runs undo and resets on rollback", func(t *testing.T) {
		tm := NewTransactionManager()
		exec := &MockExecutor{}
		tm.SetExecutor(exec)
		tm.SetStagingLimits(10, 100)

		require.NoError(t, tm.Select(1))
		require.NoError(t, tm.AddOperation(1, NewPublishOperation("", "q", &protocol.Message{Body: make([]byte, 6)}))) // 1 + 6 = 7 bytes

		undone := false
		err := tm.AddOperationWithUndo(1, NewPublishOperation("", "q", &protocol.Message{Body: make([]byte, 5)}), func() {
			undone = true
		}) // 7 + 6 = 13 > 10
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrTxStagingLimitExceeded))
		assert.True(t, undone, "undo must run when byte cap rejects buffering")

		// Rollback resets stagedBytes back to 0.
		require.NoError(t, tm.Rollback(1))
		require.NoError(t, tm.AddOperation(1, NewPublishOperation("", "q", &protocol.Message{Body: make([]byte, 8)}))) // 1 + 8 = 9 <= 10
		require.NoError(t, tm.Commit(1))
		require.Len(t, exec.publishes, 1)
	})
}
