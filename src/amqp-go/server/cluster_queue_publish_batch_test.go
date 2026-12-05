package server

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

type queuePublishBatchSubmitter struct {
	state         *localClusterMachine
	batches       atomic.Int32
	singles       atomic.Int32
	fail          error
	reply         []byte
	singleStarted chan struct{}
	releaseSingle chan struct{}
}

func (s *queuePublishBatchSubmitter) Submit(ctx context.Context, key string, wire []byte) ([]byte, error) {
	command, err := clusterqueue.DecodeCommand(wire)
	if err == nil {
		switch command.Kind {
		case clusterqueue.PublishBatch:
			s.batches.Add(1)
			if s.fail != nil {
				return nil, s.fail
			}
			if s.reply != nil {
				return s.reply, nil
			}
		case clusterqueue.PublishMessage:
			s.singles.Add(1)
			if s.singleStarted != nil {
				select {
				case s.singleStarted <- struct{}{}:
				default:
				}
				select {
				case <-s.releaseSingle:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
		}
	}
	return s.state.Submit(ctx, key, wire)
}

func TestClusterQueuePublishResultsReleasePrefixBeforeCapacityRetry(t *testing.T) {
	submitter := &queuePublishBatchSubmitter{
		state: &localClusterMachine{}, singleStarted: make(chan struct{}, 1), releaseSingle: make(chan struct{}),
	}
	defer close(submitter.releaseSingle)
	response := clusterqueue.QueueResponse{Count: 1, Code: "capacity"}
	submitter.reply = queuePublishResponseFrame(t, &response)
	b := NewClusterBroker(submitter)
	_, err := b.DeclareQueue("jobs", true, false, false, nil)
	require.NoError(t, err)
	type result struct {
		index          int
		err            error
		capacityHinted bool
	}
	done := make(chan result, 2)
	go b.PublishMessageBatchResults("jobs", []*protocol.Message{
		{Body: []byte("first"), Mandatory: true},
		{Body: []byte("second"), Mandatory: true},
	}, nil, 0, func(index int, err error) { done <- result{index, err, b.capacity.hinted.Load() != 0} }, nil)
	select {
	case <-submitter.singleStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("capacity retry did not start")
	}
	select {
	case first := <-done:
		require.Equal(t, 0, first.index)
		require.NoError(t, first.err)
		require.True(t, first.capacityHinted, "the drain must be signaled after the capacity hint is recorded")
	default:
		t.Fatal("the durable prefix is waiting behind the capacity retry")
	}
}

func queuePublishResponseFrame(t *testing.T, response *clusterqueue.QueueResponse) []byte {
	t.Helper()
	metadata, err := response.MarshalMsg(nil)
	require.NoError(t, err)
	frame := binary.BigEndian.AppendUint32([]byte{5, 0xC0, 0}, uint32(len(metadata)))
	frame = binary.BigEndian.AppendUint32(frame, 0)
	return append(frame, metadata...)
}

func TestClusterQueuePublishBatchReturnsCommittedPrefixPerCaller(t *testing.T) {
	const queue = "mqtt-batch-partial"
	submitter := &queuePublishBatchSubmitter{state: &localClusterMachine{}}
	b := NewClusterBroker(submitter)
	_, err := b.DeclareQueue(queue, true, false, false, map[string]any{
		"x-max-length": int64(1), "x-overflow": "reject-publish",
	})
	require.NoError(t, err)

	errs := b.PublishMessageBatch(queue, []*protocol.Message{
		{Body: []byte("first"), Mandatory: true},
		{Body: []byte("second"), Mandatory: true},
		{Body: []byte("third"), Mandatory: true},
	})
	require.NoError(t, errs[0])
	require.ErrorIs(t, errs[1], broker.ErrMaxLengthExceeded)
	require.ErrorIs(t, errs[2], broker.ErrMaxLengthExceeded)
	require.EqualValues(t, 1, submitter.batches.Load())
	require.Zero(t, submitter.singles.Load())

	message, _, _, err := b.GetMessageForGetOwned(queue, true, "audit")
	require.NoError(t, err)
	require.Equal(t, "first", string(message.Body))
}

func TestClusterQueuePublishBatchReturnsUncertainToSubmittedCallers(t *testing.T) {
	const queue = "mqtt-batch-uncertain"
	uncertain := fmt.Errorf("injected: %w", cluster.ErrUncertain)
	submitter := &queuePublishBatchSubmitter{state: &localClusterMachine{}}
	b := NewClusterBroker(submitter)
	_, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	submitter.fail = uncertain

	errs := b.PublishMessageBatch(queue, []*protocol.Message{
		{Body: []byte("first"), Mandatory: true},
		{Body: []byte("second"), Mandatory: true},
	})
	require.ErrorIs(t, errs[0], cluster.ErrUncertain)
	require.ErrorIs(t, errs[1], cluster.ErrUncertain)
	require.True(t, errors.Is(errs[0], uncertain))
	require.EqualValues(t, 1, submitter.batches.Load())
	require.Zero(t, submitter.singles.Load())
}

func TestClusterQueuePublishBatchKeepsMandatoryNoRoute(t *testing.T) {
	submitter := &queuePublishBatchSubmitter{state: &localClusterMachine{}}
	b := NewClusterBroker(submitter)
	errs := b.PublishMessageBatch("missing", []*protocol.Message{
		{Body: []byte("first"), Mandatory: true},
		{Body: []byte("second"), Mandatory: true},
	})
	require.ErrorIs(t, errs[0], broker.ErrNoRoute)
	require.ErrorIs(t, errs[1], broker.ErrNoRoute)
	require.EqualValues(t, 1, submitter.batches.Load())
}

func TestClusterQueuePublishBatchRejectsImpossiblePartialError(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply clusterqueue.QueueResponse
	}{
		{"partial unknown error", clusterqueue.QueueResponse{Count: 1, Code: "unknown-test-error"}},
		{"overflowing count", clusterqueue.QueueResponse{Count: ^uint64(0), Code: "capacity"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			submitter := &queuePublishBatchSubmitter{state: &localClusterMachine{}}
			b := NewClusterBroker(submitter)
			submitter.reply = queuePublishResponseFrame(t, &tc.reply)
			errs := b.PublishMessageBatch("jobs", []*protocol.Message{
				{Body: []byte("first"), Mandatory: true},
				{Body: []byte("second"), Mandatory: true},
			})
			require.ErrorContains(t, errs[0], "invalid cluster queue publish batch outcome")
			require.ErrorContains(t, errs[1], "invalid cluster queue publish batch outcome")
			require.EqualValues(t, 1, submitter.batches.Load())
		})
	}
}
