package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

// busyMetadataCluster fails the first `failures` mutating metadata commands
// (everything but describe) with err, then applies them to a real machine.
type busyMetadataCluster struct {
	mu       sync.Mutex
	inner    localClusterMachine
	err      error
	failures int
	attempts []time.Time
}

func (c *busyMetadataCluster) Submit(ctx context.Context, key string, data []byte) ([]byte, error) {
	command, err := clusterqueue.DecodeCommand(data)
	if err == nil && command.Kind != clusterqueue.DescribeQueue {
		c.mu.Lock()
		c.attempts = append(c.attempts, time.Now())
		fail := c.failures > 0
		if fail {
			c.failures--
		}
		c.mu.Unlock()
		if fail {
			return nil, c.err
		}
	}
	return c.inner.Submit(ctx, key, data)
}

func (c *busyMetadataCluster) attemptTimes() []time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Time(nil), c.attempts...)
}

func busyErr() error {
	return fmt.Errorf("%w: %w", cluster.ErrUnavailable, clusterraft.ErrBusy)
}

func TestClusterMetadataRetriesBusyProposal(t *testing.T) {
	operations := map[string]func(*ClusterBroker) error{
		"declare": func(b *ClusterBroker) error {
			_, err := b.DeclareQueue("fresh", true, false, false, nil)
			return err
		},
		"purge": func(b *ClusterBroker) error {
			_, err := b.PurgeQueue("jobs")
			return err
		},
		"delete": func(b *ClusterBroker) error {
			_, err := b.DeleteQueue("jobs", false, false)
			return err
		},
	}
	for name, op := range operations {
		t.Run(name, func(t *testing.T) {
			fake := &busyMetadataCluster{}
			b := NewClusterBroker(fake)
			_, err := b.DeclareQueue("jobs", true, false, false, nil)
			require.NoError(t, err)
			fake.mu.Lock()
			fake.attempts, fake.err, fake.failures = nil, busyErr(), 3
			fake.mu.Unlock()

			require.NoError(t, op(b))

			times := fake.attemptTimes()
			require.Len(t, times, 4, "three busy refusals then the accepted proposal")
			for i := 1; i < len(times); i++ {
				require.GreaterOrEqual(t, times[i].Sub(times[i-1]), 15*time.Millisecond, "attempt %d was not paced", i)
			}
		})
	}
}

func TestClusterMetadataDoesNotRetryUncertain(t *testing.T) {
	fake := &busyMetadataCluster{err: fmt.Errorf("%w: lost", cluster.ErrUncertain), failures: 1}
	b := NewClusterBroker(fake)
	_, err := b.DeclareQueue("jobs", true, false, false, nil)
	require.ErrorIs(t, err, cluster.ErrUncertain)
	require.Len(t, fake.attemptTimes(), 1)
}

func TestClusterMetadataBusyPastDeadlineReturnsBusy(t *testing.T) {
	fake := &busyMetadataCluster{err: busyErr(), failures: 1 << 30}
	b := NewClusterBroker(fake)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err := b.queue(ctx, clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: "jobs"})
	require.ErrorIs(t, err, clusterraft.ErrBusy)
	require.ErrorIs(t, err, cluster.ErrUnavailable)
	require.False(t, errors.Is(err, cluster.ErrUncertain))
	require.GreaterOrEqual(t, len(fake.attemptTimes()), 2)
}
