package server

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// slowClusterMachine adds a commit latency to every submit, like a Raft
// round trip, and counts the session opens it applies. hook, when set, runs
// before each open is applied.
type slowClusterMachine struct {
	localClusterMachine
	delay time.Duration
	opens atomic.Int64
	hook  func(clusterqueue.QueueCommand)
}

func (c *slowClusterMachine) Submit(ctx context.Context, key string, p []byte) ([]byte, error) {
	time.Sleep(c.delay)
	if command, err := clusterqueue.DecodeCommand(p); err == nil && command.Kind == clusterqueue.OpenQueueSession {
		c.opens.Add(1)
		if c.hook != nil {
			c.hook(command)
		}
	}
	return c.localClusterMachine.Submit(ctx, key, p)
}

func (c *slowClusterMachine) apply(t *testing.T, command clusterqueue.QueueCommand) clusterqueue.QueueResponse {
	t.Helper()
	encoded, err := clusterqueue.EncodeCommand(command)
	require.NoError(t, err)
	reply, err := c.localClusterMachine.Submit(context.Background(), command.Queue, encoded)
	require.NoError(t, err)
	result, err := clusterqueue.DecodeResponse(reply)
	require.NoError(t, err)
	return result
}

// RabbitMQ attaches every consumer that subscribes to a fresh queue at the
// same moment. Ten clients doing so must all get consume-ok, not a
// connection-level 541.
func TestClusterConcurrentConsumersOnFreshQueueAllAttach(t *testing.T) {
	const queue, consumers = "fresh-consumers", 10
	machine := &slowClusterMachine{delay: 2 * time.Millisecond}
	b := NewClusterBroker(machine)
	_, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)

	cfg := config.DefaultConfig()
	cfg.Network.Address = "127.0.0.1:0"
	cfg.Storage.Path = t.TempDir()
	srv, err := NewServerBuilder().WithConfig(cfg).WithUnifiedBroker(b).Build()
	require.NoError(t, err)
	started := make(chan error, 1)
	go func() { started <- srv.Start() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		<-started
	})
	require.Eventually(t, srv.IsListening, time.Second, 10*time.Millisecond)
	srv.Mutex.RLock()
	endpoint := "amqp://guest:guest@" + srv.Listener.Addr().String() + "/"
	srv.Mutex.RUnlock()

	channels := make([]*amqp.Channel, consumers)
	for i := range channels {
		connection, err := amqp.Dial(endpoint)
		require.NoError(t, err)
		t.Cleanup(func() { _ = connection.Close() })
		channels[i], err = connection.Channel()
		require.NoError(t, err)
		require.NoError(t, channels[i].Qos(100, 0, false))
	}
	machine.opens.Store(0)

	start := make(chan struct{})
	errs := make([]error, consumers)
	var wg sync.WaitGroup
	for i, ch := range channels {
		wg.Go(func() {
			<-start
			_, errs[i] = ch.Consume(queue, "", false, false, false, false, nil)
		})
	}
	close(start)
	wg.Wait()
	require.NoError(t, errors.Join(errs...))
	_, _, count, err := b.QueueDeclarePassiveWithCounts(queue)
	require.NoError(t, err)
	require.Equal(t, uint32(consumers), count)
	require.Equal(t, int64(consumers), machine.opens.Load(), "one gateway's opens never collide, so none is proposed twice")
}

// Another gateway can take the session ID this one read, many times in a
// row and even close it again before this open lands. Each loss means the
// other gateway progressed, so the open keeps retrying within its deadline.
func TestClusterSessionOpenOutlastsOtherGatewaysTakingItsID(t *testing.T) {
	for _, release := range []bool{false, true} {
		name := "held"
		if release {
			name = "released"
		}
		t.Run(name, func(t *testing.T) {
			const queue, steals = "contended", 12
			machine := &slowClusterMachine{}
			b := NewClusterBroker(machine)
			_, err := b.DeclareQueue(queue, true, false, false, nil)
			require.NoError(t, err)
			var stolen int
			machine.hook = func(c clusterqueue.QueueCommand) {
				if c.Owner == "other-gateway" || stolen == steals {
					return
				}
				stolen++
				other := c
				other.Owner = "other-gateway"
				require.NoError(t, machine.apply(t, other).Err())
				if release {
					other.Kind = clusterqueue.ReleaseQueueSession
					require.NoError(t, machine.apply(t, other).Err())
				}
			}
			session, err := b.openSession(t.Context(), queue, true, 100, false)
			require.NoError(t, err)
			require.Equal(t, steals, stolen)
			require.Equal(t, clusterqueue.SessionID(steals+1), session.id)
			require.NoError(t, session.release())
		})
	}
}

// An open that never wins still returns once its deadline passes.
func TestClusterSessionOpenStopsAtItsDeadline(t *testing.T) {
	const queue = "always-contended"
	machine := &slowClusterMachine{delay: time.Millisecond}
	b := NewClusterBroker(machine)
	_, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	machine.hook = func(c clusterqueue.QueueCommand) {
		if c.Owner != "other-gateway" {
			c.Owner = "other-gateway"
			require.NoError(t, machine.apply(t, c).Err())
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err = b.openSession(ctx, queue, true, 100, false)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// An open queued behind another open of the same queue gives up at its
// deadline, while opens of other queues proceed.
func TestClusterSessionOpenWaitHonorsDeadline(t *testing.T) {
	machine := &slowClusterMachine{}
	b := NewClusterBroker(machine)
	for _, queue := range []string{"busy", "idle"} {
		_, err := b.DeclareQueue(queue, true, false, false, nil)
		require.NoError(t, err)
	}
	entered, leave := make(chan struct{}), make(chan struct{})
	var held atomic.Bool
	machine.hook = func(c clusterqueue.QueueCommand) {
		if c.Queue == "busy" && held.CompareAndSwap(false, true) {
			close(entered)
			<-leave
		}
	}
	first := make(chan error, 1)
	go func() {
		session, err := b.openSession(context.Background(), "busy", true, 100, false)
		if err == nil {
			err = session.release()
		}
		first <- err
	}()
	<-entered

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err := b.openSession(ctx, "busy", true, 100, false)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	other, err := b.openSession(t.Context(), "idle", true, 100, false)
	require.NoError(t, err)
	require.NoError(t, other.release())

	close(leave)
	require.NoError(t, <-first)
	session, err := b.openSession(t.Context(), "busy", true, 100, false)
	require.NoError(t, err)
	require.NoError(t, session.release())
	b.opens.mu.Lock()
	defer b.opens.mu.Unlock()
	require.Empty(t, b.opens.locks, "idle queues keep no open lock")
}
