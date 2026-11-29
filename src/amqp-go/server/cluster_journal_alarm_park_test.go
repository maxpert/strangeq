package server

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/protocol"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

type liveJournalSubmitter struct {
	localClusterMachine
	used atomic.Int64
}

func (l *liveJournalSubmitter) JournalAlarmBand() (int64, int64, int64, bool) {
	return l.used.Load(), 900, 850, true
}

func TestClusterJournalAlarmKeepsParkedProducerConnected(t *testing.T) {
	if testing.Short() {
		t.Skip("holds a producer parked under a journal alarm for 12 s")
	}
	const queue, messages, bodySize = "parked-alarm", 300, 256 << 10
	submitter := &liveJournalSubmitter{}
	submitter.capMessages = shardTestMessages
	b := NewClusterBroker(submitter)
	_, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	full := make([]byte, 64<<10)
	for range 2000 {
		if _, err := b.PublishMessageAdmitted("", queue, &protocol.Message{Body: full}); err != nil {
			require.ErrorIs(t, err, broker.ErrMaxLengthExceeded)
			break
		}
	}

	cfg := config.DefaultConfig()
	cfg.Network.Address = "127.0.0.1:0"
	cfg.Storage.Path = t.TempDir()
	cfg.ResourceAlarms.CheckIntervalMS = 50
	srv, err := NewServerBuilder().WithConfig(cfg).WithUnifiedBroker(b).Build()
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- srv.Start() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		<-done
	})
	require.Eventually(t, srv.IsListening, time.Second, 10*time.Millisecond)
	srv.Mutex.RLock()
	endpoint := "amqp://guest:guest@" + srv.Listener.Addr().String() + "/"
	srv.Mutex.RUnlock()

	connection, err := amqp.DialConfig(endpoint, amqp.Config{Heartbeat: time.Second})
	require.NoError(t, err)
	defer connection.Close()
	closed := connection.NotifyClose(make(chan *amqp.Error, 1))
	blocked := connection.NotifyBlocked(make(chan amqp.Blocking, 16))
	blockedActive := make(chan struct{}, 1)
	go func() {
		for event := range blocked {
			if event.Active {
				select {
				case blockedActive <- struct{}{}:
				default:
				}
			}
		}
	}()
	ch, err := connection.Channel()
	require.NoError(t, err)
	require.NoError(t, ch.Confirm(false))
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, messages))

	body := []byte(strings.Repeat("p", bodySize))
	go func() {
		for range messages {
			if err := ch.PublishWithContext(context.Background(), "", queue, false, false,
				amqp.Publishing{DeliveryMode: amqp.Persistent, Body: body}); err != nil {
				return
			}
		}
	}()

	require.Eventually(t, func() bool {
		srv.Mutex.RLock()
		defer srv.Mutex.RUnlock()
		for _, c := range srv.Connections {
			if c.DepthBackpressure.Load() {
				return true
			}
		}
		return false
	}, 10*time.Second, 50*time.Millisecond, "the reader is gated while the producer waits for room")

	submitter.used.Store(950)
	require.Eventually(t, func() bool { return srv.AlarmState()&AlarmDisk != 0 }, 5*time.Second, 20*time.Millisecond)
	select {
	case <-blockedActive:
	case <-time.After(2 * time.Second):
		t.Fatal("no connection.blocked while the journal alarm is raised")
	}

	select {
	case err := <-closed:
		t.Fatalf("producer lost its connection under the journal alarm: %v", err)
	case <-time.After(12 * time.Second):
	}

	submitter.used.Store(0)
	require.Eventually(t, func() bool { return srv.AlarmState() == 0 }, 5*time.Second, 20*time.Millisecond)

	var acked atomic.Int64
	go func() {
		for c := range confirms {
			if c.Ack {
				acked.Add(1)
			}
		}
	}()
	require.Eventually(t, func() bool {
		for {
			message, _, _, err := b.GetMessageForGetOwned(queue, true, "drain")
			if err != nil || message == nil {
				break
			}
		}
		return acked.Load() == messages
	}, 60*time.Second, 100*time.Millisecond, "every publish completes once the shard drains")
}

func TestJournalOnlyDiskAlarmNotifiesWithoutPausingReaders(t *testing.T) {
	usage := &journalUsage{used: 950, set: 900, clear: 850}
	free := uint64(5000)
	s := journalAlarmServer(usage, &free)
	conn := &protocol.Connection{ID: "c1", AlarmWake: make(chan struct{}, 1)}
	s.Connections[conn.ID] = conn
	woken := func() bool {
		select {
		case <-conn.AlarmWake:
			return true
		default:
			return false
		}
	}

	s.sampleAlarmsOnce()
	require.Equal(t, AlarmDisk, s.AlarmState())
	require.False(t, s.alarmPausesReaders(), "journal arm alone only notifies")

	free = 10
	s.sampleAlarmsOnce()
	require.Equal(t, AlarmDisk, s.AlarmState())
	require.True(t, s.alarmPausesReaders(), "statfs low pauses readers")
	woken() // drain any earlier poke

	free = 5000
	s.sampleAlarmsOnce()
	require.Equal(t, AlarmDisk, s.AlarmState(), "journal arm still holds")
	require.False(t, s.alarmPausesReaders())
	require.True(t, woken(), "parked readers are woken when statfs clears under a journal alarm")

	usage.used = 100
	s.sampleAlarmsOnce()
	require.Zero(t, s.AlarmState())
	require.False(t, s.alarmPausesReaders())
}
