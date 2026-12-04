package server

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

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

// A producer parked on a full shard while the journal alarm is raised keeps its
// connection (12 s of a synctest bubble's clock), is told it is blocked, and
// completes every publish once the alarm clears and the shard drains.
func TestClusterJournalAlarmKeepsParkedProducerConnected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const queue, messages, bodySize = "parked-alarm", 300, 256 << 10
		submitter := &liveJournalSubmitter{}
		submitter.capMessages = shardTestMessages
		b := NewClusterBroker(submitter)
		_, err := b.DeclareQueue(queue, true, false, false, nil)
		require.NoError(t, err)
		fillShardReadable(t, b, queue)
		srv := pipeServer(t, b, func(cfg *config.AMQPConfig) { cfg.ResourceAlarms.CheckIntervalMS = 50 })
		require.True(t, srv.startAlarmMonitor())
		parkedProducerDrains(t, srv, b, queue, messages, bodySize, func(connection *amqp.Connection) {
			blocked := connection.NotifyBlocked(make(chan amqp.Blocking, 16))
			submitter.used.Store(950)
			time.Sleep(100 * time.Millisecond) // two alarm samples
			synctest.Wait()
			require.NotZero(t, srv.AlarmState()&AlarmDisk, "the journal alarm is raised")
			select {
			case event := <-blocked:
				require.True(t, event.Active, "connection.blocked while the journal alarm is raised")
			default:
				t.Fatal("no connection.blocked while the journal alarm is raised")
			}
			time.Sleep(12 * time.Second)
			submitter.used.Store(0)
			time.Sleep(100 * time.Millisecond)
			synctest.Wait()
			require.Zero(t, srv.AlarmState(), "the journal alarm clears")
		})
	})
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
