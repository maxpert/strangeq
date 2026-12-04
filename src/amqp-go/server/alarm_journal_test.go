package server

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

type journalUsage struct{ used, set, clear int64 }

func (j *journalUsage) sample() (int64, int64, int64, bool) { return j.used, j.set, j.clear, j.set > 0 }

func journalAlarmServer(usage *journalUsage, statfsFree *uint64) *Server {
	s := newAlarmServer()
	s.alarm = &alarmThresholds{
		interval:       time.Second,
		sampleMemory:   func() (uint64, bool) { return 0, false },
		sampleDiskFree: func() (uint64, bool) { return 0, false },
		sampleJournal:  usage.sample,
		shedMemory:     func() {},
		shedEveryTicks: 5,
	}
	if statfsFree != nil {
		s.alarm.diskFloorBytes, s.alarm.diskClearBytes = 1000, 1100
		s.alarm.sampleDiskFree = func() (uint64, bool) { return *statfsFree, true }
	}
	return s
}

func TestJournalArmRaisesAndClearsDiskAlarm(t *testing.T) {
	usage := &journalUsage{set: 900, clear: 850}
	s := journalAlarmServer(usage, nil)
	steps := []struct {
		name string
		used int64
		want uint32
	}{
		{"below set", 899, 0},
		{"at set raises", 900, AlarmDisk},
		{"inside band stays raised", 860, AlarmDisk},
		{"just above clear stays raised", 851, AlarmDisk},
		{"at clear clears", 850, 0},
		{"inside band stays clear", 880, 0},
		{"set again", 1000, AlarmDisk},
	}
	for _, step := range steps {
		usage.used = step.used
		s.sampleAlarmsOnce()
		require.Equal(t, step.want, s.AlarmState(), step.name)
	}
}

func TestJournalArmIndependentOfStatfsArm(t *testing.T) {
	usage := &journalUsage{used: 950, set: 900, clear: 850}
	free := uint64(5000)
	s := journalAlarmServer(usage, &free)

	s.sampleAlarmsOnce()
	require.Equal(t, AlarmDisk, s.AlarmState(), "journal alone raises the disk alarm")

	free = 10 // statfs trips too
	s.sampleAlarmsOnce()
	require.Equal(t, AlarmDisk, s.AlarmState())

	usage.used = 100 // journal clears, statfs still low
	s.sampleAlarmsOnce()
	require.Equal(t, AlarmDisk, s.AlarmState(), "statfs keeps the alarm up")

	free = 5000 // statfs clears too
	s.sampleAlarmsOnce()
	require.Zero(t, s.AlarmState())

	// The journal must not hold the statfs arm up, and statfs must not hold the journal arm up.
	free = 10
	s.sampleAlarmsOnce()
	require.Equal(t, AlarmDisk, s.AlarmState())
	usage.used = 950
	s.sampleAlarmsOnce()
	free = 5000
	s.sampleAlarmsOnce()
	require.Equal(t, AlarmDisk, s.AlarmState(), "journal still raised")
	usage.used = 100
	s.sampleAlarmsOnce()
	require.Zero(t, s.AlarmState())
}

func TestJournalArmIgnoresUnavailableSample(t *testing.T) {
	usage := &journalUsage{used: 950, set: 900, clear: 850}
	s := journalAlarmServer(usage, nil)
	s.sampleAlarmsOnce()
	require.Equal(t, AlarmDisk, s.AlarmState())
	usage.set = 0
	s.sampleAlarmsOnce()
	require.Equal(t, AlarmDisk, s.AlarmState(), "a missing sample keeps the last state")
}

type journalSubmitter struct {
	localClusterMachine
	usage *journalUsage
}

func (j *journalSubmitter) JournalAlarmBand() (int64, int64, int64, bool) { return j.usage.sample() }

// buildClusterJournalServer builds a cluster-mode server. With quiet true the
// memory watermark is at its maximum and the disk floor is 0, so neither of
// those arms can trip and only the journal arm can raise an alarm.
func buildClusterJournalServer(t *testing.T, quiet bool, submitter ClusterSubmitter) *Server {
	t.Helper()
	cfg := testConfig()
	cfg.Network.Address = "127.0.0.1:0"
	cfg.Storage.Path = t.TempDir()
	if quiet {
		cfg.ResourceAlarms.MemoryHighWatermark = 1.0
		cfg.ResourceAlarms.DiskFreeLimitBytes = 0
	}
	s, err := NewServerBuilder().WithConfig(cfg).WithUnifiedBroker(NewClusterBroker(submitter)).Build()
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Shutdown(context.Background()) })
	return s
}

func TestJournalArmWiredInClusterMode(t *testing.T) {
	usage := &journalUsage{used: 950, set: 900, clear: 850}
	s := buildClusterJournalServer(t, true, &journalSubmitter{usage: usage})
	require.NotNil(t, s.alarm.sampleJournal)
	require.Zero(t, s.alarm.diskFloorBytes)
	s.sampleAlarmsOnce()
	require.Equal(t, AlarmDisk, s.AlarmState())
}

func TestJournalArmAddsToArmedAlarms(t *testing.T) {
	usage := &journalUsage{set: 900, clear: 850}
	s := buildClusterJournalServer(t, false, &journalSubmitter{usage: usage})
	require.NotNil(t, s.alarm.sampleJournal)
	require.NotZero(t, s.alarm.diskFloorBytes, "statfs disk arm stays configured")
}

func TestJournalArmAbsentWithoutJournal(t *testing.T) {
	s := buildClusterJournalServer(t, true, &localClusterMachine{})
	require.Nil(t, s.alarm.sampleJournal)
	used, set, clear, ok := NewClusterBroker(&localClusterMachine{}).JournalAlarmBand()
	require.False(t, ok)
	require.Zero(t, used+set+clear)
}

func TestJournalArmBrokerForwardsAlarmBand(t *testing.T) {
	broker := NewClusterBroker(&journalSubmitter{usage: &journalUsage{used: 7, set: 9, clear: 5}})
	used, set, clear, ok := broker.JournalAlarmBand()
	require.True(t, ok)
	require.Equal(t, [3]int64{7, 9, 5}, [3]int64{used, set, clear})
}

// Real-size numbers from the 1 GiB single-stream quota (pressure at 896 MiB).
func TestJournalArmHysteresisAtQuotaThresholds(t *testing.T) {
	const mib = int64(1 << 20)
	usage := &journalUsage{set: 864 * mib, clear: 832 * mib}
	s := journalAlarmServer(usage, nil)
	for _, step := range []struct {
		name string
		used int64
		want uint32
	}{
		{"below set", 864*mib - 1, 0},
		{"at set raises, before publishers park at 896", 864 * mib, AlarmDisk},
		{"between clear and set stays raised", 850 * mib, AlarmDisk},
		{"just above clear stays raised", 832*mib + 1, AlarmDisk},
		{"at clear clears", 832 * mib, 0},
		{"between clear and set stays clear", 850 * mib, 0},
		{"raises again", 870 * mib, AlarmDisk},
	} {
		usage.used = step.used
		s.sampleAlarmsOnce()
		require.Equal(t, step.want, s.AlarmState(), step.name)
	}
}

// A memory alarm that clears while the journal arm still holds AlarmDisk
// changes alarmPausesReaders from true to false without changing the notify-only
// set or the alarm word's zero-ness, so it must wake parked readers itself.
func TestMemoryClearUnderJournalAlarmWakesParkedReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		usage := &journalUsage{used: 950, set: 900, clear: 850}
		rss := uint64(2000)
		s := journalAlarmServer(usage, nil)
		s.alarm.memArmed, s.alarm.memSetBytes, s.alarm.memClearBytes = true, 1000, 900
		s.alarm.sampleMemory = func() (uint64, bool) { return rss, true }
		s.alarmParkProbe = 5 * time.Second
		conn := &protocol.Connection{ID: "c1", AlarmWake: make(chan struct{}, 1), Done: make(chan struct{})}
		s.Connections[conn.ID] = conn

		s.sampleAlarmsOnce()
		require.Equal(t, AlarmDisk|AlarmMemory, s.AlarmState())
		require.True(t, s.alarmPausesReaders())

		resumed := make(chan bool, 1)
		start := time.Now()
		go func() { resumed <- s.parkReaderWhileAlarmed(conn) }()
		synctest.Wait() // the reader is parked

		rss = 100
		s.sampleAlarmsOnce()
		require.Equal(t, AlarmDisk, s.AlarmState(), "the journal arm still holds")
		require.False(t, s.alarmPausesReaders())
		select {
		case probing := <-resumed:
			require.False(t, probing, "woken by the clear, not by the liveness probe")
			require.Less(t, time.Since(start), time.Second)
		case <-time.After(2 * time.Second):
			t.Fatal("parked reader not woken when memory cleared under a journal alarm")
		}
	})
}
