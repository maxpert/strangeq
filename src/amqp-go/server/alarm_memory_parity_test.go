package server

import (
	"net"
	"os"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// RabbitMQ 4.4 defaults: vm_memory_high_watermark 0.6 (deps/rabbit/Makefile),
// no hysteresis and a 1000 ms check (vm_memory_monitor internal_update,
// rabbit_memory.hrl).
func TestResourceAlarmDefaultsMatchRabbitMQ(t *testing.T) {
	ra := config.DefaultConfig().ResourceAlarms
	require.Equal(t, 0.6, ra.MemoryHighWatermark)
	require.Zero(t, ra.Hysteresis)
	require.Equal(t, int64(1000), ra.CheckIntervalMS)
	require.Zero(t, ra.MemoryHighWatermarkAbsolute)
	require.Zero(t, ra.TotalMemoryAvailableOverride)

	th := newAlarmThresholds(config.DefaultConfig())
	require.Equal(t, time.Second, th.interval)
	require.Equal(t, 5, th.shedEveryTicks)
	cfg := config.DefaultConfig()
	cfg.ResourceAlarms.CheckIntervalMS = 0
	require.Equal(t, time.Second, newAlarmThresholds(cfg).interval, "an unset interval falls back to 1 s")
}

// rabbit_alarm always runs and disk_free_limit defaults to 50000000 bytes
// (deps/rabbit/Makefile), so a default-config broker has a disk arm at exactly
// that floor and a running monitor, standalone as well as clustered.
func TestResourceAlarmsAlwaysRunWithDefaults(t *testing.T) {
	th := buildAlarmThresholds(config.DefaultConfig())
	require.NotNil(t, th)
	require.Equal(t, uint64(50_000_000), th.diskFloorBytes)
	require.Equal(t, uint64(50_000_000), th.diskClearBytes)

	s, addr := startWireServer(t, nil, nil)
	require.NotNil(t, s.alarm, "a default standalone broker runs its alarm monitor")
	// Serve starts the monitor before its accept loop, so a completed
	// handshake means the start has happened.
	conn, err := amqp.Dial("amqp://guest:guest@" + addr + "/")
	require.NoError(t, err)
	require.NoError(t, conn.Close())
	s.Mutex.Lock()
	running := s.alarmCancel != nil
	s.Mutex.Unlock()
	require.True(t, running)
}

// set_mem_limits and interpret_limit (vm_memory_monitor.erl): absolute is
// min(limit, total), relative is trunc(min(fraction, 1.0) * total), and an
// unknown total is taken as 1 GiB (MEMORY_SIZE_FOR_UNKNOWN_OS).
func TestResolveMemoryHighWatermark(t *testing.T) {
	abs := func(v uint64) *interfaces.InformationUnit { u := interfaces.InformationUnit(v); return &u }
	cases := []struct {
		name     string
		ra       interfaces.ResourceAlarmConfig
		total    uint64
		totalOK  bool
		want     uint64
		measured bool
	}{
		{"relative", interfaces.ResourceAlarmConfig{MemoryHighWatermark: 0.6}, 1000, true, 600, true},
		{"relative truncates", interfaces.ResourceAlarmConfig{MemoryHighWatermark: 0.6}, 1001, true, 600, true},
		{"relative capped at 1.0", interfaces.ResourceAlarmConfig{MemoryHighWatermark: 1.5}, 1000, true, 1000, true},
		{"relative without total assumes 1 GiB", interfaces.ResourceAlarmConfig{MemoryHighWatermark: 0.5}, 0, false, 1 << 29, false},
		{"relative zero", interfaces.ResourceAlarmConfig{}, 1000, true, 0, true},
		{"relative negative", interfaces.ResourceAlarmConfig{MemoryHighWatermark: -0.1}, 1000, true, 0, true},
		{"absolute under total", interfaces.ResourceAlarmConfig{MemoryHighWatermark: 0.6, MemoryHighWatermarkAbsolute: abs(800)}, 1000, true, 800, true},
		{"absolute zero", interfaces.ResourceAlarmConfig{MemoryHighWatermark: 0.6, MemoryHighWatermarkAbsolute: abs(0)}, 1000, true, 0, true},
		{"absolute capped at total", interfaces.ResourceAlarmConfig{MemoryHighWatermarkAbsolute: abs(5000)}, 1000, true, 1000, true},
		{"absolute without total", interfaces.ResourceAlarmConfig{MemoryHighWatermarkAbsolute: abs(5000)}, 0, false, 5000, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, measured := resolveMemoryHighWatermark(tc.ra, tc.total, tc.totalOK)
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.measured, measured)
		})
	}
}

func TestBuildAlarmThresholdsUsesTotalMemoryOverride(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.ResourceAlarms.DiskFreeLimitBytes = 0
	cfg.ResourceAlarms.TotalMemoryAvailableOverride = 1 << 30
	th := alarmThresholdsForTotal(cfg, 8<<30, true) // the override wins over a detected total
	require.NotNil(t, th)
	want := uint64(644245094) // trunc(0.6 * 2^30)
	require.Equal(t, want, th.memSetBytes)
	require.Equal(t, want, th.memClearBytes, "no hysteresis: clear on the set threshold")

	cfg.ResourceAlarms.Hysteresis = 0.1
	th = alarmThresholdsForTotal(cfg, 8<<30, true)
	require.Equal(t, uint64(579820584), th.memClearBytes) // trunc(0.9 * want)
}

// The runtime limit follows a measured threshold only: 0.9 x the alarm for a
// known total or an absolute watermark, none for a zero watermark.
func TestBuildAlarmThresholdsRuntimeLimit(t *testing.T) {
	unsetenvForTest(t, "GOMEMLIMIT")
	cfg := config.DefaultConfig()
	cfg.ResourceAlarms.TotalMemoryAvailableOverride = 1 << 30
	require.Equal(t, int64(579820584), buildAlarmThresholds(cfg).memLimitBytes)

	cfg.ResourceAlarms.MemoryHighWatermark = 0
	require.Zero(t, buildAlarmThresholds(cfg).memLimitBytes)

	// A threshold on RabbitMQ's assumed 1 GiB is no basis for a runtime limit;
	// an absolute one is.
	cfg = config.DefaultConfig()
	th := alarmThresholdsForTotal(cfg, 0, false)
	require.Equal(t, uint64(644245094), th.memSetBytes)
	require.Zero(t, th.memLimitBytes)
	abs := interfaces.InformationUnit(1000)
	cfg.ResourceAlarms.MemoryHighWatermarkAbsolute = &abs
	require.Equal(t, int64(900), alarmThresholdsForTotal(cfg, 0, false).memLimitBytes)
}

func TestRuntimeMemoryLimitIsNinetyPercentOfTheAlarm(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	_, ok := runtimeMemoryLimit(1000)
	require.False(t, ok, "an operator-set GOMEMLIMIT wins, even when empty")

	// t.Setenv restores at cleanup; unset it for the rest of this test.
	unsetenvForTest(t, "GOMEMLIMIT")
	limit, ok := runtimeMemoryLimit(1000)
	require.True(t, ok)
	require.Equal(t, int64(900), limit)
	_, ok = runtimeMemoryLimit(0)
	require.False(t, ok, "no memory arm, no limit")
}

func TestAlarmMonitorSetsAndRestoresRuntimeMemoryLimit(t *testing.T) {
	unsetenvForTest(t, "GOMEMLIMIT")
	var calls []int64
	s := newAlarmServer()
	s.alarm = &alarmThresholds{
		interval:       time.Hour,
		memArmed:       true,
		memSetBytes:    1000,
		memLimitBytes:  900,
		memClearBytes:  1000,
		sampleMemory:   func() (uint64, bool) { return 0, true },
		sampleDiskFree: func() (uint64, bool) { return 0, false },
		shedMemory:     func() {},
		shedEveryTicks: 5,
		setMemoryLimit: func(v int64) int64 { calls = append(calls, v); return 12345 },
	}
	require.True(t, s.startAlarmMonitor())
	require.Equal(t, []int64{900}, calls)
	s.alarmCancel()
	require.Equal(t, []int64{900, 12345}, calls, "stop restores the previous limit")
}

// rabbit_alarm runs background_gc:run() before set_alarm for memory. The shed
// must run on the set edge, before the alarm is visible, and then every
// shedEveryTicks samples while it stays set.
func TestMemoryAlarmShedsBeforeSetAndPeriodically(t *testing.T) {
	rss := uint64(2000)
	s := newAlarmServer()
	var sheds []uint32
	s.alarm = &alarmThresholds{
		interval:       time.Second,
		memArmed:       true,
		memSetBytes:    1000,
		memClearBytes:  1000,
		sampleMemory:   func() (uint64, bool) { return rss, true },
		sampleDiskFree: func() (uint64, bool) { return 0, false },
		shedMemory:     func() { sheds = append(sheds, s.AlarmState()) },
		shedEveryTicks: 3,
	}

	s.sampleAlarmsOnce()
	require.Equal(t, []uint32{0}, sheds, "one shed on the set edge, before the alarm is raised")
	require.Equal(t, AlarmMemory, s.AlarmState())

	s.sampleAlarmsOnce()
	s.sampleAlarmsOnce()
	require.Len(t, sheds, 1)
	s.sampleAlarmsOnce()
	require.Equal(t, []uint32{0, AlarmMemory}, sheds, "re-shed after shedEveryTicks while set")

	rss = 100
	s.sampleAlarmsOnce()
	require.Zero(t, s.AlarmState())
	require.Len(t, sheds, 2, "no shed when the alarm clears")

	rss = 2000
	s.sampleAlarmsOnce()
	require.Len(t, sheds, 3, "the next set edge sheds again")
}

func TestMemoryAlarmShedUnderJournalArm(t *testing.T) {
	usage := &journalUsage{used: 0, set: 900, clear: 850}
	s := journalAlarmServer(usage, nil)
	shed := 0
	s.alarm.memArmed, s.alarm.memSetBytes, s.alarm.memClearBytes = true, 1000, 1000
	s.alarm.sampleMemory = func() (uint64, bool) { return 2000, true }
	s.alarm.shedMemory = func() { shed++ }
	s.alarm.shedEveryTicks = 5
	s.sampleAlarmsOnce()
	require.Equal(t, AlarmMemory, s.AlarmState())
	require.Equal(t, 1, shed)
}

// unsetenvForTest removes key for the rest of the test and restores it after.
func unsetenvForTest(t *testing.T, key string) {
	t.Helper()
	t.Setenv(key, "")
	require.NoError(t, os.Unsetenv(key))
}

// RabbitMQ documents vm_memory_high_watermark 0 as the way to stop all
// publishing: the memory alarm sets at the first check and stays set
// (vm_memory_monitor internal_update, ProcMem > 0). Relative and absolute 0
// both do it. On the wire, as in rabbit_reader, the publish that meets the
// alarm is handed to its channel and only then does the connection block
// (post_process_frame -> publish_received -> maybe_block): the client gets
// connection.blocked and no later publish is confirmed.
func TestMemoryWatermarkZeroBlocksPublishers(t *testing.T) {
	for name, mutate := range map[string]func(*config.AMQPConfig){
		"relative": func(cfg *config.AMQPConfig) { cfg.ResourceAlarms.MemoryHighWatermark = 0 },
		"absolute": func(cfg *config.AMQPConfig) {
			zero := interfaces.InformationUnit(0)
			cfg.ResourceAlarms.MemoryHighWatermarkAbsolute = &zero
		},
	} {
		t.Run(name, func(t *testing.T) {
			s, addr := startWireServer(t, func(cfg *config.AMQPConfig) {
				mutate(cfg)
				cfg.ResourceAlarms.CheckIntervalMS = 20
			}, func(s *Server) {
				// A parked reader reads one frame per probe, so a publish (three
				// frames) cannot complete inside the 300 ms window below, and
				// shutdown waits at most one probe for the parked reader.
				s.alarmParkProbe = time.Second
			})
			require.Eventually(t, func() bool { return s.AlarmState() == AlarmMemory }, 2*time.Second, 5*time.Millisecond,
				"the memory alarm sets at the first check")

			// A blocked connection reads one frame per park probe, so a
			// connection.close would wait for it; the test drops the socket.
			var sock net.Conn
			conn, err := amqp.DialConfig("amqp://guest:guest@"+addr+"/", amqp.Config{
				Dial: func(network, a string) (net.Conn, error) {
					c, err := net.Dial(network, a)
					sock = c
					return c, err
				},
			})
			require.NoError(t, err)
			t.Cleanup(func() { _ = sock.Close() })
			blocked := conn.NotifyBlocked(make(chan amqp.Blocking, 4))
			ch, err := conn.Channel()
			require.NoError(t, err)
			require.NoError(t, ch.Confirm(false))
			confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 2))
			q, err := ch.QueueDeclare("", false, true, true, false, nil)
			require.NoError(t, err)
			require.NoError(t, ch.Publish("", q.Name, false, false, amqp.Publishing{Body: []byte("x")}))

			select {
			case b := <-blocked:
				require.True(t, b.Active)
				require.Equal(t, "low on memory", b.Reason)
			case <-time.After(2 * time.Second):
				require.FailNow(t, "no connection.blocked")
			}
			require.NoError(t, ch.Publish("", q.Name, false, false, amqp.Publishing{Body: []byte("y")}))
			deadline := time.After(300 * time.Millisecond)
			for waiting := true; waiting; {
				select {
				case c := <-confirms:
					require.NotEqual(t, uint64(2), c.DeliveryTag, "a publish after connection.blocked was confirmed")
				case <-deadline:
					waiting = false
				}
			}
			require.Equal(t, AlarmMemory, s.AlarmState(), "the alarm never clears")
		})
	}
}
