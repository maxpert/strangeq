package clusterraft

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestJournalAlarmThresholds(t *testing.T) {
	for _, tc := range []struct {
		name           string
		limit, streams int64
		set, clear     int64
	}{
		{"single stream 1 GiB", 1024 * mib, 1, 848 * mib, 816 * mib},
		{"dual stream 1 GiB", 1024 * mib, 2, 784 * mib, 752 * mib},
		{"single stream 8 GiB", 8192 * mib, 1, 7680 * mib, 7552 * mib},
		{"128 MiB clamps clear to zero", 128 * mib, 1, 1, 0},
		{"1 MiB quota", mib, 1, 1, 0},
		{"1000 byte quota", 1000, 1, 1, 0},
		{"one byte quota", 1, 2, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			set, clear := journalAlarmThresholds(tc.limit, tc.streams)
			require.Equal(t, tc.set, set, "set")
			require.Equal(t, tc.clear, clear, "clear")
			pressure := max(int64(2), tc.limit-journalFrameHeadroom(&journalSegmentQuota{limit: tc.limit, streams: tc.streams})-journalPressureReserve(tc.limit))
			require.GreaterOrEqual(t, clear, int64(0))
			require.Less(t, clear, set)
			require.Less(t, set, pressure)
		})
	}
}

// The alarm must raise while publishers can still publish: at the set value
// the quota is not under pressure yet, and the alarm clears long before it is.
func TestJournalAlarmRaisesBeforeQuotaPressure(t *testing.T) {
	for _, streams := range []int64{1, 2} {
		q := &journalSegmentQuota{limit: 1024 * mib, streams: streams}
		set, clear := journalAlarmThresholds(q.limit, q.streams)
		pressureAt := q.limit - journalFrameHeadroom(q) - journalPressureReserve(q.limit)

		q.used = set
		require.False(t, q.underPressure(), "streams=%d: publishers still run when the alarm raises", streams)
		q.used = pressureAt - 1
		require.False(t, q.underPressure())
		require.GreaterOrEqual(t, q.used, set, "alarm is already raised one byte before pressure")
		q.used = pressureAt
		require.True(t, q.underPressure())
		require.Less(t, set, pressureAt)
		require.Less(t, clear, set)
	}
}

func TestAlarmBandMatchesQuota(t *testing.T) {
	single, err := OpenNodeJournalWithOptions(filepath.Join(t.TempDir(), "j"), true, JournalOptions{RetainedBytes: 1024 * mib})
	require.NoError(t, err)
	used, set, clear := single.AlarmBand()
	require.Zero(t, used)
	require.Equal(t, [2]int64{848 * mib, 816 * mib}, [2]int64{set, clear})
	writeOneEntry(t, single)
	used, _, _ = single.AlarmBand()
	require.Positive(t, used)
	require.NoError(t, single.Close())

	pair, err := OpenNodeJournalPairWithOptions(t.TempDir(), true, 1, JournalOptions{RetainedBytes: 1024 * mib})
	require.NoError(t, err)
	_, set, clear = pair.AlarmBand()
	require.Equal(t, [2]int64{784 * mib, 752 * mib}, [2]int64{set, clear})
	require.NoError(t, pair.Close())
}
