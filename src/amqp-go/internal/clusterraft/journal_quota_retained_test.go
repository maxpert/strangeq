package clusterraft

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

type retainedOwner interface {
	OpenGroup(Config) (*Group, error)
	RetainedBytes() (int64, int64)
	Close() error
}

// writeOneEntry makes the journal hold data, so its charged usage is nonzero.
func writeOneEntry(t *testing.T, owner retainedOwner) {
	t.Helper()
	group, err := owner.OpenGroup(Config{ID: 1, GroupID: 11, Dir: filepath.Join(t.TempDir(), "group"), Peers: []uint64{1}, Machine: &testMachine{}, TickInterval: -1})
	require.NoError(t, err)
	require.NoError(t, group.Campaign(t.Context()))
	_, err = group.Propose(t.Context(), []byte("entry"))
	require.NoError(t, err)
	require.NoError(t, group.Close())
}

func TestRetainedBytesReportsConfiguredQuota(t *testing.T) {
	for _, tc := range []struct {
		name       string
		configured int64
		want       int64
	}{
		{"zero selects the default", 0, DefaultJournalRetainedBytes},
		{"explicit value is used", 3 << 30, 3 << 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			single, err := OpenNodeJournalWithOptions(filepath.Join(t.TempDir(), "j"), true, JournalOptions{RetainedBytes: tc.configured})
			require.NoError(t, err)
			used, limit := single.RetainedBytes()
			require.Equal(t, tc.want, limit)
			require.Zero(t, used)
			writeOneEntry(t, single)
			used, _ = single.RetainedBytes()
			require.Positive(t, used)
			require.NoError(t, single.Close())

			pair, err := OpenNodeJournalPairWithOptions(t.TempDir(), true, 1, JournalOptions{RetainedBytes: tc.configured})
			require.NoError(t, err)
			used, limit = pair.RetainedBytes()
			require.Equal(t, tc.want, limit)
			require.Zero(t, used)
			writeOneEntry(t, pair)
			used, _ = pair.RetainedBytes()
			require.Positive(t, used)
			require.NoError(t, pair.Close())
		})
	}
}

func TestRetainedBytesDefaultIsEightGiB(t *testing.T) {
	require.Equal(t, int64(8<<30), int64(DefaultJournalRetainedBytes))
}

func TestJournalQuotaBelowUsageFailsWithKeyName(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "j")
	first, err := OpenNodeJournalWithOptions(dir, true, JournalOptions{})
	require.NoError(t, err)
	writeOneEntry(t, first)
	used, _ := first.RetainedBytes()
	require.Positive(t, used)
	require.NoError(t, first.Close())

	_, err = OpenNodeJournalWithOptions(dir, false, JournalOptions{RetainedBytes: used - 1})
	require.ErrorContains(t, err, "cluster.journal_quota_bytes")
	require.ErrorIs(t, err, errJournalTooLarge)

	reopened, err := OpenNodeJournalWithOptions(dir, false, JournalOptions{RetainedBytes: used})
	require.NoError(t, err)
	require.NoError(t, reopened.Close())

	_, err = OpenNodeJournalWithOptions(dir, false, JournalOptions{RetainedBytes: -1})
	require.Error(t, err)
}

func TestJournalQuotaBelowUsageFailsPairWithKeyName(t *testing.T) {
	root := t.TempDir()
	first, err := OpenNodeJournalPairWithOptions(root, true, 1, JournalOptions{})
	require.NoError(t, err)
	writeOneEntry(t, first)
	used, _ := first.RetainedBytes()
	require.Positive(t, used)
	require.NoError(t, first.Close())

	_, err = OpenNodeJournalPairWithOptions(root, false, 1, JournalOptions{RetainedBytes: used - 1})
	require.ErrorContains(t, err, "cluster.journal_quota_bytes")
}
