package clusterqueue

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// wideDictRecords is every dictionary slot filled with a distinct header of headerLen bytes, two
// records each: the dictionary section is then 1+16*(2+headerLen) bytes, past 65,535 for the
// longest legal headers.
func wideDictRecords(headerLen int) []PublishRecord {
	var records []PublishRecord
	for i := range maxDictEntries {
		header := bigPrefixVaried(headerLen, uint64(i))
		records = append(records, dictRecords(header, 2, 1, uint64(i)*2)...)
	}
	return records
}

func TestIO8DictWideSectionNeverPanics(t *testing.T) {
	for _, headerLen := range []int{maxDictHeader - 2, maxDictHeader - 1, maxDictHeader} {
		t.Run(fmt.Sprintf("header%d", headerLen), func(t *testing.T) {
			records := wideDictRecords(headerLen)
			want := envelopes(records)
			frame, err := EncodePublishBatchRecords(queueName, 1, records)
			require.NoError(t, err)
			command, err := DecodeCommand(frame)
			require.NoError(t, err, "validation accepts the batch")
			require.True(t, command.isHeaderDict())
			dict, _, ok := parseBatchDict(command.Body)
			require.True(t, ok)
			require.Equal(t, maxDictEntries, dict.n)
			for i := range dict.n {
				require.Equal(t, records[2*i].Prefix, dict.header(i))
			}

			t.Run("cold", func(t *testing.T) {
				f := newDictFix(t, true)
				f.publishWire(frame)
				require.Equal(t, want, drain(f, len(want)))
			})
			t.Run("nil source", func(t *testing.T) {
				f := newDictFix(t, false)
				_, err := f.m.ApplyCommitted(frame, false)
				require.NoError(t, err)
				require.Equal(t, want, drain(f, len(want)))
			})
			t.Run("snapshot", func(t *testing.T) {
				f := newDictFix(t, true)
				f.publishWire(frame)
				state, refs := capture(t, f.m)
				restored := &Machine{}
				require.NoError(t, restored.RestoreRefs(state, refs, f.j.spanHolds()))
				require.Equal(t, want, drainOn(f, restored, len(want)))
			})
		})
	}
}

func drain(f *dictFix, n int) [][]byte { return drainOn(f, f.m, n) }

func drainOn(f *dictFix, m *Machine, n int) [][]byte {
	var got [][]byte
	for len(got) < n {
		batch := f.claimOn(m, MaxClaimBatchMessages)
		require.NotEmpty(f.t, batch)
		got = append(got, batch...)
	}
	return got
}
