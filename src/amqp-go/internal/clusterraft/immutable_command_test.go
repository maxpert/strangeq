package clusterraft

import (
	"bytes"
	"io"
	"path/filepath"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

type immutableCommandFixture struct {
	testMachine
	optIn    bool
	commands [][]byte
	sources  []io.ReaderAt
	prefix   int
	capacity int
}

func (m *immutableCommandFixture) AcceptsImmutableJournalCommands() bool { return m.optIn }

func (m *immutableCommandFixture) ApplyJournaled(data []byte, wantReply bool, source io.ReaderAt) ([]byte, error) {
	m.commands = append(m.commands, data)
	m.sources = append(m.sources, source)
	if owned, ok := source.(interface{ ImmutableJournalCommandBacking() (int, int) }); ok {
		m.prefix, m.capacity = owned.ImmutableJournalCommandBacking()
	}
	reply := m.Apply(data)
	if !wantReply {
		reply = nil
	}
	return reply, nil
}

// The capability follows the machine's opt-in alone: the bytes' ownership is
// the same in every durability mode, so barrier certifies as process does.
func TestImmutableCommandCapabilityRequiresOnlyOptIn(t *testing.T) {
	for _, tc := range []struct {
		name           string
		process, optIn bool
	}{
		{name: "process", process: true, optIn: true},
		{name: "barrier", process: false, optIn: true},
		{name: "ordinary-machine", process: true, optIn: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			node, err := OpenNodeJournalWithOptions(dir, true, JournalOptions{ProcessDurability: tc.process})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, node.Close()) })
			machine := &immutableCommandFixture{optIn: tc.optIn}
			group, err := node.OpenGroup(Config{
				ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group"), Peers: []uint64{1},
				Machine: machine, TickInterval: -1, ProcessDurability: tc.process,
				AssignmentReplicaBodies: true,
			})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, group.Close()) })
			require.NoError(t, group.Campaign(t.Context()))
			body := bytes.Repeat([]byte{0xae}, 64<<10)
			_, err = group.Propose(t.Context(), body)
			require.NoError(t, err)
			require.Len(t, machine.commands, 1)
			command := machine.commands[0]
			require.NotSame(t, &body[0], &command[0], "Ready must own bytes independent of the proposal caller")
			clear(body)
			require.Equal(t, bytes.Repeat([]byte{0xae}, 64<<10), command)
			requireJournaledCommand(t, machine.sources[0], command)
			if tc.optIn {
				require.Equal(t, len(key{}), machine.prefix)
				require.Equal(t, cap(command)+len(key{}), machine.capacity)
				// Forwarding provenance through assignment sources must also
				// preserve real segment ownership, not turn SpanHolds into a no-op.
				holds := machine.sources[0].(interface {
					SpanHolds() clusterproposal.SpanHolds
				}).SpanHolds()
				require.NotNil(t, holds)
				span := machine.sources[0].(interface{ JournalSpan() (int64, int64, int64) })
				start, end, base := span.JournalSpan()
				require.NoError(t, holds.RetainSpan(start, end, 1))
				store := node.store.pinStore()
				held := journalRetirementRange{group: 11, start: start, end: end}
				require.NotZero(t, spanHoldRefs(store, held), "RetainSpan takes a real hold")
				requireJournaledCommand(t, io.NewSectionReader(holds.SpanReader(), base, int64(len(command))), command)
				holds.ReleaseSpans([]clusterproposal.SpanHold{{Start: start, End: end, N: 1}})
				require.Zero(t, spanHoldRefs(store, held), "the release drops it")
				require.NoError(t, node.RequireFullDurability())
				after := bytes.Repeat([]byte{0x5c}, 64<<10)
				_, err = group.Propose(t.Context(), after)
				require.NoError(t, err)
				owned := machine.sources[1].(interface{ ImmutableJournalCommandBacking() (int, int) })
				prefix, capacity := owned.ImmutableJournalCommandBacking()
				require.Equal(t, len(key{}), prefix, "full durability keeps the certificate")
				require.Equal(t, cap(machine.commands[1])+len(key{}), capacity)
				requireJournaledCommand(t, machine.sources[1], after)
			} else {
				require.Zero(t, machine.prefix)
				require.Zero(t, machine.capacity)
			}
		})
	}
}
