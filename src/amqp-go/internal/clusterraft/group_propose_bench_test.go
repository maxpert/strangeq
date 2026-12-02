package clusterraft

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
)

// proposeBenchMachine has a body classifier, so every Propose takes the
// quota pressure check, as a cluster shard does.
type proposeBenchMachine struct{}

func (proposeBenchMachine) Apply([]byte) []byte       { return nil }
func (proposeBenchMachine) Snapshot() ([]byte, error) { return []byte("s"), nil }
func (proposeBenchMachine) Restore([]byte) error      { return nil }
func (proposeBenchMachine) JournalClass([]byte) clusterproposal.Class {
	return clusterproposal.AddsBody
}

// BenchmarkProposeNoPressure uses only the basic proposal APIs, with no
// bounded-admission calls. Syncs are off to measure the
// proposal path, not the disk. Use a fixed -benchtime (e.g. 20000x) so the
// journal stays far below pressure.
func BenchmarkProposeNoPressure(b *testing.B) {
	dir := b.TempDir()
	hooks := journalSegmentHooks{
		syncFile: func(*os.File) error { return nil },
		syncDir:  func(string) error { return nil },
	}
	node, err := openSegmentedGroupNode(dir, true, false, 64<<20, 1<<30, nil, hooks)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = node.close() }()
	group, err := node.openGroup(Config{
		ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group"), Peers: []uint64{1}, Machine: proposeBenchMachine{},
		TickInterval: -1, SnapshotEntries: 1 << 40, SnapshotBytes: 1 << 40,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = group.Close() }()
	if err := group.Campaign(b.Context()); err != nil {
		b.Fatal(err)
	}
	data := make([]byte, 1024)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := group.Propose(b.Context(), data); err != nil {
			b.Fatal(err)
		}
	}
}
