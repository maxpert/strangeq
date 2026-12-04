package clusterraft

import "math"

const (
	defaultSnapshotBytes = 16 << 20
	// A journal data shard checkpoints no more often than once per this many
	// SnapshotBytes of applied log.
	checkpointSpacingFloor = 4
)

type checkpointCostMachine interface {
	CheckpointCostBytes() uint64
}

// Journal data shards amortize a checkpoint against the current live image.
// A separate applied-tail ceiling applies even when the routine slot is busy.
func (g *Group) checkpointPressure() (due, force bool) {
	machine, costAware := g.cfg.Machine.(checkpointCostMachine)
	if !g.cfg.BackgroundJournalCheckpoints || !costAware {
		return g.checkpointDue() || g.journalCheckpointNeeded(), false
	}
	baseline := g.cfg.SnapshotBytes
	target := min(scaleCheckpointThreshold(baseline, 32),
		max(scaleCheckpointThreshold(baseline, checkpointSpacingFloor), scaleCheckpointThreshold(machine.CheckpointCostBytes(), 64)))
	hardBytes := scaleCheckpointThreshold(baseline, 64)
	hardEntries := scaleCheckpointThreshold(g.cfg.SnapshotEntries, 64)
	return g.appliedLogBytes >= target || g.journalCheckpointNeeded(),
		g.appliedLogBytes >= hardBytes || g.applied-g.snapshotIndex >= hardEntries
}

func scaleCheckpointThreshold(value, multiplier uint64) uint64 {
	if value > math.MaxUint64/multiplier {
		return math.MaxUint64
	}
	return value * multiplier
}

// A shard with a small log can keep entire shared extents alive. Ask it to
// checkpoint when applied entries fall well behind the append frontier.
func (g *Group) journalCheckpointNeeded() bool {
	if g.applied <= g.snapshotIndex {
		return false
	}
	store := g.store
	reader, ok := store.node.reader.(*journalSegmentReader)
	return ok && len(store.state.entries) != 0 &&
		store.state.entries[0].offset < reader.store.checkpointFloor.Load()
}
