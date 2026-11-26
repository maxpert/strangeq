package clusterraft

import "time"

// pressureCheckpointDue reports whether a checkpoint now would release a
// sealed extent: the oldest retained entry sits in one, or the current
// snapshot blob pins spans in one and some span was released since the last
// checkpoint was captured. The caller holds g.mu and has seen pressure.
func (g *Group) pressureCheckpointDue(now time.Time) bool {
	if g.applied <= g.snapshotIndex || now.Sub(g.lastPressureCheckpoint) < pressureCheckpointInterval {
		return false
	}
	store := g.store.node.pinStore()
	if store == nil {
		return false
	}
	active := store.activeExtentBase()
	state := g.store.state
	if len(state.entries) != 0 && state.entries[0].offset < active {
		return true
	}
	name := state.snapshot.name
	return name != "" && store.pinsBelow(journalPinOwner{group: g.store.group, name: name}, active) &&
		store.groupSpanReleases(g.store.group) != g.checkpointReleaseMark
}

// groupSpanReleases reads the store's release counter for this group.
func (g *Group) groupSpanReleases() uint64 {
	store := g.store.node.pinStore()
	if store == nil {
		return 0
	}
	return store.groupSpanReleases(g.store.group)
}
