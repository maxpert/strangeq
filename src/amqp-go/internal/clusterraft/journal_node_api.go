package clusterraft

import (
	"errors"
	"fmt"
	"math"
	"slices"
)

// DefaultJournalRetainedBytes is the journal quota used when
// JournalOptions.RetainedBytes is zero.
const DefaultJournalRetainedBytes = journalGroupMaxFileBytes

// journalQuotaKey names the operator-facing setting in quota errors.
const journalQuotaKey = "cluster.journal_quota_bytes"

func retainedBytesOrDefault(configured int64) int64 {
	if configured == 0 {
		return DefaultJournalRetainedBytes
	}
	return configured
}

// quotaOpenError names the config key when recovery finds more journal data
// than the configured quota allows.
func quotaOpenError(err error, retained int64) error {
	if errors.Is(err, errJournalTooLarge) {
		return fmt.Errorf("%s=%d is below the current journal usage: %w", journalQuotaKey, retained, err)
	}
	return err
}

// NodeJournal owns the single append writer and reader shared by the catalog
// and data groups on an replicated node.
type NodeJournal struct {
	store *journalGroupNode
}

// OpenNodeJournal opens the segmented store. Only provisioning may create
// its manifest. The selected journal files are required on every reopen.
func OpenNodeJournal(dir string, create bool) (*NodeJournal, error) {
	return openNodeJournal(dir, create, false)
}

// OpenNodeJournalWithRangeSync opts into Linux synchronous range writes for
// clean-prefix append batches. Other platforms retain normal journal sync.
// The format and create semantics are identical to OpenNodeJournal.
func OpenNodeJournalWithRangeSync(dir string, create bool) (*NodeJournal, error) {
	return openNodeJournal(dir, create, true)
}

// JournalOptions configures journal startup and append completion. Zero values
// preserve full durability.
// ProcessDurability is for an isolated one-voter owner. Its caller must invoke
// RequireFullDurability before activating transport or admitting another member.
// Linux selects versioned process recovery roots and requires a readable, nonempty
// kernel boot ID. Other platforms retain the unrooted process-write path.
// Process recovery roots require fresh storage and cannot migrate an old journal.
type JournalOptions struct {
	RangeSync         bool
	ProcessDurability bool
	// RetainedBytes caps the bytes the journal may retain on disk. Zero means
	// DefaultJournalRetainedBytes. A value below current usage fails the open.
	RetainedBytes int64
	// SyncDepth is the number of fdatasync calls a strict journal keeps in
	// flight, each on its own file description. Zero means the default, 2;
	// 1 keeps one sync at a time.
	SyncDepth int
	// ValidateBeforeRecovery runs after acquiring ownership and before
	// modifying recovery state. A journal pair runs it under stream 0's lock.
	ValidateBeforeRecovery func() error
	// TransferPackBytes caps the journal record a snapshot install stages
	// its received bodies in. Zero means 4 MiB. A test sets it lower so a
	// small checkpoint installs across several records.
	TransferPackBytes int
}

func OpenNodeJournalWithOptions(dir string, create bool, options JournalOptions) (*NodeJournal, error) {
	return openNodeJournalOptions(dir, create, options, nil)
}

func openNodeJournal(dir string, create, rangeSync bool) (*NodeJournal, error) {
	return OpenNodeJournalWithOptions(dir, create, JournalOptions{RangeSync: rangeSync})
}

func openNodeJournalOptions(dir string, create bool, options JournalOptions, durability *journalDurability) (*NodeJournal, error) {
	hooks, extent, err := processRootServingOptions(dir, create, options)
	if err != nil {
		return nil, err
	}
	hooks.validateBeforeRecovery = options.ValidateBeforeRecovery
	hooks.syncDepth = options.SyncDepth
	retained := retainedBytesOrDefault(options.RetainedBytes)
	store, err := openSegmentedGroupNode(dir, create, options.RangeSync, extent, retained, nil, hooks)
	if err != nil {
		return nil, quotaOpenError(err, retained)
	}
	store.transferPackBytes = options.TransferPackBytes
	if options.ProcessDurability {
		if durability == nil {
			durability = &journalDurability{}
		}
		store.writer.durability = durability
	}
	if reader, ok := store.reader.(*journalSegmentReader); ok && reader.store.processRoots != nil && !options.ProcessDurability {
		if err := store.writer.requireFullDurability(); err != nil {
			_ = store.close()
			return nil, err
		}
	}
	return &NodeJournal{store: store}, nil
}

func (n *NodeJournal) OpenGroup(config Config) (*Group, error) { return n.store.openGroup(config) }

// GroupIDs reports the durable group inventory that survived recovery. The
// owning node applies its retirement markers before opening these groups.
func (n *NodeJournal) GroupIDs() []uint64 {
	n.store.mu.Lock()
	defer n.store.mu.Unlock()
	ids := make([]uint64, 0, len(n.store.groups))
	for id := range n.store.groups {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func (n *NodeJournal) HasGroup(id uint64) bool {
	n.store.mu.Lock()
	defer n.store.mu.Unlock()
	return n.store.groups[id] != nil
}

// RetainedBytes reports the bytes the journal currently charges against its
// quota and the quota itself.
func (n *NodeJournal) RetainedBytes() (used, limit int64) {
	reader, ok := n.store.reader.(*journalSegmentReader)
	if !ok {
		return 0, 0
	}
	quota := reader.store.quota
	quota.mu.Lock()
	defer quota.mu.Unlock()
	return quota.used, quota.limit
}

// RetentionStats splits the journal's retained bytes by what holds them.
func (n *NodeJournal) RetentionStats() JournalRetentionStats {
	reader, ok := n.store.reader.(*journalSegmentReader)
	if !ok {
		return JournalRetentionStats{}
	}
	return reader.store.retentionStats(&reader.store.punch)
}

// AlarmBand reports the bytes in use and the used-bytes values at which the
// usage alarm raises and clears, read under one lock.
func (n *NodeJournal) AlarmBand() (used, set, clear int64) {
	reader, ok := n.store.reader.(*journalSegmentReader)
	if !ok {
		return 0, 0, 0
	}
	return reader.store.quota.alarmBand()
}

// PressureRoom reports whether the journal quota is under pressure and how
// much bounded growth still fits under its ceiling (negative once past it).
func (n *NodeJournal) PressureRoom() (pressured bool, room int64) {
	reader, ok := n.store.reader.(*journalSegmentReader)
	if !ok {
		return false, math.MaxInt64
	}
	return reader.store.quota.pressureRoom()
}

// PublishRoom reports how many more bytes fit below the quota's pressure line,
// after usage and every charged command in flight.
func (n *NodeJournal) PublishRoom() int64 {
	reader, ok := n.store.reader.(*journalSegmentReader)
	if !ok {
		return math.MaxInt64
	}
	return reader.store.quota.publishRoom()
}

func (n *NodeJournal) Failure() error { return n.store.writer.failure() }

// Close releases node ownership after all Group handles are closed.
func (n *NodeJournal) Close() error { return n.store.close() }

// RequireFullDurability permanently disables process completion and waits for
// every previously admitted append to cross the physical durability fence.
func (n *NodeJournal) RequireFullDurability() error { return n.store.writer.requireFullDurability() }
