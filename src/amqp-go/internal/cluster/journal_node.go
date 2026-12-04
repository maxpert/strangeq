package cluster

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/maxpert/amqp-go/internal/clusterraft"
)

const (
	boltIdentityFile             = "identity.json"
	journalIdentityFile          = "journal-identity-v2.msgp"
	smallBodyJournalIdentityFile = "journal-small-body-identity-v2.msgp"
	catalogCacheFile             = "catalog-cache-v2"
	clusterStorageModeFile       = "raft-storage-mode-v1"
	clusterProvisionTemp         = ".cluster-provision-"
	journalDirectory             = "raft-journal"
	journalProvisionedFile       = "journal-provisioned-v1"
	deadLetterStorageModeSuffix  = "-dead-letter-v2"
	// The snapshot representation is unchanged. The new epoch fences
	// older binaries that cannot decode newly queued MQTT messages.
	formatEpochSuffix      = "-format-io8d"
	priorFormatEpochSuffix = "-format-io8c"
	olderFormatEpochSuffix = "-format-io8b"
)

// ErrOlderDataDir is returned when a data directory was written by an older storage format.
var ErrOlderDataDir = errors.New("data directory was written by an older StrangeQ storage format")

// olderFormatMarkers are the files an earlier build wrote under names this build no longer uses.
var olderFormatMarkers = [...]string{"journal-identity-v1.json", "journal-small-body-identity-v1.json", "peer-activation-v1.json", "catalog-cache"}

// refuseOlderFormat fails when dir holds an older build's identity, activation or catalog cache
// file, or a storage mode outside the supported epochs. It only reads, so a refused
// directory is left exactly as it was.
func refuseOlderFormat(dir string) error {
	for _, name := range olderFormatMarkers {
		_, err := os.Lstat(filepath.Join(dir, name))
		if err == nil {
			return olderDataDir(dir, name)
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	mode, err := os.ReadFile(filepath.Join(dir, clusterStorageModeFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if _, ok := storageModePrefix(string(mode)); !ok {
		return olderDataDir(dir, fmt.Sprintf("%s = %q", clusterStorageModeFile, mode))
	}
	return nil
}

func olderDataDir(dir, evidence string) error {
	return fmt.Errorf("%w: %s holds %s; this build accepts storage formats %q, %q, and %q. "+
		"Move the directory aside and start with an empty one, or run the build that wrote it",
		ErrOlderDataDir, dir, evidence,
		strings.TrimPrefix(formatEpochSuffix, "-format-"),
		strings.TrimPrefix(priorFormatEpochSuffix, "-format-"),
		strings.TrimPrefix(olderFormatEpochSuffix, "-format-"))
}

func storageModePrefix(mode string) (string, bool) {
	for _, suffix := range [...]string{formatEpochSuffix, priorFormatEpochSuffix, olderFormatEpochSuffix} {
		if prefix, ok := strings.CutSuffix(mode, suffix); ok {
			return prefix, true
		}
	}
	return mode, false
}

type nodeJournalOwner interface {
	OpenGroup(clusterraft.Config) (*clusterraft.Group, error)
	GroupIDs() []uint64
	HasGroup(uint64) bool
	Failure() error
	RequireFullDurability() error
	RetainedBytes() (used, limit int64)
	AlarmBand() (used, set, clear int64)
	PressureRoom() (pressured bool, room int64)
	PublishRoom() int64
	WriteStats() clusterraft.JournalWriteStats
	RetentionStats() clusterraft.JournalRetentionStats
	ReadStats() clusterraft.JournalReadStats
	NoteBusyRefusal()
	Close() error
}

// JournalWriteStats reports the node journal writer's counters since open.
func (n *Node) JournalWriteStats() (stats clusterraft.JournalWriteStats, ok bool) {
	if n.journal == nil {
		return clusterraft.JournalWriteStats{}, false
	}
	return n.journal.WriteStats(), true
}

// RetentionStats splits the node journal's retained bytes by what holds them.
func (n *Node) RetentionStats() (stats clusterraft.JournalRetentionStats, ok bool) {
	if n.journal == nil {
		return clusterraft.JournalRetentionStats{}, false
	}
	return n.journal.RetentionStats(), true
}

func (n *Node) storageIdentity() (name, mode string, err error) {
	name, mode = journalIdentityFile, "journal"
	if n.cfg.ExperimentalAckAndClaim {
		mode = "journal-ack-and-claim"
	}
	if n.cfg.ExperimentalAssignments {
		mode = "journal-assignments"
	}
	if n.cfg.ExperimentalJournalBodyCompression {
		mode = "journal-assignments-compressed-bodies"
	}
	if n.cfg.ExperimentalJournalSmallBodyCompression {
		name, mode = smallBodyJournalIdentityFile, "journal-assignments-small-compressed-bodies"
	}
	mode = "segmented-" + mode
	if n.cfg.ExperimentalRaftJournalDualStream {
		mode += "-two-stream-parity-v1"
	}
	// Existing journal identities must carry the segmented storage mode.
	if exists, err := pathExists(n.path(name)); err != nil {
		return "", "", err
	} else if exists {
		if _, err := os.ReadFile(n.path(clusterStorageModeFile)); err != nil {
			return "", "", fmt.Errorf("journal lost its persistent storage mode: %w", err)
		}
	}
	for _, other := range [...]string{boltIdentityFile, journalIdentityFile, smallBodyJournalIdentityFile} {
		if other == name {
			continue
		}
		if exists, err := pathExists(n.path(other)); err != nil {
			return "", "", err
		} else if exists {
			return "", "", fmt.Errorf("cluster storage mode %s conflicts with persistent %s", mode, other)
		}
	}
	mode += deadLetterStorageModeSuffix + formatEpochSuffix
	if err := n.checkStorageModeClaim(mode); err != nil {
		return "", "", err
	}
	return name, mode, nil
}

func (n *Node) checkStorageModeClaim(mode string) error {
	prior, err := os.ReadFile(n.path(clusterStorageModeFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if prefix, ok := storageModePrefix(string(prior)); !ok || prefix+formatEpochSuffix != mode {
		return fmt.Errorf("cluster storage mode %s conflicts with persistent mode %q", mode, prior)
	}
	return nil
}

// Establish the mode for a fresh identity or check the existing claim before
// opening the journal.
func (n *Node) ensureStorageModeClaim(mode string) error {
	exists, err := pathExists(n.path(clusterStorageModeFile))
	if err != nil {
		return err
	}
	if !exists {
		return n.claimStorageMode(mode)
	}
	return n.checkStorageModeClaim(mode)
}

// Advance the replay fence only after obtaining the journal owner and before
// opening Raft groups or accepting any commands.
func (n *Node) upgradeStorageMode() error {
	path := n.path(clusterStorageModeFile)
	mode, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	prefix, ok := storageModePrefix(string(mode))
	if !ok || prefix+formatEpochSuffix == string(mode) {
		return nil
	}
	return durableFile(path, []byte(prefix+formatEpochSuffix))
}

func (n *Node) claimStorageMode(mode string) error {
	path := n.path(clusterStorageModeFile)
	if err := provisionFile(path, []byte(mode)); !errors.Is(err, os.ErrExist) {
		return err
	}
	// Two initializers may both find the directory empty. Only the first
	// link publishes the mode. A matching retry may finish provisioning it.
	if err := n.ensureStorageModeClaim(mode); err != nil {
		return err
	}
	return syncStorageDirectory(n.cfg.Directory)
}

func freshStorageDirectory(entries []os.DirEntry) bool {
	for _, entry := range entries {
		if !entry.Type().IsRegular() || (entry.Name() != clusterStorageModeFile &&
			!strings.HasPrefix(entry.Name(), clusterProvisionTemp)) {
			return false
		}
	}
	return true
}

func (n *Node) prepareJournal() error {
	// Mode claims are the primary fence. Also reject incompatible authority
	// directories before opening storage if metadata was restored separately.
	incompatible := []string{"raft-journal-0", "raft-journal-1"}
	if n.cfg.ExperimentalRaftJournalDualStream {
		incompatible = []string{journalDirectory}
	}
	for _, name := range incompatible {
		if exists, err := pathExists(n.path(name)); err != nil {
			return err
		} else if exists {
			return fmt.Errorf("cluster storage mode conflicts with persistent %s", name)
		}
	}
	marker := n.path(journalProvisionedFile)
	raw, err := os.ReadFile(marker)
	provisioned := err == nil
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if provisioned && !bytes.Equal(raw, []byte{1}) {
		return errors.New("invalid persistent raft journal provision marker")
	}
	established := provisioned
	entries, err := os.ReadDir(n.cfg.Directory)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if name == "initialized" || strings.HasPrefix(name, "opened-") || strings.HasPrefix(name, "retired-") {
			established = true
		}
		// A legacy per-group Bolt file is an incompatible authority even
		// if its old identity file was removed independently.
		if _, parseErr := strconv.ParseUint(name, 10, 64); parseErr == nil && entry.IsDir() {
			exists, err := pathExists(n.path(name + "/raft.db"))
			if err != nil {
				return err
			}
			if exists {
				return fmt.Errorf("cluster storage mode journal conflicts with persistent Bolt group %s", name)
			}
		}
	}
	opts := clusterraft.JournalOptions{
		RangeSync:         n.cfg.ExperimentalRaftRangeSync,
		ProcessDurability: n.cfg.ProcessDurability,
		RetainedBytes:     n.cfg.JournalQuotaBytes,
		SyncDepth:         n.cfg.RaftJournalSyncDepth,
		TransferPackBytes: n.cfg.transferPackBytes,
	}
	if n.cfg.local && !n.cfg.localPeerEndpointConfigured {
		// A previous owner may have activated after OpenLocal's preflight.
		opts.ValidateBeforeRecovery = func() error {
			return requireNoPeerActivation(n.path(peerActivationFile))
		}
	}
	var owner nodeJournalOwner
	if n.cfg.ExperimentalRaftJournalDualStream {
		owner, err = clusterraft.OpenNodeJournalPairWithOptions(n.cfg.Directory, !established, n.cfg.Peer.ID, opts)
	} else {
		owner, err = clusterraft.OpenNodeJournalWithOptions(n.path(journalDirectory), !established, opts)
	}
	if err != nil {
		if established && errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("node lost its established persistent raft journal: %w", err)
		}
		return err
	}
	n.journal = owner
	if !provisioned {
		return durableFile(marker, []byte{1})
	}
	return nil
}

func (n *Node) storeExists(id uint64) (bool, error) {
	return n.journal.HasGroup(id), nil
}
