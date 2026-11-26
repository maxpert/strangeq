package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNewStorageEngine_FailsWhenWALDirUnwritable checks that the constructor
// returns an error (not a silently degraded *StorageEngine) when WAL construction
// fails due to a disk/permission error. Discarding the error would return a
// fully-constructed storage with wal=nil.
func TestNewStorageEngine_FailsWhenWALDirUnwritable(t *testing.T) {
	tmpDir := t.TempDir()

	// Create a regular file where the WAL directory would be (<tmpDir>/wal).
	// os.MkdirAll will fail because the path is a file, not a directory.
	walDir := filepath.Join(tmpDir, "wal")
	require.NoError(t, os.WriteFile(walDir, []byte("blocker"), 0644))

	ds, err := NewStorageEngineWithConfig(tmpDir, interfaces.EngineConfig{})
	require.Error(t, err, "constructor must fail when WAL dir cannot be created")
	assert.Nil(t, ds, "no storage should be returned on construction failure")
	assert.Contains(t, err.Error(), "WAL")
}

// TestNewStorageEngine_FailsWhenMetadataDirUnwritable checks that metadata
// store construction failure is also fatal.
func TestNewStorageEngine_FailsWhenMetadataDirUnwritable(t *testing.T) {
	tmpDir := t.TempDir()

	// Block the metadata directory
	metaDir := filepath.Join(tmpDir, "metadata")
	require.NoError(t, os.WriteFile(metaDir, []byte("blocker"), 0644))

	ds, err := NewStorageEngineWithConfig(tmpDir, interfaces.EngineConfig{})
	require.Error(t, err)
	assert.Nil(t, ds)
	assert.Contains(t, err.Error(), "metadata")
}

// TestNewStorageEngine_SucceedsOnValidDir checks the happy path still works.
func TestNewStorageEngine_SucceedsOnValidDir(t *testing.T) {
	tmpDir := t.TempDir()

	ds, err := NewStorageEngineWithConfig(tmpDir, interfaces.EngineConfig{})
	require.NoError(t, err)
	require.NotNil(t, ds)
	assert.NotNil(t, ds.wal, "WAL should be initialized on valid dir")
	assert.NotNil(t, ds.segments, "segments should be initialized on valid dir")
	assert.NotNil(t, ds.metadataStore, "metadata store should be initialized on valid dir")
	_ = ds.Close()
}

// TestStoreMessage_DurableWithoutWAL_ReturnsError checks the defense-in-depth
// check: even if a StorageEngine somehow has wal==nil, a durable (DeliveryMode=2)
// publish is rejected with an explicit error rather than silently stored in-memory only.
func TestStoreMessage_DurableWithoutWAL_ReturnsError(t *testing.T) {
	// Construct a StorageEngine with wal==nil directly (simulates a degraded state
	// that should now be impossible via the public constructor, but tests the defense).
	ds := &StorageEngine{
		hot:          newHotCache(16*1024*1024, 256*1024*1024),
		transactions: make(map[string]*interfaces.Transaction),
		dataDir:      t.TempDir(),
	}

	msg := &protocol.Message{
		DeliveryTag:  1,
		DeliveryMode: 2, // durable
		Body:         []byte("durable payload"),
	}

	err := ds.StoreMessage("test-queue", msg)
	require.Error(t, err, "durable publish with nil WAL must be rejected")
	assert.Contains(t, err.Error(), "WAL unavailable")
}

// TestStoreMessage_TransientWithoutWAL_StillWorks checks that transient (non-durable)
// messages can still be stored when WAL is nil; only durable messages are rejected.
func TestStoreMessage_TransientWithoutWAL_StillWorks(t *testing.T) {
	ds := &StorageEngine{
		hot:          newHotCache(16*1024*1024, 256*1024*1024),
		transactions: make(map[string]*interfaces.Transaction),
		dataDir:      t.TempDir(),
	}

	msg := &protocol.Message{
		DeliveryTag:  1,
		DeliveryMode: 1, // transient
		Body:         []byte("transient payload"),
	}

	err := ds.StoreMessage("test-queue", msg)
	require.NoError(t, err, "transient publish with nil WAL should succeed (in-memory only)")

	retrieved, err := ds.GetMessage("test-queue", 1)
	require.NoError(t, err)
	assert.Equal(t, "transient payload", string(retrieved.Body))
}
