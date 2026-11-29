package cluster

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// requireRefusedUntouched opens dir through every entry point and requires ErrOlderDataDir naming
// evidence, with every file's bytes unchanged and no file added.
func requireRefusedUntouched(t *testing.T, cfg Config, evidence string) {
	t.Helper()
	before := journalTestStorageDigest(t, cfg.Directory)
	for name, open := range map[string]func() (*Node, error){
		"Open":       func() (*Node, error) { return Open(cfg) },
		"Initialize": func() (*Node, error) { return nil, Initialize(cfg) },
		"OpenLocal":  func() (*Node, error) { return OpenLocal(Config{Directory: cfg.Directory, NewMachine: cfg.NewMachine}) },
	} {
		node, err := open()
		if node != nil {
			_ = node.Close()
		}
		require.ErrorIs(t, err, ErrOlderDataDir, name)
		require.ErrorContains(t, err, evidence, name)
		require.ErrorContains(t, err, "older StrangeQ storage format", name)
		require.Equal(t, before, journalTestStorageDigest(t, cfg.Directory), "%s modified a refused directory", name)
	}
}

func TestIO8RefuseOlderDataDir(t *testing.T) {
	for _, marker := range []string{
		"journal-identity-v1.json", "journal-small-body-identity-v1.json", "peer-activation-v1.json", "catalog-cache",
	} {
		t.Run(marker, func(t *testing.T) {
			cfg := journalTestNodeConfig(t)
			require.NoError(t, os.WriteFile(filepath.Join(cfg.Directory, marker), []byte(`{"Peer":{"ID":1}}`), 0600))
			require.NoError(t, os.WriteFile(filepath.Join(cfg.Directory, "bystander"), []byte("keep"), 0600))
			requireRefusedUntouched(t, cfg, marker)
		})
	}

	t.Run("old storage mode only", func(t *testing.T) {
		cfg := journalTestNodeConfig(t)
		old := "segmented-journal" + deadLetterStorageModeSuffix
		require.NoError(t, os.WriteFile(filepath.Join(cfg.Directory, clusterStorageModeFile), []byte(old), 0600))
		requireRefusedUntouched(t, cfg, clusterStorageModeFile)
		requireRefusedUntouched(t, cfg, old)
	})

	t.Run("a marker in a cluster directory that already ran", func(t *testing.T) {
		cfg := journalTestNodeConfig(t)
		require.NoError(t, Initialize(cfg))
		require.NoError(t, os.WriteFile(filepath.Join(cfg.Directory, "peer-activation-v1.json"), []byte("{}"), 0600))
		requireRefusedUntouched(t, cfg, "peer-activation-v1.json")
	})

	t.Run("previous format epoch", func(t *testing.T) {
		cfg := journalTestNodeConfig(t)
		stub := &Node{cfg: cfg}
		_, mode, err := stub.storageIdentity()
		require.NoError(t, err)
		require.Equal(t, "-format-io8b", formatEpochSuffix)
		old := strings.TrimSuffix(mode, "b")
		require.NotEqual(t, mode, old)
		require.NoError(t, os.WriteFile(filepath.Join(cfg.Directory, clusterStorageModeFile), []byte(old), 0600))
		requireRefusedUntouched(t, cfg, clusterStorageModeFile)
		requireRefusedUntouched(t, cfg, old)
	})

	t.Run("new format partial init opens", func(t *testing.T) {
		cfg := journalTestNodeConfig(t)
		stub := &Node{cfg: cfg}
		_, mode, err := stub.storageIdentity()
		require.NoError(t, err)
		require.Contains(t, mode, formatEpochSuffix)
		require.NoError(t, os.WriteFile(filepath.Join(cfg.Directory, clusterStorageModeFile), []byte(mode), 0600))
		require.NoError(t, os.WriteFile(filepath.Join(cfg.Directory, clusterProvisionTemp+"123"), []byte("partial"), 0600))
		require.NoError(t, refuseOlderFormat(cfg.Directory))
		require.NoError(t, Initialize(cfg))
		node, err := Open(cfg)
		require.NoError(t, err)
		require.NoError(t, node.Close())
	})

	t.Run("missing directory", func(t *testing.T) {
		require.NoError(t, refuseOlderFormat(filepath.Join(t.TempDir(), "absent")))
	})
}
