package main

import (
	"bytes"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/stretchr/testify/require"
)

const io8RefusalConfig = "STRANGEQ_TEST_IO8_REFUSAL_CONFIG"

// Runs the production entry point in a child process for TestIO8BinaryRefusesOlderDataDir.
func TestIO8RefusalChild(t *testing.T) {
	path := os.Getenv(io8RefusalConfig)
	if path == "" {
		return
	}
	os.Args = []string{"amqp-server", "--config", path}
	main()
}

// testdata/io8-old-datadir is a data directory the pre-IO8 build (main at 95ef2d4, local cluster
// mode, one shard) wrote by starting, stopping and starting once more. That build reopens it; this
// one must refuse it and leave every file as it was.
func TestIO8BinaryRefusesOlderDataDir(t *testing.T) {
	data := t.TempDir()
	dir := filepath.Join(data, "cluster")
	require.NoError(t, os.CopyFS(data, os.DirFS(filepath.Join("testdata", "io8-old-datadir"))))
	before := readTree(t, dir)
	require.Contains(t, before, "journal-identity-v1.json")

	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	_, port, err := net.SplitHostPort(l.Addr().String())
	require.NoError(t, err)
	require.NoError(t, l.Close())
	cfg := config.DefaultConfig()
	cfg.Storage.Path = data
	cfg.Storage.Durability = interfaces.DurabilityProcess
	cfg.Cluster = config.ClusterConfig{Local: true, Shards: 1}
	cfg.Network.Address = "127.0.0.1"
	cfg.Network.Port, err = strconv.Atoi(port)
	require.NoError(t, err)
	settings := filepath.Join(t.TempDir(), "broker.yaml")
	require.NoError(t, cfg.Save(settings))

	executable, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.Command(executable, "-test.run=^TestIO8RefusalChild$")
	cmd.Env = append(os.Environ(), io8RefusalConfig+"="+settings)
	var stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stderr, &stderr
	require.NoError(t, cmd.Start())
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	select {
	case err := <-exited:
		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit, "output: %s", stderr.String())
		require.NotZero(t, exit.ExitCode(), "output: %s", stderr.String())
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		<-exited
		t.Fatalf("binary did not refuse the older data dir within 10 s; output: %s", stderr.String())
	}
	require.Contains(t, stderr.String(), "older StrangeQ storage format")
	require.Contains(t, stderr.String(), "journal-identity-v1.json")

	require.Equal(t, before, readTree(t, dir), "the refused directory changed")
}

func readTree(t *testing.T, dir string) map[string]string {
	t.Helper()
	files := map[string]string{}
	require.NoError(t, filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		raw, err := os.ReadFile(path)
		rel, _ := filepath.Rel(dir, path)
		files[rel] = string(raw)
		return err
	}))
	return files
}
