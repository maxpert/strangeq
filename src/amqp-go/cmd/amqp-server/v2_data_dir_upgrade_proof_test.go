//go:build unix

package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// Proof: a data dir written by the pinned Version-0 server (machine Version 0, raw v2 snapshot)
// must open on the current tree, be upgraded by the leader (UpgradeMachine), write an SQSNAP03 checkpoint, and then
// restart and drain with every surviving message intact and exactly once.

// upgradeV0Commit is the last server with no UpgradeMachine and no SQSNAP03, from just
// before machine upgrades existed. It is pinned because later servers upgrade their own data shards and
// bootstraps every new group at the current version with an SQSNAP03 snapshot, so it can
// no longer write a Version-0 dir.
const upgradeV0Commit = "98b24e7204d2bf469eca536cebbcf5726fcbcc8e"

const (
	upgradeMixed  = "upgrade-mixed"
	upgradeSmall  = "upgrade-small"
	upgradeFresh  = "upgrade-fresh"
	upgradeMarker = "upgrade-marker"
	upgradeLarge  = 40 << 10
)

func upgradeSize(seq int) int {
	if seq%5 == 0 {
		return upgradeLarge
	}
	return 1 << 10
}

func upgradeBody(seq int) []byte {
	body := make([]byte, upgradeSize(seq))
	for i := range body {
		body[i] = byte((i*31 + seq*17) % 251)
	}
	copy(body, fmt.Sprintf("upgrade-%08d|", seq))
	return body
}

// upgradeBounded runs fn on its own goroutine and fails the test if it does not return in time. A shard
// stuck at its Version-0 caps parks publishers in a socket write that no client deadline reaches.
func upgradeBounded(t *testing.T, limit time.Duration, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
		if t.Failed() {
			t.FailNow()
		}
	case <-time.After(limit):
		t.Fatalf("%s did not finish within %s", what, limit)
	}
}

func upgradePublish(t *testing.T, conn *amqp.Connection, queue string, from, to int) {
	t.Helper()
	ch, err := conn.Channel()
	require.NoError(t, err)
	defer ch.Close()
	_, err = ch.QueueDeclare(queue, true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, ch.Confirm(false))
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1024))
	const window = 128
	settled := 0
	settle := func() {
		select {
		case c, ok := <-confirms:
			require.True(t, ok, "confirm channel closed after %d confirms", settled)
			require.True(t, c.Ack, "publish nacked")
			settled++
		case <-time.After(30 * time.Second):
			t.Fatalf("no confirm for 30s after %d of %d publishes to %s", settled, to-from, queue)
		}
	}
	for seq := from; seq < to; seq++ {
		for seq-from-settled >= window {
			settle()
		}
		require.NoError(t, ch.PublishWithContext(context.Background(), "", queue, false, false, amqp.Publishing{
			DeliveryMode: amqp.Persistent, MessageId: strconv.Itoa(seq), Body: upgradeBody(seq),
		}))
	}
	for settled < to-from {
		settle()
	}
}

// upgradeSnapshots counts raft-snap-* files by format: legacy raw blobs and SQSNAP03 containers.
func upgradeSnapshots(t *testing.T, dir string) (legacy, container int) {
	t.Helper()
	require.NoError(t, filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasPrefix(d.Name(), "raft-snap-") {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return nil // staged and renamed between listing and open
		}
		defer f.Close()
		head := make([]byte, 8)
		if _, err := io.ReadFull(f, head); err != nil {
			return nil
		}
		if string(head) == "SQSNAP03" {
			container++
		} else {
			legacy++
		}
		return nil
	}))
	return legacy, container
}

func upgradeBuildMain(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not available, cannot build main's amqp-server")
	}
	top, err := exec.Command("git", "rev-parse", "--show-toplevel").Output()
	if err != nil {
		t.Skipf("not inside a git checkout: %v", err)
	}
	repo := strings.TrimSpace(string(top))
	if err := exec.Command("git", "-C", repo, "rev-parse", "--verify", "-q", upgradeV0Commit+"^{commit}").Run(); err != nil {
		t.Skipf("commit %s is not in this checkout, cannot build the Version-0 server", upgradeV0Commit)
	}
	tree, err := os.MkdirTemp("", "upgrade-main-tree-")
	require.NoError(t, err)
	require.NoError(t, os.Remove(tree))
	if out, err := exec.Command("git", "-C", repo, "worktree", "add", "--detach", tree, upgradeV0Commit).CombinedOutput(); err != nil {
		t.Skipf("cannot create a temporary worktree of %s: %v\n%s", upgradeV0Commit, err, out)
	}
	t.Cleanup(func() {
		_ = exec.Command("git", "-C", repo, "worktree", "remove", "--force", tree).Run()
		_ = os.RemoveAll(tree)
		_ = exec.Command("git", "-C", repo, "worktree", "prune").Run()
	})
	binary := filepath.Join(t.TempDir(), "amqp-server-main")
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/amqp-server")
	build.Dir = filepath.Join(tree, "src", "amqp-go")
	if out, err := build.CombinedOutput(); err != nil {
		t.Skipf("cannot build main's amqp-server: %v\n%s", err, out)
	}
	t.Logf("built main@%s amqp-server", upgradeV0Commit[:7])
	return binary
}

type upgradeMainServer struct {
	cmd     *exec.Cmd
	logPath string
}

func upgradeStartMain(t *testing.T, binary, settings string, url string) *upgradeMainServer {
	t.Helper()
	logFile, err := os.CreateTemp(filepath.Dir(settings), "main-*.log")
	require.NoError(t, err)
	defer logFile.Close()
	cmd := exec.Command(binary, "--config", settings)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	require.NoError(t, cmd.Start())
	s := &upgradeMainServer{cmd: cmd, logPath: logFile.Name()}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
		if t.Failed() {
			if data, err := os.ReadFile(s.logPath); err == nil {
				t.Logf("main server log tail:\n%s", data[max(0, len(data)-4096):])
			}
		}
	})
	require.Eventually(t, func() bool {
		c, err := amqp.Dial(url)
		if err != nil {
			return false
		}
		defer c.Close()
		ch, err := c.Channel()
		if err != nil {
			return false
		}
		defer ch.Close()
		_, err = ch.QueueDeclare(upgradeMixed, true, false, false, false, nil)
		return err == nil
	}, 30*time.Second, 100*time.Millisecond, "main's server never accepted a durable queue declare")
	return s
}

func (s *upgradeMainServer) stop(t *testing.T) {
	t.Helper()
	require.NoError(t, s.cmd.Process.Signal(syscall.SIGTERM))
	done := make(chan error, 1)
	go func() { done <- s.cmd.Wait() }()
	select {
	case err := <-done:
		t.Logf("main server exited after SIGTERM: %v", err)
	case <-time.After(30 * time.Second):
		_ = s.cmd.Process.Kill()
		<-done
		t.Fatal("main server did not stop within 30s of SIGTERM")
	}
}

// upgradeExpected maps queue -> seq -> must-be-redelivered.
type upgradeExpected map[string]map[int]bool

func (e upgradeExpected) add(queue string, from, to int) {
	if e[queue] == nil {
		e[queue] = map[int]bool{}
	}
	for seq := from; seq < to; seq++ {
		e[queue][seq] = false
	}
}

func upgradeDrainAndVerify(t *testing.T, broker *testClusterBroker, expected upgradeExpected) {
	t.Helper()
	conn := waitQueue(t, broker, upgradeMixed, true)
	ch := openClusterChannel(t, conn)
	require.NoError(t, ch.Qos(256, 0, false))
	for queue, seqs := range expected {
		waitQueue(t, broker, queue, true)
		waitClusterQueueDepth(t, broker, queue, uint64(len(seqs)), 0)
		deliveries, err := ch.Consume(queue, "upgrade-"+queue, false, false, false, false, nil)
		require.NoError(t, err)
		seen := map[int]bool{}
		idle := time.NewTimer(time.Minute)
		for len(seen) < len(seqs) {
			var d amqp.Delivery
			select {
			case got, open := <-deliveries:
				require.True(t, open, "%s: consumer closed after %d of %d messages", queue, len(seen), len(seqs))
				d = got
				idle.Reset(time.Minute)
			case <-idle.C:
				t.Fatalf("%s: no delivery for 1m after %d of %d messages", queue, len(seen), len(seqs))
			}
			seq, err := strconv.Atoi(d.MessageId)
			require.NoError(t, err)
			redelivered, want := seqs[seq]
			require.True(t, want, "%s: unexpected message %d (was acked or never published)", queue, seq)
			require.False(t, seen[seq], "%s: duplicate message %d", queue, seq)
			require.True(t, bytes.Equal(upgradeBody(seq), d.Body), "%s: body of message %d differs (len %d)", queue, seq, len(d.Body))
			require.Equal(t, redelivered, d.Redelivered, "%s: redelivered flag of message %d", queue, seq)
			seen[seq] = true
			if len(seen)%64 == 0 || len(seen) == len(seqs) {
				require.NoError(t, d.Ack(true))
			}
		}
		idle.Stop()
		require.NoError(t, ch.Cancel("upgrade-"+queue, false))
		_, ok, err := ch.Get(queue, false)
		require.NoError(t, err)
		require.False(t, ok, "%s: extra messages after the expected set", queue)
		waitClusterQueueDepth(t, broker, queue, 0, 0)
	}
}

func TestMainV2DataDirUpgrade(t *testing.T) {
	if testing.Short() {
		t.Skip("the upgrade proof builds main's server and runs several restarts")
	}
	started := time.Now()
	phase := func(name string) { t.Logf("[%6.1fs] %s", time.Since(started).Seconds(), name) }

	phase("build main's amqp-server")
	binary := upgradeBuildMain(t)

	nodes := newTestCluster(t, 1, 1, 1)
	broker := &nodes[0]
	cfg := broker.config
	cfg.Cluster = config.ClusterConfig{Local: true, Shards: 1}
	_, port, err := net.SplitHostPort(cfg.Network.Address)
	require.NoError(t, err)
	cfg.Network.Port, err = strconv.Atoi(port)
	require.NoError(t, err)
	settings := filepath.Join(t.TempDir(), "broker.yaml")
	require.NoError(t, cfg.Save(settings))
	data := cfg.Storage.Path

	expected := upgradeExpected{}

	// 1. Main writes a Version-0 data dir with Ready and in-flight state and a v2 snapshot.
	phase("main: publish, ack part, leave in-flight, force a v2 checkpoint")
	main := upgradeStartMain(t, binary, settings, broker.amqpURL())
	mainConn, err := amqp.Dial(broker.amqpURL())
	require.NoError(t, err)
	upgradePublish(t, mainConn, upgradeMixed, 0, 1600)
	upgradePublish(t, mainConn, upgradeSmall, 0, 500)
	expected.add(upgradeMixed, 0, 1600)
	expected.add(upgradeSmall, 0, 500)

	getter, err := mainConn.Channel()
	require.NoError(t, err)
	tags := make([]uint64, 400)
	for seq := range tags {
		d, ok, err := getter.Get(upgradeMixed, false)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, strconv.Itoa(seq), d.MessageId, "FIFO order on main")
		tags[seq] = d.DeliveryTag
	}
	require.NoError(t, getter.Ack(tags[299], true)) // 0..299 acked
	for seq := 0; seq < 300; seq++ {
		delete(expected[upgradeMixed], seq)
	}
	for seq := 350; seq < 400; seq++ { // requeued, so redelivered
		require.NoError(t, getter.Nack(tags[seq], false, true))
	}
	// 300..349 stay unacked on the open channel; they are in-flight in any snapshot taken now.
	for seq := 300; seq < 400; seq++ {
		expected[upgradeMixed][seq] = true
	}

	extra := 500
	for legacy := 0; legacy == 0; {
		require.Less(t, extra, 20_000, "main never wrote a snapshot")
		upgradePublish(t, mainConn, upgradeSmall, extra, extra+500)
		expected.add(upgradeSmall, extra, extra+500)
		extra += 500
		time.Sleep(300 * time.Millisecond)
		legacy, _ = upgradeSnapshots(t, data)
	}
	// A settlement after the checkpoint must replay over the snapshot.
	for seq := 300; seq < 310; seq++ {
		require.NoError(t, getter.Ack(tags[seq], false))
		delete(expected[upgradeMixed], seq)
	}
	time.Sleep(500 * time.Millisecond)
	legacy, container := upgradeSnapshots(t, data)
	require.Positive(t, legacy, "main must leave a legacy v2 snapshot")
	require.Zero(t, container, "main must not write SQSNAP03")
	main.stop(t)
	_ = mainConn.Close()

	// 2. The current server opens it, the leader upgrades the machine, and a v3 checkpoint is written.
	phase("current: open the v2 dir, wait for the upgrade and an SQSNAP03 checkpoint")
	broker.start(t, false)
	conn := waitQueue(t, broker, upgradeMixed, true)
	freshNext := 0
	deadline := time.Now().Add(90 * time.Second)
	for container = 0; container == 0; {
		require.True(t, time.Now().Before(deadline),
			"no SQSNAP03 checkpoint after the restore of a main v2 dir: the machine never reached Version 1 (published %d fresh)", freshNext)
		upgradeBounded(t, 45*time.Second, "publishing after the restore of a main v2 dir (the machine is stuck at its Version-0 caps)", func() {
			upgradePublish(t, conn, upgradeFresh, freshNext, freshNext+500)
		})
		expected.add(upgradeFresh, freshNext, freshNext+500)
		freshNext += 500
		time.Sleep(300 * time.Millisecond)
		_, container = upgradeSnapshots(t, data)
	}
	upgradePublish(t, conn, upgradeMixed, 1600, 1650) // mixed small and cold bodies after the upgrade
	expected.add(upgradeMixed, 1600, 1650)
	broker.close(t)

	// 3. Restart on the now-v3 dir, drain everything, and verify.
	phase("current: restart on the v3 dir and drain")
	broker.start(t, false)
	upgradeDrainAndVerify(t, broker, expected)

	// 4. A fresh publish after the upgrade survives one more restart.
	phase("current: fresh publish survives another restart")
	conn = waitQueue(t, broker, upgradeMixed, true)
	upgradePublish(t, conn, upgradeMarker, 0, 20)
	broker.close(t)
	broker.start(t, false)
	marker := upgradeExpected{}
	marker.add(upgradeMarker, 0, 20)
	upgradeDrainAndVerify(t, broker, marker)
	phase("done")
}
