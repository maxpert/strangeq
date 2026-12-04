package clusterraft

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
)

// churnJournal follows what one node has synced: the last index of the
// group's log in the journal bytes its last returned sync covers. It reads the
// file, never the group, so a group that claims more than it wrote is caught.
type churnJournal struct {
	mu       sync.Mutex
	file     *journalCommitFenceFile
	offset   int64
	sequence uint64
	last     uint64
}

func (j *churnJournal) durable() (uint64, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	size := j.file.end.Load() - j.offset
	if size <= 0 {
		return j.last, nil
	}
	scan, err := scanJournal(io.NewSectionReader(j.file.File, j.offset, size), size, -1, j.sequence, func(records []journalRecord) error {
		for _, record := range records {
			delta, err := decodeJournalGroupOp(record)
			if err != nil {
				return err
			}
			// A create record starts the log at its snapshot, a ready
			// record extends or replaces it; no other record moves its end.
			if delta.kind != journalGroupCreate && delta.kind != journalGroupReady {
				continue
			}
			if meta := delta.snapshot.metadata; meta != nil {
				j.last = meta.GetIndex()
			}
			if n := len(delta.entries); n != 0 {
				j.last = delta.entries[n-1].index
			}
		}
		return nil
	})
	j.offset, j.sequence = j.offset+scan.end, scan.nextSequence
	return j.last, err
}

type churnTotals struct {
	sync.Mutex
	seeds, answered, acks, crashes, stalledCrashes, snapshots int
}

// Seeded churn: bursts of proposals, lost and
// delayed messages, forced elections, checkpoints every 8 entries, snapshots
// to replicas that fell behind, journals whose syncs stall for several steps,
// and crashes, some of them in a stall, that keep only the synced journal
// prefix while everything the node sent before it died is still delivered.
// At every append acknowledgement a node sends, its synced journal already
// holds the acknowledged index. Every command answered OK is in every replica
// exactly once, no command is in any replica twice, and no group stops.
//
// The schedule is seeded; the groups run on their own goroutines, so a seed
// names a schedule, not a replay. Run one with -run '/seed=N$'. The 20 seeds
// of 600 steps run as two tests of ten, each inside the per-test budget.
func TestGroupSeededChurn(t *testing.T) { seededChurn(t, 0, 10) }

func TestGroupSeededChurnMoreSeeds(t *testing.T) { seededChurn(t, 10, 20) }

func seededChurn(t *testing.T, from, to int) {
	const steps = 600
	totals := &churnTotals{}
	t.Run("seeds", func(t *testing.T) {
		for seed := from; seed < to; seed++ {
			t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
				t.Parallel()
				groupChurn(t, uint64(seed), steps, totals)
			})
		}
	})
	t.Logf("%d seeds: %d commands answered, %d acknowledgements checked, %d crashes (%d in a stalled sync), %d snapshots",
		totals.seeds, totals.answered, totals.acks, totals.crashes, totals.stalledCrashes, totals.snapshots)
	if t.Failed() {
		return
	}
	require.Positive(t, totals.seeds)
	require.GreaterOrEqual(t, totals.answered, 20*totals.seeds, "the churn left the cluster hardly any time to work")
	require.GreaterOrEqual(t, totals.acks, 20*totals.seeds)
	require.GreaterOrEqual(t, totals.crashes, 2*totals.seeds)
	require.GreaterOrEqual(t, totals.stalledCrashes, totals.seeds, "the churn hardly crashed a node in a stalled sync")
	require.Positive(t, totals.snapshots, "the churn never sent a snapshot")
}

// groupChurn runs one seeded schedule of proposals, elections, crashes and
// stalled syncs against three nodes and checks every acknowledgement against
// the synced journal.
//
//nolint:gocyclo // one seeded schedule: its closures share the run's state, and splitting them would scatter the model.
func groupChurn(t *testing.T, seed uint64, steps int, totals *churnTotals) {
	// The events come from one stream and the network's losses from another:
	// how many messages a run sends does not move its crashes and stalls.
	rng, network := rand.New(rand.NewPCG(seed, 0)), rand.New(rand.NewPCG(seed, 1))
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	ids := []uint64{1, 2, 3}
	groups, nodes, files := map[uint64]*Group{}, map[uint64]*journalGroupNode{}, map[uint64]*applyAheadFile{}
	out := make(chan *pb.Message, 1<<16)
	var violation atomic.Pointer[string]
	var acks atomic.Int64
	open := func(id uint64, dir string) {
		// What the churn checks is the synced prefix the file tracks, not the
		// device: no sync of the node's reaches it.
		file := &applyAheadFile{journalCommitFenceFile: &journalCommitFenceFile{noDevice: true}}
		file.wake = sync.NewCond(&file.mu)
		node, err := openJournalGroupNode(dir, func(underlying *os.File) journalFile {
			file.File = underlying
			return file
		})
		require.NoError(t, err)
		node.syncFile, node.syncDir = func(*os.File) error { return nil }, func(string) error { return nil }
		// What a node finds in its journal when it starts is synced.
		info, err := file.Stat()
		require.NoError(t, err)
		file.end.Store(info.Size())
		journal := &churnJournal{file: file.journalCommitFenceFile, sequence: 1}
		group, err := node.openGroup(Config{
			ID: id, GroupID: 11, Dir: filepath.Join(dir, "group-11"), Peers: ids,
			Machine: &testMachine{}, TickInterval: -1, DeferJournalCommit: true, SnapshotEntries: 8,
			Send: func(message *pb.Message) error {
				// Under the file's lock: a message is on the wire before the
				// crash or lost after it, and the journal it is checked
				// against is the one the node had when it sent.
				file.mu.Lock()
				defer file.mu.Unlock()
				if file.crashed {
					return nil
				}
				if message.GetType() == pb.MsgAppResp && !message.GetReject() {
					acks.Add(1)
					last, err := journal.durable()
					if err != nil || message.GetIndex() > last {
						failure := fmt.Sprintf("node %d acknowledged index %d with its synced journal at %d (%v): %v",
							id, message.GetIndex(), last, err, message)
						violation.CompareAndSwap(nil, &failure)
					}
				}
				out <- message
				return nil
			},
		})
		require.NoError(t, err)
		groups[id], nodes[id], files[id] = group, node, file
	}
	for _, id := range ids {
		open(id, t.TempDir())
	}
	t.Cleanup(func() {
		for _, id := range ids {
			files[id].release()
			_ = groups[id].Close()
			_ = nodes[id].close()
		}
	})

	// A node whose syncs are held can keep its lock in one of them, so the
	// schedule calls into it from the side and moves on when it is stuck.
	stalled, crashAfter := map[uint64]int{}, map[uint64]bool{}
	stuck := map[uint64]chan struct{}{}
	call := func(id uint64, do func(*Group)) bool {
		if stuck[id] != nil {
			return false
		}
		if stalled[id] == 0 {
			do(groups[id])
			return true
		}
		done, group := make(chan struct{}), groups[id]
		go func() {
			defer close(done)
			do(group)
		}()
		select {
		case <-done:
			return true
		case <-time.After(5 * time.Millisecond):
			stuck[id] = done
			return false
		}
	}
	unstall := func(id uint64) {
		stalled[id] = 0
		files[id].release()
		if done := stuck[id]; done != nil {
			<-done
			delete(stuck, id)
		}
	}
	crashes, stalledCrashes := 0, 0
	// crash keeps the journal prefix that was synced when the node died, and
	// restarts the node on it. What it sent before is on the wire; from that
	// instant it syncs nothing, so it commits and answers nothing more.
	crash := func(id uint64) {
		crashes++
		if stalled[id] != 0 {
			stalledCrashes++
		}
		files[id].crash()
		image := captureJournalQuorumPrefix(t, files[id].journalCommitFenceFile)
		unstall(id)
		_ = groups[id].Close()
		_ = nodes[id].close()
		open(id, image)
	}

	type report struct {
		from, to uint64
		ok       bool
	}
	var delayed []*pb.Message
	var reports []report
	snapshots := 0
	deliver := func(message *pb.Message, lossy bool) {
		snapshot := message.GetType() == pb.MsgSnap
		if lossy && !snapshot {
			if roll := network.IntN(100); roll < 3 {
				return
			} else if roll < 12 {
				delayed = append(delayed, message)
				return
			}
		}
		var err error
		stepped := call(message.GetTo(), func(group *Group) { err = group.Step(ctx, message) })
		switch {
		case snapshot:
			// A snapshot stuck behind a held sync is reported lost; it may
			// still arrive, as a late packet would.
			snapshots++
			reports = append(reports, report{message.GetFrom(), message.GetTo(), stepped && err == nil})
		case !stepped:
		case errors.Is(err, ErrBusy):
			delayed = append(delayed, message)
		default:
			require.NoError(t, err, "seed %d: %v", seed, message)
		}
	}
	pump := func(lossy bool) {
		held := delayed
		delayed = nil
		for _, message := range held {
			deliver(message, lossy)
		}
		for {
			select {
			case message := <-out:
				deliver(message, lossy)
				continue
			default:
			}
			break
		}
		owed := reports
		reports = nil
		for _, r := range owed {
			if !call(r.from, func(group *Group) { _ = group.ReportSnapshot(ctx, r.to, r.ok) }) {
				reports = append(reports, r)
			}
		}
	}
	leads := func(id uint64) bool {
		var leading bool
		return call(id, func(group *Group) { leading = group.Leader() == id }) && leading
	}
	type outcome struct {
		name string
		err  error
	}
	outcomes := make(chan outcome, 1<<12)
	proposed, elections := 0, 0
	for step := range steps {
		switch roll := rng.IntN(100); {
		case roll < 50:
			burst := 1 + rng.IntN(6)
			for _, id := range ids {
				if !leads(id) {
					continue
				}
				for range burst {
					name := fmt.Sprintf("c%d", proposed)
					proposed++
					go func(group *Group) {
						_, err := group.Propose(ctx, []byte(name))
						outcomes <- outcome{name, err}
					}(groups[id])
				}
				break
			}
		case roll < 56:
			elections++
			call(ids[rng.IntN(3)], func(group *Group) { _ = group.Campaign(ctx) })
		case roll < 58 && step > 20:
			crash(ids[rng.IntN(3)])
		case roll < 63 && step > 20:
			// The node's syncs stall for a few steps; one stall in three ends
			// in a crash.
			if id := ids[rng.IntN(3)]; stalled[id] == 0 {
				files[id].hold()
				stalled[id], crashAfter[id] = 2+rng.IntN(6), rng.IntN(3) == 0
			}
		default:
			for _, id := range ids {
				call(id, func(group *Group) { _ = group.Tick(ctx) })
			}
		}
		pump(true)
		for _, id := range ids {
			if stalled[id] == 0 {
				continue
			}
			stalled[id]--
			if stalled[id] == 0 {
				if crashAfter[id] {
					stalled[id] = 1 // still held as it dies
					crash(id)
				} else {
					unstall(id)
				}
			}
		}
		if failure := violation.Load(); failure != nil {
			t.Fatalf("seed %d, step %d: %s", seed, step, *failure)
		}
		time.Sleep(200 * time.Microsecond)
	}
	for _, id := range ids {
		unstall(id)
	}

	// The replicas are compared only once they hold a command proposed after
	// the churn. The leader that answered it committed it in its own term, so
	// whatever an earlier leader committed and answered, and took the
	// knowledge of with it when it died, is committed again and applied.
	answered := map[string]bool{}
	resolved := 0
	seal, sealing, sealed := "", false, make(chan string, 1)
	var machines map[uint64][]string
	for round := 0; ; round++ {
		require.Less(t, round, 5000, "the cluster never converged after the churn (seed %d): %d of %d proposals resolved, seal %q, %d messages delayed",
			seed, resolved, proposed, seal, len(delayed))
		require.NoError(t, ctx.Err())
		for _, id := range ids {
			_ = groups[id].Tick(ctx)
		}
		pump(false)
		for drained := false; !drained; {
			select {
			case got := <-outcomes:
				resolved++
				answered[got.name] = got.err == nil
			default:
				drained = true
			}
		}
		select {
		case seal = <-sealed:
			sealing = false
		default:
		}
		time.Sleep(time.Millisecond)
		if resolved != proposed || round%5 != 0 {
			continue
		}
		if seal == "" && !sealing {
			for _, id := range ids {
				if groups[id].Leader() != id {
					continue
				}
				sealing = true
				go func(group *Group, name string) {
					if _, err := group.Propose(ctx, []byte(name)); err != nil {
						name = ""
					}
					sealed <- name
				}(groups[id], fmt.Sprintf("seal%d", round))
				break
			}
			continue
		}
		machines = map[uint64][]string{}
		same, leaders := true, 0
		for _, id := range ids {
			machines[id] = applyAheadMachine(t, ctx, groups[id])
			status := groups[id].Status()
			same = same && status.Applied == status.Commit && fmt.Sprint(machines[id]) == fmt.Sprint(machines[1])
			if status.Leader == id {
				leaders++
			}
		}
		if same && slices.Contains(machines[1], seal) && leaders == 1 && len(delayed) == 0 && len(out) == 0 {
			break
		}
	}
	if failure := violation.Load(); failure != nil {
		t.Fatalf("seed %d: %s", seed, *failure)
	}
	count := map[string]int{}
	for _, name := range machines[1] {
		count[name]++
	}
	ok := 0
	for name, n := range count {
		require.Equal(t, 1, n, "%s is applied %d times (seed %d)", name, n, seed)
	}
	for name, yes := range answered {
		if yes {
			ok++
			require.Equal(t, 1, count[name], "%s was answered and is applied %d times (seed %d)", name, count[name], seed)
		}
	}
	for _, id := range ids {
		groups[id].mu.Lock()
		terminal := groups[id].terminal
		groups[id].mu.Unlock()
		require.NoError(t, terminal, "node %d stopped (seed %d)", id, seed)
	}
	t.Logf("seed %d: proposed %d, answered %d, applied %d, acknowledgements %d, crashes %d (%d stalled), elections %d, snapshots %d",
		seed, proposed, ok, len(count), acks.Load(), crashes, stalledCrashes, elections, snapshots)
	totals.Lock()
	defer totals.Unlock()
	totals.seeds++
	totals.answered += ok
	totals.acks += int(acks.Load())
	totals.crashes += crashes
	totals.stalledCrashes += stalledCrashes
	totals.snapshots += snapshots
}
