package clusterraft

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type deferredReplyFixture struct {
	testMachine
	reading     chan struct{}
	readingOnce sync.Once
	release     chan struct{}
	readErr     error

	encodes         atomic.Int32
	encodeGoroutine atomic.Uint64
	// readDone is set once an encoder's held body read has finished.
	readDone atomic.Bool
	// slowEntered/slowRelease hold "slowclaim" inside apply, under Group.mu.
	slowEntered chan struct{}
	slowRelease chan struct{}
}

func currentGoroutineID() uint64 {
	var stack [64]byte
	fields := strings.Fields(string(stack[:runtime.Stack(stack[:], false)]))
	id, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		panic(err)
	}
	return id
}

func (m *deferredReplyFixture) ApplyJournaled(data []byte, wantReply bool, source io.ReaderAt) ([]byte, error) {
	body, encode, err := m.ApplyJournaledReply(data, wantReply, source)
	if encode != nil {
		return encode()
	}
	return body, err
}

func (m *deferredReplyFixture) ApplyJournaledReply(data []byte, wantReply bool, source io.ReaderAt) ([]byte, func() ([]byte, error), error) {
	body := m.Apply(data)
	if !wantReply {
		return nil, nil, nil
	}
	if string(data) != "claim" && string(data) != "slowclaim" {
		return body, nil, nil
	}
	if string(data) == "slowclaim" && m.slowEntered != nil {
		close(m.slowEntered)
		<-m.slowRelease
	}
	commandBytes := len(data)
	return nil, func() ([]byte, error) {
		m.encodes.Add(1)
		m.encodeGoroutine.Store(currentGoroutineID())
		m.readingOnce.Do(func() { close(m.reading) })
		<-m.release
		payload := make([]byte, commandBytes)
		_, err := source.ReadAt(payload, 0)
		m.readDone.Store(true)
		if err == nil {
			err = m.readErr
		}
		return append([]byte("read committed "), payload...), err
	}, nil
}

func TestJournalDeferredReplyReadFailureSurvivesGroupClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, group, _, machine, unblock := openDeferredReplyGroup(t, ctx)
	failure := errors.New("injected journal body read failure")
	machine.readErr = failure
	claim := proposeJournalGroup(ctx, group, "claim")
	waitForDeferredFixtureRead(t, ctx, machine)
	closed := make(chan error, 1)
	go func() { closed <- group.Close() }()
	select {
	case <-group.Done():
	case <-ctx.Done():
		t.Fatal("group close did not begin while the body read was held")
	}
	unblock()
	select {
	case got := <-claim:
		require.ErrorIs(t, got.err, failure)
		require.Empty(t, got.body, "a failed body read cannot return a partial reply")
	case <-ctx.Done():
		t.Fatal("the committed claim never reported its read failure")
	}
	select {
	case err := <-closed:
		require.ErrorIs(t, err, failure)
	case <-ctx.Done():
		t.Fatal("group close did not report the deferred failure")
	}
}

func openDeferredReplyGroup(t *testing.T, ctx context.Context) (*journalGroupNode, *Group, Config, *deferredReplyFixture, func()) {
	t.Helper()
	dir := t.TempDir()
	return openDeferredReplyGroupOn(t, ctx, dir, openTestJournalGroupNode(t, dir, nil))
}

// openSegmentedDeferredReplyGroup uses the real segmented journal, where a
// capture pin is a registered, observable object.
func openSegmentedDeferredReplyGroup(t *testing.T, ctx context.Context) (*journalGroupNode, *Group, *deferredReplyFixture, func()) {
	t.Helper()
	dir := t.TempDir()
	node, err := openSegmentedGroupNode(dir, true, false, 4<<20, 128<<20, nil, journalSegmentHooks{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.close() })
	node, group, _, machine, unblock := openDeferredReplyGroupOn(t, ctx, dir, node)
	return node, group, machine, unblock
}

func openDeferredReplyGroupOn(t *testing.T, ctx context.Context, dir string, node *journalGroupNode) (*journalGroupNode, *Group, Config, *deferredReplyFixture, func()) {
	t.Helper()
	machine := &deferredReplyFixture{reading: make(chan struct{}), release: make(chan struct{})}
	var released sync.Once
	unblock := func() { released.Do(func() { close(machine.release) }) }
	config := Config{
		ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group-11"),
		Peers: []uint64{1}, Machine: machine, TickInterval: -1,
		SnapshotBytes: 1 << 20, SnapshotEntries: 1000,
	}
	group := openTestJournalGroup(t, node, config)
	t.Cleanup(unblock)
	require.NoError(t, group.Campaign(ctx))
	return node, group, config, machine, unblock
}

func waitForDeferredFixtureRead(t *testing.T, ctx context.Context, machine *deferredReplyFixture) {
	t.Helper()
	select {
	case <-machine.reading:
	case <-ctx.Done():
		t.Fatal("the committed claim never reached its journal body read")
	}
}

func TestJournalDeferredReplyReadKeepsLaterProposalMoving(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, group, _, machine, unblock := openDeferredReplyGroup(t, ctx)
	claim := proposeJournalGroup(ctx, group, "claim")
	waitForDeferredFixtureRead(t, ctx, machine)
	later := proposeJournalGroup(ctx, group, "independent publish")
	select {
	case got := <-later:
		require.NoError(t, got.err)
		require.Equal(t, []byte("applied independent publish"), got.body)
	case <-ctx.Done():
		t.Fatal("a held claim body read prevented a later proposal from committing")
	}
	unblock()
	select {
	case got := <-claim:
		require.NoError(t, got.err)
		require.Equal(t, []byte("read committed claim"), got.body)
	case <-ctx.Done():
		t.Fatal("the captured claim did not return its original reply")
	}
}

func TestJournalDeferredReplyCancellationAndCloseRetainSourceOwnership(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	node, group, config, machine, unblock := openDeferredReplyGroup(t, ctx)
	request, cancelRequest := context.WithCancel(ctx)
	defer cancelRequest()
	// Each of the proposer and Close notes, as it returns, whether the held
	// body read had finished: returning early is then an order the test
	// reads, not a window it waits out. The read is held until unblock.
	type returned struct {
		response
		readDone bool
	}
	claim := make(chan returned, 1)
	go func() {
		body, err := group.Propose(request, []byte("claim"))
		claim <- returned{response{body: body, err: err}, machine.readDone.Load()}
	}()
	waitForDeferredFixtureRead(t, ctx, machine)
	cancelRequest()
	closed := make(chan returned, 1)
	go func() {
		err := group.Close()
		closed <- returned{response{err: err}, machine.readDone.Load()}
	}()
	select {
	case <-group.Done():
	case <-ctx.Done():
		t.Fatal("group close did not stop normal admission")
	}
	require.Error(t, node.close(), "the node must retain journal ownership until its active body read exits")
	unblock()
	select {
	case got := <-claim:
		require.True(t, got.readDone, "a proposer running its own held encoder returned early: %v", got.err)
		require.NoError(t, got.err)
		require.Equal(t, []byte("read committed claim"), got.body, "a cancel after the reply arrived must finish the committed encode")
	case <-ctx.Done():
		t.Fatal("the committed claim never returned its body")
	}
	select {
	case got := <-closed:
		require.True(t, got.readDone, "group close released storage during the held read: %v", got.err)
		require.NoError(t, got.err)
	case <-ctx.Done():
		t.Fatal("the group did not close after the body read released its ownership")
	}
	require.NoError(t, node.close())

	config.Peers, config.Machine = nil, &testMachine{}
	reopened := openTestJournalGroupNode(t, node.dir, nil)
	restored := openTestJournalGroup(t, reopened, config)
	state, err := restored.MachineSnapshot(ctx)
	require.NoError(t, err)
	require.JSONEq(t, `["claim"]`, string(state), "cancellation must leave the committed transition in the journal")
}

func TestJournalDeferredReplyAbandonedBeforeHandoffIsNeverEncoded(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	node, group, machine, unblock := openSegmentedDeferredReplyGroup(t, ctx)
	// The encoder's body read is not held: an encode, if one ran, would finish
	// and be counted.
	unblock()
	machine.slowEntered, machine.slowRelease = make(chan struct{}), make(chan struct{})
	var releaseSlow sync.Once
	defer releaseSlow.Do(func() { close(machine.slowRelease) })
	// Apply holds the claim under Group.mu until the proposer has given up
	// and waits for mu to abandon it, so the proposer has stopped waiting
	// before apply hands the reply off.
	abandoning := make(chan struct{})
	var abandoned sync.Once
	group.abandonHook = func() { abandoned.Do(func() { close(abandoning) }) }
	request, cancelRequest := context.WithCancel(ctx)
	defer cancelRequest()
	claim := proposeJournalGroup(request, group, "slowclaim")
	select {
	case <-machine.slowEntered:
	case <-ctx.Done():
		t.Fatal("the claim never reached apply")
	}
	cancelRequest()
	select {
	case <-abandoning:
	case <-ctx.Done():
		t.Fatal("the proposer never abandoned the claim")
	}
	releaseSlow.Do(func() { close(machine.slowRelease) })
	select {
	case got := <-claim:
		require.ErrorIs(t, got.err, ErrLeadershipLost)
		require.ErrorIs(t, got.err, context.Canceled)
	case <-ctx.Done():
		t.Fatal("the abandoned claim never returned")
	}
	require.Zero(t, machine.encodes.Load(), "an abandoned reply must never be encoded")
	store := node.pinStore()
	store.mu.RLock()
	require.Empty(t, store.captures, "the abandoned reply must release its capture")
	store.mu.RUnlock()
	closed := make(chan error, 1)
	go func() { closed <- group.Close() }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("group close waited on a reply nobody encodes")
	}
}

func TestJournalDeferredReplyManyHeldEncodersKeepGroupMoving(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, group, machine, unblock := openSegmentedDeferredReplyGroup(t, ctx)
	const held = journalReplySlots + 2
	claims := make([]<-chan response, held)
	for i := range claims {
		claims[i] = proposeJournalGroup(ctx, group, "claim")
	}
	select {
	case <-machine.reading:
	case <-ctx.Done():
		t.Fatal("no claim reached its encoder")
	}
	require.Eventually(t, func() bool { return machine.encodes.Load() == held }, 10*time.Second, time.Millisecond,
		"every claim reaches its own encoder")
	later := proposeJournalGroup(ctx, group, "independent publish")
	select {
	case got := <-later:
		require.NoError(t, got.err)
		require.Equal(t, []byte("applied independent publish"), got.body)
	case <-ctx.Done():
		t.Fatalf("held encoders blocked a later proposal (%d of %d reached their encoder)", machine.encodes.Load(), held)
	}
	require.EqualValues(t, held, machine.encodes.Load(), "every claim must be encoded by its own proposer")
	unblock()
	for i, claim := range claims {
		select {
		case got := <-claim:
			require.NoError(t, got.err, "claim %d", i)
			require.Equal(t, []byte("read committed claim"), got.body, "claim %d", i)
		case <-ctx.Done():
			t.Fatalf("claim %d never returned its body", i)
		}
	}
}

func TestJournalDeferredReplyEncodesOnProposerGoroutine(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, group, machine, unblock := openSegmentedDeferredReplyGroup(t, ctx)
	unblock()
	proposer := make(chan uint64, 1)
	done := make(chan error, 1)
	go func() {
		proposer <- currentGoroutineID()
		_, err := group.Propose(ctx, []byte("claim"))
		done <- err
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("the claim never returned")
	}
	require.EqualValues(t, 1, machine.encodes.Load())
	require.Equal(t, <-proposer, machine.encodeGoroutine.Load(), "the reply must be encoded by the waiting proposer, not a worker")
}
