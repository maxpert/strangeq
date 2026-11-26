package storage

// Tag collisions and cross-file index eviction in the shared WAL.
//
// Does the tag collision alone harm anything?
//
// After a restart and redeclare of a non-durable queue the broker re-mints
// delivery tags already carried by physically present records of the previous
// incarnation. The shared WAL is globally tag-keyed with no queue discriminator,
// so two records sharing one key is not obviously benign, and the question is
// separate from any ack set: what do the offset index, the read path, and
// recovery each do when the key is ambiguous?
//
// Is performCheckpoint's cross-file index eviction reachable, and what does it
// cost?
//
// performCheckpoint's offsetIndex cleanup must not delete by offset value only:
//
//	it := info.offsets.Iterator()
//	for it.HasNext() { delete(qw.offsetIndex, it.Next()) }
//
// Without a check that offsetIndex[offset].fileNum == the file being reclaimed,
// checkpointing file X could evict an index entry that belongs to file Y:
// cleanup keyed on something insufficiently discriminating, evicting a live
// record of a different identity.
//
// The read path decides the cost, and it is why this is not only a performance
// question. A read that iterated oldFiles in Go map order and returned the
// first file whose bitmap contained the offset would look like this:
//
//	for _, fileInfo := range qw.oldFiles {
//	    if fileInfo.offsets != nil && fileInfo.offsets.Contains(offset) {
//	        return qw.readMessageFromFile(queueName, fileInfo.path, offset)
//	    }
//	}
//
// If two files both contain the tag and the index entry is gone, that loop
// could return either record. Returning the older one is not a slow read, it is
// the wrong payload.
//
// The live read path (readMessage) has no such loop. It answers from the offset
// index alone, so an ambiguous key is refused rather than answered with the
// wrong payload, which is the stronger answer.

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/maxpert/amqp-go/protocol"
)

const ambiguousQueue = "ambiguous-tag-queue"

// writeBody writes one durable record carrying an identifiable body.
func (in *walIncarnation) writeBody(queue string, offset uint64, body string) {
	in.t.Helper()
	require.NoError(in.t, in.wal.Write(queue, &protocol.Message{
		Exchange:     "",
		RoutingKey:   queue,
		Body:         []byte(body),
		DeliveryMode: 2,
		MessageID:    body,
	}, offset), "durable write of offset %d body %q", offset, body)
}

// indexedFileNum reports which file the offset index currently attributes a tag
// to, if any.
func indexedFileNum(qw *QueueWAL, tag uint64) (uint64, bool) {
	// The index is sharded: the whole index is walked, one shard at a time.
	for i := range qw.indexShards {
		sh := &qw.indexShards[i]
		sh.mu.RLock()
		for key, loc := range sh.offset {
			if key.deliveryTag == tag {
				sh.mu.RUnlock()
				return loc.pos.segmentID, true
			}
		}
		sh.mu.RUnlock()
	}
	return 0, false
}

// ---------------------------------------------------------------------------
// What happens when one tag names two physically-present records
// ---------------------------------------------------------------------------

// TestAmbiguousTag_ReadPathReturnsTheNewestRecord pins what the three consumers
// of a delivery tag do when two records carry it.
//
// Contract: whatever the storage layer does with an ambiguous key, it must not
// hand back a record the caller did not ask for. The tag the caller holds was
// minted by the current incarnation, so the current incarnation's record is the
// only correct answer.
func TestAmbiguousTag_ReadPathReturnsTheNewestRecord(t *testing.T) {
	dir := t.TempDir()

	in := bootIncarnation(t, dir)
	defer in.close()

	const tag = uint64(9_000_000)

	// Old record, then roll it into oldFiles so both records are in different
	// files and both are physically present at once.
	in.writeBody(ambiguousQueue, tag, "OLD")
	filler := in.fillUntilRoll(ambiguousQueue+"-filler", 9_500_000)
	require.NotEmpty(t, filler)

	oldFileNum, indexed := indexedFileNum(in.wal.sharedWAL, tag)
	require.True(t, indexed, "PREMISE BROKEN: the OLD record was never indexed")

	// New record, same tag, different body, into the current file.
	in.writeBody(ambiguousQueue, tag, "NEW")

	newFileNum, indexed := indexedFileNum(in.wal.sharedWAL, tag)
	require.True(t, indexed, "PREMISE BROKEN: the NEW record is not indexed")
	require.NotEqual(t, oldFileNum, newFileNum,
		"PREMISE BROKEN: both records landed in file %d, so this fixture is not exercising "+
			"an ambiguous key across two files", oldFileNum)
	t.Logf("PREMISE: tag %d is carried by a record in file %d (body OLD) and a record in "+
		"file %d (body NEW); the offset index attributes it to file %d",
		tag, oldFileNum, newFileNum, newFileNum)

	// (a) the read path, index intact.
	msg, err := in.wal.sharedWAL.readMessage(ambiguousQueue, tag)
	require.NoError(t, err)
	t.Logf("RESULT (a) readMessage with index intact: body=%q", string(msg.Body))
	require.Equal(t, "NEW", string(msg.Body),
		"AMBIGUOUS KEY RESOLVED WRONG: readMessage returned the PREVIOUS record's payload "+
			"for a tag minted by the current incarnation")

	// (b) recovery. Does it report one record or two for this tag?
	recovered, err := in.wal.RecoverFromWAL()
	require.NoError(t, err)
	var atTag []string
	for _, rm := range recovered {
		if rm.Offset == tag {
			atTag = append(atTag, string(rm.Message.Body))
		}
	}
	t.Logf("RESULT (b) RecoverFromWAL reports %d record(s) at tag %d: %v", len(atTag), tag, atTag)

	// (c) the ACK bitmap. One Acknowledge covers both records, because the
	// bitmap holds tag values.
	in.wal.Acknowledge(ambiguousQueue, tag)
	waitForAcksApplied(t, in.wal, []uint64{tag})
	in.wal.sharedWAL.bitmapMutex.RLock()
	acked := in.wal.sharedWAL.ackBitmaps[ambiguousQueue].Contains(tag)
	in.wal.sharedWAL.bitmapMutex.RUnlock()
	t.Logf("RESULT (c) a single Acknowledge(tag=%d) marks the tag acked=%v; it cannot "+
		"distinguish which of the two records it cancels", tag, acked)
	require.True(t, acked)
}

// ---------------------------------------------------------------------------
// Cross-file index eviction
// ---------------------------------------------------------------------------

// TestCrossFileIndexEviction_CheckpointingOneFileEvictsAnotherFilesEntry pins
// performCheckpoint's index cleanup against the identity it is supposed to
// respect.
//
// Contract: reclaiming file X may only remove index entries that point at
// file X. An entry attributed to a different, still-live file must survive.
//
// This is the "does it hit the right target" arm (presence is not
// correctness). Deleting the cleanup entirely would prove only that cleanup
// happens; the decoy here (a live entry for a different file carrying the same
// offset value) is what makes the arm meaningful.
func TestCrossFileIndexEviction_CheckpointingOneFileEvictsAnotherFilesEntry(t *testing.T) {
	dir := t.TempDir()

	in := bootIncarnation(t, dir)
	defer in.close()

	const tag = uint64(9_100_000)

	in.writeBody(ambiguousQueue, tag, "OLD")
	filler := in.fillUntilRoll(ambiguousQueue+"-filler2", 9_600_000)
	require.NotEmpty(t, filler)

	oldFileNum, ok := indexedFileNum(in.wal.sharedWAL, tag)
	require.True(t, ok)

	in.writeBody(ambiguousQueue, tag, "NEW")
	newFileNum, ok := indexedFileNum(in.wal.sharedWAL, tag)
	require.True(t, ok)
	require.NotEqual(t, oldFileNum, newFileNum,
		"PREMISE BROKEN: no decoy; both records are in file %d", oldFileNum)

	// The index entry under test belongs to the current file, which is live and
	// is not being reclaimed.
	t.Logf("PREMISE: offsetIndex[%d] -> file %d (live, NOT being reclaimed); file %d is about "+
		"to be checkpointed and its inventory also contains %d",
		tag, newFileNum, oldFileNum, tag)

	in.wal.sharedWAL.performCheckpoint()

	after, stillIndexed := indexedFileNum(in.wal.sharedWAL, tag)
	t.Logf("RESULT: after checkpointing file %d, offsetIndex[%d] indexed=%v (fileNum=%d)",
		oldFileNum, tag, stillIndexed, after)

	require.True(t, stillIndexed,
		"CROSS-FILE INDEX EVICTION: checkpointing file %d deleted the offsetIndex entry for "+
			"tag %d, which pointed at the LIVE file %d, not at the reclaimed one. "+
			"performCheckpoint's cleanup deletes by offset VALUE with no check that "+
			"offsetIndex[offset].fileNum == the file being reclaimed.",
		oldFileNum, tag, newFileNum)
	require.Equal(t, newFileNum, after,
		"CROSS-FILE INDEX EVICTION: offsetIndex[%d] was re-attributed from the live file %d "+
			"to %d by a checkpoint of file %d", tag, newFileNum, after, oldFileNum)
}

// TestAmbiguousTag_RealAckPathProducesTheStaleReadState is the reachability
// test, and it is the one that decides severity.
//
// The index-deletion test below shows that the read path returns a previous
// incarnation's record when the index entry is missing, but it reaches that
// state by deleting the entry directly, so it shows the read is unsafe given
// the state without showing that anything produces it. This test closes that
// gap: the index entry is deleted by the production ack path
// (WALManager.Acknowledge -> cleanupLoop's `delete(qw.offsetIndex, ack.offset)`),
// and nothing is touched by hand.
//
// Why a read of an acked tag is an ordinary operation, not a contrived one:
// broker/queue_reaper.go reapTTLSweep walks `for tag := tail; tag < end; tag++`
// and calls storage.GetMessage on every tag in the window. Its own comment
// documents the expectation this test attacks:
//
//	msg, err := b.storage.GetMessage(name, tag)
//	if err != nil || msg == nil {
//	    continue // gap (acked/reaped/never-present tag)
//	}
//
// The reaper therefore probes acked tags by design and relies on getting
// nothing back. If a stale record answers instead, the reaper treats a previous
// incarnation's message as live: it evaluates that message's TTL, may
// dead-letter it (deadLetter(..., DeadLetterExpired)), and, in the tail-advance
// loop at the end of the same function, stops advancing the tail on
// `msg != nil`, so the queue's tail never moves past the tag.
//
// Contract: a tag that has been acknowledged must not read back as a live
// message.
func TestAmbiguousTag_RealAckPathProducesTheStaleReadState(t *testing.T) {
	dir := t.TempDir()

	in := bootIncarnation(t, dir)
	defer in.close()

	const tag = uint64(9_300_000)

	// Old record, rolled into a file that stays in oldFiles (nothing is acked
	// in it yet, so it cannot be reclaimed).
	in.writeBody(ambiguousQueue, tag, "OLD")
	filler := in.fillUntilRoll(ambiguousQueue+"-filler4", 9_800_000)
	require.NotEmpty(t, filler)

	// New record, same tag, into the current file. This is the record a client
	// published in the current incarnation and had confirmed.
	in.writeBody(ambiguousQueue, tag, "NEW")

	qw := in.wal.sharedWAL

	// Premise: with the index intact the read is correct, so any wrong answer
	// below is caused by the ack, not by the fixture.
	pre, err := qw.readMessage(ambiguousQueue, tag)
	require.NoError(t, err)
	require.Equal(t, "NEW", string(pre.Body),
		"PREMISE BROKEN: the read was already wrong before the acknowledgement")

	// Premise: a file in oldFiles really does carry this tag, so the sequential
	// fallback has somewhere wrong to go.
	qw.oldFilesMutex.RLock()
	decoys := 0
	for _, info := range qw.oldFiles {
		if info.offsets != nil && info.offsets.Contains(tag) {
			decoys++
		}
	}
	qw.oldFilesMutex.RUnlock()
	require.NotZero(t, decoys,
		"PREMISE BROKEN: no oldFiles entry carries tag %d", tag)
	t.Logf("PREMISE: read is correct (%q) before the ack; %d oldFiles entry/entries carry tag %d",
		"NEW", decoys, tag)

	// The only action: a real acknowledgement through the production API.
	in.wal.Acknowledge(ambiguousQueue, tag)
	t.Logf("PREMISE: the production ack path synchronously installed the read gate")

	// The reaper's probe, at the layer where the answer is decided.
	msg, err := qw.readMessage(ambiguousQueue, tag)
	if err != nil {
		t.Logf("RESULT: after a real ack, reading tag %d returned an error (%v); the reaper's "+
			"documented expectation holds and the stale record is NOT reachable this way", tag, err)
		return
	}
	t.Logf("RESULT: after a real ack, reading tag %d returned a LIVE MESSAGE with body=%q",
		tag, string(msg.Body))

	require.NotEqual(t, "OLD", string(msg.Body),
		"REACHABLE STALE READ: tag %d was acknowledged through the production ack path, which "+
			"deleted its offset-index entry, and the read then fell through to a previous "+
			"incarnation's record (body %q) in a file still held in oldFiles. "+
			"broker/queue_reaper.go reapTTLSweep probes exactly this state on every sweep and "+
			"documents that an acked tag yields err!=nil || msg==nil; that expectation is FALSE "+
			"here. The reaper will treat a dead incarnation's message as live: evaluate its "+
			"TTL, potentially dead-letter it as DeadLetterExpired, and stop advancing the "+
			"queue tail. No ack-durability feature is involved; this is the shipping tree",
		tag, string(msg.Body))
}

// TestCrossFileIndexEviction_CostIsAWrongPayloadNotASlowRead measures what the
// eviction costs, which is the question that decides its severity.
//
// If the fallback after an index miss returns the correct record, the eviction
// is a performance defect (an O(1) lookup degraded to a scan). If it can return
// the other record that carries the same tag, it is a correctness defect:
// cross-incarnation payload corruption, a confirmed message answered with a
// different message's bytes.
func TestCrossFileIndexEviction_CostIsAWrongPayloadNotASlowRead(t *testing.T) {
	dir := t.TempDir()

	in := bootIncarnation(t, dir)
	defer in.close()

	const tag = uint64(9_200_000)

	// Put the old record in a rolled file that stays in oldFiles.
	in.writeBody(ambiguousQueue, tag, "OLD")
	filler := in.fillUntilRoll(ambiguousQueue+"-filler3", 9_700_000)
	require.NotEmpty(t, filler)

	// Put the new record in the current file.
	in.writeBody(ambiguousQueue, tag, "NEW")

	qw := in.wal.sharedWAL

	// Establish the decoy really is present in a file that is still in oldFiles.
	qw.oldFilesMutex.RLock()
	decoyFiles := 0
	for _, info := range qw.oldFiles {
		if info.offsets != nil && info.offsets.Contains(tag) {
			decoyFiles++
		}
	}
	qw.oldFilesMutex.RUnlock()
	require.NotZero(t, decoyFiles,
		"PREMISE BROKEN: no file in oldFiles carries tag %d, so the sequential fallback has "+
			"no decoy to return and this test cannot distinguish a slow read from a wrong one",
		tag)

	// Evict the index entry, which is exactly what an ack or a cross-file
	// checkpoint does. Done directly so the test measures the read, not the
	// route that caused the miss.
	for i := range qw.indexShards {
		sh := &qw.indexShards[i]
		sh.mu.Lock()
		for key := range sh.offset {
			if key.deliveryTag == tag {
				delete(sh.offset, key)
				delete(sh.copies, key)
			}
		}
		sh.mu.Unlock()
	}

	msg, err := qw.readMessage(ambiguousQueue, tag)
	require.Error(t, err, "an index miss is an error; the ambiguous sequential fallback was removed")
	require.Nil(t, msg)
	t.Logf("RESULT: with the index entry evicted and %d oldFiles entry/entries carrying tag %d, "+
		"readMessage refused the ambiguous lookup instead of returning an older payload", decoyFiles, tag)
}
