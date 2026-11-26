package storage

// Hot-path field layout of QueueSegments and SegmentFile, locked at runtime.
//
// Why this exists. SegmentManager.Acknowledge touches QueueSegments per ack
// (ackChan, and on the fallback path ackBitmap + bitmapMutex), and GetMessage's
// last tier reads SegmentFile (file, index, mutex). Offsets recorded once by an
// unsafe.Offsetof run and written into a report are a measurement nobody
// re-runs, and the benchmark gate on this machine produced 7 false regressions
// on an unchanged tree, so layout claims about these two structs are settled by
// offsets rather than by timings. That settlement belongs in the suite, not in
// a note.
//
// What a failure means: not "you broke the broker". It means a field was added,
// removed or resized above one of the hot groups, so the layout no longer
// matches the table below. For QueueSegments that table is the layout the
// zero-regression baseline was taken on. For SegmentFile it is not; see the
// provenance note on segmentHotFieldOffsets before you read a failure there as
// a regression. Either move the new field below the group, or re-derive the
// table the way that note documents and replace it.

import (
	"testing"
	"unsafe"
)

// segmentHotFieldOffsets is the current layout. It is one table with two
// different provenances, and conflating them would overstate the verification:
// only 10 of the 18 entries are verified equal to the previous layout. Both
// halves below were measured with unsafe.Offsetof compiled against each
// revision's own source, not copied out of a report.
//
// QueueSegments (9 entries) is a true before == after pin: every offset is
// byte-identical across the revision that introduced the table. The struct
// itself changed (lastCompaction removed; loadFaults, loadFaultsMutex, closed
// and logger added; sizeof 248 -> 280), but every edit lands below
// ackBatchSize, so the per-ack group is untouched. Caveat for the "every field
// above keeps the byte offset it had before" note at the tail of QueueSegments
// in segment_manager.go: that holds only as far down as ackBatchSize.
// compactionMux (200 -> 176), metrics (208 -> 224), stopChan (224 -> 240) and
// wg (232 -> 248) all moved. None of them is on the ack path, so nothing is
// wrong; the note just over-claims.
//
// SegmentFile (9 entries) is not a before/after pin. Deleting the indexPath
// string field, which sat above every field the cold-read tier touches, shifted
// eight of the nine entries by a deliberate 16 bytes:
//
//	field          before   after
//	segmentNum           0        0
//	path                 8        8
//	file                40       24
//	minOffset           48       32
//	maxOffset           56       40
//	messageCount        64       48
//	deletedCount        72       56
//	fileSize            80       64
//	index               88       72
//	mutex               96       80
//	sizeof             120      112
//
// Pinning that shift proves the layout is stable from here forward. It cannot
// prove the shift was free, so here is why it is, reasoned to a verdict of
// neutral, and measured on darwin/arm64:
//
//   - The sealed-segment cold read touches minOffset+maxOffset per candidate
//     segment, then file, index and the RWMutex's readerCount word for the hit.
//     Before the shift that set spanned exactly 2 cache lines, always: 120 bytes lands
//     in the 128-byte size class, whose objects are 128-byte aligned, so the
//     object base is always 64-byte aligned. 112 is its own size class with a
//     16-byte minimum alignment (73 objects per 8 KiB span), so the base is
//     equally likely to be 0, 16, 32 or 48 mod 64 (4096 allocations came out
//     1052/996/994/1054). Three of those four give the same 2-line span; the
//     mod-32 case gives 3. Expected footprint 2.0 -> 2.25 lines. No co-accessed
//     pair was separated in the common case, and no atomic word straddles a line
//     in any case.
//   - That 0.25 of a line-fill is compared against a read that performs two
//     pread(2) calls, two heap allocations and a CRC32 pass. It is three orders
//     of magnitude below the noise floor of the syscall pair.
//   - The 16-byte saving is per segment, not per read: a SegmentFile is
//     allocated once per segment file, and DefaultSegmentSize is 1 GiB. It is
//     16 bytes per gigabyte of cold data.
//
// So: not a win worth citing, not a regression worth reverting.
var segmentHotFieldOffsets = []struct {
	name string
	want uintptr
}{
	// QueueSegments, the per-ack struct. before == after, 9/9.
	{"qs.currentSegment", 72},
	{"qs.currentIndex", 80},
	{"qs.mutex", 88},
	{"qs.sealedSegments", 96},
	{"qs.sealedMutex", 104},
	{"qs.ackBitmap", 128},
	{"qs.bitmapMutex", 136},
	{"qs.ackChan", 160},
	{"qs.ackBatchSize", 168},
	// SegmentFile, the cold-read tier: the changed layout; 8 of these 9
	// sit 16 bytes lower than they did before (indexPath deleted).
	{"sf.path", 8},
	{"sf.file", 24},
	{"sf.minOffset", 32},
	{"sf.maxOffset", 40},
	{"sf.messageCount", 48},
	{"sf.deletedCount", 56},
	{"sf.fileSize", 64},
	{"sf.index", 72},
	{"sf.mutex", 80},
}

func TestSegmentHotFieldLayoutIsPinned(t *testing.T) {
	var qs QueueSegments
	var sf SegmentFile

	if unsafe.Sizeof(uintptr(0)) != 8 || unsafe.Sizeof(qs.mutex) != 8 {
		t.Skipf("layout table is stated for 64-bit with an 8-byte sync.Mutex; this build has "+
			"pointer=%d mutex=%d", unsafe.Sizeof(uintptr(0)), unsafe.Sizeof(qs.mutex))
	}

	got := map[string]uintptr{
		"qs.currentSegment": unsafe.Offsetof(qs.currentSegment),
		"qs.currentIndex":   unsafe.Offsetof(qs.currentIndex),
		"qs.mutex":          unsafe.Offsetof(qs.mutex),
		"qs.sealedSegments": unsafe.Offsetof(qs.sealedSegments),
		"qs.sealedMutex":    unsafe.Offsetof(qs.sealedMutex),
		"qs.ackBitmap":      unsafe.Offsetof(qs.ackBitmap),
		"qs.bitmapMutex":    unsafe.Offsetof(qs.bitmapMutex),
		"qs.ackChan":        unsafe.Offsetof(qs.ackChan),
		"qs.ackBatchSize":   unsafe.Offsetof(qs.ackBatchSize),
		"sf.path":           unsafe.Offsetof(sf.path),
		"sf.file":           unsafe.Offsetof(sf.file),
		"sf.minOffset":      unsafe.Offsetof(sf.minOffset),
		"sf.maxOffset":      unsafe.Offsetof(sf.maxOffset),
		"sf.messageCount":   unsafe.Offsetof(sf.messageCount),
		"sf.deletedCount":   unsafe.Offsetof(sf.deletedCount),
		"sf.fileSize":       unsafe.Offsetof(sf.fileSize),
		"sf.index":          unsafe.Offsetof(sf.index),
		"sf.mutex":          unsafe.Offsetof(sf.mutex),
	}

	for _, f := range segmentHotFieldOffsets {
		if got[f.name] != f.want {
			t.Errorf("%s moved: offset %d, baseline %d. A field above the hot group changed size or "+
				"position; new fields must go BELOW it (see the comment at the end of each struct).",
				f.name, got[f.name], f.want)
		}
	}

	// Sizes are reported, not asserted: both structs document "new fields go
	// below the hot group", and appending there legitimately changes sizeof. The
	// earlier figures are here so a future reader can see which direction a size
	// moved without re-archiving the old revision.
	t.Logf("QueueSegments sizeof=%d (248 before)  SegmentFile sizeof=%d (120 before)",
		unsafe.Sizeof(qs), unsafe.Sizeof(sf))
}
