package clusterraft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// The stream is "SQXFER01" | u64 configIndex | u64 stateLen | u32 refCount |
// u32 headerCRC | state | per ref: u32 size, u32 crc, body.
const (
	snapshotStreamMagic      = "SQXFER01"
	snapshotStreamHeaderSize = 8 + 8 + 8 + 4 + 4
	snapshotRefHeaderSize    = 8
	maxTransferRefs          = 1 << 26
	maxTransferBodyBytes     = (24 << 20) - 4096
	transferPackBytes        = 4 << 20
)

var transferSeq atomic.Uint64

// SnapshotTransfer serves the stream of one stored checkpoint. It reads the
// blob and the journal bodies without Group.mu.
type SnapshotTransfer struct {
	g        *Group
	hold     *checkpointHold
	owner    journalPinOwner
	file     *os.File
	term     uint64
	index    uint64
	checksum uint32
	head     []byte
	state    []byte
	refs     []clusterproposal.BodyRef
	offs     []uint64 // Stream offset of each ref's header.
	refStart uint64
	size     uint64
	closed   atomic.Bool

	mu           sync.Mutex // Serializes ReadAt over the run cache.
	run          []byte
	runLo, runHi int
}

// OpenSnapshotTransfer takes g.mu only to check the token against the stored
// checkpoint, hold it, and pin its bodies. It reads the blob afterwards.
func (g *Group) OpenSnapshotTransfer(token []byte) (*SnapshotTransfer, error) {
	tok, err := decodeSnapshotToken(token)
	if err != nil {
		return nil, err
	}
	t := &SnapshotTransfer{g: g, index: tok.index, checksum: tok.checksum}
	if err := t.attach(tok); err != nil {
		_ = t.Close()
		return nil, err
	}
	if err := t.load(tok); err != nil {
		_ = t.Close()
		return nil, err
	}
	return t, nil
}

func (t *SnapshotTransfer) attach(tok snapshotToken) error {
	g := t.g
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.stopped(); err != nil {
		return err
	}
	status := g.node.BasicStatus()
	if status.RaftState != raft.StateLeader {
		return ErrNotLeader
	}
	t.term = status.GetTerm()
	store := g.store
	ref := store.state.snapshot
	if tok.group != g.cfg.GroupID || tok.sender != g.cfg.ID || ref.metadata == nil || ref.name != tok.blob ||
		ref.size != tok.size || ref.checksum != tok.checksum ||
		ref.metadata.GetIndex() != tok.index || ref.metadata.GetTerm() != tok.term {
		return fmt.Errorf("%w: the token does not name the stored checkpoint", ErrSnapshotTransferAborted)
	}
	file, err := os.Open(filepath.Join(store.node.dir, ref.name))
	if err != nil {
		return err
	}
	t.file = file
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != int64(ref.size) {
		return fmt.Errorf("%w: wrong size or type for snapshot %s", errJournalCorrupt, ref.name)
	}
	x := &store.xfer
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed {
		return ErrStopped
	}
	if x.senders == nil {
		x.senders = make(map[*SnapshotTransfer]struct{})
	}
	x.senders[t] = struct{}{}
	t.hold = g.newCheckpointHold(tok.index)
	t.owner = journalPinOwner{group: g.cfg.GroupID, name: journalPinTransferPrefix + "send:" + strconv.FormatUint(transferSeq.Add(1), 10)}
	pins, isContainer, err := readPinsFromFile(file, int64(ref.size))
	if err != nil {
		return err
	}
	if pinStore := store.node.pinStore(); isContainer && pinStore != nil {
		return pinStore.registerPins(t.owner, pins)
	}
	return nil
}

// readPinsFromFile reads only the header and pins section of an open blob.
func readPinsFromFile(file *os.File, size int64) (pins journalPinSet, isContainer bool, err error) {
	head := make([]byte, journalSnapshotHeaderSize)
	n, err := file.ReadAt(head, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return journalPinSet{}, false, err
	}
	if !isJournalSnapshotContainer(head[:n]) {
		return journalPinSet{}, false, nil
	}
	if n < len(head) {
		return journalPinSet{}, true, corruptContainer("truncated header")
	}
	h, err := parseJournalSnapshotHeader(head, size)
	if err != nil {
		return journalPinSet{}, true, err
	}
	pinBytes := make([]byte, h.pinsLen)
	if _, err := file.ReadAt(pinBytes, journalSnapshotHeaderSize); err != nil {
		return journalPinSet{}, true, err
	}
	pins, err = decodeJournalPins(pinBytes)
	return pins, true, err
}

// load decodes the open blob into the stream layout. Nothing here needs g.mu.
func (t *SnapshotTransfer) load(tok snapshotToken) error {
	data := make([]byte, tok.size)
	if _, err := io.ReadFull(io.NewSectionReader(t.file, 0, int64(tok.size)), data); err != nil {
		return err
	}
	if crc32.Checksum(data, journalChecksum) != tok.checksum {
		return fmt.Errorf("%w: invalid snapshot checksum for %s", errJournalCorrupt, tok.blob)
	}
	var configIndex uint64
	if isJournalSnapshotContainer(data) {
		container, _, err := decodeJournalSnapshotContainer(data)
		if err != nil {
			return err
		}
		configIndex, t.state, t.refs = container.configIndex, container.state, container.refs
	} else {
		var err error
		configIndex, t.state, err = decodeSnapshot(&pb.Snapshot{Data: data, Metadata: &pb.SnapshotMetadata{Index: &tok.index}})
		if err != nil {
			return err
		}
	}
	if configIndex == 0 || configIndex > tok.index {
		return fmt.Errorf("%w: snapshot configuration index %d", errJournalCorrupt, configIndex)
	}
	t.head = append(t.head, snapshotStreamMagic...)
	t.head = binary.BigEndian.AppendUint64(t.head, configIndex)
	t.head = binary.BigEndian.AppendUint64(t.head, uint64(len(t.state)))
	t.head = binary.BigEndian.AppendUint32(t.head, uint32(len(t.refs)))
	t.head = binary.BigEndian.AppendUint32(t.head, crc32.Checksum(t.head, journalChecksum))
	t.refStart = uint64(len(t.head)) + uint64(len(t.state))
	at := t.refStart
	t.offs = make([]uint64, len(t.refs))
	for i, ref := range t.refs {
		t.offs[i] = at
		at += snapshotRefHeaderSize + uint64(ref.Size)
	}
	t.size = at
	return nil
}

// Size is the length of the whole stream.
func (t *SnapshotTransfer) Size() int64 { return int64(t.size) }

// Index, Term and Checksum identify the transfer on the receiver: the
// snapshot index, the sender's Raft term when the stream was opened, and the
// checksum of the stored blob.
func (t *SnapshotTransfer) Index() uint64    { return t.index }
func (t *SnapshotTransfer) Term() uint64     { return t.term }
func (t *SnapshotTransfer) Checksum() uint32 { return t.checksum }

// live refreshes the hold and checks that this node still leads the term the
// transfer opened in.
func (t *SnapshotTransfer) live() error {
	if t.closed.Load() {
		return fmt.Errorf("%w: closed", ErrSnapshotTransferAborted)
	}
	if !t.hold.refresh() {
		return fmt.Errorf("%w: checkpoint hold lost", ErrSnapshotTransferAborted)
	}
	g := t.g
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.stopped(); err != nil {
		return fmt.Errorf("%w: %w", ErrSnapshotTransferAborted, err)
	}
	if status := g.node.BasicStatus(); status.RaftState != raft.StateLeader || status.GetTerm() != t.term {
		return fmt.Errorf("%w: leadership changed", ErrSnapshotTransferAborted)
	}
	return nil
}

// ReadAt serves the stream. A body is read from the journal and checked
// against its CRC before any of its bytes are returned.
func (t *SnapshotTransfer) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("negative snapshot stream offset")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.live(); err != nil {
		return 0, err
	}
	pos, n := uint64(off), 0
	for n < len(p) && pos < t.refStart {
		var chunk []byte
		if pos < uint64(len(t.head)) {
			chunk = t.head[pos:]
		} else {
			chunk = t.state[pos-uint64(len(t.head)):]
		}
		c := copy(p[n:], chunk)
		n, pos = n+c, pos+uint64(c)
	}
	for n < len(p) && pos < t.size {
		i := sort.Search(len(t.offs), func(k int) bool { return t.offs[k] > pos }) - 1
		in := pos - t.offs[i]
		var chunk []byte
		if in < snapshotRefHeaderSize {
			var header [snapshotRefHeaderSize]byte
			binary.BigEndian.PutUint32(header[:4], t.refs[i].Size)
			binary.BigEndian.PutUint32(header[4:], t.refs[i].CRC)
			chunk = header[in:]
		} else {
			body, err := t.body(i)
			if err != nil {
				return n, err
			}
			chunk = body[in-snapshotRefHeaderSize:]
		}
		c := copy(p[n:], chunk)
		n, pos = n+c, pos+uint64(c)
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// body returns the verified bytes of one ref. Refs that are adjacent in the
// same span load together, up to one pack.
func (t *SnapshotTransfer) body(i int) ([]byte, error) {
	if i < t.runLo || i >= t.runHi {
		if err := t.loadRun(i); err != nil {
			return nil, err
		}
	}
	first := t.refs[t.runLo]
	ref := t.refs[i]
	at := int(ref.Offset - first.Offset)
	return t.run[at : at+int(ref.Size)], nil
}

func (t *SnapshotTransfer) loadRun(i int) error {
	first := t.refs[i]
	end, total := i+1, uint64(first.Size)
	for end < len(t.refs) {
		prev, next := t.refs[end-1], t.refs[end]
		if next.SpanStart != first.SpanStart || next.SpanEnd != first.SpanEnd || next.Offset != prev.Offset+prev.Size ||
			total+uint64(next.Size) > transferPackBytes {
			break
		}
		total += uint64(next.Size)
		end++
	}
	t.runLo, t.runHi = 0, 0
	t.run = slices.Grow(t.run[:0], int(total))[:total]
	if err := readJournalAt(t.g.store.node.reader, t.run, first.SpanStart+int64(first.Offset)); err != nil {
		return err
	}
	for k := i; k < end; k++ {
		ref := t.refs[k]
		at := ref.Offset - first.Offset
		if crc32.Checksum(t.run[at:at+ref.Size], journalChecksum) != ref.CRC {
			return fmt.Errorf("%w: body %d at journal offset %d fails its CRC", errJournalCorrupt, k, ref.SpanStart+int64(ref.Offset))
		}
	}
	t.runLo, t.runHi = i, end
	return nil
}

// Close releases the hold and the pins. It never waits for a read in flight,
// because Group.Close calls it with g.mu held.
func (t *SnapshotTransfer) Close() error {
	if !t.closed.CompareAndSwap(false, true) {
		return nil
	}
	store := t.g.store
	x := &store.xfer
	x.mu.Lock()
	delete(x.senders, t)
	x.mu.Unlock()
	if t.hold != nil {
		t.hold.release()
	}
	if pinStore := store.node.pinStore(); pinStore != nil {
		pinStore.releasePins(t.owner)
	}
	if t.file != nil {
		return t.file.Close()
	}
	return nil
}

type snapshotKey struct {
	from, index, term uint64
	checksum          uint32
}

func (k snapshotKey) String() string {
	return fmt.Sprintf("%d.%d.%d.%08x", k.from, k.index, k.term, k.checksum)
}

const (
	phaseHeader = iota
	phaseState
	phaseRefHeader
	phaseBody
	phaseDone
)

type packedBody struct {
	start     int
	size, crc uint32
}

// snapshotStaging is the receiver's memory-only progress through one stream.
type snapshotStaging struct {
	key         snapshotKey
	owner       journalPinOwner
	total, next uint64
	timer       *time.Timer
	last        time.Time
	packLimit   int

	phase       int
	part        []byte
	configIndex uint64
	stateLen    uint64
	state       []byte
	remaining   uint32
	curSize     uint32
	curCRC      uint32
	curGot      uint32
	curStart    int
	pack        []byte
	packed      []packedBody
	refs        []clusterproposal.BodyRef
	complete    bool
	install     *snapshotInstall
	// quota is what the stream's staging is charged to, nil when the journal
	// has none; stage is how, and stageLeft what it reserved and has not
	// written yet.
	quota     *journalSegmentQuota
	stage     stageKind
	stageLeft int64
}

// receivePackBytes is the most bytes of received bodies one staged pack holds.
func (n *journalGroupNode) receivePackBytes() int {
	if n.transferPackBytes > 0 {
		return n.transferPackBytes
	}
	return transferPackBytes
}

// stageCharge is what a stream of total bytes may add to the journal when
// staged in packs of at most packLimit: its bodies, which are fewer bytes
// than the stream, and each pack's record overhead. Every pack but the last
// and the body after it pass packLimit together, so there are fewer than
// 2*total/packLimit + 1 packs.
func stageCharge(total uint64, packLimit int) int64 {
	return int64(total) + boundedEntryOverhead*(2*int64(total)/int64(packLimit)+1)
}

// releaseStage gives back what the stream reserved and did not write.
func (st *snapshotStaging) releaseStage() {
	if st.quota != nil {
		st.quota.releaseStage(st.stage, st.stageLeft)
	}
	st.stageLeft = 0
}

func (st *snapshotStaging) touch() {
	st.last = time.Now()
	st.timer.Reset(snapshotStagingIdleTTL)
}

// ReceiveSnapshotChunk stages one chunk of a snapshot stream and returns the
// next offset it wants. A reply other than offset+len(data) tells the sender
// where to resume, and 0 asks it to start over. Term is the sender's Raft
// term; a newer term or index drops the staging of an older one.
func (g *Group) ReceiveSnapshotChunk(from, index, term uint64, checksum uint32, offset, total uint64, data []byte) (uint64, error) {
	return g.store.receiveChunk(snapshotKey{from: from, index: index, term: term, checksum: checksum}, offset, total, data)
}

func (s *journalGroupStore) receiveChunk(key snapshotKey, offset, total uint64, data []byte) (uint64, error) {
	x := &s.xfer
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed {
		return 0, ErrStopped
	}
	if key.from == 0 || key.index == 0 || key.term == 0 || total == 0 || offset > total || uint64(len(data)) > total-offset {
		return 0, errInvalidChunk
	}
	st := x.staging
	if st != nil && st.key != key {
		if key.term < st.key.term || (key.term == st.key.term && key.index < st.key.index) {
			return 0, errStaleTransfer
		}
		s.dropStaging(st)
		st = nil
	}
	if st == nil {
		if offset != 0 {
			return 0, nil
		}
		st = &snapshotStaging{
			key: key, total: total, last: time.Now(),
			owner:     journalPinOwner{group: s.group, name: journalPinTransferPrefix + "recv:" + key.String()},
			packLimit: max(1, min(s.node.receivePackBytes(), s.node.writer.limits.pendingBytes-journalRecordHeaderSize-journalBodyHeader)),
		}
		// Reserve the whole stream here: a body record that doesn't fit
		// would fail the shared journal writer, and every group on the node
		// with it.
		if store := s.node.pinStore(); store != nil {
			n := stageCharge(total, st.packLimit)
			stage := store.quota.admitStream(n, func() int64 { return store.heldByGroup(s.group) })
			if stage == stageRefused {
				return 0, ErrBusy
			}
			st.quota, st.stage, st.stageLeft = store.quota, stage, n
		}
		st.timer = time.AfterFunc(snapshotStagingIdleTTL, func() { s.expireStaging(st) })
		x.staging = st
	} else if st.total != total {
		s.dropStaging(st)
		return 0, errInvalidChunk
	}
	if offset != st.next {
		return st.next, nil
	}
	if err := s.feed(st, data); err != nil {
		s.dropStaging(st)
		return 0, err
	}
	st.next += uint64(len(data))
	st.touch()
	if st.next == st.total {
		if st.phase != phaseDone {
			s.dropStaging(st)
			return 0, fmt.Errorf("%w: stream ended inside its content", errInvalidChunk)
		}
		st.complete = true
		st.releaseStage()
	}
	return st.next, nil
}

// dropStaging forgets a staging and unpins everything it wrote. The body
// records stay in the journal until reclaim removes them.
func (s *journalGroupStore) dropStaging(st *snapshotStaging) {
	st.timer.Stop()
	st.releaseStage()
	if store := s.node.pinStore(); store != nil {
		store.releasePins(st.owner)
	}
	if s.xfer.staging == st {
		s.xfer.staging = nil
	}
}

func (s *journalGroupStore) expireStaging(st *snapshotStaging) {
	x := &s.xfer
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed || x.staging != st || time.Since(st.last) < snapshotStagingIdleTTL {
		return
	}
	s.dropStaging(st)
}

// feed parses stream bytes as they arrive. Bodies are packed whole into body
// records and each is checked against its CRC from the stream.
func (s *journalGroupStore) feed(st *snapshotStaging, data []byte) error {
	for len(data) > 0 {
		switch st.phase {
		case phaseHeader, phaseRefHeader:
			want := snapshotStreamHeaderSize
			if st.phase == phaseRefHeader {
				want = snapshotRefHeaderSize
			}
			take := min(len(data), want-len(st.part))
			st.part = append(st.part, data[:take]...)
			data = data[take:]
			if len(st.part) < want {
				continue
			}
			var err error
			if st.phase == phaseHeader {
				err = s.startStream(st)
			} else {
				err = s.startBody(st)
			}
			st.part = st.part[:0]
			if err != nil {
				return err
			}
		case phaseState:
			take := int(min(uint64(len(data)), st.stateLen-uint64(len(st.state))))
			st.state = append(st.state, data[:take]...)
			data = data[take:]
			if uint64(len(st.state)) == st.stateLen {
				st.afterState()
			}
		case phaseBody:
			take := min(len(data), int(st.curSize-st.curGot))
			st.pack = append(st.pack, data[:take]...)
			st.curGot += uint32(take)
			data = data[take:]
			if st.curGot == st.curSize {
				if err := s.finishBody(st); err != nil {
					return err
				}
			}
		default:
			return fmt.Errorf("%w: bytes after the end of the stream", errInvalidChunk)
		}
	}
	return nil
}

func (s *journalGroupStore) startStream(st *snapshotStaging) error {
	h := st.part
	if string(h[:8]) != snapshotStreamMagic ||
		binary.BigEndian.Uint32(h[28:]) != crc32.Checksum(h[:28], journalChecksum) {
		return fmt.Errorf("%w: bad snapshot stream header", errInvalidChunk)
	}
	st.configIndex = binary.BigEndian.Uint64(h[8:])
	st.stateLen = binary.BigEndian.Uint64(h[16:])
	st.remaining = binary.BigEndian.Uint32(h[24:])
	if st.configIndex == 0 || st.configIndex > st.key.index || st.stateLen > maxJournalFrameBytes ||
		st.remaining > maxTransferRefs ||
		st.total < snapshotStreamHeaderSize+st.stateLen+uint64(st.remaining)*snapshotRefHeaderSize {
		return fmt.Errorf("%w: implausible snapshot stream header", errInvalidChunk)
	}
	if st.remaining != 0 && s.node.pinStore() == nil {
		return errors.New("body references need a segmented journal")
	}
	if st.stateLen == 0 {
		st.afterState()
	} else {
		st.phase = phaseState
	}
	return nil
}

func (st *snapshotStaging) afterState() {
	if st.remaining == 0 {
		st.phase = phaseDone
	} else {
		st.phase = phaseRefHeader
	}
}

func (s *journalGroupStore) startBody(st *snapshotStaging) error {
	st.curSize = binary.BigEndian.Uint32(st.part)
	st.curCRC = binary.BigEndian.Uint32(st.part[4:])
	if st.curSize == 0 || st.curSize > maxTransferBodyBytes {
		return fmt.Errorf("%w: body of %d bytes", errInvalidChunk, st.curSize)
	}
	if len(st.pack) != 0 && len(st.pack)+int(st.curSize) > st.packLimit {
		if err := s.flushPack(st); err != nil {
			return err
		}
	}
	st.curStart, st.curGot = len(st.pack), 0
	st.pack = slices.Grow(st.pack, int(st.curSize))
	st.phase = phaseBody
	return nil
}

func (s *journalGroupStore) finishBody(st *snapshotStaging) error {
	if crc32.Checksum(st.pack[st.curStart:], journalChecksum) != st.curCRC {
		return fmt.Errorf("%w: body %d fails the CRC in the stream", errJournalCorrupt, len(st.refs)+len(st.packed))
	}
	st.packed = append(st.packed, packedBody{start: st.curStart, size: st.curSize, crc: st.curCRC})
	st.remaining--
	if st.remaining == 0 {
		st.phase = phaseDone
		return s.flushPack(st)
	}
	st.phase = phaseRefHeader
	if len(st.pack) >= st.packLimit {
		return s.flushPack(st)
	}
	return nil
}

// flushPack journals the completed bodies as one record, pins its span under
// the transfer owner, and turns each body into a local ref.
func (s *journalGroupStore) flushPack(st *snapshotStaging) error {
	if len(st.packed) == 0 {
		return nil
	}
	span, err := s.node.appendBodyRecord(s.group, st.pack)
	if err != nil {
		return err
	}
	if st.quota != nil {
		charge := int64(len(st.pack)) + boundedEntryOverhead
		st.quota.landStage(st.stage, charge)
		st.stageLeft -= charge
	}
	if err := s.node.pinStore().registerPins(st.owner, journalPinSet{spans: []journalRetirementRange{{start: span.start, end: span.end}}}); err != nil {
		return err
	}
	for _, b := range st.packed {
		st.refs = append(st.refs, clusterproposal.BodyRef{
			SpanStart: span.start, SpanEnd: span.end, Offset: uint32(b.start), Size: b.size, CRC: b.crc,
		})
	}
	st.pack, st.packed = st.pack[:0], st.packed[:0]
	return nil
}
